//! Serve synchronous segment opening from inline metadata. Dictionary and
//! posting reads go directly through the asynchronous object store and share
//! checked pages via the table's metadata cache.

use std::cell::RefCell;
use std::collections::HashMap;
use std::io;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use flate2::{Compress, Compression, Decompress, FlushCompress, FlushDecompress, Status};
use tantivy::directory::error::{DeleteError, OpenReadError, OpenWriteError};
use tantivy::directory::{
    CompositeFile, Directory, FileHandle, FileSlice, OwnedBytes, RamDirectory, WatchCallback,
    WatchHandle, WritePtr,
};
use tantivy::index::SegmentComponent;
use tantivy::schema::Field;
use tantivy::{HasLen, Index, SegmentReader};

use super::{
    Dictionary, FieldInfo, FieldReader, Frequent, Layout, MAX_DIRECTORY, MAX_PAYLOAD,
    MAX_POSITION_BYTES, MAX_POSTING_BYTES, MAX_READ, PAGE, Remote, frequent, initial_read, pairs,
    put_size, take, take_size,
};

const META: &str = "meta.json";
const PREFIX: usize = 8;
const MAX_RESIDENT_RANGES: usize = 16 * super::super::MAX_FIELDS;
const INLINE_TERMS: &str = "lakeserve.terms-v1";
const MAX_EXPANDED: usize = 512 << 10;

#[derive(Clone, Debug, Default)]
struct Bundle {
    files: HashMap<PathBuf, Arc<dyn FileHandle>>,
    // Only metadata and ephemeral locks go through RamDirectory.
    local: RamDirectory,
}

impl Bundle {
    fn segment(self, rows: usize, fields: usize) -> Option<SegmentReader> {
        let index = Index::open(self).ok()?;
        if index.schema().num_fields() != fields {
            return None;
        }
        let segments = index.searchable_segments().ok()?;
        let [segment] = segments.as_slice() else {
            return None;
        };
        let reader = SegmentReader::open(segment).ok()?;
        if reader.max_doc() as usize != rows || reader.num_docs() != reader.max_doc() {
            return None;
        }
        Some(reader)
    }
}

impl Directory for Bundle {
    fn get_file_handle(&self, p: &Path) -> Result<Arc<dyn FileHandle>, OpenReadError> {
        if let Some(handle) = self.files.get(p) {
            return Ok(handle.clone());
        }
        self.local.get_file_handle(p)
    }
    fn exists(&self, p: &Path) -> Result<bool, OpenReadError> {
        if self.files.contains_key(p) {
            return Ok(true);
        }
        self.local.exists(p)
    }
    fn delete(&self, p: &Path) -> Result<(), DeleteError> {
        self.local.delete(p)
    }
    fn open_write(&self, p: &Path) -> Result<WritePtr, OpenWriteError> {
        self.local.open_write(p)
    }
    fn atomic_read(&self, p: &Path) -> Result<Vec<u8>, OpenReadError> {
        self.local.atomic_read(p)
    }
    fn atomic_write(&self, p: &Path, data: &[u8]) -> io::Result<()> {
        self.local.atomic_write(p, data)
    }
    fn sync_directory(&self) -> io::Result<()> {
        self.local.sync_directory()
    }
    fn watch(&self, callback: WatchCallback) -> tantivy::Result<WatchHandle> {
        self.local.watch(callback)
    }
}

/// Opening a segment touches file trailers and the token count at the
/// beginning of the posting file. Discover the exact trailer sizes once.
#[derive(Debug)]
struct Recording {
    data: OwnedBytes,
    reads: Mutex<Vec<Range<usize>>>,
}

impl HasLen for Recording {
    fn len(&self) -> usize {
        self.data.len()
    }
}

impl FileHandle for Recording {
    fn read_bytes(&self, range: Range<usize>) -> io::Result<OwnedBytes> {
        self.reads
            .lock()
            .map_err(|_| invalid())?
            .push(range.clone());
        Ok(self.data.slice(range))
    }
}

fn put_slice(out: &mut Vec<u8>, data: &[u8]) -> Option<()> {
    put_size(out, data.len())?;
    out.extend_from_slice(data);
    Some(())
}

fn take_slice(input: &mut OwnedBytes) -> Option<OwnedBytes> {
    let len = take_size(input)?;
    take(input, len)
}

// Small sorted dictionaries can compress to a few hundred bytes.
// Keep the regular SSTable pages for old readers. A new reader can
// satisfy the very same range reads from this optional directory file.
fn compress_terms(cold: &[u8], room: usize) -> Option<Vec<u8>> {
    if room == 0 || cold.len() > MAX_EXPANDED {
        return None;
    }
    let mut compressed = vec![0; room.min(cold.len() / 4)];
    let mut encoder = Compress::new(Compression::fast(), true);
    let status = encoder
        .compress(cold, &mut compressed, FlushCompress::Finish)
        .ok()?;
    if status != Status::StreamEnd || encoder.total_in() != cold.len() as u64 {
        return None;
    }
    compressed.truncate(encoder.total_out() as usize);
    let mut entry = vec![];
    put_slice(&mut entry, INLINE_TERMS.as_bytes())?;
    put_size(&mut entry, compressed.len())?;
    put_slice(&mut entry, &compressed)?;
    put_slice(&mut entry, &[])?;
    Some(entry)
}

pub(super) fn inflate_terms(data: &[u8], len: usize) -> Option<Vec<u8>> {
    if len > MAX_EXPANDED || data.len() > frequent::MAX_BYTES {
        return None;
    }
    let mut out = vec![0; len];
    let mut decoder = Decompress::new(true);
    let status = decoder
        .decompress(data, &mut out, FlushDecompress::Finish)
        .ok()?;
    (status == Status::StreamEnd
        && decoder.total_in() == data.len() as u64
        && decoder.total_out() == len as u64)
        .then_some(out)
}

/// Each directory entry gives the logical length and the resident first
/// bytes and trailer. The .term, .idx and .pos files have cold regions. The document
/// store has no stored fields, so only its trailer is needed.
pub(super) fn pack(
    index: &Index,
    dir: &RamDirectory,
    layout: Layout,
    body: &mut Vec<u8>,
    header: &mut Vec<u8>,
    frequent: Frequent,
) -> Option<()> {
    let mut bundle = Bundle::default();
    let meta = dir.atomic_read(Path::new(META)).ok()?;
    bundle.local.atomic_write(Path::new(META), &meta).ok()?;
    put_slice(header, &meta)?;
    let mut files = Vec::new();
    for path in index.directory().list_managed_files() {
        if path == Path::new(META) || !dir.exists(&path).ok()? {
            continue;
        }
        let data = dir.open_read(&path).ok()?.read_bytes().ok()?;
        let file = Arc::new(Recording {
            reads: Mutex::default(),
            data,
        });
        bundle.files.insert(path.clone(), file.clone());
        files.push((path, file));
    }
    let count = index.schema().num_fields();
    let segment = bundle.segment(layout.rows, count)?;
    let readers = (0..count)
        .map(|id| segment.inverted_index(Field::from_field_id(id as u32)).ok())
        .collect::<Option<Vec<_>>>()?;
    let initial = initial_read(layout.field, layout.data_size);
    let mut terms = None;
    files.sort_by(|a, b| a.0.cmp(&b.0));
    // Keep borrowed slices until we know the exact room for
    // postings, positions, terms and the directory. Growing
    // the buffer for the final footer would otherwise double its size.
    let records;
    let mut payload = Vec::with_capacity(3);
    let mut body_len = body.len();
    for (path, file) in &files {
        let data = file.data.as_slice();
        let ext = path.extension()?.to_str()?;
        // For one field the opening reads form a short prefix and suffix.
        // With multiple fields Tantivy's composite files also have interior
        // trailers. Keep just those ranges resident, never the intervening
        // dictionaries and postings. Cold pages retain their file offsets.
        let mut reads = file.reads.lock().ok()?;
        let scattered = count > 1 && matches!(ext, "idx" | "term");
        let (begin, end) = if scattered {
            (0, data.len())
        } else {
            // A basic field has no position list. Even its tiny composite
            // trailer can start and end inside the first eight bytes.
            // Keep every opening read outside the cold region.
            let prefix = if ext == "pos" { 0 } else { PREFIX };
            let end = reads
                .iter()
                .filter(|r| r.end > prefix)
                .map(|r| r.start)
                .min()
                .unwrap_or(data.len());
            (
                if matches!(ext, "idx" | "term" | "pos" | "store") {
                    prefix.min(end)
                } else {
                    end
                },
                end,
            )
        };
        if count == 1 && ext == "term" && end - begin > initial {
            terms = Some((header.len(), &data[begin..end]));
        }
        put_slice(header, path.to_str()?.as_bytes())?;
        put_size(header, data.len())?;
        put_slice(header, &data[..begin])?;
        put_slice(header, &data[end..])?;
        if scattered {
            reads.sort_unstable_by_key(|r| r.start);
            let mut spans: Vec<Range<usize>> = vec![];
            for read in reads.drain(..).filter(|r| !r.is_empty()) {
                if let Some(previous) = spans.last_mut()
                    && previous.end >= read.start
                {
                    previous.end = previous.end.max(read.end);
                } else {
                    spans.push(read);
                }
            }
            if spans.len() > MAX_RESIDENT_RANGES {
                return None;
            }
            put_size(header, spans.len())?;
            for span in spans {
                put_size(header, span.start)?;
                put_slice(header, data.get(span)?)?;
            }
        }
        if ext != "store" {
            let cold = &data[begin..end];
            if body_len + cold.len() > MAX_PAYLOAD {
                return None;
            }
            for page in cold.chunks(PAGE) {
                header.extend_from_slice(&crc32fast::hash(page).to_le_bytes());
            }
            if !cold.is_empty() {
                body_len += cold.len();
                payload.push(cold);
            }
        }
        if header.len() > MAX_DIRECTORY {
            return None;
        }
    }
    // A large dictionary gets a record of its letter pairs. Dictionaries that one small read
    // returns, or that are resident below, are scanned as fast without.
    records = readers
        .iter()
        .enumerate()
        .filter(|(_, reader)| reader.terms().file_slice_for_range(.., None).len() > MAX_EXPANDED)
        .filter_map(|(id, reader)| Some((id, pairs::encode(reader)?)))
        .collect::<Vec<_>>();
    for (id, record) in &records {
        if body_len + record.len() > MAX_PAYLOAD {
            break;
        }
        let name = format!("lakeserve.{id}.{}", pairs::EXTENSION);
        put_slice(header, name.as_bytes())?;
        put_size(header, record.len())?;
        put_slice(header, &[])?;
        put_slice(header, &[])?;
        for page in record.chunks(PAGE) {
            header.extend_from_slice(&crc32fast::hash(page).to_le_bytes());
        }
        body_len += record.len();
        payload.push(record.as_slice());
    }
    // An entirely resident file has no cold pages. Pre-existing readers
    // skip this extra directory entry and consult the regular dictionary.
    // Capture term offsets only after recording the segment-opening reads.
    let base = header.len();
    if body_len > initial
        && let Some(data) = frequent.encode(&readers, base, initial)
    {
        put_slice(header, frequent::NAME.as_bytes())?;
        put_size(header, data.len())?;
        put_slice(header, &data)?;
        put_slice(header, &[])?;
    }
    // Share the same 8 KiB allowance. Leave space for the Puffin
    // footer and never enlarge the initial request to accommodate it.
    let room = (initial - 1024)
        .min(base + frequent::MAX_BYTES)
        .saturating_sub(header.len());
    if let Some((at, cold)) = terms
        && let Some(entry) = compress_terms(cold, room)
        && entry.len() <= room
    {
        header.splice(at..at, entry);
    }
    // The directory length and checksum occupy eight bytes.
    body.try_reserve_exact(
        body_len - body.len() + header.len() + 8 + super::super::codec::FOOTER_ALLOWANCE,
    )
    .ok()?;
    for chunk in payload {
        body.extend_from_slice(chunk);
    }
    Some(())
}

pub(super) fn open(
    mut header: OwnedBytes,
    remote: Arc<Remote>,
    body_end: usize,
    rows: usize,
    fields: Vec<FieldInfo>,
) -> Option<Vec<Arc<FieldReader>>> {
    let count = fields.len();
    let mut dictionaries: Vec<_> = (0..count).map(|_| Dictionary::default()).collect();
    let mut records: Vec<Option<FileSlice>> = vec![None; count];
    let mut bundle = Bundle::default();
    let meta = take_slice(&mut header)?;
    bundle.local.atomic_write(Path::new(META), &meta).ok()?;
    let mut offset = 4usize;
    let mut compressed = None;
    while !header.is_empty() {
        let path = PathBuf::from(std::str::from_utf8(&take_slice(&mut header)?).ok()?);
        let size = take_size(&mut header)?;
        let prefix = take_slice(&mut header)?;
        let suffix = take_slice(&mut header)?;
        if path == Path::new(INLINE_TERMS) {
            if count != 1
                || compressed.is_some()
                || size != prefix.len()
                || !suffix.is_empty()
                || !(1..=frequent::MAX_BYTES).contains(&size)
            {
                return None;
            }
            compressed = Some(prefix);
            continue;
        }
        if path == Path::new(frequent::NAME) {
            if prefix.len() != size || !suffix.is_empty() {
                return None;
            }
            frequent::decode(prefix.clone(), &mut dictionaries, rows)?;
        }
        let mut resident = vec![];
        if count > 1 && matches!(path.extension()?.to_str()?, "idx" | "term") {
            let n = take_size(&mut header)?;
            if n > MAX_RESIDENT_RANGES || !prefix.is_empty() || !suffix.is_empty() {
                return None;
            }
            let mut end = 0;
            for _ in 0..n {
                let start = take_size(&mut header)?;
                let bytes = take_slice(&mut header)?;
                if start < end || bytes.is_empty() || bytes.len() > size.checked_sub(start)? {
                    return None;
                }
                end = start + bytes.len();
                resident.push((start, bytes));
            }
        }
        let gap = size.checked_sub(prefix.len() + suffix.len())?;
        let len = if path.extension()? == "store" { 0 } else { gap };
        if len > body_end.checked_sub(offset)? {
            return None;
        }
        let checksums = take(&mut header, len.div_ceil(PAGE) * 4)?;
        remote.validate_inline(offset, len, &checksums)?;
        if compressed.is_some() && (path.extension()? != "term" || len > MAX_EXPANDED) {
            return None;
        }
        let record = if path.extension()? == pairs::EXTENSION {
            let id = Path::new(path.file_stem()?).extension()?.to_str()?;
            Some(id.parse::<usize>().ok().filter(|id| *id < count)?)
        } else {
            None
        };
        let file = Arc::new(PackedFile {
            size,
            // Position streams can include multiple occurrences per
            // document. Only exact phrase probes request them.
            max_read: match path.extension()?.to_str()? {
                "idx" => MAX_POSTING_BYTES,
                "pos" => MAX_POSITION_BYTES,
                _ => MAX_READ,
            },
            prefix,
            suffix,
            offset,
            cold_len: len,
            resident,
            checksums,
            compressed: compressed.take(),
            remote: remote.clone(),
        });
        if let Some(id) = record {
            records[id] = Some(FileSlice::new(file.clone()));
        }
        if bundle.files.insert(path, file).is_some() {
            return None;
        }
        offset += len;
    }
    if offset != body_end || compressed.is_some() {
        return None;
    }
    let segment = bundle.segment(rows, count)?;
    // The component directories are already resident. Use Tantivy's field
    // offsets for asynchronous access to the same slices its decoder uses.
    let postings =
        CompositeFile::open(&segment.open_read(SegmentComponent::Postings).ok()?).ok()?;
    let positions =
        CompositeFile::open(&segment.open_read(SegmentComponent::Positions).ok()?).ok()?;
    fields
        .into_iter()
        .zip(dictionaries)
        .zip(records)
        .enumerate()
        .map(|(id, ((info, frequent), pairs))| {
            let field = Field::from_field_id(id as u32);
            // Tantivy stores the field token count before the postings body.
            // It can omit a field with no terms, e.g. an all-null column.
            let postings = match postings.open_read(field) {
                Some(file) => file.slice_from(size_of::<u64>()),
                None => FileSlice::empty(),
            };
            Some(Arc::new(FieldReader {
                field: info.field,
                whole_tokens: info.whole_tokens,
                reader: segment.inverted_index(field).ok()?,
                postings,
                positions: positions.open_read(field).unwrap_or_else(FileSlice::empty),
                frequent,
                pairs,
            }))
        })
        .collect()
}

struct PackedFile {
    size: usize,
    max_read: usize,
    prefix: OwnedBytes,
    suffix: OwnedBytes,
    offset: usize,
    cold_len: usize,
    resident: Vec<(usize, OwnedBytes)>,
    checksums: OwnedBytes,
    compressed: Option<OwnedBytes>,
    remote: Arc<Remote>,
}

impl std::fmt::Debug for PackedFile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PackedFile")
            .field("size", &self.size)
            .finish_non_exhaustive()
    }
}
impl HasLen for PackedFile {
    fn len(&self) -> usize {
        self.size
    }
}

fn invalid() -> io::Error {
    io::Error::other("unavailable inverted index range")
}

// Tantivy decodes synchronously. Keep the async reads alive for this
// decode only, including when the shared cache is disabled. A prefix
// supplies one contiguous span, a phrase word one span per component.
struct RunBytes {
    remote: Arc<Remote>,
    file: usize,
    start: usize,
    bytes: OwnedBytes,
}

tokio::task_local! {
    static POSTING_BYTES: RefCell<Vec<RunBytes>>;
}

impl FieldReader {
    // The whole union is required, just like the words of a phrase.
    // Overlap up to four reads inside one file's existing decode slot.
    // Poll them here so all verified ranges stay in this task's buffer.
    pub(super) async fn with_posting_runs<T>(
        &self,
        ranges: Vec<Range<usize>>,
        decode: impl Future<Output = Option<T>>,
    ) -> Option<T> {
        use futures::{TryStreamExt, stream};

        if let [range] = ranges.as_slice() {
            return self.with_postings(range.clone(), None, decode).await;
        }
        if ranges.is_empty()
            || ranges
                .iter()
                .any(|r| r.is_empty() || r.end > self.postings.len())
        {
            return None;
        }
        POSTING_BYTES
            .scope(RefCell::new(Vec::with_capacity(ranges.len())), async {
                stream::iter(ranges.into_iter().map(Ok))
                    .try_for_each_concurrent(4, |range| async move {
                        self.postings
                            .read_bytes_slice_async(range)
                            .await
                            .map(|_| ())
                    })
                    .await
                    .ok()?;
                decode.await
            })
            .await
    }

    pub(super) async fn with_postings<T>(
        &self,
        range: Range<usize>,
        positions: Option<Range<usize>>,
        decode: impl Future<Output = Option<T>>,
    ) -> Option<T> {
        if range.is_empty()
            || range.end > self.postings.len()
            || positions
                .as_ref()
                .is_some_and(|p| p.is_empty() || p.end > self.positions.len())
        {
            return None;
        }
        POSTING_BYTES
            .scope(RefCell::new(Vec::with_capacity(2)), async {
                let docs = self.postings.read_bytes_slice_async(range);
                if let Some(p) = positions {
                    futures::future::try_join(docs, self.positions.read_bytes_slice_async(p))
                        .await
                        .ok()?;
                } else {
                    docs.await.ok()?;
                }
                decode.await
            })
            .await
    }
}

#[async_trait::async_trait]
impl FileHandle for PackedFile {
    fn read_bytes(&self, range: Range<usize>) -> io::Result<OwnedBytes> {
        if range.end > self.size || range.start > range.end {
            return Err(invalid());
        }
        if range.end <= self.prefix.len() {
            return Ok(self.prefix.slice(range));
        }
        let tail = self.size - self.suffix.len();
        if range.start >= tail {
            return Ok(self.suffix.slice(range.start - tail..range.end - tail));
        }
        if let Some((start, bytes)) = self
            .resident
            .iter()
            .find(|(start, bytes)| range.start >= *start && range.end <= *start + bytes.len())
        {
            return Ok(bytes.slice(range.start - start..range.end - start));
        }
        POSTING_BYTES
            .try_with(|buf| {
                buf.borrow().iter().find_map(|run| {
                    (Arc::ptr_eq(&run.remote, &self.remote)
                        && run.file == self.offset
                        && range.start >= run.start
                        && range.end - run.start <= run.bytes.len())
                    .then(|| {
                        run.bytes
                            .slice(range.start - run.start..range.end - run.start)
                    })
                })
            })
            .ok()
            .flatten()
            .ok_or_else(invalid)
    }

    async fn read_bytes_async(&self, range: Range<usize>) -> io::Result<OwnedBytes> {
        let start = range.start;
        let bytes = self.read_range(range).await?;
        let _ = POSTING_BYTES.try_with(|buf| {
            buf.borrow_mut().push(RunBytes {
                remote: self.remote.clone(),
                file: self.offset,
                start,
                bytes: bytes.clone(),
            });
        });
        Ok(bytes)
    }
}

impl PackedFile {
    async fn read_range(&self, range: Range<usize>) -> io::Result<OwnedBytes> {
        if let Ok(data) = self.read_bytes(range.clone()) {
            return Ok(data);
        }
        if range.is_empty()
            || range.end > self.size
            || (range.len() > self.max_read && !super::pattern::reading_dictionary(range.len()))
        {
            return Err(invalid());
        }
        // The first dictionary block can span the resident prefix.
        let start = range.start.saturating_sub(self.prefix.len());
        let end = range
            .end
            .checked_sub(self.prefix.len())
            .ok_or_else(invalid)?;
        if end > self.cold_len {
            return Err(invalid());
        }
        // Cache a single verified expansion, independent of which
        // dictionary block a lookup happened to request first.
        let (first, last) = if self.compressed.is_some() {
            (0, self.cold_len.div_ceil(PAGE))
        } else {
            (start / PAGE, end.div_ceil(PAGE))
        };
        let lo = first * PAGE;
        let hi = (last * PAGE).min(self.cold_len);
        let pages = self
            .remote
            .read(
                self.offset + lo..self.offset + hi,
                &self.checksums[first * 4..last * 4],
                self.compressed.as_deref(),
            )
            .await?;
        if range.start >= self.prefix.len() {
            return Ok(pages.slice(start - lo..end - lo));
        }
        // Only the first dictionary block may have to join two allocations.
        let mut buf = Vec::with_capacity(range.len());
        buf.extend_from_slice(&self.prefix[range.start..]);
        buf.extend_from_slice(&pages[start - lo..end - lo]);
        if buf.len() != range.len() {
            return Err(invalid());
        }
        Ok(OwnedBytes::new(buf))
    }
}
