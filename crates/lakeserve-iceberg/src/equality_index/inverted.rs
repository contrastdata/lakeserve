//! File-local, single-segment Tantivy indexes. Every DocId is a Parquet row.
//!
//! PFA1 | cold pages | directory | directory length + CRC32 | Puffin footer.
//! The directory holds everything needed to open the segment, collected by
//! observing an actual open at build time. A suffix read can open a small
//! segment and serve its postings too. No temp files or synchronous object IO.

mod directory;
mod frequent;
mod pairs;
mod pattern;
mod phrase;

use std::io;
use std::ops::Range;
use std::sync::atomic::AtomicUsize;
use std::sync::{Arc, Weak};

use datafusion::arrow::buffer::{BooleanBuffer, Buffer};
use datafusion::common::runtime::SpawnedTask;
use datafusion::execution::object_store::ObjectStoreUrl;
pub(super) use frequent::{Dictionary, Frequent};
use futures::FutureExt;
use lakeserve_function::scalar::string::spark_regex::TokenPattern;
use moka::future::Cache;
use object_store::{GetRange, ObjectMeta, ObjectStore};
use parquet::arrow::arrow_reader::RowSelection;
use tantivy::directory::{OwnedBytes, RamDirectory};
use tantivy::postings::TermInfo;
use tantivy::schema::{Field, IndexRecordOption};
use tantivy::{Index, InvertedIndexReader, Term};

use super::codec::Layout;
use super::reader::{Block, FieldReader, IndexCache, Key, Page};
use super::{Analyzer, IndexedField, MAX_FIELDS};
use crate::operations::statistics_file::{PUFFIN_MAGIC, finish_puffin, puffin_blobs};
use crate::spec::BlobMetadata;

// Version covers the embedded Quickwit SSTable format, normalization and
// postings contract. A change to any of those needs a new version.
const SINGLE: &[u8; 4] = b"LTI1";
const MULTIPLE: &[u8; 4] = b"LTI2";
const PARQUET_SUFFIX: &str = "parquet-index-suffix-bytes";
const PAGE: usize = 16 << 10;
const MAX_DIRECTORY: usize = 2 << 20;
pub(super) const MAX_PAYLOAD: usize = 256 << 20;
// Bound decode work even on highly compressed, very frequent terms. Larger
// lists still support a dictionary-only count.
const MAX_POSTINGS: usize = 4 << 20;
const MAX_POSTING_BYTES: usize = 2 << 20;
const MAX_POSITION_BYTES: usize = 4 << 20;
// The dictionary interval stays small even on a compacted file. Its
// contiguous posting span can be larger, up to one single-list read.
const MAX_PREFIX_TERMS: usize = 512;
const MAX_PREFIX_POSTINGS: usize = 1 << 20;
// For a point lookup a decoded entry costs more than walking the list.
// Keep the working set of rare keys in the existing compressed pages.
const CACHE_POSTINGS_FROM: usize = 1024;
const MAX_READ: usize = 256 << 10;
const TAIL: usize = 32 << 10;
/// The documents of a full block of postings.
const BLOCK: u32 = 128;
const FIELD: Field = Field::from_field_id(0);

// Preserve the small-file limits through 64 MiB. For larger objects,
// spending a bounded fraction of the Parquet bytes on exact positions
// can avoid fetching the entire text column for a SQL recheck.
fn prefix_bytes(data_size: u64) -> usize {
    (data_size / 256).clamp(MAX_READ as u64, MAX_POSTING_BYTES as u64) as usize
}

fn phrase_bytes(data_size: u64) -> usize {
    (data_size / 32).clamp(MAX_POSTING_BYTES as u64, 12 << 20) as usize
}

// Compressed pages already share the object read. A second, decoded
// copy can evict many of those pages for a sparse term on a large file.
// Keep the CPU shortcut when a bitmap fits in one page or within twice
// the compressed postings. The cache still weighs the actual selection.
fn cache_postings(term: &TermInfo, rows: usize) -> bool {
    (CACHE_POSTINGS_FROM..rows).contains(&(term.doc_freq as usize))
        && rows.div_ceil(8) <= PAGE.max(term.postings_range.len().saturating_mul(2))
}

// A multi-term match always produces a bitmap. Charge only the actual
// posting lists for admission. A large gap bridged to save one request
// does not justify keeping a large sparse mask.
fn cache_union(terms: &[TermInfo], rows: usize) -> bool {
    let bytes = terms.iter().map(|t| t.postings_range.len()).sum::<usize>();
    rows.div_ceil(8) <= PAGE.max(2 * bytes)
}

pub(super) fn initial_read(field: i32, data_size: u64) -> usize {
    // Keep the first request smaller than a typical tiny Parquet
    // object. Multiple fields can have many more opening ranges.
    if field > 0 && data_size <= TAIL as u64 {
        PAGE
    } else {
        TAIL
    }
}

#[derive(Debug, Clone)]
pub(super) struct FieldInfo {
    pub(super) field: IndexedField,
    pub(super) whole_tokens: bool,
}

impl FieldInfo {
    pub(super) fn tag(&self) -> [u8; 4] {
        match self.field.kind {
            Analyzer::String => [1, 0, 0, 0],
            Analyzer::Integer => [2, 0, 0, 0],
            Analyzer::Text => {
                // is_alphanumeric can change with a Rust Unicode update.
                let (a, b, c) = char::UNICODE_VERSION;
                [if self.whole_tokens { 4 } else { 3 }, a, b, c]
            }
        }
    }

    fn read(field_id: i32, header: &mut OwnedBytes) -> Option<Self> {
        let tag = take(header, 4)?;
        let kind = match tag[0] {
            1 => Analyzer::String,
            2 => Analyzer::Integer,
            3 | 4 => Analyzer::Text,
            _ => return None,
        };
        let info = Self {
            field: IndexedField { field_id, kind },
            whole_tokens: tag[0] == 4,
        };
        (tag.as_slice() == info.tag()).then_some(info)
    }
}

fn put_size(bytes: &mut Vec<u8>, n: usize) -> Option<()> {
    bytes.extend_from_slice(&u32::try_from(n).ok()?.to_le_bytes());
    Some(())
}

fn take_size(bytes: &mut OwnedBytes) -> Option<usize> {
    let n = u32::from_le_bytes(bytes.get(..4)?.try_into().ok()?);
    bytes.advance(4);
    Some(n as usize)
}

fn take(bytes: &mut OwnedBytes, n: usize) -> Option<OwnedBytes> {
    if n > bytes.len() {
        return None;
    }
    let part = bytes.slice(0..n);
    bytes.advance(n);
    Some(part)
}

pub(super) fn encode(
    layout: Layout,
    fields: &[FieldInfo],
    index: &Index,
    directory: &RamDirectory,
    frequent: Frequent,
) -> Option<Vec<u8>> {
    let multiple = layout.field == 0;
    let mut header = if multiple { MULTIPLE } else { SINGLE }.to_vec();
    header.extend_from_slice(&layout.identity.to_le_bytes());
    if multiple {
        if !(2..=MAX_FIELDS).contains(&fields.len()) {
            return None;
        }
        put_size(&mut header, fields.len())?;
        for info in fields {
            header.extend_from_slice(&info.field.field_id.to_le_bytes());
            header.extend_from_slice(&info.tag());
        }
    } else {
        let [info] = fields else { return None };
        if info.field.field_id != layout.field {
            return None;
        }
        header.extend_from_slice(&info.tag());
    }
    let mut bytes = PUFFIN_MAGIC.to_vec();
    directory::pack(index, directory, layout, &mut bytes, &mut header, frequent)?;
    if header.len() > MAX_DIRECTORY || bytes.len() > MAX_PAYLOAD {
        return None;
    }
    bytes.extend_from_slice(&header);
    put_size(&mut bytes, header.len())?;
    bytes.extend_from_slice(&crc32fast::hash(&header).to_le_bytes());
    let blob = BlobMetadata {
        r#type: if multiple {
            "lakeserve-inverted-v2"
        } else {
            "lakeserve-inverted-v1"
        }
        .into(),
        snapshot_id: -1,
        sequence_number: -1,
        fields: fields.iter().map(|info| info.field.field_id).collect(),
        properties: layout
            .parquet_suffix
            .into_iter()
            .map(|n| (PARQUET_SUFFIX.to_owned(), n.to_string()))
            .collect(),
    };
    let length = bytes.len() - PUFFIN_MAGIC.len();
    finish_puffin(bytes, [(&blob, length)]).ok().map(|(v, _)| v)
}

/// Offset and checksum bind each cold page to its position in this directory.
struct Remote {
    key: Key,
    // The cache owns the reader, which in turn owns this handle.
    cache: Weak<Cache<Key, Page>>,
    tail: OwnedBytes,
    tail_start: usize,
    crc: u32,
}

// Only scoped to the decode future, including after a task handoff.
// Independent point and phrase lookups still share compressed pages.
tokio::task_local! {
    static CACHING_UNION: bool;
}

fn valid_pages(data: &[u8], checksums: &[u8]) -> bool {
    let pages = data.chunks(PAGE);
    checksums.len() == pages.len() * 4
        && pages
            .zip(checksums.as_chunks::<4>().0)
            .all(|(page, expected)| crc32fast::hash(page).to_le_bytes() == *expected)
}

impl Remote {
    // Check the fully resident pages once as we open the segment. This includes
    // a file's short last page, but excludes partial pages at the tail boundary.
    fn validate_inline(&self, offset: usize, len: usize, checksums: &[u8]) -> Option<()> {
        let first = self.tail_start.saturating_sub(offset).div_ceil(PAGE);
        let start = offset + first * PAGE;
        let end = offset + len;
        if start >= end {
            return Some(());
        }
        let bytes = self
            .tail
            .get(start - self.tail_start..end - self.tail_start)?;
        valid_pages(bytes, checksums.get(first * 4..)?).then_some(())
    }

    // One bounded GET for adjacent pages, even for a long posting list.
    // Cache the aligned range so concurrent requests can share the result.
    async fn read(
        &self,
        range: Range<usize>,
        checksums: &[u8],
        compressed: Option<&[u8]>,
    ) -> io::Result<OwnedBytes> {
        if range.start >= self.tail_start {
            return Ok(self
                .tail
                .slice(range.start - self.tail_start..range.end - self.tail_start));
        }
        let mut key = self.key.clone();
        key.block = Block::Range(self.crc, range.clone());
        let cache = self
            .cache
            .upgrade()
            .ok_or_else(|| io::Error::other("index cache closed"))?;
        let cache_mask = CACHING_UNION.try_with(|v| *v).unwrap_or(false);
        let load = async {
            // Charge expanded dictionary bytes to the same bounded
            // cache as a range read. Frequency hits need neither.
            let bytes = match compressed {
                Some(data) => directory::inflate_terms(data, range.len()).ok_or(())?,
                // Do not retain a slice of a larger store allocation.
                None => key.read(range).await?.to_vec(),
            };
            if !valid_pages(&bytes, checksums) {
                return Err(());
            }
            Ok(Page::Range(OwnedBytes::new(bytes)))
        };
        // The cache already coalesces readers of this union. Use an
        // existing range if present, but retaining both the merged span
        // (including gaps) and its bitmap can evict many point lookups.
        let page = if cache_mask {
            match cache.get(&key).await {
                Some(page) => Ok(page),
                None => load.await,
            }
        } else {
            cache.try_get_with_by_ref(&key, load).await.map_err(|_| ())
        }
        .map_err(|_| io::Error::other("unavailable index page"))?;
        match page {
            Page::Range(bytes) => Ok(bytes),
            _ => Err(io::Error::other("invalid cached index page")),
        }
    }
}

fn trailing_size(bytes: &[u8], n: usize) -> Option<usize> {
    let end = bytes.len().checked_sub(n)?;
    Some(u32::from_le_bytes(bytes.get(end.checked_sub(4)?..end)?.try_into().ok()?) as usize)
}

fn header_bounds(tail: &[u8]) -> Option<(usize, usize, u32)> {
    if !tail.ends_with(PUFFIN_MAGIC) {
        return None;
    }
    let footer = trailing_size(tail, 8)?.checked_add(16)?;
    if footer > 1024 || tail.get(tail.len().checked_sub(footer)?..)?.get(..4)? != PUFFIN_MAGIC {
        return None;
    }
    let len = trailing_size(tail, footer + 4)?;
    if !(16..=MAX_DIRECTORY).contains(&len) {
        return None;
    }
    Some((len, footer + 8, trailing_size(tail, footer)? as u32))
}

pub(super) fn directory_size(payload: &[u8]) -> Option<usize> {
    let (length, after, _) = header_bounds(payload)?;
    Some(length + after)
}

// An optional Puffin property lives outside the checksummed directory. An
// absent or malformed property can only change how much metadata we prefetch.
fn parquet_suffix(footer: &[u8]) -> Option<std::num::NonZeroU32> {
    // Most companions have no hint. Skip decoding their Puffin JSON.
    if !footer
        .windows(PARQUET_SUFFIX.len())
        .any(|s| s == PARQUET_SUFFIX.as_bytes())
    {
        return None;
    }
    let blobs = puffin_blobs(footer).ok()?;
    let [blob] = blobs.as_slice() else {
        return None;
    };
    blob.properties.get(PARQUET_SUFFIX)?.parse().ok()
}

/// Moka coalesces the I/O and the synchronous open. Failed opens never enter
/// the cache. Retain only the reader and its owned, size-bounded trailer.
async fn open_reader(
    cache: &IndexCache,
    key: &Key,
    layout: Layout,
    initial: usize,
) -> Result<Page, ()> {
    let res = key.get(GetRange::Suffix(initial as u64)).await?;
    let size = usize::try_from(res.meta.size).map_err(|_| ())?;
    if size > MAX_PAYLOAD + MAX_DIRECTORY + 2048 || res.range.end != res.meta.size {
        return Err(());
    }
    let tail = res.bytes().await.map_err(|_| ())?;
    if tail.len() != size.min(initial) {
        return Err(());
    }
    let (len, after, crc) = header_bounds(&tail).ok_or(())?;
    if len + after + 4 > size {
        return Err(());
    }
    let tail = OwnedBytes::new(if len + after > tail.len() {
        let start = size - len - after;
        let prefix = key.read(start..size - tail.len()).await?;
        [&prefix[..], &tail[..]].concat()
    } else {
        tail.to_vec()
    });
    let mut header = tail.slice(tail.len() - after - len..tail.len() - after);
    if header[4..12] != layout.identity.to_le_bytes() || crc32fast::hash(&header) != crc {
        return Err(());
    }
    let version = take(&mut header, 12).ok_or(())?;
    let mut fields = vec![];
    match (&version[..4], layout.field) {
        (v, 0) if v == MULTIPLE => {
            let n = take_size(&mut header)
                .filter(|n| (2..=MAX_FIELDS).contains(n))
                .ok_or(())?;
            let mut previous = 0;
            for _ in 0..n {
                let id = take_size(&mut header).ok_or(())? as i32;
                if id <= previous {
                    return Err(());
                }
                fields.push(FieldInfo::read(id, &mut header).ok_or(())?);
                previous = id;
            }
        }
        (v, id) if v == SINGLE && id > 0 => {
            fields.push(FieldInfo::read(id, &mut header).ok_or(())?);
        }
        _ => return Err(()),
    }
    let tail_bytes = tail.len();
    // 'after' includes the directory length and checksum before the footer.
    let parquet_suffix = parquet_suffix(&tail[tail_bytes - after + 8..]);
    let remote = Arc::new(Remote {
        key: key.clone(),
        cache: Arc::downgrade(cache),
        tail,
        tail_start: size - tail_bytes,
        crc,
    });
    let fields = directory::open(header, remote, size - len - after, layout.rows, fields)
        .ok_or(())?
        .into();
    Ok(Page::Directory {
        size,
        directory_bytes: len + after,
        fields,
        tail_bytes,
        crc,
        parquet_suffix,
    })
}

#[derive(PartialEq)]
enum MatchKind {
    Token,
    Value,
    TokenPrefix,
    ValuePrefix,
    Pattern(Arc<TokenPattern>),
    Phrase,
}

#[derive(PartialEq)]
pub(crate) struct Lookup {
    kind: Analyzer,
    term: Term,
    // For whole-value equality each extra word is an optional probe.
    // For a phrase the order and every repetition are required.
    extra: Vec<Term>,
    mode: MatchKind,
    single: bool,
}

impl Lookup {
    pub(crate) fn string(kind: Analyzer, value: &str) -> Option<Self> {
        if value.len() > tantivy::tokenizer::MAX_TOKEN_LEN {
            return None;
        }
        Some(Self {
            kind,
            term: Term::from_field_text(FIELD, value),
            extra: Vec::new(),
            mode: if kind == Analyzer::String {
                MatchKind::Value
            } else {
                MatchKind::Token
            },
            single: true,
        })
    }

    pub(crate) fn equality(kind: Analyzer, value: &str) -> Option<Self> {
        if kind == Analyzer::String {
            return Self::string(kind, value);
        }
        let mut words = value
            .split(|c: char| !c.is_alphanumeric())
            .filter(|s| !s.is_empty());
        let longest = words.clone().max_by_key(|s| s.len())?;
        let mut lookup = Self::string(kind, longest)?;
        lookup.mode = MatchKind::Value;
        lookup.single = longest.len() == value.len();
        if !lookup.single {
            // A common prefix can be longer than a unique ID. Try the
            // suffix and a few leading words within the scan's I/O budget.
            let last = words.next_back()?;
            for word in std::iter::once(last)
                .chain(words)
                .filter(|&s| s != longest)
                .take(3)
            {
                let term = Term::from_field_text(FIELD, word);
                if !lookup.extra.contains(&term) {
                    lookup.extra.push(term);
                }
            }
        }
        Some(lookup)
    }

    pub(crate) fn limit_extra(&mut self, remaining: &mut usize) {
        if self.mode == MatchKind::Value {
            self.extra.truncate(*remaining);
            *remaining -= self.extra.len();
        }
    }

    pub(crate) fn required_terms(&self) -> usize {
        if self.mode == MatchKind::Phrase {
            1 + self.extra.len()
        } else {
            1
        }
    }

    pub(crate) fn phrase(value: &str, limit: usize) -> Option<Self> {
        let mut terms = lakeserve_function::scalar::string::has_token::words(value);
        let mut lookup = Self::string(Analyzer::Text, terms.next()?)?;
        for word in terms {
            if lookup.extra.len() + 1 >= limit || word.len() > tantivy::tokenizer::MAX_TOKEN_LEN {
                return None;
            }
            lookup.mode = MatchKind::Phrase;
            lookup.extra.push(Term::from_field_text(FIELD, word));
        }
        Some(lookup)
    }

    pub(crate) fn prefix(value: &str, whole_value: bool) -> Option<Self> {
        if value.is_empty() || !value.chars().all(char::is_alphanumeric) {
            return None;
        }
        let mut lookup = Self::string(Analyzer::Text, value)?;
        lookup.mode = if whole_value {
            MatchKind::ValuePrefix
        } else {
            MatchKind::TokenPrefix
        };
        Some(lookup)
    }

    pub(crate) fn pattern(value: &str, matcher: TokenPattern) -> Option<Self> {
        let mut lookup = Self::string(Analyzer::Text, value)?;
        lookup.mode = MatchKind::Pattern(Arc::new(matcher));
        Some(lookup)
    }

    pub(crate) fn scans_dictionary(&self) -> bool {
        matches!(self.mode, MatchKind::Pattern(_))
    }

    /// One entry whose document frequency is the exact number of rows. A
    /// value split into words needs the rows as well, to check them in SQL.
    pub(crate) fn counts_from_dictionary(&self) -> bool {
        match self.mode {
            MatchKind::Token => true,
            MatchKind::Value => self.kind != Analyzer::Text,
            _ => false,
        }
    }

    pub(crate) fn implies(&self, other: &Self) -> bool {
        matches!((&self.mode, &other.mode),
            (MatchKind::Pattern(a), MatchKind::Pattern(b)) if a.implies(b))
    }

    pub(crate) fn is_prefix(&self) -> bool {
        matches!(self.mode, MatchKind::TokenPrefix | MatchKind::ValuePrefix)
    }

    /// A search for words anywhere in a text, which only holds for rows that have one.
    pub(crate) fn is_token(&self) -> bool {
        matches!(
            self.mode,
            MatchKind::Token | MatchKind::TokenPrefix | MatchKind::Phrase
        )
    }

    pub(crate) fn integer(value: i64) -> Self {
        Self {
            kind: Analyzer::Integer,
            term: Term::from_field_i64(FIELD, value),
            extra: Vec::new(),
            mode: MatchKind::Value,
            single: true,
        }
    }

    pub(crate) fn is_value(&self) -> bool {
        self.mode == MatchKind::Value
    }
}

enum Lists {
    Single(Option<TermInfo>),
    Union(Arc<[TermInfo]>, usize),
    Phrase(Vec<TermInfo>),
}

/// A validated dictionary hit. Tantivy counts a document once even when a
/// token occurs repeatedly. A missing term is a verified zero.
pub(crate) struct Matches {
    reader: Arc<FieldReader>,
    rows: usize,
    lists: Lists,
    pub(crate) needs_recheck: bool,
    postings: Option<(IndexCache, Key)>,
}

/// The file is the unit of coverage. Hold the directory for a whole
/// expression even if its size prevents the cache from retaining it.
pub(crate) struct Reader<'a> {
    cache: &'a IndexCache,
    key: Key,
    fields: Arc<[Arc<FieldReader>]>,
    layout: Layout,
    size: usize,
    directory_bytes: usize,
    crc: u32,
}

impl<'a> Reader<'a> {
    #[cfg(test)]
    pub(crate) async fn open(
        store: &Arc<dyn ObjectStore>,
        url: &ObjectStoreUrl,
        object: &ObjectMeta,
        rows: u64,
        cache: &'a IndexCache,
    ) -> Option<Self> {
        Self::open_index(store, url, object, rows, cache, None, false).await
    }

    pub(crate) async fn open_index(
        store: &Arc<dyn ObjectStore>,
        url: &ObjectStoreUrl,
        object: &ObjectMeta,
        rows: u64,
        cache: &'a IndexCache,
        attachment: Option<&super::receipt::Attachment>,
        directory_only: bool,
    ) -> Option<Self> {
        let (mut layout, path) = match attachment {
            Some(index) if let Some(path) = &index.path => (
                Layout::for_field(&object.location, object.size, rows, index.receipt.marker())?,
                path.clone(),
            ),
            _ => (
                Layout::new(&object.location, object.size, rows)?,
                super::sidecar_path(&object.location)?,
            ),
        };
        let key = Key::new(store, url, &path, layout.identity, Block::Directory);
        // A library decoder must never turn optional acceleration into a failed SQL query.
        let default = initial_read(layout.field, layout.data_size);
        let initial = match attachment.map(|a| a.receipt.directory_bytes as usize) {
            Some(len) if (1..=MAX_DIRECTORY + 1032).contains(&len) => {
                if directory_only {
                    len
                } else {
                    len.max(default)
                }
            }
            _ => default,
        };
        let open = cache.try_get_with_by_ref(&key, open_reader(cache, &key, layout, initial));
        let Page::Directory {
            size,
            directory_bytes,
            fields,
            crc,
            parquet_suffix,
            ..
        } = std::panic::AssertUnwindSafe(open)
            .catch_unwind()
            .await
            .ok()?
            .ok()?
        else {
            return None;
        };
        layout.parquet_suffix = parquet_suffix;
        Some(Self {
            cache,
            key,
            fields,
            layout,
            size,
            directory_bytes,
            crc,
        })
    }

    /// Only narrow an existing bounded request. The decoder still reads the
    /// real footer and follows its offsets even if the hint is too small.
    pub(crate) fn shorter_suffix(&self, estimate: Option<usize>) -> Option<usize> {
        let n = self.layout.parquet_suffix?.get() as usize;
        (8..estimate?).contains(&n).then_some(n)
    }

    pub(crate) fn receipt(&self, generation: Option<uuid::Uuid>) -> super::TextIndex {
        let fields = self
            .fields
            .iter()
            .map(|column| column.field)
            .collect::<Vec<_>>();
        super::TextIndex::new(&fields, self.size, self.directory_bytes, generation)
    }

    fn column(&self, field: i32, lookup: &Lookup) -> Option<&Arc<FieldReader>> {
        self.fields
            .iter()
            .find(|c| c.field.field_id == field && c.field.kind == lookup.kind)
    }

    pub(crate) fn covers(&self, field: i32, lookup: &Lookup) -> bool {
        self.column(field, lookup).is_some()
    }

    #[cfg(test)]
    pub(crate) async fn probe(&self, field: i32, lookup: &Lookup) -> Option<Matches> {
        self.probe_with_budget(field, lookup, &AtomicUsize::new(0))
            .await
    }

    pub(crate) async fn probe_with_budget(
        &self,
        field: i32,
        lookup: &Lookup,
        broad_patterns: &AtomicUsize,
    ) -> Option<Matches> {
        let column = self.column(field, lookup)?;
        std::panic::AssertUnwindSafe(async {
            let rows = self.layout.rows;
            let text_equality = lookup.kind == Analyzer::Text && lookup.is_value();
            let lists = if let MatchKind::Pattern(matcher) = &lookup.mode {
                self.expand_pattern(column, matcher, broad_patterns).await?
            } else if lookup.is_prefix() {
                let mut entries = expand_prefix(
                    &column.reader,
                    self.layout,
                    lookup.term.serialized_value_bytes(),
                )
                .await?;
                if entries.len() <= 1 {
                    Lists::Single(entries.pop())
                } else {
                    Lists::Union(entries.into(), 0)
                }
            } else if column.whole_tokens
                && (text_equality && !lookup.single || lookup.mode == MatchKind::Phrase)
            {
                Lists::Single(None)
            } else {
                lookup.required_lists(column, self.layout).await?
            };
            // A per-word proof applies only to an equality whose entire
            // literal is that word. Prefixes still need a file-wide proof.
            let needs_recheck = match &lists {
                Lists::Single(None) | Lists::Phrase(_) => false,
                _ if lookup.mode == MatchKind::Phrase => true,
                _ if column.whole_tokens => false,
                _ if text_equality => {
                    !lookup.single
                        || !column
                            .frequent
                            .is_whole_value(lookup.term.serialized_value_bytes())
                }
                _ => lookup.mode == MatchKind::ValuePrefix,
            };
            // Field-local postings offsets can coincide. Include the Iceberg
            // field ID and keep deletes and query state out of the cache.
            let block = match &lists {
                Lists::Single(Some(term)) if cache_postings(term, rows) => Some(Block::Postings(
                    self.crc,
                    field,
                    term.postings_range.clone(),
                    term.doc_freq,
                )),
                Lists::Union(terms, _) if cache_union(terms, rows) => Some(Block::Union(
                    self.crc,
                    field,
                    terms.iter().map(|t| t.postings_range.start).collect(),
                )),
                Lists::Phrase(terms) if phrase::cache_mask(terms, rows) => Some(Block::Phrase(
                    self.crc,
                    field,
                    terms.iter().map(|t| t.postings_range.start).collect(),
                )),
                _ => None,
            };
            let postings = block.map(|block| {
                let mut key = self.key.clone();
                key.block = block;
                (Arc::clone(self.cache), key)
            });
            Some(Matches {
                reader: Arc::clone(column),
                needs_recheck,
                rows,
                lists,
                postings,
            })
        })
        .catch_unwind()
        .await
        .ok()
        .flatten()
    }
}

impl Lookup {
    /// Consult dictionaries before reading postings. An absent required
    /// word rules out the file. Without positions a phrase can still use
    /// its rarest word, provided SQL verifies order and adjacency.
    async fn required_lists(&self, column: &FieldReader, layout: Layout) -> Option<Lists> {
        let mut best: Option<TermInfo> = None;
        let mut phrase = Vec::new();
        for term in std::iter::once(&self.term).chain(&self.extra) {
            let hit = match column.frequent.find(term.serialized_value_bytes()) {
                Some(hit) => Some(hit),
                None => column
                    .reader
                    .terms()
                    .get_async(term.serialized_value_bytes())
                    .await
                    .ok()?,
            };
            let Some(hit) = hit else {
                return Some(Lists::Single(None));
            };
            if hit.doc_freq == 0 || hit.doc_freq as usize > layout.rows {
                return None;
            }
            if self.mode == MatchKind::Phrase {
                phrase.push(hit.clone());
            }
            if best.as_ref().is_none_or(|b| hit.doc_freq < b.doc_freq) {
                best = Some(hit);
            }
        }
        if self.mode == MatchKind::Phrase
            && phrase::within_budget(&phrase, phrase_bytes(layout.data_size))
        {
            Some(Lists::Phrase(phrase))
        } else {
            Some(Lists::Single(best))
        }
    }
}

/// The range must be complete and cheap to read as a single posting span.
/// An empty range proves absence. None means SQL needs to scan this file.
async fn expand_prefix(
    inv: &InvertedIndexReader,
    layout: Layout,
    prefix: &[u8],
) -> Option<Vec<TermInfo>> {
    let mut expansion: Vec<TermInfo> = Vec::new();
    let max_bytes = prefix_bytes(layout.data_size);
    // A nonempty UTF-8 prefix never ends in 0xff. The exclusive
    // upper bound is a byte key and need not itself be UTF-8.
    let mut end = prefix.to_vec();
    *end.last_mut()? += 1;
    let mut terms = inv
        .terms()
        .range()
        .ge(prefix)
        .lt(end)
        // The stream can stop at a block boundary. Request one
        // extra term so a truncated prefix is never a result.
        .limit((MAX_PREFIX_TERMS + 1) as u64)
        .into_stream_async()
        .await
        .ok()?;
    let mut docs = 0usize;
    while let Some((key, hit)) = terms.next() {
        if !key.starts_with(prefix)
            || expansion.len() == MAX_PREFIX_TERMS
            || hit.doc_freq == 0
            || hit.doc_freq as usize > layout.rows
            || hit.postings_range.is_empty()
        {
            return None;
        }
        docs = docs.checked_add(hit.doc_freq as usize)?;
        if let Some(previous) = expansion.last()
            && (previous.postings_range.end != hit.postings_range.start
                || docs > MAX_PREFIX_POSTINGS
                || hit
                    .postings_range
                    .end
                    .checked_sub(expansion[0].postings_range.start)?
                    > max_bytes)
        {
            return None;
        }
        expansion.push(hit.clone());
    }
    Some(expansion)
}

// The coordinator can drive many file futures in one task. Polling the
// whole decode there serializes CPU work across the files. Dispatch only
// large cache misses, under the scan's existing decode permits. Dropping
// SpawnedTask cancels outstanding work, including on the probe deadline.
async fn decode_work<T: Send + 'static>(
    entries: usize,
    task: impl Future<Output = Option<T>> + Send + 'static,
) -> Option<T> {
    let task = std::panic::AssertUnwindSafe(task).catch_unwind();
    let result = if entries >= 16_384 {
        SpawnedTask::spawn(task).await.ok()?
    } else {
        task.await
    };
    result.ok().flatten()
}

impl Matches {
    pub(crate) fn count(&self) -> Option<usize> {
        match &self.lists {
            Lists::Single(hit) => Some(hit.as_ref().map_or(0, |i| i.doc_freq as usize)),
            Lists::Phrase(_) | Lists::Union(..) => None,
        }
    }

    /// An ordinary term can use half a decode slot if even the full
    /// file bitmap and the page-rounded posting read fit in half their
    /// respective limits. Phrase positions and prefix spans never qualify.
    pub(crate) fn compact_posting(&self) -> bool {
        self.fits_posting_share(2)
    }

    fn fits_posting_share(&self, shares: usize) -> bool {
        self.rows <= super::codec::MAX_ROWS / shares
            && matches!(&self.lists, Lists::Single(Some(hit))
                if hit.doc_freq as usize <= MAX_POSTINGS / shares
                    && hit.postings_range.len() <= MAX_POSTING_BYTES / shares - 2 * PAGE)
    }

    /// An OR cannot cover the file if even the sum of document frequencies
    /// falls short. In that case every list is needed. Open up to four in
    /// order, splitting even the smaller count permit among them. Keep the
    /// serial short circuit for potentially full, sparse and large groups.
    ///
    /// Rows outside `among`, if given, may be missing from the result.
    pub(crate) async fn union(
        terms: Vec<Self>,
        bound: usize,
        among: Option<&RowSelection>,
    ) -> Option<RowSelection> {
        use futures::{StreamExt, stream};

        let rows = terms.first()?.rows;
        if terms.len() > 1
            && bound > 1024
            && bound < rows
            && terms.iter().all(|term| term.fits_posting_share(8))
        {
            let reads = terms.into_iter().map(|term| term.selection_among(among));
            let mut reads = stream::iter(reads).buffered(4);
            let mut union = reads.next().await??;
            while let Some(next) = reads.next().await {
                union = union.union(&next?);
            }
            return Some(union);
        }
        let mut terms = terms.into_iter();
        let mut union = terms.next()?.selection_among(among).await?;
        for term in terms {
            union = union.union(&term.selection_among(among).await?);
            if union.row_count() == rows {
                break;
            }
        }
        Some(union)
    }

    // A phrase or prefix can hold large compressed buffers even for
    // few rows. None requires a permit regardless of the row count.
    pub(crate) fn decode_bound(&self) -> Option<usize> {
        self.count().map(|n| if n == self.rows { 0 } else { n })
    }

    /// Like [`Self::selection`], but rows outside `among`, if given, may be missing. If those
    /// are fewer than the blocks of postings, most blocks hold none of them and are not decoded,
    /// and a phrase only reads the positions of its words in them. What the cache would keep is
    /// decoded once for many queries, so it takes far fewer rows for looking them up each time
    /// to cost less.
    async fn selection_among(self, among: Option<&RowSelection>) -> Option<RowSelection> {
        let Some(among) = among else {
            return self.selection().await;
        };
        let cached = self.postings.is_some();
        // Looking for few of the rows of a list only pays if they are fewer than these.
        let enough = match &self.lists {
            // Every candidate spares reading positions, as long as the rarest word has more.
            Lists::Phrase(terms) => {
                let rarest = terms.iter().map(|info| info.doc_freq).min();
                rarest.unwrap_or(0) / if cached { 16 } else { 1 }
            }
            Lists::Single(Some(info))
                if (info.doc_freq as usize) < self.rows
                    && info.doc_freq as usize <= MAX_POSTINGS =>
            {
                info.doc_freq / if cached { 4 * BLOCK } else { BLOCK }
            }
            _ => 0,
        };
        if among.row_count() >= enough as usize {
            return self.selection().await;
        }
        if let Some((cache, key)) = &self.postings
            && cache.contains_key(key)
        {
            return self.selection().await;
        }
        match self.lists {
            Lists::Phrase(terms) => {
                let entries = terms.iter().map(|info| info.doc_freq as usize).sum();
                let (reader, rows, among) = (self.reader, self.rows, among.clone());
                let find =
                    async move { phrase::selection(&reader, rows, terms, Some(among)).await };
                decode_work(entries, find).await
            }
            Lists::Single(Some(info)) => {
                let decode = async { seek_postings(&self.reader.reader, &info, self.rows, among) };
                let range = info.postings_range.clone();
                let found = self.reader.with_postings(range, None, decode);
                let found = std::panic::AssertUnwindSafe(found).catch_unwind();
                found.await.ok().flatten()
            }
            _ => None,
        }
    }

    /// Keep sparse results in consecutive runs. Once the runs would take
    /// more space than a bitmap, switch to one bit per row. Clustering can
    /// keep even a very common term in a handful of runs.
    pub(crate) async fn selection(mut self) -> Option<RowSelection> {
        let Some((cache, key)) = self.postings.take() else {
            return self.checked_decode(false).await;
        };
        let union = matches!(key.block, Block::Union(..));
        let page = cache
            .try_get_with(key, async {
                let rows = self.checked_decode(union).await.ok_or(())?;
                Ok::<_, ()>(Page::Postings(Arc::new(rows)))
            })
            .await
            .ok()?;
        match page {
            Page::Postings(rows) => Some(Arc::unwrap_or_clone(rows)),
            _ => None,
        }
    }

    #[cfg(test)]
    pub(super) fn without_mask_cache(mut self) -> Self {
        self.postings = None;
        self
    }

    async fn checked_decode(self, caching_union: bool) -> Option<RowSelection> {
        let terms = match &self.lists {
            Lists::Single(hit) => hit.as_slice(),
            Lists::Phrase(terms) => terms.as_slice(),
            Lists::Union(terms, ..) => terms.as_ref(),
        };
        let entries = match terms {
            [term] if term.doc_freq as usize == self.rows => 0,
            _ => terms.iter().map(|t| t.doc_freq as usize).sum(),
        };
        decode_work(entries, CACHING_UNION.scope(caching_union, self.decode())).await
    }

    async fn decode(self) -> Option<RowSelection> {
        let info = match self.lists {
            Lists::Phrase(terms) => {
                return phrase::selection(&self.reader, self.rows, terms, None).await;
            }
            Lists::Union(terms, max_gap) => {
                // Keep the parallel range reader out of the state carried by
                // every point lookup while it waits for an index page.
                return Box::pin(decode_union(&self.reader, self.rows, &terms, max_gap)).await;
            }
            Lists::Single(info) => info,
        };
        let Some(info) = info else {
            return Some(RowSelection::from_consecutive_ranges(
                std::iter::empty(),
                self.rows,
            ));
        };
        if info.doc_freq as usize == self.rows {
            return Some(RowSelection::from_consecutive_ranges(
                std::iter::once(0..self.rows),
                self.rows,
            ));
        }
        if info.doc_freq as usize > MAX_POSTINGS {
            return None;
        }
        let mut ranges: Vec<Range<usize>> = Vec::new();
        // Two runs (skip and select) per isolated position. Amortize the
        // bitmap allocation on small files and cap sparse run growth.
        let threshold = (self.rows / (16 * size_of::<parquet::arrow::arrow_reader::RowSelector>()))
            .clamp(32, 4096);
        // A long list most likely ends as a bitmap, which takes its rows
        // faster than runs do. Count its runs once it is complete.
        let long = info.doc_freq as usize >= 4 * threshold;
        let mut mask = long.then(|| RowBits::new(self.rows));
        let decode = visit_postings(&self.reader.reader, &info, self.rows, |docs| {
            if let Some(bits) = &mut mask {
                bits.append(docs);
                return;
            }
            for (i, &doc) in docs.iter().enumerate() {
                let pos = doc as usize;
                if let Some(last) = ranges.last_mut()
                    && last.end == pos
                {
                    last.end += 1;
                } else if ranges.len() >= threshold {
                    let mut bits = RowBits::new(self.rows);
                    for run in std::mem::take(&mut ranges) {
                        bits.set_run(run);
                    }
                    bits.append(&docs[i..]);
                    mask = Some(bits);
                    return;
                } else {
                    ranges.push(pos..pos + 1);
                }
            }
        });
        self.reader
            .with_postings(info.postings_range.clone(), None, decode)
            .await?;
        Some(match mask {
            Some(bits) if long && bits.runs() <= threshold => {
                let runs = bits.finish();
                let runs = runs.set_slices().map(|(start, end)| start..end);
                RowSelection::from_consecutive_ranges(runs, self.rows)
            }
            Some(bits) => RowSelection::from_boolean_buffer(bits.finish()),
            None => RowSelection::from_consecutive_ranges(ranges.into_iter(), self.rows),
        })
    }
}

async fn decode_union(
    reader: &FieldReader,
    rows: usize,
    terms: &[TermInfo],
    max_gap: usize,
) -> Option<RowSelection> {
    // Sorted by term, not by document. Overlapping words set the same bit.
    let mut bits = RowBits::new(rows);
    // Prefixes occupy a single run. An infix may require several.
    // Do not return a partial union if any page is unavailable.
    let mut ranges = Vec::new();
    for run in pattern::spans(terms, max_gap) {
        ranges.push(run.first()?.postings_range.start..run.last()?.postings_range.end);
    }
    reader
        .with_posting_runs(ranges, async {
            for info in terms {
                visit_postings(&reader.reader, info, rows, |docs| bits.set(docs)).await?;
            }
            Some(())
        })
        .await?;
    Some(RowSelection::from_boolean_buffer(bits.finish()))
}

/// One bit per row of a file, set a block of postings at a time.
struct RowBits {
    words: Vec<u64>,
    rows: usize,
}

impl RowBits {
    fn new(rows: usize) -> Self {
        Self {
            words: vec![0; rows.div_ceil(64)],
            rows,
        }
    }

    /// Sets the bits of a nonempty `run` of the file's rows.
    fn set_run(&mut self, run: Range<usize>) {
        let last = run.end - 1;
        let words = &mut self.words[run.start / 64..=last / 64];
        let (from, to) = (!0 << (run.start % 64), !0 >> (63 - last % 64));
        match words {
            [word] => *word |= from & to,
            [first, between @ .., end] => {
                *first |= from;
                between.fill(!0);
                *end |= to;
            }
            [] => {}
        }
    }

    /// Sets the bits of `docs`, rows of the file in ascending order without repeats.
    fn set(&mut self, docs: &[u32]) {
        let (Some(&first), Some(&last)) = (docs.first(), docs.last()) else {
            return;
        };
        if (last - first) as usize == docs.len() - 1 {
            return self.set_run(first as usize..last as usize + 1);
        }
        // Scattered rows change words unpredictably. Always write the word,
        // which costs less than guessing whether the next row shares it.
        let base = (first / 64) as usize;
        let words = &mut self.words[base..=(last / 64) as usize];
        for &doc in docs {
            if let Some(word) = words.get_mut((doc / 64) as usize - base) {
                *word |= 1 << (doc % 64);
            }
        }
    }

    /// As [`Self::set`], for `docs` after every row set before.
    fn append(&mut self, docs: &[u32]) {
        let (Some(&first), Some(&last)) = (docs.first(), docs.last()) else {
            return;
        };
        if (last - first) as usize == docs.len() - 1 {
            return self.set_run(first as usize..last as usize + 1);
        }
        let base = (first / 64) as usize;
        let words = &mut self.words[base..=(last / 64) as usize];
        // The words after the current one are still zero, so none has to be read. Adding to a
        // word in memory would wait for the write of the row before, often to the same word.
        let mut word = words[0];
        let mut at = 0;
        for &doc in docs {
            let next = (doc / 64) as usize - base;
            // Without a branch, as rows share a word unpredictably.
            word &= u64::from(next == at).wrapping_neg();
            word |= 1 << (doc % 64);
            at = next;
            if let Some(slot) = words.get_mut(next) {
                *slot = word;
            }
        }
    }

    /// The number of runs of consecutive rows.
    fn runs(&self) -> usize {
        let mut before = 0;
        let starts = self.words.iter().map(|&word| {
            let starts = word & !(word << 1 | before);
            before = word >> 63;
            starts.count_ones() as usize
        });
        starts.sum()
    }

    fn finish(self) -> BooleanBuffer {
        BooleanBuffer::new(Buffer::from_vec(self.words), 0, self.rows)
    }
}

/// Gives `visit` each block of postings, whose rows are in the file and
/// ascend without repeats, also from block to block.
async fn visit_postings(
    reader: &InvertedIndexReader,
    info: &TermInfo,
    rows: usize,
    mut visit: impl FnMut(&[u32]),
) -> Option<()> {
    // No term frequency, positions or seeks here. Consume each decoded
    // block directly, checking order across block boundaries as well.
    let mut postings = reader
        .read_block_postings_from_terminfo(info, IndexRecordOption::Basic)
        .ok()?;
    let mut count = 0u32;
    let mut end = 0;
    while !postings.docs().is_empty() {
        let docs = postings.docs();
        count = count.checked_add(docs.len() as u32)?;
        if count > info.doc_freq {
            return None;
        }
        // Compare all pairs, without a branch each. Blocks are short.
        let ascending = docs
            .windows(2)
            .fold(true, |ascending, pair| ascending & (pair[0] < pair[1]));
        let (&first, &last) = (docs.first()?, docs.last()?);
        if !ascending || (first as usize) < end || last as usize >= rows {
            return None;
        }
        visit(docs);
        end = last as usize + 1;
        if count.is_multiple_of(65_536) {
            tokio::task::yield_now().await;
        }
        postings.advance();
    }
    if count != info.doc_freq || count != postings.doc_freq() {
        return None;
    }
    Some(())
}

/// The rows of `among` in a list of postings. Blocks between two of them are skipped, which
/// the list's skip data allows, so only the blocks that may hold one are decoded and checked.
fn seek_postings(
    reader: &InvertedIndexReader,
    info: &TermInfo,
    rows: usize,
    among: &RowSelection,
) -> Option<RowSelection> {
    let mut postings = reader
        .read_block_postings_from_terminfo(info, IndexRecordOption::Basic)
        .ok()?;
    if postings.doc_freq() != info.doc_freq {
        return None;
    }
    let mut found: Vec<Range<usize>> = Vec::new();
    let mut checked = None;
    let mut start = 0;
    for run in among.iter() {
        let end = start + run.row_count;
        for row in (start..end).take_while(|_| !run.skip) {
            let at = postings.seek(row as u32);
            let docs = postings.docs();
            // Past the last block.
            let (Some(&first), Some(&last)) = (docs.first(), docs.last()) else {
                return Some(RowSelection::from_consecutive_ranges(
                    found.into_iter(),
                    rows,
                ));
            };
            if checked != Some(first) {
                let ascending = docs.windows(2).all(|pair| pair[0] < pair[1]);
                if !ascending || last as usize >= rows || checked.is_some_and(|c| c > first) {
                    return None;
                }
                checked = Some(first);
            }
            if docs.get(at) == Some(&(row as u32)) {
                match found.last_mut() {
                    Some(last) if last.end == row => last.end += 1,
                    _ => found.push(row..row + 1),
                }
            }
        }
        start = end;
    }
    Some(RowSelection::from_consecutive_ranges(
        found.into_iter(),
        rows,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn blocks_of_rows_set_exactly_their_bits() {
        // Runs within a word, across words and to the last row, then scattered rows.
        let blocks: [&[u32]; 8] = [
            &[0],
            &[3, 4, 5],
            &[60, 61, 62, 63, 64, 65],
            &[127, 128],
            &[130, 140, 191, 192, 300],
            &[320, 384, 385],
            &[448, 449, 450],
            &[998, 999],
        ];
        for rows in [1000, 1024] {
            let mut bits = RowBits::new(rows);
            blocks.iter().for_each(|docs| bits.set(docs));
            bits.set_run(500..700);
            // Rows that another list already set.
            bits.set(&[4, 61, 550]);
            let mut expected = blocks.concat();
            expected.extend(500..700);
            expected.sort_unstable();
            let bits = bits.finish();
            assert_eq!(bits.len(), rows);
            assert_eq!(bits.set_indices_u32().collect::<Vec<_>>(), expected);
        }
    }

    #[test]
    fn appended_blocks_set_the_same_bits() {
        let mut state = 7u32;
        for gap in [1, 2, 3, 20, 63, 64, 65, 400] {
            let mut row = 0;
            let docs: Vec<u32> = std::iter::from_fn(|| {
                state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
                row += 1 + (state >> 16) % gap;
                (row < 10_000).then_some(row)
            })
            .collect();
            // Blocks that end within a word, and a last one of any length.
            for block in [1, 5, 128] {
                let (mut set, mut appended) = (RowBits::new(10_000), RowBits::new(10_000));
                for docs in docs.chunks(block) {
                    set.set(docs);
                    appended.append(docs);
                }
                let runs = appended.runs();
                let appended = appended.finish();
                assert_eq!(runs, appended.set_slices().count());
                assert_eq!(appended, set.finish(), "gap {gap}, block {block}");
                assert_eq!(appended.set_indices_u32().collect::<Vec<_>>(), docs);
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn dropping_a_parallel_decode_stops_its_pending_work() {
        use std::time::Duration;

        use tokio::sync::oneshot;
        use tokio::time::timeout;

        let (began, started) = oneshot::channel();
        let (held, closed) = oneshot::channel::<()>();
        let work = decode_work(1 << 18, async move {
            let _ = began.send(());
            let _held = held;
            std::future::pending::<Option<()>>().await
        });
        let deadline = Duration::from_millis(100);
        assert!(timeout(deadline, work).await.is_err());
        assert!(started.await.is_ok());
        assert!(matches!(timeout(deadline, closed).await, Ok(Err(_))));
    }

    #[test]
    fn larger_files_can_trade_bounded_index_reads_for_a_parquet_scan() {
        for bytes in [0, 64 << 20] {
            assert_eq!(prefix_bytes(bytes), 256 << 10);
            assert_eq!(phrase_bytes(bytes), 2 << 20);
        }
        assert_eq!(prefix_bytes(128 << 20), 512 << 10);
        assert_eq!(phrase_bytes(128 << 20), 4 << 20);
        assert_eq!(prefix_bytes(u64::MAX), 2 << 20);
        assert_eq!(phrase_bytes(u64::MAX), 12 << 20);
    }

    #[test]
    fn gaps_and_positions_do_not_inflate_union_admission() {
        let term = |start| TermInfo {
            doc_freq: 1024,
            postings_range: start..start + 8192,
            positions_range: 0..65536,
        };
        let lists = [term(0), term(1 << 18)];
        assert!(cache_union(&lists, 16 * PAGE));
        assert!(!cache_union(&lists, 16 * PAGE + 1));
    }

    #[test]
    fn repeated_phrase_words_do_not_inflate_the_cache_allowance() {
        let term = TermInfo {
            doc_freq: 1024,
            postings_range: 0..4096,
            positions_range: 0..4096,
        };
        let mut pair = [term.clone(), term];
        assert!(phrase::cache_mask(&pair, 8 * PAGE));
        assert!(!phrase::cache_mask(&pair, 8 * PAGE + 1));
        pair[1].postings_range = 4096..8192;
        pair[1].positions_range = 4096..8192;
        assert!(phrase::cache_mask(&pair, 16 * PAGE));
    }

    #[test]
    fn a_phrase_must_fit_each_stream_and_both_aggregate_limits() {
        let term = |docs, postings, positions| TermInfo {
            doc_freq: docs,
            postings_range: 0..postings,
            positions_range: 0..positions,
        };
        let half = term(2 << 20, 2 << 20, 4 << 20);
        let terms = [half.clone(), half];
        assert!(phrase::within_budget(&terms, 12 << 20));
        assert!(!phrase::within_budget(&terms, (12 << 20) - 1));
        for oversized in [
            term((2 << 20) + 1, 1, 1),
            term(1, (2 << 20) + 1, 1),
            term(1, 1, (4 << 20) + 1),
            term(1, 1, 0),
        ] {
            let pair = [terms[0].clone(), oversized];
            assert!(!phrase::within_budget(&pair, 12 << 20));
        }
    }
}
