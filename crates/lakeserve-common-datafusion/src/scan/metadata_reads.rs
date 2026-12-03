//! Reads of Parquet metadata: footers and page indexes are read as probes, and each file's
//! metadata tells how many bytes at its end hold it, for the next read of it to take at once.

use std::fmt;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use datafusion::object_store::path::Path;
use datafusion::object_store::{
    CopyOptions, GetOptions, GetRange, GetResult, ListResult, MultipartUpload,
    OBJECT_STORE_COALESCE_DEFAULT, ObjectMeta, ObjectStore, PutMultipartOptions, PutOptions,
    PutPayload, PutResult, RenameOptions, Result, coalesce_ranges,
};
use datafusion::parquet::file::metadata::ParquetMetaData;
use futures::stream::BoxStream;

use super::ProbeRead;

/// A store whose ranged reads are probes: reads of metadata, which a cache keeps apart from the
/// data that scans read, in small pieces rather than in blocks of data around them.
#[derive(Debug)]
pub struct MetadataReads {
    inner: Arc<dyn ObjectStore>,
}

impl MetadataReads {
    pub fn new(inner: Arc<dyn ObjectStore>) -> Self {
        Self { inner }
    }

    async fn probe(&self, location: &Path, range: Range<u64>) -> Result<Bytes> {
        let mut options = GetOptions {
            range: Some(GetRange::Bounded(range.clone())),
            ..Default::default()
        };
        options.extensions.insert(ProbeRead { within: range });
        self.inner.get_opts(location, options).await?.bytes().await
    }
}

impl fmt::Display for MetadataReads {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "MetadataReads({})", self.inner)
    }
}

#[async_trait::async_trait]
#[deny(clippy::missing_trait_methods)]
impl ObjectStore for MetadataReads {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &Path, mut options: GetOptions) -> Result<GetResult> {
        if let Some(GetRange::Bounded(range)) = &options.range
            && options.extensions.get::<ProbeRead>().is_none()
        {
            let within = range.clone();
            options.extensions.insert(ProbeRead { within });
        }
        self.inner.get_opts(location, options).await
    }

    async fn get_ranges(&self, location: &Path, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        coalesce_ranges(
            ranges,
            |range| self.probe(location, range),
            OBJECT_STORE_COALESCE_DEFAULT,
        )
        .await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.inner.copy_opts(from, to, options).await
    }

    async fn rename_opts(&self, from: &Path, to: &Path, options: RenameOptions) -> Result<()> {
        self.inner.rename_opts(from, to, options).await
    }
}

/// Where the page index of a file of `metadata` is, from the first byte of its column or offset
/// indexes to the end of the last; `None` if the file has none.
pub fn page_index_range(metadata: &ParquetMetaData) -> Option<Range<u64>> {
    let mut range: Option<Range<u64>> = None;
    for column in metadata
        .row_groups()
        .iter()
        .flat_map(|group| group.columns())
    {
        let indexes = [
            (column.column_index_offset(), column.column_index_length()),
            (column.offset_index_offset(), column.offset_index_length()),
        ];
        for (offset, length) in indexes {
            let (Some(offset), Some(length)) = (offset, length) else {
                continue;
            };
            let (Ok(start), Ok(length)) = (u64::try_from(offset), u64::try_from(length)) else {
                continue;
            };
            let end = start + length;
            range = Some(match range {
                Some(range) => range.start.min(start)..range.end.max(end),
                None => start..end,
            });
        }
    }
    range
}

/// The bytes at the end of a file of `size` bytes and `metadata` that hold its footer and, if it
/// has one, its page index: the read that takes both at once. `None` if the metadata does not
/// tell where they start.
pub(crate) fn metadata_suffix(metadata: &ParquetMetaData, size: u64) -> Option<u64> {
    match page_index_range(metadata) {
        Some(index) if index.start < size => Some(size - index.start),
        _ => footer_suffix(metadata, size),
    }
}

/// The bytes at the end of a file of `size` bytes and `metadata` that hold its footer, with the
/// 8 bytes that end the file: those after its last column chunk, Bloom filter and page index.
pub(crate) fn footer_suffix(metadata: &ParquetMetaData, size: u64) -> Option<u64> {
    let mut end = page_index_range(metadata).map_or(0, |index| index.end);
    for column in metadata
        .row_groups()
        .iter()
        .flat_map(|group| group.columns())
    {
        let (start, length) = column.byte_range();
        end = end.max(start + length);
        if let (Some(offset), Some(length)) =
            (column.bloom_filter_offset(), column.bloom_filter_length())
            && let (Ok(offset), Ok(length)) = (u64::try_from(offset), u64::try_from(length))
        {
            end = end.max(offset + length);
        }
    }
    (end > 0 && end < size).then(|| size - end)
}

/// The prefetch hint of the footers that planning reads of a table's files: at first the
/// configured hint, then enough for the largest footer read so far, so that only the first files
/// planned may take a second request when footers outgrow the hint.
#[derive(Debug)]
pub(super) struct FooterHint {
    initial: Option<usize>,
    largest: AtomicU64,
}

/// The most bytes a hint learned from footers asks for: larger footers take a second request.
const MAX_LEARNED_HINT: u64 = 16 << 20;

impl FooterHint {
    pub(super) fn new(initial: Option<usize>) -> Self {
        Self {
            initial,
            largest: AtomicU64::new(0),
        }
    }

    /// The hint for the next footer.
    pub(super) fn get(&self) -> Option<usize> {
        let largest = self.largest.load(Ordering::Relaxed);
        let initial = self.initial?;
        Some(initial.max(usize::try_from(largest).unwrap_or(usize::MAX)))
    }

    /// Notes a footer of `bytes`, with the 8 bytes that end a file.
    pub(super) fn saw(&self, bytes: u64) {
        self.largest
            .fetch_max(bytes.min(MAX_LEARNED_HINT), Ordering::Relaxed);
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::arrow::array::{Int64Array, RecordBatch};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::parquet::DecodeResult;
    use datafusion::parquet::arrow::ArrowWriter;
    use datafusion::parquet::file::metadata::{
        PageIndexPolicy, ParquetMetaDataPushDecoder, ParquetMetaDataReader,
    };
    use datafusion::parquet::file::properties::WriterProperties;
    use object_store::memory::InMemory;
    use object_store::{ObjectStoreExt, PutPayload};

    use super::*;

    /// A file of three row groups, with or without a page index, and its metadata.
    fn file(page_index: bool) -> (Bytes, ParquetMetaData) {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]));
        let statistics = match page_index {
            true => datafusion::parquet::file::properties::EnabledStatistics::Page,
            false => datafusion::parquet::file::properties::EnabledStatistics::Chunk,
        };
        let properties = WriterProperties::builder()
            .set_max_row_group_row_count(Some(10_000))
            .set_statistics_enabled(statistics)
            .set_offset_index_disabled(!page_index)
            .build();
        let mut buffer = vec![];
        let mut writer =
            ArrowWriter::try_new(&mut buffer, Arc::clone(&schema), Some(properties)).unwrap();
        let column = Arc::new(Int64Array::from_iter_values(0..30_000));
        writer
            .write(&RecordBatch::try_new(schema, vec![column]).unwrap())
            .unwrap();
        writer.close().unwrap();
        let bytes = Bytes::from(buffer);
        let metadata = ParquetMetaDataReader::new()
            .with_page_index_policy(PageIndexPolicy::Optional)
            .parse_and_finish(&bytes)
            .unwrap();
        (bytes, metadata)
    }

    /// The length of the footer of `file`, with the 8 bytes that end it.
    fn footer_len(file: &Bytes) -> u64 {
        let tail = &file[file.len() - 8..file.len() - 4];
        u64::from(u32::from_le_bytes(tail.try_into().unwrap())) + 8
    }

    #[test]
    fn the_suffix_of_a_file_with_a_page_index_holds_the_index_and_the_footer() {
        let (file, metadata) = file(true);
        let size = file.len() as u64;
        let index = page_index_range(&metadata).unwrap();
        assert_eq!(index.end, size - footer_len(&file));
        assert_eq!(metadata_suffix(&metadata, size), Some(size - index.start));
        assert_eq!(footer_suffix(&metadata, size), Some(footer_len(&file)));
        // The suffix is all a reader needs of the file's metadata, page index with it.
        let suffix = metadata_suffix(&metadata, size).unwrap();
        let mut decoder = ParquetMetaDataPushDecoder::try_new(size)
            .unwrap()
            .with_page_index_policy(PageIndexPolicy::Required);
        let range = size - suffix..size;
        let bytes = file.slice(range.start as usize..);
        decoder.push_ranges(vec![range], vec![bytes]).unwrap();
        let decoded = decoder.try_decode().unwrap();
        assert!(matches!(decoded, DecodeResult::Data(_)));
    }

    #[test]
    fn the_suffix_of_a_file_without_a_page_index_is_its_footer() {
        let (file, metadata) = file(false);
        let size = file.len() as u64;
        assert_eq!(page_index_range(&metadata), None);
        assert_eq!(metadata_suffix(&metadata, size), Some(footer_len(&file)));
    }

    #[test]
    fn the_footer_hint_grows_to_the_largest_footer_read() {
        let hint = FooterHint::new(Some(64 << 10));
        assert_eq!(hint.get(), Some(64 << 10));
        hint.saw(10_000);
        assert_eq!(hint.get(), Some(64 << 10));
        hint.saw(300_000);
        hint.saw(200_000);
        assert_eq!(hint.get(), Some(300_000));
        hint.saw(1 << 40);
        assert_eq!(hint.get(), Some(MAX_LEARNED_HINT as usize));
        // A planner told to take no hint reads none.
        assert_eq!(FooterHint::new(None).get(), None);
    }

    #[tokio::test]
    async fn metadata_reads_are_probes_of_their_ranges() {
        /// Records the probes of the reads that reach it.
        #[derive(Debug, Default)]
        struct Probes(std::sync::Mutex<Vec<Option<Range<u64>>>>);
        let objects = Arc::new(InMemory::new());
        let path = Path::from("f");
        objects
            .put(&path, PutPayload::from(vec![7u8; 4096]))
            .await
            .unwrap();
        let probes = Arc::new(Probes::default());
        let recording = Arc::new(Recording {
            inner: objects,
            probes: Arc::clone(&probes),
        });
        let store = MetadataReads::new(recording);
        let read = store.get_ranges(&path, &[10..20, 30..40, 4000..4096]).await;
        assert_eq!(
            read.unwrap().iter().map(Bytes::len).collect::<Vec<_>>(),
            [10, 10, 96]
        );
        store.get_range(&path, 100..200).await.unwrap();
        let probes = probes.0.lock().unwrap().clone();
        assert!(!probes.is_empty());
        assert!(probes.iter().all(Option::is_some), "{probes:?}");

        /// A store that notes whether each read is a probe.
        #[derive(Debug)]
        struct Recording {
            inner: Arc<InMemory>,
            probes: Arc<Probes>,
        }
        impl fmt::Display for Recording {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "Recording")
            }
        }
        #[async_trait::async_trait]
        impl ObjectStore for Recording {
            async fn put_opts(
                &self,
                location: &Path,
                payload: PutPayload,
                opts: PutOptions,
            ) -> Result<PutResult> {
                self.inner.put_opts(location, payload, opts).await
            }
            async fn put_multipart_opts(
                &self,
                location: &Path,
                opts: PutMultipartOptions,
            ) -> Result<Box<dyn MultipartUpload>> {
                self.inner.put_multipart_opts(location, opts).await
            }
            async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
                let probe = options.extensions.get::<ProbeRead>();
                let probe = probe.map(|probe| probe.within.clone());
                self.probes.0.lock().unwrap().push(probe);
                self.inner.get_opts(location, options).await
            }
            fn delete_stream(
                &self,
                locations: BoxStream<'static, Result<Path>>,
            ) -> BoxStream<'static, Result<Path>> {
                self.inner.delete_stream(locations)
            }
            fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
                self.inner.list(prefix)
            }
            async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
                self.inner.list_with_delimiter(prefix).await
            }
            async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
                self.inner.copy_opts(from, to, options).await
            }
        }
    }
}
