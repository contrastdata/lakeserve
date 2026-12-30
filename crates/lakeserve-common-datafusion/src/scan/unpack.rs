//! Decompressing the pages of a fetch on several cores.
//!
//! A scan that stops after a few rows reads one file at a time, and the rows it wants can lie in
//! many small pages. Its decoder decompresses those one after another on a single core. Here the
//! reader decompresses them in a few tasks as soon as it has their bytes, and the decoder then
//! takes them from the file's [`PageCache`].

use std::collections::HashMap;
use std::fmt;
use std::ops::Range;
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError, Weak};

use bytes::{Buf, Bytes};
use datafusion::common::runtime::SpawnedTask;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::parquet::{
    ParquetFilePrefetch, ParquetFileReaderFactory, ScanStop,
};
use datafusion::execution::cache::condition_cache::ConditionCache;
use datafusion::object_store::path::Path;
use datafusion::parquet;
use datafusion::parquet::arrow::arrow_reader::ArrowReaderOptions;
use datafusion::parquet::arrow::async_reader::AsyncFileReader;
use datafusion::parquet::basic::Compression;
use datafusion::parquet::column::page::PageReader;
use datafusion::parquet::file::metadata::{ColumnChunkMetaData, ParquetMetaData};
use datafusion::parquet::file::page_cache::{ArrayCache, PageCache};
use datafusion::parquet::file::reader::{ChunkReader, Length};
use datafusion::parquet::file::serialized_reader::SerializedPageReader;
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use futures::future::BoxFuture;

/// The most tasks that decompress the pages of a fetch, the reader's own included.
const TASKS: usize = 4;
/// A fetch of fewer decompressed bytes, by its columns' ratios, is left to the decoder.
const MIN_BYTES: u64 = 1 << 20;
/// The most decompressed bytes of a fetch to have at once ahead of the decoder.
const MAX_BYTES: u64 = 32 << 20;

/// `factory`, whose readers decompress the pages they fetch on several cores: for a scan of so
/// few files at once that it leaves cores idle.
pub fn unpacking_pages(
    factory: Arc<dyn ParquetFileReaderFactory>,
) -> Arc<dyn ParquetFileReaderFactory> {
    // PROTOTYPE: compare one binary with itself.
    static OFF: OnceLock<bool> = OnceLock::new();
    if *OFF.get_or_init(|| std::env::var_os("SB_NO_UNPACK").is_some()) {
        return factory;
    }
    Arc::new(UnpackingFactory {
        inner: factory,
        files: Mutex::default(),
    })
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

#[derive(Debug)]
struct UnpackingFactory {
    inner: Arc<dyn ParquetFileReaderFactory>,
    /// The pages of the files being read, which a file's readers share with its decoder.
    files: Mutex<HashMap<Path, Weak<Pages>>>,
}

impl UnpackingFactory {
    fn pages(&self, file: &PartitionedFile) -> Arc<Pages> {
        let mut files = lock(&self.files);
        if let Some(pages) = files
            .get(&file.object_meta.location)
            .and_then(Weak::upgrade)
        {
            return pages;
        }
        files.retain(|_, pages| pages.strong_count() > 0);
        let pages = Arc::new(Pages {
            footer: OnceLock::new(),
            ready: Mutex::default(),
            kept: self.inner.page_cache(file),
        });
        files.insert(file.object_meta.location.clone(), Arc::downgrade(&pages));
        pages
    }
}

impl ParquetFileReaderFactory for UnpackingFactory {
    fn create_reader(
        &self,
        partition_index: usize,
        partitioned_file: PartitionedFile,
        metadata_size_hint: Option<usize>,
        metrics: &ExecutionPlanMetricsSet,
    ) -> datafusion::common::Result<Box<dyn AsyncFileReader + Send>> {
        let pages = self.pages(&partitioned_file);
        // The cache of a file pairs each miss with the page offered next, so every task has its own.
        let caches = (0..TASKS)
            .map(|_| self.inner.page_cache(&partitioned_file))
            .collect();
        let inner = self.inner.create_reader(
            partition_index,
            partitioned_file,
            metadata_size_hint,
            metrics,
        )?;
        Ok(Box::new(UnpackingReader {
            inner,
            pages,
            caches,
        }))
    }

    fn scan_stop(&self) -> Option<Arc<dyn ScanStop>> {
        self.inner.scan_stop()
    }

    fn condition_cache(&self) -> Option<Arc<ConditionCache>> {
        self.inner.condition_cache()
    }

    fn page_cache(&self, partitioned_file: &PartitionedFile) -> Option<Arc<dyn PageCache>> {
        Some(self.pages(partitioned_file))
    }

    fn files_ahead(&self) -> usize {
        self.inner.files_ahead()
    }

    fn create_prefetch(
        &self,
        partition_index: usize,
        partitioned_file: &PartitionedFile,
    ) -> Option<Box<dyn ParquetFilePrefetch>> {
        self.inner
            .create_prefetch(partition_index, partitioned_file)
    }

    fn cached_bytes(
        &self,
        partitioned_file: &PartitionedFile,
        ranges: &[Range<u64>],
    ) -> Option<Vec<u64>> {
        self.inner.cached_bytes(partitioned_file, ranges)
    }
}

/// The decompressed pages of a file, by the offsets of their compressed bytes: those ready for the
/// decoder, which takes each once, then those of the cache that the scan has anyway.
#[derive(Debug)]
struct Pages {
    /// The file's footer, once one of its readers has read it.
    footer: OnceLock<Arc<ParquetMetaData>>,
    ready: Mutex<HashMap<u64, Bytes>>,
    kept: Option<Arc<dyn PageCache>>,
}

impl PageCache for Pages {
    fn get(&self, offset: u64) -> Option<Bytes> {
        let ready = lock(&self.ready).remove(&offset);
        ready.or_else(|| self.kept.as_ref()?.get(offset))
    }

    fn offer(&self, offset: u64, page: &Bytes) {
        if let Some(kept) = &self.kept {
            kept.offer(offset, page);
        }
    }

    fn offer_owned(&self, offset: u64, page: Vec<u8>) -> Bytes {
        match &self.kept {
            Some(kept) => kept.offer_owned(offset, page),
            None => Bytes::from(page),
        }
    }

    fn arrays(&self) -> Option<Arc<dyn ArrayCache>> {
        self.kept.as_ref()?.arrays()
    }
}

/// What a task reads pages through: it leaves each in [`Pages::ready`], from the cache or
/// decompressed and offered to it, as the decoder would have.
#[derive(Debug)]
struct Unpacked {
    pages: Arc<Pages>,
    cache: Option<Arc<dyn PageCache>>,
}

impl Unpacked {
    fn ready(&self, offset: u64, page: &Bytes) {
        lock(&self.pages.ready).insert(offset, page.clone());
    }
}

impl PageCache for Unpacked {
    fn get(&self, offset: u64) -> Option<Bytes> {
        let page = self.cache.as_ref()?.get(offset)?;
        self.ready(offset, &page);
        Some(page)
    }

    fn offer(&self, offset: u64, page: &Bytes) {
        if let Some(cache) = &self.cache {
            cache.offer(offset, page);
        }
        self.ready(offset, page);
    }

    fn offer_owned(&self, offset: u64, page: Vec<u8>) -> Bytes {
        let page = match &self.cache {
            Some(cache) => cache.offer_owned(offset, page),
            None => Bytes::from(page),
        };
        self.ready(offset, &page);
        page
    }
}

struct UnpackingReader {
    inner: Box<dyn AsyncFileReader + Send>,
    pages: Arc<Pages>,
    /// The cache of each task.
    caches: Vec<Option<Arc<dyn PageCache>>>,
}

impl fmt::Debug for UnpackingReader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("UnpackingReader").finish_non_exhaustive()
    }
}

/// Fetched bytes of a column chunk, which begin and end at pages.
struct Run {
    column: ColumnChunkMetaData,
    start: u64,
    data: Bytes,
}

impl Length for Run {
    fn len(&self) -> u64 {
        self.start + self.data.len() as u64
    }
}

impl Run {
    fn from(&self, start: u64) -> parquet::errors::Result<Bytes> {
        let skipped = start
            .checked_sub(self.start)
            .and_then(|skipped| usize::try_from(skipped).ok())
            .filter(|skipped| *skipped <= self.data.len());
        match skipped {
            Some(skipped) => Ok(self.data.slice(skipped..)),
            None => Err(parquet::errors::ParquetError::EOF(format!(
                "no bytes at {start}"
            ))),
        }
    }
}

impl ChunkReader for Run {
    type T = bytes::buf::Reader<Bytes>;

    fn get_read(&self, start: u64) -> parquet::errors::Result<Self::T> {
        Ok(self.from(start)?.reader())
    }

    fn get_bytes(&self, start: u64, length: usize) -> parquet::errors::Result<Bytes> {
        let mut bytes = self.from(start)?;
        if bytes.len() < length {
            return Err(parquet::errors::ParquetError::EOF(format!(
                "no {length} bytes at {start}"
            )));
        }
        bytes.truncate(length);
        Ok(bytes)
    }
}

/// The runs of `ranges` to decompress ahead and their decompressed sizes by their columns' ratios,
/// if they are worth it.
fn runs(
    metadata: &ParquetMetaData,
    ranges: &[Range<u64>],
    data: &[Bytes],
) -> Option<Vec<(Run, u64)>> {
    let mut runs = Vec::with_capacity(ranges.len());
    let mut bytes = 0u64;
    for (range, data) in ranges.iter().zip(data) {
        let column = metadata.row_groups().iter().find_map(|group| {
            group.columns().iter().find(|column| {
                let (start, len) = column.byte_range();
                start <= range.start && range.end <= start + len
            })
        });
        // Bytes of something else than pages, such as a Bloom filter.
        let Some(column) = column else { continue };
        if column.compression() == Compression::UNCOMPRESSED {
            continue;
        }
        let compressed = u64::try_from(column.compressed_size()).ok()?.max(1);
        let unpacked = u64::try_from(column.uncompressed_size()).ok()?;
        let size = (range.end - range.start).saturating_mul(unpacked) / compressed;
        if bytes + size > MAX_BYTES {
            break;
        }
        bytes += size;
        // The pages of the run alone, with the dictionary if it begins with it.
        let dictionary = column
            .dictionary_page_offset()
            .filter(|at| u64::try_from(*at) == Ok(range.start));
        let run = column
            .clone()
            .into_builder()
            .set_dictionary_page_offset(dictionary)
            .set_data_page_offset(i64::try_from(range.start).ok()?)
            .set_total_compressed_size(i64::try_from(data.len()).ok()?)
            .build()
            .ok()?;
        runs.push((
            Run {
                column: run,
                start: range.start,
                data: data.clone(),
            },
            size,
        ));
    }
    (bytes >= MIN_BYTES && runs.len() > 1).then_some(runs)
}

/// `runs` in at most [`TASKS`] shares of about the same decompressed size, in order.
fn shares(runs: Vec<(Run, u64)>) -> Vec<Vec<Run>> {
    let total: u64 = runs.iter().map(|(_, size)| size).sum();
    let share = total.div_ceil(TASKS as u64).max(1);
    let mut shares: Vec<Vec<Run>> = Vec::with_capacity(TASKS);
    let mut before = 0;
    for (run, size) in runs {
        let index = usize::try_from(before / share).unwrap_or(0).min(TASKS - 1);
        if shares.len() <= index {
            shares.push(vec![]);
        }
        if let Some(last) = shares.last_mut() {
            last.push(run);
        }
        before += size;
    }
    shares
}

/// Leaves the pages of `runs` ready. A page that cannot be read is left to the decoder, which
/// reports it if it needs the page.
fn unpack(runs: Vec<Run>, pages: Arc<Pages>, cache: Option<Arc<dyn PageCache>>) {
    let unpacked: Arc<dyn PageCache> = Arc::new(Unpacked { pages, cache });
    for run in runs {
        let run = Arc::new(run);
        let Ok(reader) = SerializedPageReader::new(Arc::clone(&run), &run.column, 0, None) else {
            continue;
        };
        let mut reader = reader.with_page_cache(Some(Arc::clone(&unpacked)));
        while let Ok(Some(_)) = reader.get_next_page() {}
    }
}

impl UnpackingReader {
    async fn unpack(&mut self, ranges: &[Range<u64>], data: &[Bytes]) {
        let footer = self.pages.footer.get();
        let Some(runs) = footer.and_then(|footer| runs(footer, ranges, data)) else {
            return;
        };
        let mut shares = shares(runs).into_iter().zip(&self.caches);
        let own = shares.next();
        let tasks: Vec<_> = shares
            .map(|(runs, cache)| {
                let (pages, cache) = (Arc::clone(&self.pages), cache.clone());
                let work = lakeserve_memory::inheriting(move || unpack(runs, pages, cache));
                SpawnedTask::spawn(async move { work() })
            })
            .collect();
        if let Some((runs, cache)) = own {
            unpack(runs, Arc::clone(&self.pages), cache.clone());
        }
        for task in tasks {
            // The decoder decompresses what a failed task did not.
            let _ = task.join_unwind().await;
        }
    }
}

impl AsyncFileReader for UnpackingReader {
    fn get_bytes(&mut self, range: Range<u64>) -> BoxFuture<'_, parquet::errors::Result<Bytes>> {
        self.inner.get_bytes(range)
    }

    fn get_byte_ranges(
        &mut self,
        ranges: Vec<Range<u64>>,
    ) -> BoxFuture<'_, parquet::errors::Result<Vec<Bytes>>> {
        Box::pin(async move {
            let data = self.inner.get_byte_ranges(ranges.clone()).await?;
            self.unpack(&ranges, &data).await;
            Ok(data)
        })
    }

    fn get_metadata_ranges(
        &mut self,
        ranges: Vec<Range<u64>>,
    ) -> BoxFuture<'_, parquet::errors::Result<Vec<Bytes>>> {
        self.inner.get_metadata_ranges(ranges)
    }

    fn get_metadata<'a>(
        &'a mut self,
        options: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<'a, parquet::errors::Result<Arc<ParquetMetaData>>> {
        Box::pin(async move {
            let metadata = self.inner.get_metadata(options).await?;
            let _ = self.pages.footer.set(Arc::clone(&metadata));
            Ok(metadata)
        })
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::{ArrayRef, RecordBatch, StringArray};
    use datafusion::datasource::physical_plan::parquet::{
        DefaultParquetFileReaderFactory, ParquetRowSelection,
    };
    use datafusion::datasource::physical_plan::{FileScanConfigBuilder, ParquetSource};
    use datafusion::datasource::source::DataSourceExec;
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion::object_store::memory::InMemory;
    use datafusion::object_store::{ObjectStore, ObjectStoreExt};
    use datafusion::parquet::arrow::ArrowWriter;
    use datafusion::parquet::arrow::arrow_reader::{RowSelection, RowSelector};
    use datafusion::parquet::basic::ZstdLevel;
    use datafusion::parquet::file::properties::WriterProperties;
    use datafusion::physical_plan::collect;
    use datafusion::prelude::SessionContext;
    use datafusion_common::Result;

    use super::*;

    const PAGE_ROWS: usize = 1024;

    /// The offsets that one [`PageCache`] of a file was asked for.
    #[derive(Debug, Default)]
    struct Asked(Mutex<Vec<u64>>);

    impl PageCache for Asked {
        fn get(&self, offset: u64) -> Option<Bytes> {
            lock(&self.0).push(offset);
            None
        }

        fn offer(&self, _offset: u64, _page: &Bytes) {}
    }

    /// A factory that notes the page caches it gives out: the first is the decoder's.
    #[derive(Debug)]
    struct Noting {
        inner: DefaultParquetFileReaderFactory,
        caches: Mutex<Vec<Arc<Asked>>>,
    }

    impl ParquetFileReaderFactory for Noting {
        fn create_reader(
            &self,
            partition_index: usize,
            partitioned_file: PartitionedFile,
            metadata_size_hint: Option<usize>,
            metrics: &ExecutionPlanMetricsSet,
        ) -> Result<Box<dyn AsyncFileReader + Send>> {
            self.inner.create_reader(
                partition_index,
                partitioned_file,
                metadata_size_hint,
                metrics,
            )
        }

        fn page_cache(&self, _: &PartitionedFile) -> Option<Arc<dyn PageCache>> {
            let cache = Arc::new(Asked::default());
            lock(&self.caches).push(Arc::clone(&cache));
            Some(cache)
        }
    }

    /// Reads one row of each of `pages` pages of two columns, one of them with a dictionary.
    /// Returns the rows and the pages that the decoder and the tasks asked their caches for.
    async fn read(pages: usize) -> Result<(Vec<RecordBatch>, Vec<RecordBatch>, usize, usize)> {
        let rows = pages * PAGE_ROWS;
        let body =
            |row: usize| format!("{:016x} order {row} failed", row.wrapping_mul(0x9e37_79b9));
        let batch = RecordBatch::try_from_iter([
            (
                "body",
                Arc::new(StringArray::from_iter_values((0..rows).map(body))) as ArrayRef,
            ),
            (
                "service",
                Arc::new(StringArray::from_iter_values(
                    (0..rows).map(|row| format!("service {}", row % 7)),
                )),
            ),
        ])?;
        let properties = WriterProperties::builder()
            .set_compression(datafusion::parquet::basic::Compression::ZSTD(
                ZstdLevel::default(),
            ))
            .set_column_dictionary_enabled("body".into(), false)
            .set_data_page_row_count_limit(PAGE_ROWS)
            .set_write_batch_size(PAGE_ROWS)
            .build();
        let mut writer = ArrowWriter::try_new(vec![], batch.schema(), Some(properties))?;
        writer.write(&batch)?;
        let data = writer.into_inner()?;

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let size = data.len() as u64;
        store.put(&Path::from("logs.parquet"), data.into()).await?;
        let url = ObjectStoreUrl::parse("memory://logs")?;
        let context = SessionContext::new();
        context.register_object_store(url.as_ref(), Arc::clone(&store));

        let selection = RowSelection::from(
            (0..pages)
                .flat_map(|_| {
                    [
                        RowSelector::skip(PAGE_ROWS / 2),
                        RowSelector::select(1),
                        RowSelector::skip(PAGE_ROWS - PAGE_ROWS / 2 - 1),
                    ]
                })
                .collect::<Vec<_>>(),
        );
        let scan = |factory: Arc<dyn ParquetFileReaderFactory>| {
            let source =
                ParquetSource::new(batch.schema()).with_parquet_file_reader_factory(factory);
            let file = PartitionedFile::new("logs.parquet", size)
                .with_extension(ParquetRowSelection::new(selection.clone()));
            let config = FileScanConfigBuilder::new(url.clone(), Arc::new(source))
                .with_file(file)
                .build();
            collect(DataSourceExec::from_data_source(config), context.task_ctx())
        };
        let noting = Arc::new(Noting {
            inner: DefaultParquetFileReaderFactory::new(Arc::clone(&store)),
            caches: Mutex::default(),
        });
        let unpacked = scan(unpacking_pages(Arc::clone(&noting) as _)).await?;
        let plain = scan(Arc::new(DefaultParquetFileReaderFactory::new(store))).await?;
        let asked: Vec<usize> = lock(&noting.caches)
            .iter()
            .map(|cache| lock(&cache.0).len())
            .collect();
        Ok((unpacked, plain, asked[0], asked[1..].iter().sum()))
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn tasks_decompress_every_page_of_a_sparse_read() -> Result<()> {
        let (unpacked, plain, decoder, tasks) = read(64).await?;
        assert_eq!(unpacked, plain);
        assert_eq!(plain.iter().map(RecordBatch::num_rows).sum::<usize>(), 64);
        // A page of each column for each row, and the dictionary.
        assert_eq!((decoder, tasks), (0, 2 * 64 + 1));
        Ok(())
    }

    #[tokio::test]
    async fn a_small_read_is_left_to_the_decoder() -> Result<()> {
        let (unpacked, plain, decoder, tasks) = read(4).await?;
        assert_eq!(unpacked, plain);
        assert_eq!((decoder, tasks), (2 * 4 + 1, 0));
        Ok(())
    }
}
