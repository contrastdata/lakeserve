use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicIsize, AtomicUsize, Ordering};

use bytes::Bytes;
use datafusion::arrow::datatypes::{DataType, Field, SchemaRef};
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::parquet::metadata::CachedParquetMetaData;
use datafusion::datasource::physical_plan::parquet::{
    BloomFilterStatistics, bloom_filters_rule_out_file,
};
use datafusion::execution::cache::cache_manager::{CachedFileMetadataEntry, FileMetadataCache};
use datafusion::object_store::{GetOptions, GetRange, ObjectMeta, ObjectStore};
use datafusion::parquet::DecodeResult;
use datafusion::parquet::arrow::PARQUET_FIELD_ID_META_KEY;
use datafusion::parquet::arrow::arrow_reader::ArrowReaderOptions;
use datafusion::parquet::arrow::async_reader::AsyncFileReader;
use datafusion::parquet::basic::{ConvertedType, LogicalType, SortOrder};
use datafusion::parquet::bloom_filter::Sbbf;
use datafusion::parquet::errors::{ParquetError, Result as ParquetResult};
use datafusion::parquet::file::metadata::{
    ColumnChunkMetaData, ParquetMetaData, ParquetMetaDataPushDecoder,
};
use datafusion::parquet::file::statistics::Statistics;
use datafusion::parquet::schema::types::SchemaDescriptor;
use datafusion::physical_expr::utils::{Guarantee, LiteralGuarantee};
use datafusion_common::ScalarValue;
use datafusion_pruning::PruningPredicate;
use futures::FutureExt;
use futures::future::BoxFuture;

use super::{MAX_PLANNED_FILES, ProbeCache, page_index_range};

// DataFusion's bloom_filters_rule_out_file leaves filters up to this size to the scan
// (PROBE_ABOVE_BYTES in datasource-parquet). It also needs both offset and length.
const PROBE_ABOVE_BYTES: i32 = 64 * 1024;

/// Check at most one cache slice's worth of whole filters per file.
/// Apply the same limit separately to an index already in cache.
const MAX_CACHED_BYTES: u64 = 64 * 1024;
/// Limit the metadata copied for a subset of row groups or a page index.
const MAX_METADATA_COPY: usize = 64 * 1024;

/// Whole filters cost more CPU than a block. Give them a short trial, extending
/// it by one kept file for every file they save. A cache miss counts as a keep.
const SMALL_FILTER_TRIAL: isize = 8;

/// A row group without a large filter. Planning can still rule it out if the cache
/// already holds a small filter, often in the slice it fetched for the footer.
struct SmallFilter<'a> {
    column: usize,
    name: &'a str,
    range: Range<u64>,
}

#[derive(Default)]
struct Filters<'a> {
    large: Vec<Range<u64>>,
    small: Vec<SmallFilter<'a>>,
    /// In row group order, the groups either ruled out by their bounds or
    /// left to a whole filter in `small`. DataFusion must rule out the rest.
    skip_large: Vec<usize>,
}

/// Match the same top-level leaf as DataFusion's large probes. A renamed
/// Iceberg field keeps its id, and a new field can reuse its old name.
fn probe_column(schema: &SchemaDescriptor, field: &Field) -> Option<usize> {
    let id = field
        .metadata()
        .get(PARQUET_FIELD_ID_META_KEY)
        .map(|id| id.parse::<i32>())
        .transpose()
        .ok()?;
    (0..schema.num_columns()).find(|&index| {
        let column = schema.column(index);
        let info = column.self_type().get_basic_info();
        column.path().parts().len() == 1
            && match id {
                Some(id) => info.has_id() && info.id() == id,
                None => column.name() == field.name(),
            }
    })
}

/// Sbbf checks the declared byte count but discards a partial final block.
/// That changes the block a value maps to. Accept only a nonempty filter
/// that round-trips exactly, including its algorithm, hash and compression.
fn whole_filter(bytes: &[u8]) -> Option<Sbbf> {
    let filter = Sbbf::from_bytes(bytes).ok()?;
    if filter.num_blocks() == 0 {
        return None;
    }
    let mut encoded = Vec::with_capacity(bytes.len());
    filter.write(&mut encoded).ok()?;
    (encoded == bytes).then_some(filter)
}

/// Decode the index from at most one cache slice's worth of bytes. The
/// decoder has no reader, so missing bytes cannot cause another fetch.
fn cached_index(
    cache: &dyn ProbeCache,
    meta: &ObjectMeta,
    metadata: &ParquetMetaData,
) -> Option<ParquetMetaData> {
    if metadata.page_index().is_some() || metadata.memory_size() > MAX_METADATA_COPY {
        return None;
    }
    let range = page_index_range(metadata)?;
    if range.is_empty() || range.end > meta.size || range.end - range.start > MAX_CACHED_BYTES {
        return None;
    }
    let bytes = cache.cached_probe(meta, &range)?;
    if bytes.len() as u64 != range.end - range.start {
        return None;
    }
    let mut decoder =
        ParquetMetaDataPushDecoder::try_new_with_metadata(meta.size, metadata.clone()).ok()?;
    decoder.push_range(range, bytes).ok()?;
    let DecodeResult::Data(indexed) = decoder.try_decode().ok()? else {
        return None;
    };
    // A partial index would still need a read. Stay within the budget for
    // using a subset of the row groups on the next lookup.
    (indexed.page_index()?.is_complete() && indexed.memory_size() <= MAX_METADATA_COPY)
        .then_some(indexed)
}

/// An IN guarantee is necessary even when the original predicate contains OR.
/// Like Trino and DuckDB, check the row group's bounds before reading its Bloom
/// filter. Compare only plain signed integers, allowing Iceberg's int to long
/// promotion. In particular the physical type alone could also be a decimal.
fn outside_bounds(
    column: &ColumnChunkMetaData,
    logical: &DataType,
    lookup: &LiteralGuarantee,
) -> bool {
    let Some(stats) = column.statistics() else {
        return false;
    };
    let descriptor = column.column_descr();
    if !stats.min_is_exact()
        || !stats.max_is_exact()
        || descriptor.max_rep_level() != 0
        || descriptor.sort_order() != SortOrder::SIGNED
        || !matches!(
            descriptor.logical_type_ref(),
            None | Some(LogicalType::Integer(_))
        )
        || lookup.literals.is_empty()
    {
        return false;
    }
    let (min, max) = match (stats, logical, descriptor.converted_type()) {
        (
            Statistics::Int32(s),
            DataType::Int32 | DataType::Int64,
            ConvertedType::NONE | ConvertedType::INT_32,
        ) => (
            s.min_opt().copied().map(i64::from),
            s.max_opt().copied().map(i64::from),
        ),
        (Statistics::Int64(s), DataType::Int64, ConvertedType::NONE | ConvertedType::INT_64) => {
            (s.min_opt().copied(), s.max_opt().copied())
        }
        _ => return false,
    };
    let (Some(min), Some(max)) = (min, max) else {
        return false;
    };
    min <= max
        && lookup.literals.iter().all(|value| {
            let value = match value {
                ScalarValue::Int32(Some(v)) => i64::from(*v),
                ScalarValue::Int64(Some(v)) => *v,
                _ => return false,
            };
            value < min || value > max
        })
}

/// A predicate a scan applies, over its files' schema, that planning checks against the files'
/// Bloom filters: a file they rule out is not scanned at all.
#[derive(Debug, Clone)]
pub struct BloomPruning {
    pub predicate: Arc<PruningPredicate>,
    pub file_schema: SchemaRef,
}

impl BloomPruning {
    /// Probes the Bloom filters of a file whose metadata planning holds: `None` if they rule out
    /// the predicate, otherwise the filter blocks the probe read.
    pub(super) async fn probe(
        &self,
        store: &Arc<dyn ObjectStore>,
        file: &PartitionedFile,
        metadata: &Arc<ParquetMetaData>,
        probing: &Probing,
    ) -> Option<Vec<(Range<u64>, Bytes)>> {
        let Filters {
            large,
            small,
            skip_large,
        } = self.probe_filters(metadata, probing);
        if large.is_empty() {
            let ruled_out = !skip_large.is_empty()
                && skip_large.len() == metadata.num_row_groups()
                && (small.is_empty() || self.small_absent(file, metadata, probing, &small));
            probing.finish(ruled_out, 0);
            return (!ruled_out).then(Vec::new);
        }
        let mut reader = RecordingReader {
            store: Arc::clone(store),
            meta: &file.object_meta,
            probing,
            filters: large,
            metadata: Arc::clone(metadata),
            requested: 0,
            read: vec![],
        };
        // Keep the large probes (and their prefetch for workers) even if a
        // short final group may match. Only decode whole filters if the large
        // filters ruled out all the other groups.
        let large_absent = if skip_large.is_empty() {
            bloom_filters_rule_out_file(&mut reader, metadata, &self.predicate, &self.file_schema)
                .await
        } else {
            let groups = metadata
                .row_groups()
                .iter()
                .enumerate()
                .filter(|(i, _)| skip_large.binary_search(i).is_err())
                .map(|(_, group)| group.clone())
                .collect();
            // The original footer, including the groups omitted here, stays
            // with the file if any of these checks leaves it to the scan.
            let large = ParquetMetaData::new(metadata.file_metadata().clone(), groups);
            bloom_filters_rule_out_file(&mut reader, &large, &self.predicate, &self.file_schema)
                .await
        };
        let ruled_out = large_absent
            && (small.is_empty() || self.small_absent(file, metadata, probing, &small));
        probing.finish(ruled_out, reader.requested);
        // A lookup that had to test several groups may keep this file next
        // time, even on a miss (any one filter can give a false positive).
        let groups = metadata.num_row_groups() - skip_large.len() + small.len();
        if ruled_out && groups > 1 {
            probing.keep_cached_index(&file.object_meta, metadata);
        }
        (!ruled_out).then_some(reader.read)
    }

    /// A cache miss, malformed filter or uncertain result leaves the file to the scan.
    fn small_absent(
        &self,
        file: &PartitionedFile,
        metadata: &ParquetMetaData,
        probing: &Probing,
        small: &[SmallFilter<'_>],
    ) -> bool {
        // Other probes may have finished while the large filters were in flight.
        let Some(cache) = probing.small_probe() else {
            return false;
        };
        let schema = metadata.file_metadata().schema_descr();
        let absent = small.iter().all(|f| {
            let Some(bytes) = cache.cached_probe(&file.object_meta, &f.range) else {
                probing.failed();
                return false;
            };
            if bytes.len() as u64 != f.range.end - f.range.start {
                return false;
            }
            let Some(filter) = whole_filter(&bytes) else {
                return false;
            };
            let mut stats = BloomFilterStatistics::new();
            stats.insert(f.name, filter, schema.column(f.column));
            self.predicate
                .prune(&stats)
                .is_ok_and(|keep| keep.first() == Some(&false))
        });
        probing
            .small_kept
            .fetch_add(if absent { -1 } else { 1 }, Ordering::Relaxed);
        absent
    }

    /// Planning can rule out a file only by ruling out every row group. Partial
    /// probes still warm the remote cache and supply blocks to workers.
    fn probe_filters<'a>(&'a self, metadata: &ParquetMetaData, probing: &Probing) -> Filters<'a> {
        let schema = metadata.file_metadata().schema_descr();
        let columns: Vec<_> = (self.predicate.literal_guarantees().iter())
            .filter(|guarantee| guarantee.guarantee == Guarantee::In)
            .filter_map(|guarantee| {
                let field = self
                    .file_schema
                    .field_with_name(&guarantee.column.name)
                    .ok()?;
                Some((probe_column(schema, field)?, field, guarantee))
            })
            .collect();
        // Even a small filter after a coverage gap matters to a filtered LIMIT.
        // Leave files without filters alone, including their row group statistics.
        if columns.is_empty()
            || !metadata.row_groups().iter().any(|group| {
                columns
                    .iter()
                    .any(|&(index, _, _)| group.column(index).bloom_filter_offset().is_some())
            })
        {
            return Filters::default();
        }
        probing.filtered();
        let mut filters = Filters::default();
        // Checking a subset of the groups requires a copy of their metadata.
        // Bound the space held by each file while many reads are in flight.
        let subset = probing.probe_cache.is_some()
            && metadata.num_row_groups() > 1
            && metadata.memory_size() <= MAX_METADATA_COPY;
        let mut room =
            if (subset || metadata.num_row_groups() == 1) && probing.small_probe().is_some() {
                MAX_CACHED_BYTES
            } else {
                0
            };
        for (group_index, group) in metadata.row_groups().iter().enumerate() {
            let before = filters.large.len();
            let mut small = None;
            if subset
                && columns.iter().any(|&(index, field, lookup)| {
                    outside_bounds(group.column(index), field.data_type(), lookup)
                })
            {
                filters.skip_large.push(group_index);
                continue;
            }
            for &(index, field, _) in &columns {
                let column = group.column(index);
                let Some(offset) = column.bloom_filter_offset() else {
                    continue;
                };
                if let Ok(start) = u64::try_from(offset)
                    && let Some(length) = column.bloom_filter_length()
                    && length > 0
                {
                    let range = start..start + length as u64;
                    if length > PROBE_ABOVE_BYTES {
                        filters.large.push(range);
                    } else if length as u64 <= room && small.is_none() {
                        small = Some(SmallFilter {
                            column: index,
                            name: field.name(),
                            range,
                        });
                    }
                }
            }
            if filters.large.len() == before {
                if let Some(f) = small {
                    room -= f.range.end - f.range.start;
                    filters.skip_large.push(group_index);
                    filters.small.push(f);
                } else if probing.local_files {
                    return Filters::default();
                } else {
                    // A gap stays in the metadata passed to DataFusion. Keep
                    // prefetching large filters, but try no more small ones.
                    room = 0;
                }
            }
        }
        filters.large.sort_unstable_by_key(|filter| filter.start);
        filters
    }
}

/// A [`GetOptions`] extension that marks a probe: a read of a part of a file's metadata, such as
/// a Bloom filter, that planning reads to decide what to scan, which a cache keeps apart from
/// the data that scans read. The read is a piece of `within`, such as its whole Bloom filter,
/// which a cache that misses the read may fetch all of, as probes of other values read its
/// other pieces.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProbeRead {
    pub within: Range<u64>,
}

/// The options of a probe of `range`, a piece of `within`.
fn probe(range: Range<u64>, within: Range<u64>) -> GetOptions {
    let mut options = GetOptions {
        range: Some(GetRange::Bounded(range)),
        ..Default::default()
    };
    options.extensions.insert(ProbeRead { within });
    options
}

/// A file reader that serves the metadata planning holds and keeps what it reads, as probes. It
/// reads the store directly: the scan's readers read ahead, which would fetch row groups of
/// files that probing rules out.
struct RecordingReader<'a> {
    store: Arc<dyn ObjectStore>,
    meta: &'a ObjectMeta,
    probing: &'a Probing,
    metadata: Arc<ParquetMetaData>,
    /// The file's Bloom filters, in the order of the file.
    filters: Vec<Range<u64>>,
    /// Include failed reads in the cost even when there is nothing to pass to a scan.
    requested: usize,
    read: Vec<(Range<u64>, Bytes)>,
}

impl RecordingReader<'_> {
    /// LocalFiles reads a small batch in place. A cold page should wait for disk on a
    /// blocking thread so other files can be probed meanwhile. If the store itself
    /// yields (including a retry on the blocking pool), resume it on the async runtime.
    async fn read_local(&self, ranges: &[Range<u64>]) -> ParquetResult<Vec<Bytes>> {
        let store = Arc::clone(&self.store);
        let location = self.meta.location.clone();
        let ranges = ranges.to_vec();
        let mut read = async move { store.get_ranges(&location, &ranges).await }.boxed();
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            read = runtime
                .spawn_blocking(move || match read.as_mut().now_or_never() {
                    Some(result) => futures::future::ready(result).boxed(),
                    None => read,
                })
                .await
                .map_err(|e| ParquetError::External(Box::new(e)))?;
        }
        read.await.map_err(|e| ParquetError::External(Box::new(e)))
    }

    /// Serve hits in place. On a miss, neighboring filters whose headers we
    /// need can share a fetch. The scan still gets just its original ranges.
    async fn read_remote(&mut self, ranges: &[Range<u64>]) -> ParquetResult<Vec<Bytes>> {
        let Some(cache) = self.probing.probe_cache.as_deref() else {
            return futures::future::try_join_all(ranges.iter().cloned().map(|r| self.fetch(r)))
                .await;
        };
        let mut read = Vec::with_capacity(ranges.len());
        let mut missing = Vec::new();
        for (index, range) in ranges.iter().enumerate() {
            read.push(cache.cached_probe(self.meta, range).unwrap_or_else(|| {
                missing.push((range.start, index));
                Bytes::new()
            }));
        }
        if missing.is_empty() {
            return Ok(read);
        }
        if missing.len() > 1 && self.filters.windows(2).any(|f| f[0].end == f[1].start) {
            combine_prefetch(
                &mut self.filters,
                &mut missing,
                cache.prefetch_limit(self.probing.files_in_flight),
            );
        }
        let reads = missing.iter().map(|&(_, i)| self.fetch(ranges[i].clone()));
        let fetched = futures::future::try_join_all(reads).await?;
        for ((_, i), bytes) in missing.into_iter().zip(fetched) {
            read[i] = bytes;
        }
        Ok(read)
    }

    /// `range` of the file, read as a probe of the Bloom filter it is a piece of, if any.
    async fn fetch(&self, range: Range<u64>) -> ParquetResult<Bytes> {
        let at = self
            .filters
            .partition_point(|filter| filter.start <= range.start);
        let within = (at.checked_sub(1).map(|at| &self.filters[at]))
            .filter(|filter| range.end <= filter.end)
            .map_or_else(|| range.clone(), Range::clone);
        let read = async {
            let result = self
                .store
                .get_opts(&self.meta.location, probe(range, within))
                .await?;
            result.bytes().await
        };
        read.await.map_err(|e| ParquetError::External(Box::new(e)))
    }
}

/// Filters are in file order. A missing range at a filter's start is its
/// header. Never extend a prefetch across a gap or into a filter that the
/// reader skipped or whose header we served from cache.
fn combine_prefetch(filters: &mut Vec<Range<u64>>, missing: &mut [(u64, usize)], limit: u64) {
    if limit == 0 {
        return;
    }
    missing.sort_unstable();
    let needs_header = |start| {
        missing
            .binary_search_by_key(&start, |&(offset, _)| offset)
            .is_ok()
    };
    filters.dedup_by(|next, previous| {
        if previous.end == next.start
            && next.end - previous.start <= limit
            && needs_header(previous.start)
            && needs_header(next.start)
        {
            previous.end = next.end;
            true
        } else {
            false
        }
    });
}

impl AsyncFileReader for RecordingReader<'_> {
    fn get_bytes(&mut self, range: Range<u64>) -> BoxFuture<'_, ParquetResult<Bytes>> {
        async move {
            self.requested += 1;
            let read = self.fetch(range.clone()).await;
            let bytes = read.inspect_err(|_| self.probing.failed())?;
            // A copy: the range may be a slice of a cached block, which would stay with it.
            self.read.push((range, Bytes::copy_from_slice(&bytes)));
            Ok(bytes)
        }
        .boxed()
    }

    fn get_byte_ranges(
        &mut self,
        ranges: Vec<Range<u64>>,
    ) -> BoxFuture<'_, ParquetResult<Vec<Bytes>>> {
        async move {
            self.requested += ranges.len();
            // LocalFiles opens the file once for the header and all the blocks, even for
            // an IN list over many row groups. Remote reads need each range's ProbeRead
            // so the cache can fetch the containing filter on a miss.
            let read = if self.probing.local_files {
                self.read_local(&ranges).await
            } else {
                self.read_remote(&ranges).await
            };
            let read = read.inspect_err(|_| self.probing.failed())?;
            self.read.extend(
                ranges
                    .into_iter()
                    .zip(read.iter().map(|bytes| Bytes::copy_from_slice(bytes))),
            );
            Ok(read)
        }
        .boxed()
    }

    fn get_metadata<'a>(
        &'a mut self,
        _options: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<'a, ParquetResult<Arc<ParquetMetaData>>> {
        let metadata = Arc::clone(&self.metadata);
        async move { Ok(metadata) }.boxed()
    }
}

/// The first wave of a filtered LIMIT, also the sample for remote probes.
pub(super) const PROBE_SAMPLE_FILES: usize = 64;
/// The most files one planning probes.
const MAX_PROBED_FILES: usize = 16_384;

/// Counts what planning probed, to stop when probing does not pay. Whether it pays is judged by
/// the probes that have finished: probes in flight have ruled out nothing yet, so counting them
/// would stop probing whenever more files are in flight than the sample holds.
#[derive(Default)]
pub(super) struct Probing {
    local_files: bool,
    files_in_flight: usize,
    probe_cache: Option<Arc<dyn ProbeCache>>,
    /// Only for lookups small enough to pass every survivor's index to the scan.
    pub(super) index_cache: Option<Arc<FileMetadataCache>>,
    /// Kept files checked with whole cached filters, less those dropped.
    small_kept: AtomicIsize,
    taken: AtomicUsize,
    probed: AtomicUsize,
    ruled_out: AtomicUsize,
    /// Local Bloom ranges in files ruled out, less those in files kept.
    useful_ranges: AtomicIsize,
    /// Sampled files with a Bloom filter that their scans test, even a small one.
    filtered: AtomicUsize,
    /// Whether a filter could not be read, or was not in the cache that it is only read from.
    uncertain: AtomicBool,
    /// Whether a small filter was left to the scan as testing them did not pay.
    skipped: AtomicBool,
}

impl Probing {
    pub(super) fn new(
        local_files: bool,
        files_in_flight: usize,
        probe_cache: Option<Arc<dyn ProbeCache>>,
    ) -> Self {
        Self {
            local_files,
            files_in_flight,
            probe_cache: if local_files { None } else { probe_cache },
            ..Self::default()
        }
    }

    /// The footer read often brought the page index into the block cache.
    /// Keep it with the decoded footer before that slice is evicted. Otherwise
    /// a later lookup can fetch it after probing, then have a worker fetch the
    /// same slice for a small Bloom filter. Never fetch bytes to do this.
    fn keep_cached_index(&self, meta: &ObjectMeta, metadata: &ParquetMetaData) {
        let (Some(cache), Some(footers)) = (&self.probe_cache, &self.index_cache) else {
            return;
        };
        if let Some(indexed) = cached_index(cache.as_ref(), meta, metadata) {
            let footer = CachedParquetMetaData::new(Arc::new(indexed));
            footers.put(
                &meta.location,
                CachedFileMetadataEntry::new(meta.clone(), Arc::new(footer)),
            );
        }
    }

    fn small_probe(&self) -> Option<&dyn ProbeCache> {
        let cache = self.probe_cache.as_deref()?;
        if self.small_kept.load(Ordering::Relaxed) >= SMALL_FILTER_TRIAL {
            self.skipped.store(true, Ordering::Relaxed);
            return None;
        }
        Some(cache)
    }

    /// Notes a filter that could not be read, or not from the cache.
    fn failed(&self) {
        self.uncertain.store(true, Ordering::Relaxed);
    }

    /// Whether probing `files` files again would leave the same ones: it found every filter that
    /// it asked for, and tested them all or, where that did not pay, ruled out none. Which files
    /// it tests before it stops depends on which are read first.
    pub(super) fn repeatable(&self, files: usize) -> bool {
        let tested_all = self.probed() >= files && !self.skipped.load(Ordering::Relaxed);
        !self.uncertain.load(Ordering::Relaxed) && (tested_all || self.ruled_out() == 0)
    }

    /// Whether to probe one more file, counting it if so.
    pub(super) fn take(&self) -> bool {
        self.pays() && self.taken.fetch_add(1, Ordering::Relaxed) < MAX_PROBED_FILES
    }

    /// A local scan can reject a file using the same filters, so credit just the work
    /// of testing its filters. Count the header and distinct blocks
    /// DataFusion actually requested. A gap in coverage costs no reads. Limit the influence
    /// of one file to a wave of single-key probes, each a header and a block.
    fn finish(&self, ruled_out: bool, ranges: usize) {
        if self.local_files && ranges > 0 {
            let cost = ranges.min(2 * MAX_PLANNED_FILES) as isize;
            self.useful_ranges
                .fetch_add(if ruled_out { cost } else { -cost }, Ordering::Relaxed);
        }
        if ruled_out {
            self.ruled_out.fetch_add(1, Ordering::Relaxed);
        }
        self.probed.fetch_add(1, Ordering::Relaxed);
    }

    fn pays(&self) -> bool {
        let probed = self.probed.load(Ordering::Relaxed);
        let ruled_out = self.ruled_out.load(Ordering::Relaxed);
        // A file ruled out saves a scan even when it has fewer row groups than the
        // files kept. Keep going if we save at least as many files as we keep.
        if 2 * ruled_out >= probed {
            return true;
        }
        if !self.local_files {
            // The cache may fetch a whole filter for several ranges on a remote store.
            return probed < PROBE_SAMPLE_FILES;
        }
        // A local lookup can also pay by fitting in PlannedReads, which sends the
        // survivors' footers to workers, or by saving as many range reads as it repeats.
        // Gaps can finish before the first read. Wait for that evidence, but stop
        // inspecting footers when the entire sample had nothing to probe.
        probed - ruled_out < MAX_PLANNED_FILES
            || (self.useful_ranges.load(Ordering::Relaxed) >= 0
                && (ruled_out > 0 || self.taken.load(Ordering::Relaxed) > probed))
    }

    /// Counts a planned file with a Bloom filter that its scan tests.
    pub(super) fn filtered(&self) {
        self.filtered.fetch_add(1, Ordering::Relaxed);
    }

    /// Whether a planned file had a Bloom filter that its scan tests.
    pub(super) fn any_filtered(&self) -> bool {
        self.filtered.load(Ordering::Relaxed) > 0
    }

    pub(super) fn probed(&self) -> usize {
        self.probed.load(Ordering::Relaxed)
    }

    pub(super) fn ruled_out(&self) -> usize {
        self.ruled_out.load(Ordering::Relaxed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[expect(clippy::expect_used)]
    fn cached_indexes_require_complete_bytes_and_small_metadata() -> datafusion_common::Result<()> {
        use datafusion::parquet::file::metadata::ParquetMetaDataReader;

        use super::super::tests::{file_with_bloom_filter, probe_cache};

        let data = file_with_bloom_filter(0..201_000)?;
        let file = PartitionedFile::new("f", data.len() as u64);
        let meta = &file.object_meta;
        let metadata = ParquetMetaDataReader::new().parse_and_finish(&data)?;
        let index = page_index_range(&metadata).expect("index");
        let bytes = data.slice(index.start as usize..index.end as usize);
        for read in [
            None,
            Some(bytes.slice(1..)),
            Some(Bytes::from(vec![0xff; bytes.len()])),
        ] {
            let cache = probe_cache(move |_, _| read.clone());
            assert!(cached_index(cache.as_ref(), meta, &metadata).is_none());
        }
        let cache = probe_cache(move |_, _| Some(bytes.clone()));
        let indexed = cached_index(cache.as_ref(), meta, &metadata).expect("decoded index");
        let large = ParquetMetaData::new(
            metadata.file_metadata().clone(),
            vec![metadata.row_group(0).clone(); 256],
        );
        assert!(large.memory_size() > MAX_METADATA_COPY);
        let cache = probe_cache(|_, _| unreachable!("already indexed or too large"));
        assert!(cached_index(cache.as_ref(), meta, &indexed).is_none());
        assert!(cached_index(cache.as_ref(), meta, &large).is_none());
        Ok(())
    }

    #[test]
    fn only_adjacent_missing_filter_headers_share_a_bounded_prefetch() {
        let filters = vec![10..20, 20..30, 30..40, 50..60, 60..70];
        // The order of requested headers and blocks can differ from file order.
        let mut missing = [(50, 0), (22, 1), (30, 2), (20, 3), (10, 4), (65, 5)];
        let mut actual = filters.clone();
        combine_prefetch(&mut actual, &mut missing, 0);
        assert_eq!(actual, filters);
        combine_prefetch(&mut actual, &mut missing, 20);
        assert_eq!(actual, [10..30, 30..40, 50..60, 60..70]);
        // The last filter's block is missing but its header was a hit.
        let mut actual = filters.clone();
        combine_prefetch(&mut actual, &mut missing, 100);
        assert_eq!(actual, [10..40, 50..60, 60..70]);
        // The middle filter was never requested.
        let mut actual = filters.clone();
        combine_prefetch(&mut actual, &mut [(10, 0), (30, 1)], 100);
        assert_eq!(actual, filters);
    }

    #[tokio::test]
    async fn a_combined_prefetch_returns_mixed_hits_and_misses_in_request_order()
    -> datafusion_common::Result<()> {
        use datafusion::object_store::ObjectStoreExt;
        use datafusion::object_store::memory::InMemory;
        use datafusion::object_store::path::Path;
        use datafusion::parquet::file::metadata::ParquetMetaDataReader;

        use super::super::tests::{file_with_bloom_filter, probe_cache};

        let data = file_with_bloom_filter(0..100)?;
        let path = Path::from("file");
        let store = Arc::new(InMemory::new());
        store.put(&path, data.clone().into()).await?;
        let meta = store.head(&path).await?;
        let cache = probe_cache(|_, range| (range.start == 36).then(|| Bytes::from_static(b"hit")));
        let probing = Probing::new(false, 24, Some(cache));
        let mut reader = RecordingReader {
            store,
            meta: &meta,
            probing: &probing,
            metadata: Arc::new(ParquetMetaDataReader::new().parse_and_finish(&data)?),
            filters: vec![10..20, 20..30, 30..40],
            requested: 0,
            read: vec![],
        };
        let ranges = vec![30..33, 36..39, 10..13, 20..23];
        let read = reader.get_byte_ranges(ranges.clone()).await?;
        assert_eq!(reader.filters.len(), 1);
        assert_eq!(reader.filters[0], 10..40);
        assert_eq!(
            read,
            [
                data.slice(30..33),
                Bytes::from_static(b"hit"),
                data.slice(10..13),
                data.slice(20..23)
            ]
        );
        assert!(reader.read.into_iter().eq(ranges.into_iter().zip(read)));
        Ok(())
    }

    #[test]
    fn whole_filters_require_a_supported_header_and_complete_blocks() -> ParquetResult<()> {
        let mut bytes = Vec::new();
        Sbbf::new_with_num_of_bytes(32).write(&mut bytes)?;
        assert!(whole_filter(&bytes).is_some());
        // In the compact header the first field is the zigzag-encoded
        // number of bytes. Even a matching length can include a partial block.
        assert_eq!(bytes[1], 2 * 32);
        bytes[1] = 2 * 33;
        bytes.push(0);
        assert!(whole_filter(&bytes).is_none());
        bytes.pop();
        bytes[1] = 2 * 32;
        bytes[3] = 0x2c; // unknown algorithm
        assert!(whole_filter(&bytes).is_none());
        let mut empty = Vec::new();
        Sbbf::new(&[]).write(&mut empty)?;
        assert!(whole_filter(&empty).is_none());
        Ok(())
    }

    #[test]
    fn bounds_require_exact_comparable_integers() -> ParquetResult<()> {
        use datafusion::parquet::file::statistics::ValueStatistics;
        use datafusion::parquet::schema::parser::parse_message_type;

        let schema = SchemaDescriptor::new(Arc::new(parse_message_type(
            "message test {
                REQUIRED INT64 id;
                REQUIRED INT64 amount (DECIMAL(10,2));
                REQUIRED INT64 unsigned_id (UINT_64);
            }",
        )?));
        let column = |index, stats| {
            ColumnChunkMetaData::builder(schema.column(index))
                .set_statistics(Statistics::Int64(stats))
                .build()
        };
        let lookup = LiteralGuarantee {
            column: datafusion_common::Column::from_name("id"),
            guarantee: Guarantee::In,
            literals: [ScalarValue::Int64(Some(-1))].into(),
        };
        let exact = ValueStatistics::new(Some(0), Some(100), None, None, false);
        let outside = |column| outside_bounds(&column, &DataType::Int64, &lookup);
        assert!(outside(column(0, exact.clone())?));
        assert!(!outside(column(1, exact.clone())?));
        assert!(!outside(column(2, exact.clone())?));
        assert!(!outside(column(0, exact.clone().with_min_is_exact(false))?));
        assert!(!outside(column(0, exact.with_max_is_exact(false))?));
        let reversed = ValueStatistics::new(Some(100), Some(0), None, None, false);
        assert!(!outside(column(0, reversed)?));
        Ok(())
    }

    #[test]
    fn local_coverage_gaps_do_not_decide_for_pending_reads() {
        for pending in [false, true] {
            let probing = Probing::new(true, 1, None);
            if pending {
                assert!(probing.take());
            }
            for _ in 0..MAX_PLANNED_FILES {
                assert!(probing.take());
                probing.finish(false, 0);
            }
            assert_eq!(probing.take(), pending);
        }
    }

    #[test]
    fn local_probing_weighs_the_ranges_each_file_needed() {
        // One in three files is pruned. Only the first lookup saves more range reads
        // than it repeats. All three can still pass the first few survivors to workers.
        for (saved, repeated, pays) in [(6, 2, true), (2, 2, false), (2, 6, false)] {
            let probing = Probing::new(true, 1, None);
            for i in 0..MAX_PLANNED_FILES {
                if i % 2 == 0 {
                    assert!(probing.take());
                    probing.finish(true, saved);
                }
                assert!(probing.take());
                probing.finish(false, repeated);
            }
            assert_eq!(probing.take(), pays);
        }
        // When the survivors have more row groups, do not give up on eliminating
        // half the files just because probing the survivors costs more reads.
        let probing = Probing::new(true, 1, None);
        for _ in 0..2 * MAX_PLANNED_FILES {
            assert!(probing.take());
            probing.finish(true, 2);
            assert!(probing.take());
            probing.finish(false, 6);
        }
    }

    #[test]
    fn planning_stops_probing_files_that_are_not_ruled_out() {
        // A selective predicate keeps probing.
        let selective = Probing::default();
        for _ in 0..1000 {
            assert!(selective.take());
            selective.finish(true, 2);
        }
        // One that rules out nothing stops after the sample.
        let unselective = Probing::default();
        let probed = (0..1000)
            .take_while(|_| {
                unselective.take() && {
                    unselective.finish(false, 2);
                    true
                }
            })
            .count();
        assert_eq!(probed, PROBE_SAMPLE_FILES);
        // Probing stops at the budget however selective.
        let probing = Probing::default();
        probing.taken.store(MAX_PROBED_FILES, Ordering::Relaxed);
        assert!(!probing.take());
    }

    #[test]
    fn probes_in_flight_do_not_stop_probing() {
        // Twice the sample is taken before any probe finishes, as planning with that many files
        // in flight does: all are probed.
        let probing = Probing::default();
        assert!((0..2 * PROBE_SAMPLE_FILES).all(|_| probing.take()));
        // They rule out their files, so probing goes on.
        (0..2 * PROBE_SAMPLE_FILES).for_each(|_| probing.finish(true, 2));
        assert!(probing.take());
        // Had they kept them, it would stop.
        let unselective = Probing::default();
        assert!((0..2 * PROBE_SAMPLE_FILES).all(|_| unselective.take()));
        (0..2 * PROBE_SAMPLE_FILES).for_each(|_| unselective.finish(false, 2));
        assert!(!unselective.take());
    }
}
