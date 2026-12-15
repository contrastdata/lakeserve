use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicIsize, AtomicUsize, Ordering};

use bytes::Bytes;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::parquet::{
    BloomFilterStatistics, bloom_filters_rule_out_file,
};
use datafusion::object_store::{GetOptions, GetRange, ObjectMeta, ObjectStore};
use datafusion::parquet::arrow::PARQUET_FIELD_ID_META_KEY;
use datafusion::parquet::arrow::arrow_reader::ArrowReaderOptions;
use datafusion::parquet::arrow::async_reader::AsyncFileReader;
use datafusion::parquet::bloom_filter::Sbbf;
use datafusion::parquet::errors::{ParquetError, Result as ParquetResult};
use datafusion::parquet::file::metadata::ParquetMetaData;
use datafusion::physical_expr::utils::Guarantee;
use datafusion_pruning::PruningPredicate;
use futures::FutureExt;
use futures::future::BoxFuture;

use super::{CachedProbe, MAX_PLANNED_FILES};

// DataFusion's bloom_filters_rule_out_file leaves filters up to this size to the scan
// (PROBE_ABOVE_BYTES in datasource-parquet). It also needs both offset and length.
const PROBE_ABOVE_BYTES: i32 = 64 * 1024;

/// Whole filters cost more CPU than a block. Give them a short trial, extending
/// it by one kept file for every file they save. A cache miss counts as a keep.
const SMALL_FILTER_TRIAL: isize = 8;

/// A row group without a large filter. Planning can still rule it out if the cache
/// already holds a small filter, often in the slice it fetched for the footer.
struct SmallFilter<'a> {
    group: usize,
    column: usize,
    name: &'a str,
    range: Range<u64>,
}

#[derive(Default)]
struct Filters<'a> {
    large: Vec<Range<u64>>,
    small: Vec<SmallFilter<'a>>,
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
        let Filters { large, small } = self.probe_filters(metadata, probing);
        if large.is_empty() && small.is_empty() {
            probing.finish(false, 0);
            return Some(vec![]);
        }
        let mut reader = RecordingReader {
            store: Arc::clone(store),
            meta: &file.object_meta,
            cached: probing.cached_probe.as_deref(),
            local: probing.local_files,
            filters: large,
            metadata: Arc::clone(metadata),
            requested: 0,
            read: vec![],
        };
        // Keep the large probes (and their prefetch for workers) even if a
        // short final group may match. Only decode whole filters if the large
        // filters ruled out all the other groups.
        let large_absent = if reader.filters.is_empty() {
            true
        } else if small.is_empty() {
            bloom_filters_rule_out_file(&mut reader, metadata, &self.predicate, &self.file_schema)
                .await
        } else {
            let groups = metadata
                .row_groups()
                .iter()
                .enumerate()
                .filter(|(i, _)| small.binary_search_by_key(i, |f| f.group).is_err())
                .map(|(_, group)| group.clone())
                .collect();
            // DataFusion checks every group in the supplied metadata. The
            // small filters must prove absence for each group omitted here.
            let large = ParquetMetaData::new(metadata.file_metadata().clone(), groups);
            bloom_filters_rule_out_file(&mut reader, &large, &self.predicate, &self.file_schema)
                .await
        };
        let ruled_out = large_absent
            && (small.is_empty() || self.small_absent(file, metadata, probing, &small));
        probing.finish(ruled_out, reader.requested);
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
        let Some(cached) = probing.small_probe() else {
            return false;
        };
        let schema = metadata.file_metadata().schema_descr();
        let absent = small.iter().all(|f| {
            let Some(bytes) = cached(&file.object_meta, &f.range) else {
                return false;
            };
            if bytes.len() as u64 != f.range.end - f.range.start {
                return false;
            }
            let Ok(filter) = Sbbf::from_bytes(&bytes) else {
                return false;
            };
            // Sbbf discards a partial final block. Accept only complete filters, in
            // the format the reader understands, before using one to drop a file.
            let mut encoded = Vec::with_capacity(bytes.len());
            if filter.num_blocks() == 0 || filter.write(&mut encoded).is_err() || encoded != bytes {
                return false;
            }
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
                self.file_schema
                    .field_with_name(&guarantee.column.name)
                    .ok()
            })
            .filter_map(|field| {
                let id = field
                    .metadata()
                    .get(PARQUET_FIELD_ID_META_KEY)
                    .map(|id| id.parse::<i32>())
                    .transpose()
                    .ok()?;
                (0..schema.num_columns())
                    .find(|&index| {
                        let column = schema.column(index);
                        let info = column.self_type().get_basic_info();
                        column.path().parts().len() == 1
                            && match id {
                                Some(id) => info.has_id() && info.id() == id,
                                None => column.name() == field.name(),
                            }
                    })
                    .map(|index| (index, field.name().as_str()))
            })
            .collect();
        let mut filters = Filters::default();
        let mut has_filter = false;
        let mut covered = true;
        // At most one whole small filter's worth of bytes per file. If even
        // one group has no candidate there is no point checking any small ones.
        let mut room = if probing.small_probe().is_some() {
            PROBE_ABOVE_BYTES as u64
        } else {
            0
        };
        for (group_index, group) in metadata.row_groups().iter().enumerate() {
            let before = filters.large.len();
            let mut small = None;
            for &(index, name) in &columns {
                let column = group.column(index);
                let Some(offset) = column.bloom_filter_offset() else {
                    continue;
                };
                has_filter = true;
                if let Ok(start) = u64::try_from(offset)
                    && let Some(length) = column.bloom_filter_length()
                    && length > 0
                {
                    let range = start..start + length as u64;
                    if length > PROBE_ABOVE_BYTES {
                        filters.large.push(range);
                    } else if covered && length as u64 <= room && small.is_none() {
                        small = Some(SmallFilter {
                            group: group_index,
                            column: index,
                            name,
                            range,
                        });
                    }
                }
            }
            if filters.large.len() == before {
                if let Some(f) = small {
                    room -= f.range.end - f.range.start;
                    filters.small.push(f);
                } else {
                    covered = false;
                    filters.small.clear();
                }
            }
            // Even after a gap, look for the first filter a scan under LIMIT can use.
            if probing.local_files && !covered && has_filter {
                filters.large.clear();
                break;
            }
        }
        if has_filter {
            probing.filtered();
        }
        // A mixed file needs a copy of the large groups for DataFusion. Bound
        // that allocation too, as many files can wait for reads at once.
        if !filters.small.is_empty()
            && !filters.large.is_empty()
            && metadata.memory_size() > PROBE_ABOVE_BYTES as usize
        {
            filters.small.clear();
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
    cached: Option<&'a CachedProbe>,
    local: bool,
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

    /// `range` of the file, read as a probe of the Bloom filter it is a piece of, if any.
    async fn read(&self, range: Range<u64>) -> ParquetResult<Bytes> {
        if let Some(bytes) = self.cached.and_then(|cached| cached(self.meta, &range)) {
            return Ok(bytes);
        }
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

impl AsyncFileReader for RecordingReader<'_> {
    fn get_bytes(&mut self, range: Range<u64>) -> BoxFuture<'_, ParquetResult<Bytes>> {
        async move {
            self.requested += 1;
            let bytes = self.read(range.clone()).await?;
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
            let read = if self.local {
                self.read_local(&ranges).await?
            } else {
                let reads = ranges.iter().map(|range| self.read(range.clone()));
                futures::future::try_join_all(reads).await?
            };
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
    cached_probe: Option<Arc<CachedProbe>>,
    /// Kept files checked with whole cached filters, less those dropped.
    small_kept: AtomicIsize,
    taken: AtomicUsize,
    probed: AtomicUsize,
    ruled_out: AtomicUsize,
    /// Local Bloom ranges in files ruled out, less those in files kept.
    useful_ranges: AtomicIsize,
    /// Sampled files with a Bloom filter that their scans test, even a small one.
    filtered: AtomicUsize,
}

impl Probing {
    pub(super) fn new(local_files: bool, cached_probe: Option<Arc<CachedProbe>>) -> Self {
        Self {
            local_files,
            cached_probe: if local_files { None } else { cached_probe },
            ..Self::default()
        }
    }

    fn small_probe(&self) -> Option<&CachedProbe> {
        self.cached_probe
            .as_deref()
            .filter(|_| self.small_kept.load(Ordering::Relaxed) < SMALL_FILTER_TRIAL)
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
    fn local_coverage_gaps_do_not_decide_for_pending_reads() {
        for pending in [false, true] {
            let probing = Probing::new(true, None);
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
            let probing = Probing::new(true, None);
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
        let probing = Probing::new(true, None);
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
