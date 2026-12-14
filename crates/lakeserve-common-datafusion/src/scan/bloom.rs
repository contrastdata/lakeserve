use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicIsize, AtomicUsize, Ordering};

use bytes::Bytes;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::parquet::bloom_filters_rule_out_file;
use datafusion::object_store::path::Path;
use datafusion::object_store::{GetOptions, GetRange, ObjectStore};
use datafusion::parquet::arrow::PARQUET_FIELD_ID_META_KEY;
use datafusion::parquet::arrow::arrow_reader::ArrowReaderOptions;
use datafusion::parquet::arrow::async_reader::AsyncFileReader;
use datafusion::parquet::errors::{ParquetError, Result as ParquetResult};
use datafusion::parquet::file::metadata::ParquetMetaData;
use datafusion::physical_expr::utils::Guarantee;
use datafusion_pruning::PruningPredicate;
use futures::FutureExt;
use futures::future::BoxFuture;

use super::MAX_PLANNED_FILES;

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
        let filters = self.probe_filters(metadata, probing);
        if filters.is_empty() {
            probing.finish(false, 0);
            return Some(vec![]);
        }
        let mut reader = RecordingReader {
            store: Arc::clone(store),
            location: file.object_meta.location.clone(),
            local: probing.local_files,
            filters,
            metadata: Arc::clone(metadata),
            requested: 0,
            read: vec![],
        };
        let ruled_out =
            bloom_filters_rule_out_file(&mut reader, metadata, &self.predicate, &self.file_schema)
                .await;
        probing.finish(ruled_out, reader.requested);
        (!ruled_out).then_some(reader.read)
    }

    /// The filters planning may probe, in file order. A scan can use even one filter, but
    /// planning can rule out the file only if it can probe at least one in every row group.
    /// For remote files a partial probe still warms the cache and supplies blocks to workers,
    /// avoiding a round trip when the scan opens the file.
    fn probe_filters(&self, metadata: &ParquetMetaData, probing: &Probing) -> Vec<Range<u64>> {
        // DataFusion's bloom_filters_rule_out_file leaves filters up to this size to the scan
        // (PROBE_ABOVE_BYTES in datasource-parquet). It also needs both offset and length.
        const PROBE_ABOVE_BYTES: i32 = 64 * 1024;

        let schema = metadata.file_metadata().schema_descr();
        let columns: Vec<usize> = (self.predicate.literal_guarantees().iter())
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
                    .and_then(|id| id.parse::<i32>().ok());
                (0..schema.num_columns()).find(|&index| {
                    let column = schema.column(index);
                    let info = column.self_type().get_basic_info();
                    column.path().parts().len() == 1
                        && match id {
                            Some(id) => info.has_id() && info.id() == id,
                            None => column.name() == field.name(),
                        }
                })
            })
            .collect();
        let mut filters = Vec::new();
        let mut has_filter = false;
        let mut covered = true;
        for group in metadata.row_groups() {
            let before = filters.len();
            for &index in &columns {
                let column = group.column(index);
                let Some(offset) = column.bloom_filter_offset() else {
                    continue;
                };
                has_filter = true;
                if let Ok(start) = u64::try_from(offset)
                    && let Some(length) = column.bloom_filter_length()
                    && length > PROBE_ABOVE_BYTES
                {
                    filters.push(start..start + length as u64);
                }
            }
            covered &= filters.len() > before;
            // Even after a gap, look for the first filter a scan under LIMIT can use.
            if probing.local_files && !covered && has_filter {
                filters.clear();
                break;
            }
        }
        if has_filter {
            probing.filtered();
        }
        filters.sort_unstable_by_key(|filter| filter.start);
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
struct RecordingReader {
    store: Arc<dyn ObjectStore>,
    location: Path,
    local: bool,
    metadata: Arc<ParquetMetaData>,
    /// The file's Bloom filters, in the order of the file.
    filters: Vec<Range<u64>>,
    /// Include failed reads in the cost even when there is nothing to pass to a scan.
    requested: usize,
    read: Vec<(Range<u64>, Bytes)>,
}

impl RecordingReader {
    /// LocalFiles reads a small batch in place. A cold page should wait for disk on a
    /// blocking thread so other files can be probed meanwhile. If the store itself
    /// yields (including a retry on the blocking pool), resume it on the async runtime.
    async fn read_local(&self, ranges: &[Range<u64>]) -> ParquetResult<Vec<Bytes>> {
        let store = Arc::clone(&self.store);
        let location = self.location.clone();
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
        let at = self
            .filters
            .partition_point(|filter| filter.start <= range.start);
        let within = (at.checked_sub(1).map(|at| &self.filters[at]))
            .filter(|filter| range.end <= filter.end)
            .map_or_else(|| range.clone(), Range::clone);
        let read = async {
            let result = self
                .store
                .get_opts(&self.location, probe(range, within))
                .await?;
            result.bytes().await
        };
        read.await.map_err(|e| ParquetError::External(Box::new(e)))
    }
}

impl AsyncFileReader for RecordingReader {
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
    taken: AtomicUsize,
    probed: AtomicUsize,
    ruled_out: AtomicUsize,
    /// Local Bloom ranges in files ruled out, less those in files kept.
    useful_ranges: AtomicIsize,
    /// Sampled files with a Bloom filter that their scans test, even a small one.
    filtered: AtomicUsize,
}

impl Probing {
    pub(super) fn new(local_files: bool) -> Self {
        Self {
            local_files,
            ..Self::default()
        }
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
            let probing = Probing::new(true);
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
            let probing = Probing::new(true);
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
        let probing = Probing::new(true);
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
