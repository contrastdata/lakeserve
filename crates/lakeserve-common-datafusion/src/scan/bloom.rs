use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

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
            return Some(vec![]);
        }
        let mut reader = RecordingReader {
            store: Arc::clone(store),
            location: file.object_meta.location.clone(),
            filters,
            metadata: Arc::clone(metadata),
            read: vec![],
        };
        let ruled_out =
            bloom_filters_rule_out_file(&mut reader, metadata, &self.predicate, &self.file_schema)
                .await;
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
    metadata: Arc<ParquetMetaData>,
    /// The file's Bloom filters, in the order of the file.
    filters: Vec<Range<u64>>,
    read: Vec<(Range<u64>, Bytes)>,
}

impl RecordingReader {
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
            let reads = ranges.iter().map(|range| self.read(range.clone()));
            let read = futures::future::try_join_all(reads).await?;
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

/// Planning stops probing once this many files were probed and fewer than half were ruled out:
/// the predicate is not selective on these files, and each probe is a request.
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

    /// Whether probing pays: fewer files probed than the sample, or at least half ruled out.
    pub(super) fn pays(&self) -> bool {
        let probed = self.probed.load(Ordering::Relaxed);
        let ruled_out = self.ruled_out.load(Ordering::Relaxed);
        probed < PROBE_SAMPLE_FILES || 2 * ruled_out >= probed
    }

    /// Counts a probe that kept its file.
    pub(super) fn keep(&self) {
        self.probed.fetch_add(1, Ordering::Relaxed);
    }

    /// Counts a probe that ruled its file out.
    pub(super) fn rule_out(&self) {
        self.ruled_out.fetch_add(1, Ordering::Relaxed);
        self.probed.fetch_add(1, Ordering::Relaxed);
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
    fn planning_stops_probing_files_that_are_not_ruled_out() {
        // A selective predicate keeps probing.
        let selective = Probing::default();
        for _ in 0..1000 {
            assert!(selective.take());
            selective.rule_out();
        }
        // One that rules out nothing stops after the sample.
        let unselective = Probing::default();
        let probed = (0..1000)
            .take_while(|_| {
                unselective.take() && {
                    unselective.keep();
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
        (0..2 * PROBE_SAMPLE_FILES).for_each(|_| probing.rule_out());
        assert!(probing.take());
        // Had they kept them, it would stop.
        let unselective = Probing::default();
        assert!((0..2 * PROBE_SAMPLE_FILES).all(|_| unselective.take()));
        (0..2 * PROBE_SAMPLE_FILES).for_each(|_| unselective.keep());
        assert!(!unselective.take());
    }
}
