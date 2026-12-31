//! Planning of Parquet scans: the row groups of each file, for splitting it, and for lookups the
//! files that their Bloom filters rule out; and the reader factory of a session's scans.

mod bloom;
mod buckets;
mod column_groups;
mod fetched;
mod filter_sample;
mod footer_facts;
mod frequencies;
mod groups_memo;
mod kept_parts;
mod metadata_reads;
mod ordering;
mod planned_reads;
mod reader;
mod row_group_bounds;
mod samples;
mod table;

use std::num::NonZeroUsize;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use bloom::Probing;
pub use bloom::{BloomPruning, ProbeRead};
pub use buckets::{FileBucket, FileBuckets, ScanBucketing, gcd, group_by_bucket, scan_bucketings};
use bytes::Bytes;
pub use column_groups::{ColumnGroupCount, ColumnGroupStatistics, wanted_column_groups};
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::common::runtime::JoinSet;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::parquet::metadata::DFParquetMetadata;
use datafusion::datasource::physical_plan::{
    FileGroup, FileScanConfig, FileScanConfigBuilder, ParquetSource,
};
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::cache::cache_manager::FileMetadataCache;
use datafusion::object_store::ObjectStore;
use datafusion::parquet::arrow::parquet_to_arrow_schema;
use datafusion::parquet::file::metadata::{PageIndexPolicy, ParquetMetaData};
use datafusion::physical_expr::LexOrdering;
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion_common::config::ConfigNonZeroUsize;
use datafusion_common::stats::Precision;
use datafusion_common::{DataFusionError, Result, ScalarValue, Statistics};
pub use fetched::{cached_footer, chunk_ranges, read_and_fetched};
pub use filter_sample::{
    FilterSample, FilterSampler, SampledColumn, is_sampled_type, position, scan_filter_sample,
};
pub use footer_facts::file_schema;
use footer_facts::footer_facts;
pub use frequencies::{ColumnFrequencies, FileRows, ValueFrequencies};
use futures::StreamExt;
pub(crate) use groups_memo::GroupsMemo;
pub use kept_parts::{KeptParts, Parts, PartsFor};
use metadata_reads::FooterHint;
pub use metadata_reads::{MetadataReads, page_index_range};
pub(crate) use metadata_reads::{footer_suffix, metadata_suffix};
pub use ordering::proven_file_ordering;
pub use planned_reads::PlannedReads;
pub use reader::{
    CachedBytes, CreateParquetReaderFactory, LocalParquetReaderFactory,
    ParquetReaderFactoryProvider, ProbeCache, ProbeCacheForStore, ScanBytes,
    file_metadata_cache_for, is_scoped_store_url, large_scan_reader_factory,
    parquet_reader_factory, planning_files_ahead, uncached_parquet_reader_factory,
};
pub use row_group_bounds::{ClusteredColumn, RowGroupBounds, ordinal};
pub use samples::{ColumnSamples, Sampling, sampled_column, sampled_columns};
pub use table::{ScanTable, scan_table};

use crate::schema_evolution::{StructFieldMatching, create_column_mapping};

/// The scan has removed an exact predicate. Every file must reach its reader with its
/// ParquetRowSelection, including when sent in a worker plan or a later work grant.
/// Without this mark the selection is an optional hint and the SQL filter remains.
#[derive(Debug, Clone, Copy, Default)]
pub struct RequiredRowSelection {
    /// How many bytes to read for the Parquet footer, optionally including the
    /// page indexes. The generic worker encoding drops per-file size hints.
    pub parquet_suffix: Option<usize>,
}

impl RequiredRowSelection {
    /// Limit the rows retained by one lookup and sent to any one worker. Split ranges of the
    /// same file share their selection. Charge packed bits without materializing their runs.
    pub const MAX_BYTES: usize = 2 << 20;

    pub fn bytes(rows: &datafusion::parquet::arrow::arrow_reader::RowSelection) -> usize {
        use datafusion::parquet::arrow::arrow_reader::RowSelector;

        match rows.as_mask() {
            Some(mask) => mask.len().div_ceil(8).next_multiple_of(64),
            None => rows.iter().count() * size_of::<RowSelector>(),
        }
    }
}

/// The place of a part among the parts that a scan reads one range of a file in, each by a plan
/// of the rows it reads: between them, the parts of a range read each row that the scan keeps of
/// the range once, so that a scan with all of them reads the range.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ScanPart {
    pub index: usize,
    /// The number of parts of the range.
    pub of: usize,
    /// Whether the scan is sure to read the others too, so that this one may read ahead for them:
    /// not with a dynamic filter, such as a top-N's, which rules out more of them the longer the
    /// query runs.
    pub together: bool,
}

/// Marks the files of a scan whose unstarted files move between the workers that run its stage
/// while they run it (a steered scan): which files a worker reads is decided as it runs, so its
/// scan has no fingerprint by its files, and nothing is kept or taken by them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Steered {
    /// The scan's id in its query.
    pub scan: u32,
    /// The index of the task among the scan's tasks.
    pub task: u32,
}

/// The steered scan whose files `config` holds, if it is one: see [`Steered`].
pub fn steered(config: &FileScanConfig) -> Option<Steered> {
    config
        .file_groups
        .iter()
        .flat_map(|group| group.iter())
        .find_map(|file| file.extensions.get::<Steered>().copied())
}

/// Marks the units that join pruning kept of a scan it pruned, with what the scan decoded before:
/// placement then decides how widely to place the query on the work the joins above the scan
/// see, which the join's own filter would have cut to the same rows, rather than on the
/// survivors alone. The units are read whole, as without the mark.
#[derive(Debug, Clone, Copy)]
pub struct JoinPruned {
    /// The bytes a worker would decode to scan the whole scan before pruning.
    pub bytes_before: u64,
    /// Whether stages weigh the scan by those bytes when deciding whether every worker of one
    /// reads it whole (`join_pruning_replicate_by_bytes_before`).
    pub replicate_by_before: bool,
}

/// The table columns `scan` reads, for its output or its predicate; `None` if it outputs them all.
pub fn read_columns(scan: &FileScanConfig) -> Option<Vec<String>> {
    let projection = scan.file_source.projection()?;
    let predicate = scan.file_source.filter();
    let mut columns: Vec<String> = projection
        .expr_iter()
        .chain(predicate)
        .flat_map(|expr| collect_columns(&expr))
        .map(|column| column.name().to_string())
        .collect();
    columns.sort_unstable();
    columns.dedup();
    Some(columns)
}

/// The file scan configuration and Parquet source of `plan`, if it is a Parquet scan.
pub fn parquet_scan(plan: &Arc<dyn ExecutionPlan>) -> Option<(&FileScanConfig, &ParquetSource)> {
    plan.downcast_ref::<DataSourceExec>()?
        .downcast_to_file_source::<ParquetSource>()
}

/// Bounds of every value of a data file's columns, in the columns of the scan's table schema:
/// each column's minimum and maximum hold for every row of the file, whatever precision the
/// statistics claim, as Iceberg's metrics do (truncated string bounds are still lower and upper
/// bounds, and deletes only remove rows). Planning attaches them so that a join's keys can rule
/// a file, or any unit of it, out before it is read; units cut from the file keep them.
#[derive(Debug, Clone)]
pub struct FileBounds(pub Arc<Statistics>);

/// Bounds of every value of `column` in `unit`: Iceberg's file bounds, or exact statistics.
pub fn unit_bounds(unit: &PartitionedFile, column: usize) -> Option<(&ScalarValue, &ScalarValue)> {
    if let Some(FileBounds(statistics)) = unit.extensions.get::<FileBounds>() {
        let column = statistics.column_statistics.get(column)?;
        return Some((column.min_value.get_value()?, column.max_value.get_value()?));
    }
    let column = unit.statistics.as_deref()?.column_statistics.get(column)?;
    match (&column.min_value, &column.max_value) {
        (Precision::Exact(min), Precision::Exact(max)) => Some((min, max)),
        _ => None,
    }
}

/// Whether the bounds of `column` of `units` can tell some units from others: some unit's range
/// is narrower than nine tenths of the range of all of them (or, for values without a distance,
/// narrower at all). Units that each span the whole range hold any key a build within the range
/// may have: a key set rules none out, and evaluating the build first would be work for nothing.
pub fn bounds_tell_units_apart(units: &[&PartitionedFile], column: usize) -> bool {
    let bounds: Vec<(&ScalarValue, &ScalarValue)> = units
        .iter()
        .filter_map(|unit| unit_bounds(unit, column))
        .filter(|(lo, hi)| !lo.is_null() && !hi.is_null())
        .collect();
    let mut lowest: Option<&ScalarValue> = None;
    let mut highest: Option<&ScalarValue> = None;
    for (lo, hi) in &bounds {
        if lowest.is_none_or(|l| (*lo).partial_cmp(l).is_some_and(|o| o.is_lt())) {
            lowest = Some(lo);
        }
        if highest.is_none_or(|h| (*hi).partial_cmp(h).is_some_and(|o| o.is_gt())) {
            highest = Some(hi);
        }
    }
    let (Some(lowest), Some(highest)) = (lowest, highest) else {
        return false;
    };
    let whole = highest.distance(lowest);
    bounds
        .iter()
        .any(|(lo, hi)| match (whole, hi.distance(lo)) {
            (Some(whole), Some(width)) => (width as u128) * 10 < (whole as u128) * 9,
            _ => {
                lo.partial_cmp(&lowest).is_some_and(|o| o.is_gt())
                    || hi.partial_cmp(&highest).is_some_and(|o| o.is_lt())
            }
        })
}

/// The rows of a Parquet data page as writers cut pages by default: the page row count limit of
/// parquet-java (and so Iceberg's and Spark's writers) and of arrow-rs.
const PAGE_ROWS: u128 = 20_000;

/// The rows of `unit`, from Iceberg's file statistics or its own.
fn unit_rows(unit: &PartitionedFile) -> Option<usize> {
    if let Some(FileBounds(statistics)) = unit.extensions.get::<FileBounds>() {
        return statistics.num_rows.get_value().copied();
    }
    unit.statistics.as_deref()?.num_rows.get_value().copied()
}

/// The fewest values of `column` that the bounds of a page of some unit of `units` likely span,
/// as [`KeySummary`](datafusion_common::key_summary::KeySummary) counts gaps: each unit's range
/// shared evenly by its pages of [`PAGE_ROWS`] rows, at least one value. A page
/// fits only in a gap between the keys of a join at least as wide as its range, so a summary of
/// the keys that keeps narrower gaps prunes no more. Units without bounds, which nothing prunes,
/// do not count; `None` if a unit with bounds has no rows known or its values have no distance
/// (strings), or no unit has bounds.
pub fn narrowest_page_span(units: &[&PartitionedFile], column: usize) -> Option<u64> {
    let mut narrowest: Option<u128> = None;
    for unit in units {
        let Some((lo, hi)) = unit_bounds(unit, column) else {
            continue;
        };
        if lo.is_null() || hi.is_null() {
            continue;
        }
        let values = datafusion_common::key_summary::ordinal_distance(lo, hi)?.saturating_add(1);
        let rows = u128::try_from(unit_rows(unit)?).ok()?.max(1);
        let span = (values.saturating_mul(PAGE_ROWS.min(rows)) / rows).max(1);
        narrowest = Some(narrowest.map_or(span, |narrowest| narrowest.min(span)));
    }
    narrowest.map(|span| u64::try_from(span).unwrap_or(u64::MAX))
}

/// The statistics of a row group that a scan reads as a file range of its own, for estimates:
/// its rows, and the bounds of the file it is part of. The range has no file statistics, with
/// which the Parquet reader would prune it again by the bounds planning pruned the file by.
#[derive(Debug)]
pub struct RowGroupStatistics(pub Arc<Statistics>);

/// The field IDs of the top-level columns a data file's footer holds, attached by planning: a
/// value that a file lacks the column of, such as an identity partition value, need not be
/// supplied to a file that has it.
#[derive(Debug, Clone)]
pub struct FileFieldIds(Arc<[i32]>);

impl FileFieldIds {
    pub fn new(ids: impl IntoIterator<Item = i32>) -> Self {
        let mut ids: Vec<i32> = ids.into_iter().collect();
        ids.sort_unstable();
        ids.dedup();
        Self(ids.into())
    }

    fn of(metadata: &ParquetMetaData) -> Self {
        let schema = metadata.file_metadata().schema_descr();
        Self::new(
            schema
                .root_schema()
                .get_fields()
                .iter()
                .map(|field| field.get_basic_info())
                .filter(|info| info.has_id())
                .map(|info| info.id()),
        )
    }

    /// Whether the file holds a top-level column of field ID `id`.
    pub fn contains(&self, id: i32) -> bool {
        self.0.binary_search(&id).is_ok()
    }
}

/// Marks a unit cut from a file whose statistics carry the file's bounds only because its scan
/// prunes by bounds as files open (`ParquetSource::with_statistics_bounds`); a scan that does not
/// gives such a unit no statistics.
#[derive(Debug, Clone, Copy)]
pub struct StatisticsForBounds;

/// `plan`, a Parquet scan that prunes by bounds as files open, as one that does not: its source
/// without [`ParquetSource::with_statistics_bounds`], and its units cut from files without the
/// statistics they carry only for it ([`StatisticsForBounds`]). `None` for any other plan.
pub fn without_statistics_bounds(plan: &Arc<dyn ExecutionPlan>) -> Option<Arc<dyn ExecutionPlan>> {
    let (config, source) = parquet_scan(plan)?;
    if !source.statistics_bounds() {
        return None;
    }
    let groups = config
        .file_groups
        .iter()
        .map(|group| {
            group
                .iter()
                .map(|unit| {
                    let mut unit = unit.clone();
                    if unit.extensions.get::<StatisticsForBounds>().is_some() {
                        unit.statistics = None;
                    }
                    unit
                })
                .collect()
        })
        .collect();
    let config = FileScanConfigBuilder::from(config.clone())
        .with_source(Arc::new(source.clone().with_statistics_bounds(false)))
        .with_file_groups(groups)
        .build();
    Some(DataSourceExec::from_data_source(config) as Arc<dyn ExecutionPlan>)
}

/// The row groups of a file, attached by planning so that splits follow row-group boundaries.
#[derive(Debug, Clone)]
pub struct ParquetScanMetadata {
    pub row_groups: Vec<ParquetRowGroup>,
    /// If every column chunk of the file has an offset index, by which a read of a few rows
    /// reads the pages that hold them rather than the chunks: the pages of each top-level column
    /// of each row group, in the order of [`ParquetRowGroup::column_sizes`].
    pub pages: Option<Vec<Vec<ColumnPages>>>,
    /// The scan's top-level column names, in the order of [`ParquetRowGroup::column_sizes`],
    /// which the files of a scan share.
    pub columns: Arc<[String]>,
}

/// The pages of a top-level column in a row group, as the footer tells of them.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ColumnPages {
    /// The compressed bytes of its dictionary pages, which a read of any of its rows reads.
    pub dictionary_bytes: u64,
    /// About how many data pages it has, or fewer: those of its leaf column with the most.
    pub data_pages: u64,
}

/// The bytes that an offset index takes for a data page of a column of strings: its offset, size,
/// first row and unencoded bytes. An entry of another column takes fewer.
const OFFSET_INDEX_ENTRY_BYTES: u64 = 17;

impl ParquetScanMetadata {
    /// The pages of the top-level columns `read` in row group `index`, if the file has an offset
    /// index: the bytes of all their dictionaries, and the data pages of the column with the most.
    pub fn column_pages(&self, index: usize, read: &[&str]) -> Option<ColumnPages> {
        let pages = self.pages.as_ref()?.get(index)?;
        Some(
            self.columns
                .iter()
                .zip(pages)
                .filter(|(column, _)| read.contains(&column.as_str()))
                .fold(ColumnPages::default(), |all, (_, pages)| ColumnPages {
                    dictionary_bytes: all.dictionary_bytes + pages.dictionary_bytes,
                    data_pages: all.data_pages.max(pages.data_pages),
                }),
        )
    }

    /// The compressed bytes of row group `index` that reading the top-level columns `read`
    /// decodes; all of them if `read` is `None`.
    pub fn read_bytes(&self, index: usize, read: Option<&[&str]>) -> u64 {
        let group = &self.row_groups[index];
        let Some(read) = read else {
            return group.compressed_size;
        };
        self.columns
            .iter()
            .zip(&group.column_sizes)
            .filter(|(column, _)| read.contains(&column.as_str()))
            .map(|(_, size)| size)
            .sum()
    }
}

#[derive(Debug, Clone)]
pub struct ParquetRowGroup {
    /// The first column's dictionary/data page offset, as used by Parquet range pruning.
    pub offset: i64,
    pub compressed_size: u64,
    pub num_rows: u64,
    /// The compressed bytes of each top-level column.
    pub column_sizes: Vec<u64>,
}

/// A lookup that probing narrowed to at most this many files keeps what planning read of them, for
/// its scans to start from: see [`PlannedReads`].
pub const MAX_PLANNED_FILES: usize = 64;

/// Optional work and schema information for planning a set of Parquet files.
#[derive(Default)]
pub struct ParquetPlanning<'a> {
    pub bloom_pruning: Option<&'a BloomPruning>,
    /// Local files need no remote prefetch of Bloom blocks when a probe cannot drop the file.
    pub local_files: bool,
    /// Reads of this store that planning can make without a disk or network wait.
    pub probe_cache: Option<Arc<dyn ProbeCache>>,
    pub sampling: Option<Sampling>,
    pub field_id_schema: Option<SchemaRef>,
    pub index_hints: IndexHints,
    /// Whether the scan answers a filtered limit, whose streams stop once they find its rows:
    /// planning reads the footers of a first wave of files only, and of the rest only if
    /// the wave has Bloom filters the scan can use.
    pub limited: bool,
    /// Whether the process that plans the files reads them too: it finds what planning read in its
    /// caches, and the files carry no [`PlannedReads`] for workers.
    pub one_process: bool,
}

/// What per-file size hints cover, and when planning reads the page indexes they cover.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum IndexHints {
    /// The hints cover the footer alone.
    #[default]
    Absent,
    /// The hints cover the footer and page index, which planning reads together.
    Read,
    /// The hints cover the footer and page index, but planning reads the footer alone: the
    /// file may be ruled out before its page index is needed.
    Defer,
}

/// Files a planning task takes at least: a table with fewer is planned on one task, as spawning
/// more would cost more than it saves.
const MIN_FILES_PER_TASK: usize = 128;

/// Plans the files of a Parquet scan: drops the files whose Bloom filters rule out
/// `bloom_pruning`, and attaches to each kept file its row groups ([`ParquetScanMetadata`]),
/// for a lookup probing narrowed what planning read of it ([`PlannedReads`]), and to a few files
/// the samples of `sampling` ([`ColumnSamples`]). When a reader matches by field ID,
/// `field_id_schema` is its logical file schema for projected byte estimates.
///
/// Footers come from the metadata cache the scan readers use. Planning thousands of files is CPU
/// work once their footers are cached, so large tables are planned on several tasks, which take
/// files from one queue with `concurrency` files in flight in all.
pub async fn plan_parquet_files(
    file_groups: Vec<FileGroup>,
    store: &Arc<dyn ObjectStore>,
    metadata_cache: &Arc<FileMetadataCache>,
    metadata_size_hint: Option<usize>,
    concurrency: ConfigNonZeroUsize,
    options: ParquetPlanning<'_>,
) -> Result<Vec<FileGroup>> {
    let planned = plan_parquet_groups(
        file_groups,
        store,
        metadata_cache,
        metadata_size_hint,
        concurrency,
        options,
    );
    Ok(planned.await?.groups)
}

/// The files of a Parquet scan as [`plan_parquet_groups`] planned them.
pub struct PlannedGroups {
    pub groups: Vec<FileGroup>,
    /// Whether planning the same files again would plan them alike: files are immutable, planning
    /// read the footer of every one and each sample it took, and probing their Bloom filters
    /// would leave the same files again.
    pub repeatable: bool,
}

/// Plans the files of a Parquet scan as [`plan_parquet_files`] does, and tells whether planning
/// them again would give the same.
pub async fn plan_parquet_groups(
    file_groups: Vec<FileGroup>,
    store: &Arc<dyn ObjectStore>,
    metadata_cache: &Arc<FileMetadataCache>,
    metadata_size_hint: Option<usize>,
    concurrency: ConfigNonZeroUsize,
    options: ParquetPlanning<'_>,
) -> Result<PlannedGroups> {
    let ParquetPlanning {
        bloom_pruning,
        local_files,
        probe_cache,
        sampling,
        field_id_schema,
        index_hints,
        limited,
        one_process,
    } = options;
    let (files, statistics): (Vec<_>, Vec<_>) = file_groups
        .into_iter()
        .map(|group| {
            let statistics = group.statistics().cloned();
            (group.into_inner(), statistics)
        })
        .unzip();
    let sizes = files.iter().map(Vec::len).collect::<Vec<_>>();
    let files = Arc::new(files.into_iter().flatten().collect::<Vec<_>>());
    let concurrency = concurrency.get().min(files.len()).max(1);

    // Bound speculative index decoding to a lookup whose survivors can
    // all use planned reads, even if no file is eliminated.
    let keep_indexes = files.len() <= MAX_PLANNED_FILES
        && probe_cache.is_some()
        && metadata_cache.cache_limit() > 0;
    let mut probing = Probing::new(local_files, concurrency, probe_cache);
    if keep_indexes {
        probing.index_cache = Some(Arc::clone(metadata_cache));
    }
    let planner = Arc::new(FilePlanner {
        store: Arc::clone(store),
        metadata_store: Arc::new(MetadataReads::new(Arc::clone(store))),
        metadata_cache: Arc::clone(metadata_cache),
        metadata_size_hint,
        footer_hint: FooterHint::new(metadata_size_hint),
        bloom_pruning: bloom_pruning.cloned(),
        probing,
        sampling,
        schema_columns: field_id_schema.as_ref().map_or_else(
            || Arc::from(Vec::new()),
            |schema| schema.fields().iter().map(|f| f.name().clone()).collect(),
        ),
        field_id_schema,
        index_hints,
        page_index: false,
        one_process,
    });
    let mut plans = match limited {
        true => planner.plan_limited(&files, concurrency).await?,
        false => planner.plan_files(&files, concurrency).await?,
    };
    if planner.bloom_pruning.is_some() {
        log::debug!(
            "planning ruled out {} of {} files by their Bloom filters",
            planner.probing.ruled_out(),
            files.len()
        );
    }
    let files = Arc::unwrap_or_clone(files);
    let planned = planner.planned_reads(&files, &mut plans, concurrency).await;
    let (samples, sampled) = planner.samples(&files, &plans).await;
    let count = files.len();
    let unplanned = plans.iter().any(|plan| matches!(plan, FilePlan::Unplanned));
    Ok(PlannedGroups {
        repeatable: sampled && !unplanned && planner.probing.repeatable(count),
        groups: regroup(files, &sizes, statistics, plans, planned, samples),
    })
}

/// Plans the files of a Parquet scan one at a time, as they become known, as
/// [`plan_parquet_files`] plans a list of them: a scan whose files arrive while it runs plans each
/// as it arrives, with the footer reads of many in flight, so the reads its streams make next find
/// the footers cached.
pub struct ArrivingFilePlanner {
    planner: FilePlanner,
}

impl ArrivingFilePlanner {
    /// A planner of files of `store` that keeps their footers in `metadata_cache`, where the
    /// scan's readers find them, with their page indexes if `page_index`; with
    /// `field_id_schema`, the scan's file schema, it attaches the row groups of each file.
    pub fn new(
        store: Arc<dyn ObjectStore>,
        metadata_cache: Arc<FileMetadataCache>,
        metadata_size_hint: Option<usize>,
        field_id_schema: Option<SchemaRef>,
        page_index: bool,
    ) -> Self {
        Self {
            planner: FilePlanner {
                metadata_store: Arc::new(MetadataReads::new(Arc::clone(&store))),
                store,
                metadata_cache,
                metadata_size_hint,
                footer_hint: FooterHint::new(metadata_size_hint),
                bloom_pruning: None,
                probing: Probing::default(),
                sampling: None,
                schema_columns: field_id_schema.as_ref().map_or_else(
                    || Arc::from(Vec::new()),
                    |schema| schema.fields().iter().map(|f| f.name().clone()).collect(),
                ),
                field_id_schema,
                index_hints: IndexHints::Absent,
                page_index,
                one_process: false,
            },
        }
    }

    /// Whether the footer of `file` is in the cache that the scan's readers read it from, which
    /// leaves nothing for planning to fetch ahead of them.
    pub fn footer_cached(&self, file: &PartitionedFile) -> bool {
        self.planner
            .metadata_cache
            .get(&file.object_meta.location)
            .is_some_and(|entry| entry.is_valid_for(&file.object_meta))
    }

    /// `file` with what planning attaches to it.
    pub async fn plan(&self, file: PartitionedFile) -> Result<Option<PartitionedFile>> {
        let plan = self.planner.plan_file(&file).await?;
        Ok(planned_file(file, plan, None, None))
    }
}

/// `file` with what planning learned of it, `None` if planning ruled it out.
fn planned_file(
    mut file: PartitionedFile,
    plan: FilePlan,
    planned: Option<PlannedReads>,
    samples: Option<ColumnSamples>,
) -> Option<PartitionedFile> {
    // A file left to its scan keeps nothing of planning.
    if matches!(plan, FilePlan::Unplanned) {
        return Some(file);
    }
    let FilePlan::Kept {
        metadata,
        ordering,
        bounds,
        field_ids,
        suffix,
        worker_footer,
        ..
    } = plan
    else {
        return None;
    };
    if let Some(ordering) = ordering {
        file.ordering = Some(*ordering);
    }
    // Its scan reads its footer and page index in one request.
    if let Some(suffix) = suffix {
        file.metadata_size_hint = Some(suffix.get());
    }
    // A worker without a per-file hint reads eight bytes for the length,
    // then the footer. Give it the length we learned while planning, without
    // making a narrow projection prefetch every column's page index.
    if let Some(footer) = worker_footer
        && let Some(required) = file.extensions.get::<RequiredRowSelection>()
        && required.parquet_suffix.is_none()
    {
        file.extensions.insert(RequiredRowSelection {
            parquet_suffix: Some(footer.get()),
        });
    }
    if let Some(metadata) = metadata {
        file.extensions.insert(metadata);
    }
    if let Some(bounds) = bounds {
        file.extensions.insert(bounds);
    }
    file.extensions.insert(field_ids);
    if let Some(planned) = planned {
        file.extensions.insert(planned);
    }
    if let Some(samples) = samples {
        file.extensions.insert(samples);
    }
    Some(file)
}

/// The planned `files` in their groups of `sizes` files, without those ruled out, each file with
/// what planning attaches to it.
fn regroup(
    files: Vec<PartitionedFile>,
    sizes: &[usize],
    statistics: Vec<Option<Arc<Statistics>>>,
    plans: Vec<FilePlan>,
    planned: Vec<Option<PlannedReads>>,
    samples: Vec<Option<ColumnSamples>>,
) -> Vec<FileGroup> {
    let mut files = files.into_iter().zip(plans).zip(planned).zip(samples);
    sizes
        .iter()
        .zip(statistics)
        .map(|(&size, statistics)| {
            let files = files
                .by_ref()
                .take(size)
                // A group whose files were all ruled out stays, as a partition without rows.
                .filter_map(|(((file, plan), planned), samples)| {
                    planned_file(file, plan, planned, samples)
                })
                .collect::<Vec<_>>();
            let mut group = FileGroup::new(files);
            // A group's statistics count the files planning dropped.
            if let Some(statistics) = statistics.filter(|_| group.len() == size) {
                group = group.with_statistics(statistics);
            }
            group
        })
        .collect()
}

/// What planning learned of a file.
enum FilePlan {
    /// Its Bloom filters rule out the predicate.
    RuledOut,
    /// Planning left it to its scan, which reads its footer if a stream gets to it.
    Unplanned,
    Kept {
        metadata: Option<ParquetScanMetadata>,
        /// The order of its rows that its footer proves (see [`proven_file_ordering`]).
        ordering: Option<Box<LexOrdering>>,
        /// The bounds of its clustered integer columns in each row group.
        bounds: Option<RowGroupBounds>,
        field_ids: FileFieldIds,
        /// The bytes at the end of the file that hold its footer and page index.
        suffix: Option<NonZeroUsize>,
        /// The footer alone for a worker that has no page index hint.
        worker_footer: Option<NonZeroUsize>,
        /// What probing its Bloom filters read, if they were probed.
        probed: Option<Vec<(Range<u64>, Bytes)>>,
    },
}

/// The physical root index read for each logical Iceberg field.
pub fn physical_columns(
    metadata: &ParquetMetaData,
    logical: &Schema,
) -> Result<Vec<Option<usize>>> {
    let file = metadata.file_metadata();
    let physical = parquet_to_arrow_schema(file.schema_descr(), file.key_value_metadata())?;
    create_column_mapping(logical, &physical, StructFieldMatching::FieldId)
        .map(|(columns, _)| columns)
}

/// The row groups of a file's footer `metadata`, with the sizes of its top-level columns.
fn scan_metadata(
    metadata: &ParquetMetaData,
    field_id_schema: Option<(&Schema, &Arc<[String]>)>,
) -> Option<ParquetScanMetadata> {
    let schema = metadata.file_metadata().schema_descr();
    let file_columns: Vec<String> = schema
        .root_schema()
        .get_fields()
        .iter()
        .map(|field| field.name().to_string())
        .collect();
    // Use the reader's own ID and historical alias matching. A missing logical field
    // reads its default without opening any column chunk.
    let mapping = field_id_schema
        .map(|(logical, _)| physical_columns(metadata, logical))
        .transpose()
        .ok()?;
    let n_file_columns = file_columns.len();
    let columns = match field_id_schema {
        Some((_, columns)) => Arc::clone(columns),
        None => file_columns.into(),
    };
    let row_groups = metadata
        .row_groups()
        .iter()
        .map(|group| {
            let column = group.columns().first()?;
            let mut column_sizes = vec![0; n_file_columns];
            for (leaf, chunk) in group.columns().iter().enumerate() {
                column_sizes[schema.get_column_root_idx(leaf)] +=
                    u64::try_from(chunk.compressed_size()).ok()?;
            }
            let column_sizes = match &mapping {
                Some(indices) => indices
                    .iter()
                    .map(|i| i.map_or(0, |i| column_sizes[i]))
                    .collect(),
                None => column_sizes,
            };
            Some(ParquetRowGroup {
                offset: column
                    .dictionary_page_offset()
                    .unwrap_or_else(|| column.data_page_offset()),
                compressed_size: u64::try_from(group.compressed_size()).ok()?,
                num_rows: u64::try_from(group.num_rows()).ok()?,
                column_sizes,
            })
        })
        .collect::<Option<Vec<_>>>()?;
    let offset_index = metadata.row_groups().iter().all(|group| {
        group
            .columns()
            .iter()
            .all(|chunk| chunk.offset_index_offset().is_some())
    });
    let pages = offset_index.then(|| {
        metadata
            .row_groups()
            .iter()
            .map(|group| {
                let mut pages = vec![ColumnPages::default(); n_file_columns];
                for (leaf, chunk) in group.columns().iter().enumerate() {
                    let column = &mut pages[schema.get_column_root_idx(leaf)];
                    // The dictionary page comes first, up to the first data page.
                    if let Some(dictionary) = chunk.dictionary_page_offset() {
                        column.dictionary_bytes +=
                            u64::try_from(chunk.data_page_offset() - dictionary).unwrap_or(0);
                    }
                    let index = chunk.offset_index_length().unwrap_or(0);
                    column.data_pages = column
                        .data_pages
                        .max(u64::try_from(index).unwrap_or(0) / OFFSET_INDEX_ENTRY_BYTES);
                }
                match &mapping {
                    Some(indices) => indices
                        .iter()
                        .map(|i| i.map_or_else(ColumnPages::default, |i| pages[i]))
                        .collect(),
                    None => pages,
                }
            })
            .collect()
    });
    Some(ParquetScanMetadata {
        row_groups,
        pages,
        columns,
    })
}

/// What planning a table's files shares: where they are read from, and the Bloom filter probing.
struct FilePlanner {
    store: Arc<dyn ObjectStore>,
    /// The store, whose reads of metadata are probes.
    metadata_store: Arc<dyn ObjectStore>,
    metadata_cache: Arc<FileMetadataCache>,
    metadata_size_hint: Option<usize>,
    /// The hint of the footers that planning reads, which learns from them.
    footer_hint: FooterHint,
    bloom_pruning: Option<BloomPruning>,
    probing: Probing,
    sampling: Option<Sampling>,
    field_id_schema: Option<SchemaRef>,
    /// The top-level column names of `field_id_schema`, which the files' row groups share.
    schema_columns: Arc<[String]>,
    index_hints: IndexHints,
    /// Whether planning reads each file's page index with its footer, for a scan that prunes
    /// pages by it: the scan then finds both cached, rather than read the index as it opens
    /// the file.
    page_index: bool,
    /// See [`ParquetPlanning::one_process`].
    one_process: bool,
}

impl FilePlanner {
    /// Plans `files`, in their order, on as many tasks as the table and the runtime allow.
    /// Plans the files of a filtered limit: a first wave, of the files that Bloom probing
    /// samples if it probes, else of those that planning samples; the rest only if the wave's
    /// files have Bloom filters that the predicate tests. A limit that its streams meet in a few
    /// files then reads few footers, as Spark's take scans one partition before more and Trino
    /// enumerates splits as its scans ask for them. A lookup that Bloom filters rule files out
    /// of is planned whole: its footers, and with them the filters of small files that probing
    /// leaves to the scans, are read at once rather than as its streams reach each file.
    async fn plan_limited(
        self: &Arc<Self>,
        files: &Arc<Vec<PartitionedFile>>,
        concurrency: usize,
    ) -> Result<Vec<FilePlan>> {
        let wave = match self.bloom_pruning {
            Some(_) => bloom::PROBE_SAMPLE_FILES,
            None => samples::SAMPLED_FILES,
        }
        .min(files.len());
        if wave == files.len() {
            return self.plan_files(files, concurrency).await;
        }
        let first = Arc::new(files[..wave].to_vec());
        let mut plans = self.plan_files(&first, concurrency).await?;
        let rest = Arc::new(files[wave..].to_vec());
        if self.probing.any_filtered() {
            plans.extend(self.plan_files(&rest, concurrency).await?);
        } else {
            plans.extend(rest.iter().map(|_| FilePlan::Unplanned));
        }
        Ok(plans)
    }

    async fn plan_files(
        self: &Arc<Self>,
        files: &Arc<Vec<PartitionedFile>>,
        concurrency: usize,
    ) -> Result<Vec<FilePlan>> {
        let tasks = tokio::runtime::Handle::try_current()
            .map_or(1, |runtime| runtime.metrics().num_workers())
            .min(files.len() / MIN_FILES_PER_TASK)
            .min(concurrency)
            .max(1);
        let next = Arc::new(AtomicUsize::new(0));
        let mut plans = if tasks == 1 {
            Self::plan_queued(Arc::clone(self), Arc::clone(files), next, concurrency).await?
        } else {
            let mut set = JoinSet::new();
            for task in 0..tasks {
                let slots = concurrency / tasks + usize::from(task < concurrency % tasks);
                set.spawn(Self::plan_queued(
                    Arc::clone(self),
                    Arc::clone(files),
                    Arc::clone(&next),
                    slots,
                ));
            }
            let mut plans = Vec::with_capacity(files.len());
            while let Some(planned) = set.join_next().await {
                plans.extend(planned.map_err(|e| DataFusionError::ExecutionJoin(Box::new(e)))??);
            }
            plans
        };
        // The queue hands out each index once.
        plans.sort_unstable_by_key(|(index, _)| *index);
        Ok(plans.into_iter().map(|(_, plan)| plan).collect())
    }

    /// Plans files from the queue that `next` indexes, `slots` at a time, with their indexes.
    async fn plan_queued(
        self: Arc<Self>,
        files: Arc<Vec<PartitionedFile>>,
        next: Arc<AtomicUsize>,
        slots: usize,
    ) -> Result<Vec<(usize, FilePlan)>> {
        let loops = (0..slots).map(|_| async {
            let mut planned = vec![];
            loop {
                let index = next.fetch_add(1, Ordering::Relaxed);
                let Some(file) = files.get(index) else {
                    return Ok::<_, DataFusionError>(planned);
                };
                planned.push((index, self.plan_file(file).await?));
                // With footers cached, planning a file need not wait for anything.
                tokio::task::coop::consume_budget().await;
            }
        });
        Ok(futures::future::try_join_all(loops)
            .await?
            .into_iter()
            .flatten()
            .collect())
    }

    async fn plan_file(&self, file: &PartitionedFile) -> Result<FilePlan> {
        // Failure to read an optional index still permits planning.
        let indexed = self.page_index
            || (self.index_hints == IndexHints::Read && file.metadata_size_hint.is_some());
        let metadata = if indexed {
            match self.metadata(file, PageIndexPolicy::Optional).await {
                Ok(metadata) => metadata,
                Err(_) => self.metadata(file, PageIndexPolicy::Skip).await?,
            }
        } else {
            self.metadata(file, PageIndexPolicy::Skip).await?
        };
        let mut probed = None;
        if let Some(pruning) = &self.bloom_pruning
            && self.probing.take()
        {
            let Some(reads) = pruning
                .probe(&self.store, file, &metadata, &self.probing)
                .await
            else {
                return Ok(FilePlan::RuledOut);
            };
            probed = Some(reads);
        }
        let facts = footer_facts(&metadata, file.object_meta.size);
        // The order the footer proves of a file of a table whose columns the planner maps by
        // field ID; a listing table's files get theirs with their statistics.
        let ordering = match &self.field_id_schema {
            Some(schema) if file.ordering.is_none() => proven_file_ordering(&metadata, schema)
                .unwrap_or_else(|error| {
                    log::debug!("no ordering for {}: {error}", file.object_meta.location);
                    None
                })
                .map(Box::new),
            _ => None,
        };
        let logical = self
            .field_id_schema
            .as_deref()
            .map(|schema| (schema, &self.schema_columns));
        let bounds = facts.clustered.as_ref().and_then(|clustered| {
            row_group_bounds::row_group_bounds(clustered, &metadata, logical)
        });
        let metadata = match logical {
            Some(logical) => scan_metadata(&metadata, Some(logical)),
            None => facts.scan_metadata.clone(),
        };
        Ok(FilePlan::Kept {
            metadata,
            ordering,
            bounds,
            field_ids: facts.field_ids.clone(),
            suffix: facts
                .metadata_suffix
                .and_then(|suffix| usize::try_from(suffix).ok())
                .and_then(NonZeroUsize::new),
            worker_footer: facts
                .footer_suffix
                .zip(self.metadata_size_hint)
                .filter(|(n, limit)| {
                    (8..=datafusion::object_store::OBJECT_STORE_COALESCE_DEFAULT).contains(n)
                        && *n <= *limit as u64
                })
                .and_then(|(n, _)| NonZeroUsize::new(n as usize)),
            probed,
        })
    }

    /// What planning read of each file, for a lookup that probing narrowed to at most
    /// [`MAX_PLANNED_FILES`] files: every file probed, few kept. Their footers are read again
    /// with the page index, which their scans read next; a file whose page index cannot be read
    /// is left to its scan. Where this process scans them, reading them leaves them in its caches.
    async fn planned_reads(
        &self,
        files: &[PartitionedFile],
        plans: &mut [FilePlan],
        concurrency: usize,
    ) -> Vec<Option<PlannedReads>> {
        let mut planned = (0..files.len()).map(|_| None).collect::<Vec<_>>();
        let probed = plans
            .iter_mut()
            .enumerate()
            .filter_map(|(index, plan)| match plan {
                FilePlan::Kept { probed, .. } => probed.take().map(|reads| (index, reads)),
                FilePlan::RuledOut | FilePlan::Unplanned => None,
            });
        let probed = probed.collect::<Vec<_>>();
        if self.probing.probed() < files.len() || probed.len() > MAX_PLANNED_FILES {
            return planned;
        }
        let read = futures::stream::iter(probed)
            .map(|(index, reads)| async move {
                let metadata = self
                    .metadata(&files[index], PageIndexPolicy::Optional)
                    .await
                    .ok()?;
                Some((index, PlannedReads { metadata, reads }))
            })
            .buffer_unordered(concurrency)
            .collect::<Vec<_>>()
            .await;
        if !self.one_process {
            for (index, reads) in read.into_iter().flatten() {
                planned[index] = Some(reads);
            }
        }
        planned
    }

    /// Samples of the sampled columns of a few kept files: their dictionaries, or else runs of
    /// their rows. A file whose sample cannot be read has none: estimates fall back to their
    /// defaults. With the samples comes whether every one was read.
    async fn samples(
        &self,
        files: &[PartitionedFile],
        plans: &[FilePlan],
    ) -> (Vec<Option<ColumnSamples>>, bool) {
        let mut samples = (0..files.len()).map(|_| None).collect::<Vec<_>>();
        let Some(sampling) = &self.sampling else {
            return (samples, true);
        };
        let kept = plans
            .iter()
            .enumerate()
            .filter(|(_, plan)| matches!(plan, FilePlan::Kept { .. }))
            .map(|(index, _)| index)
            .collect::<Vec<_>>();
        let read = samples::sampled_files(kept.len()).map(|i| {
            let index = kept[i];
            let file = &files[index];
            async move {
                let metrics = ExecutionPlanMetricsSet::new();
                let mut reader = sampling
                    .readers
                    .create_reader(0, file.clone(), self.metadata_size_hint, &metrics)
                    .ok()?;
                let metadata = self.metadata(file, PageIndexPolicy::Skip).await.ok()?;
                // Samples keep the logical name for the statistics provider, while both
                // dictionary and row reads must address the column present in this file.
                let columns = if let Some(logical) = &self.field_id_schema {
                    let mapping = physical_columns(&metadata, logical).ok()?;
                    let roots = metadata
                        .file_metadata()
                        .schema_descr()
                        .root_schema()
                        .get_fields();
                    sampling
                        .columns
                        .iter()
                        .filter_map(|name| {
                            let index = mapping[logical.index_of(name).ok()?]?;
                            Some((name.clone(), roots[index].name().to_owned()))
                        })
                        .collect::<Vec<_>>()
                } else {
                    sampling
                        .columns
                        .iter()
                        .map(|name| (name.clone(), name.clone()))
                        .collect()
                };
                let pages = sampling.readers.page_cache(file);
                let (mut sample, without) =
                    samples::sample_dictionaries(reader.as_mut(), pages, file, &metadata, &columns)
                        .await
                        .ok()?;
                // Columns without a dictionary are sampled by rows, which takes the page index.
                if !without.is_empty() {
                    let metadata = self.metadata(file, PageIndexPolicy::Optional).await.ok()?;
                    let rows = samples::sample_rows(reader, file, metadata, &without)
                        .await
                        .ok()?;
                    sample.0.extend(rows);
                }
                Some((index, sample))
            }
        });
        let read = futures::future::join_all(read).await;
        let sampled = read.iter().all(Option::is_some);
        for (index, sample) in read.into_iter().flatten() {
            samples[index] = Some(sample);
        }
        (samples, sampled)
    }

    async fn metadata(
        &self,
        file: &PartitionedFile,
        page_index: PageIndexPolicy,
    ) -> Result<Arc<ParquetMetaData>> {
        let file_hint = match self.index_hints {
            IndexHints::Defer => None,
            IndexHints::Absent | IndexHints::Read => file.metadata_size_hint,
        };
        let metadata = DFParquetMetadata::new(self.metadata_store.as_ref(), &file.object_meta)
            .with_metadata_size_hint(file_hint.or_else(|| self.footer_hint.get()))
            .with_file_metadata_cache(Some(Arc::clone(&self.metadata_cache)))
            .with_page_index_policy(Some(page_index))
            .fetch_metadata()
            .await?;
        if let Some(footer) = footer_facts(&metadata, file.object_meta.size).footer_suffix {
            self.footer_hint.saw(footer);
        }
        Ok(metadata)
    }
}

#[cfg(test)]
mod tests;
