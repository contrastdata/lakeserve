//! Reads the data files that its input lists, as they are listed: [`IcebergReadFilesExec`] turns
//! the rows of a [`super::list_files::IcebergListFilesExec`] into the files of one Parquet scan,
//! whose partitions take them from a queue that they share, so the first files are read while
//! later manifests are still being listed.

use std::any::Any;
use std::fmt;
use std::sync::{Arc, Mutex, PoisonError};

use datafusion::arrow::array::{Array, AsArray, RecordBatch};
use datafusion::arrow::datatypes::UInt64Type;
use datafusion::common::config::ConfigOptions;
use datafusion::common::runtime::SpawnedTask;
use datafusion::common::stats::Precision;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{
    ColumnStatistics, DataFusionError, Result, ScalarValue, Statistics, internal_err,
};
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::{
    FileGroup, FileScanConfig, FileScanConfigBuilder, FileSource, ParquetSource,
};
use datafusion::datasource::source::{DataSource, OpenArgs};
use datafusion::execution::cache::cache_manager::FileMetadataCache;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::DynamicFilterPhysicalExpr;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::filter_pushdown::{
    ChildPushdownResult, FilterDescription, FilterPushdownPhase, FilterPushdownPropagation,
};
use datafusion::physical_plan::metrics::{
    Count, ExecutionPlanMetricsSet, MetricBuilder, MetricsSet,
};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, EmptyRecordBatchStream, ExecutionPlan, ExecutionPlanProperties,
    Partitioning, PlanProperties,
};
use datafusion_datasource::file_stream::{FileFeed, SharedWorkSource};
use futures::stream::{self, select_all};
use futures::{StreamExt, TryStreamExt};
use lakeserve_common_datafusion::scan::{
    ArrivingFilePlanner, CachedBytes, FileBounds, ScanTable, file_metadata_cache_for,
    read_and_fetched, read_columns,
};
use object_store::ObjectStore;
use tokio::sync::watch;

use super::equality::{ProbeBudget, probe_deadline};
use super::list_files::{FILE_PATH, FILE_SIZE, FileColumn, RECORD_COUNT};
use crate::io::StoreContext;

/// The footers that a read plans at once as its files arrive. A footer is a small read, which
/// waits for its request more than for its bytes, as a small manifest does: as many are in flight
/// as the manifests of a listing of small ones.
const FOOTERS_IN_FLIGHT: usize = 512;

/// The footers that a read under a limit plans at once: its streams stop once they find its rows,
/// so few files are planned ahead of them, as planning a limited scan plans a first wave.
const LIMITED_FOOTERS_IN_FLIGHT: usize = 16;

/// The files whose reads tell how many of a read's added streams join the others, as planning
/// tells what a scan of many files fetches from as many of them.
const OVERLAP_SAMPLE_FILES: usize = 256;

/// How a read given more streams than it was planned with adds them as it runs. Its first
/// `streams` take any file; of the others, as many join them as the share of the bytes its first
/// files read that it fetches from its store, as a planned scan is read in more partitions only
/// when it fetches much of its store: a stream that waits for a fetch leaves its core to one that
/// decodes, while a read of files that a cache holds decodes on every core already. The rest end
/// without a file.
#[derive(Clone)]
pub struct ReadOverlap {
    /// The streams that take any file.
    pub streams: usize,
    /// The bytes of ranges of a file that the cache its readers read through holds; `None` if
    /// no cache that tells serves them, and they fetch all they read.
    pub cached: Option<Arc<CachedBytes>>,
    /// The bytes that the added streams may hold between them: each a file, at most the most
    /// that a file of the sample reads.
    pub budget: u64,
    /// The fewest bytes that the read fetches, by its sample, for any stream to join.
    pub least_fetched: u64,
}

impl fmt::Debug for ReadOverlap {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReadOverlap")
            .field("streams", &self.streams)
            .field("cached", &self.cached.is_some())
            .field("budget", &self.budget)
            .field("least_fetched", &self.least_fetched)
            .finish()
    }
}

/// What the files of a read's sample read, and fetch from its store.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct FetchSample {
    pub files: u64,
    pub read: u64,
    pub fetched: u64,
    /// The most that one of the files reads.
    pub largest: u64,
}

impl FetchSample {
    fn add(&mut self, read: u64, fetched: u64) {
        self.files += 1;
        self.read = self.read.saturating_add(read);
        self.fetched = self.fetched.saturating_add(fetched);
        self.largest = self.largest.max(read);
    }
}

impl ReadOverlap {
    /// How many of `added` streams join, by `sample` of a read whose listing gives `files` files,
    /// or the sample's if it took them all: none if the read, each file of the sample standing
    /// for its share of them, fetches fewer than [`Self::least_fetched`] bytes; else the share of
    /// `added` that the sample's fetched bytes are of those it reads, as far as the budget holds
    /// a file as large as the sample's largest for each.
    pub(crate) fn joining(&self, added: usize, sample: &FetchSample, files: Option<u64>) -> usize {
        if added == 0 || sample.files == 0 || sample.read == 0 {
            return 0;
        }
        let listed = files.map_or(sample.files, |files| files.max(sample.files));
        let fetched = u128::from(sample.fetched) * u128::from(listed) / u128::from(sample.files);
        if fetched < u128::from(self.least_fetched) {
            return 0;
        }
        let added = added as u128;
        let share = (added * u128::from(sample.fetched)).div_ceil(u128::from(sample.read));
        let room = u128::from(self.budget) / u128::from(sample.largest.max(1));
        usize::try_from(share.min(room).min(added)).unwrap_or(0)
    }
}

/// How a read's feed tells its added streams whether they join: by the files it plans first.
struct Joining {
    overlap: ReadOverlap,
    added: usize,
    /// The files the listing may give, by the manifest list.
    files: Option<u64>,
    store: Arc<dyn ObjectStore>,
    footers: Arc<FileMetadataCache>,
    columns: Option<Vec<String>>,
    sample: FetchSample,
    told: watch::Sender<Option<usize>>,
    joined: Count,
}

impl Joining {
    /// Adds the planned `files` to the sample until it is full, then tells the streams.
    fn sample(&mut self, files: &[PartitionedFile]) {
        if self.told.borrow().is_some() {
            return;
        }
        for file in files {
            let cached = |ranges: &[std::ops::Range<u64>]| {
                self.overlap.cached.as_ref().map_or(0, |cached| {
                    (**cached)(&self.store, &file.object_meta.location, ranges)
                })
            };
            // A file whose footer planning did not cache is read, and fetched, whole.
            let (read, fetched) =
                read_and_fetched(self.footers.as_ref(), file, self.columns.as_deref(), cached)
                    .unwrap_or_else(|| (file.effective_size(), file.effective_size()));
            self.sample.add(read, fetched);
            if self.sample.files >= OVERLAP_SAMPLE_FILES as u64 {
                self.tell(self.files);
                return;
            }
        }
    }

    /// Tells the streams how many of them join, by the sample, the listing's `files` standing for
    /// what it has yet to give.
    fn tell(&self, files: Option<u64>) {
        if self.told.borrow().is_some() {
            return;
        }
        let joining = self.overlap.joining(self.added, &self.sample, files);
        self.joined.add(joining);
        let _ = self.told.send(Some(joining));
    }
}

/// How the rows of a listing become the files of the read.
pub(crate) struct FileRows {
    pub(super) lookup: Option<Arc<super::equality::EqualityLookup>>,
    /// The URL of the table whose files these are.
    pub table_url: String,
    pub store_ctx: StoreContext,
    /// For each column of the read's file schema, the listed column whose bounds it takes, if
    /// any.
    pub statistics: Vec<Option<FileColumn>>,
    /// The identity partitions, the read's partition columns, in order.
    pub identities: Vec<FileColumn>,
    pub scan_table: Option<ScanTable>,
    /// Whether the read answers a limit, whose streams stop once they find its rows.
    pub limited: bool,
}

impl fmt::Debug for FileRows {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FileRows")
            .field("statistics", &self.statistics)
            .field("identities", &self.identities)
            .finish_non_exhaustive()
    }
}

impl FileRows {
    /// The files of `batch`, rows of a listing.
    fn files(&self, batch: &RecordBatch) -> Result<Vec<PartitionedFile>> {
        let paths = batch_column(batch, FILE_PATH)?;
        let paths = paths.as_string::<i32>();
        let sizes = batch_column(batch, FILE_SIZE)?;
        let sizes = sizes.as_primitive::<UInt64Type>();
        let indexes = batch
            .column_by_name(super::list_files::TEXT_INDEX)
            .map(|column| column.as_binary::<i32>());
        let rows = batch_column(batch, RECORD_COUNT)?;
        let rows = rows.as_primitive::<UInt64Type>();
        let statistics = self
            .statistics
            .iter()
            .map(|column| {
                column
                    .as_ref()
                    .map(|column| {
                        Ok::<_, DataFusionError>((
                            batch_column(batch, &column.min())?,
                            batch_column(batch, &column.max())?,
                            batch_column(batch, &column.nulls())?,
                        ))
                    })
                    .transpose()
            })
            .collect::<Result<Vec<_>>>()?;
        let identities = self
            .identities
            .iter()
            .map(|column| batch_column(batch, &column.identity()))
            .collect::<Result<Vec<_>>>()?;
        (0..batch.num_rows())
            .map(|row| {
                let location = self.store_ctx.resolve_to_absolute_path(paths.value(row))?;
                let object_meta = crate::utils::immutable_object_meta(location, sizes.value(row));
                let records = rows.value(row) as usize;
                let column_statistics = statistics
                    .iter()
                    .map(|columns| {
                        let Some((min, max, nulls)) = columns else {
                            return Ok(ColumnStatistics::new_unknown());
                        };
                        let bound = |array: &Arc<dyn Array>| -> Result<Precision<ScalarValue>> {
                            Ok(if array.is_null(row) {
                                Precision::Absent
                            } else {
                                Precision::Inexact(ScalarValue::try_from_array(array, row)?)
                            })
                        };
                        let nulls = nulls.as_primitive::<UInt64Type>();
                        Ok(ColumnStatistics {
                            null_count: if nulls.is_null(row) {
                                Precision::Absent
                            } else {
                                Precision::Inexact(nulls.value(row) as usize)
                            },
                            min_value: bound(min)?,
                            max_value: bound(max)?,
                            ..ColumnStatistics::new_unknown()
                        })
                    })
                    .collect::<Result<Vec<_>>>()?;
                let statistics = Arc::new(Statistics {
                    num_rows: Precision::Exact(records),
                    total_byte_size: Precision::Exact(sizes.value(row) as usize),
                    column_statistics,
                });
                let partition_values = identities
                    .iter()
                    .map(|values| ScalarValue::try_from_array(values, row))
                    .collect::<Result<Vec<_>>>()?;
                let mut file = PartitionedFile {
                    object_meta,
                    partition_values,
                    range: None,
                    statistics: None,
                    ordering: None,
                    extensions: Default::default(),
                    metadata_size_hint: None,
                    table_reference: None,
                    arrow_schema: None,
                }
                .with_statistics(Arc::clone(&statistics));
                // Iceberg's bounds hold for every row of the file, though the statistics are
                // inexact: a join's keys may rule the file out by them.
                file.extensions.insert(FileBounds(statistics));
                if let Some(indexes) = indexes
                    && !indexes.is_null(row)
                    && let Ok(index) = serde_json::from_slice::<crate::equality_index::TextIndex>(
                        indexes.value(row),
                    )
                {
                    file.extensions.insert(index.attach(&self.store_ctx));
                }
                if let Some(table) = &self.scan_table {
                    file.extensions.insert(table.clone());
                }
                Ok(file)
            })
            .collect()
    }
}

fn batch_column(batch: &RecordBatch, name: &str) -> Result<Arc<dyn Array>> {
    batch
        .column_by_name(name)
        .cloned()
        .ok_or_else(|| datafusion::common::internal_datafusion_err!("a listing without {name}"))
}

/// What one execution of the read shares among its partitions: the queue of files they take
/// from, the task that fills it from the listing, and how many added streams join.
#[derive(Debug, Clone)]
struct Execution {
    source: SharedWorkSource,
    /// The task, which every partition's stream holds: it runs while any of them does, though
    /// the plan may be dropped once they are created.
    feeding: Arc<SpawnedTask<()>>,
    /// How many of the added streams join, once the feed tells.
    joining: watch::Receiver<Option<usize>>,
}

/// Reads the Parquet data files that its input lists.
#[derive(Debug, Clone)]
pub struct IcebergReadFilesExec {
    input: Arc<dyn ExecutionPlan>,
    /// The scan of the files, with as many empty file groups as it has partitions.
    config: FileScanConfig,
    rows: Arc<FileRows>,
    /// What planning knows of the rows the read returns, by the snapshot's metadata.
    statistics: Arc<Statistics>,
    /// The data files the listing may give, by the manifest list's counts, if it has them.
    files_listed: Option<u64>,
    /// How the read adds the streams it has beyond those it was planned with, if it has any.
    overlap: Option<ReadOverlap>,
    /// The execution under way, which the first partition to run starts.
    execution: Arc<Mutex<Option<Execution>>>,
    /// The read's own metrics: the files it was listed and those its filters ruled out.
    metrics: ExecutionPlanMetricsSet,
    properties: Arc<PlanProperties>,
}

impl IcebergReadFilesExec {
    pub(crate) fn new(
        input: Arc<dyn ExecutionPlan>,
        config: FileScanConfig,
        rows: FileRows,
        statistics: Statistics,
        files_listed: Option<u64>,
    ) -> Self {
        let properties = Self::properties_of(&config);
        Self {
            input,
            config,
            rows: Arc::new(rows),
            statistics: Arc::new(statistics),
            files_listed,
            overlap: None,
            execution: Arc::default(),
            metrics: ExecutionPlanMetricsSet::new(),
            properties,
        }
    }

    /// The URL of the table whose files the plan reads.
    pub fn table_url(&self) -> &str {
        &self.rows.table_url
    }

    /// The scan of the files, with as many empty file groups as the read has streams.
    pub fn file_scan_config(&self) -> &FileScanConfig {
        &self.config
    }

    /// The data files the listing may give and their bytes, by the manifest list and the
    /// snapshot's summary, if they count both.
    pub fn listed_size(&self) -> Option<(u64, u64)> {
        let bytes = *self.statistics.total_byte_size.get_value()?;
        Some((self.files_listed?, u64::try_from(bytes).ok()?))
    }

    /// The read with as many streams again as `overlap`'s, which join them as `overlap` tells.
    /// The streams take their files from one queue, so any number of them reads the same files.
    pub fn with_overlap(&self, overlap: ReadOverlap) -> Self {
        let streams = overlap.streams.max(1);
        let config = FileScanConfigBuilder::from(self.config.clone())
            .with_file_groups(vec![FileGroup::new(vec![]); 2 * streams])
            .build();
        // A read in other streams is another node: it counts its own metrics.
        Self {
            overlap: Some(ReadOverlap { streams, ..overlap }),
            metrics: ExecutionPlanMetricsSet::new(),
            ..self.with_config(config)
        }
    }

    fn properties_of(config: &FileScanConfig) -> Arc<PlanProperties> {
        Arc::new(
            PlanProperties::new(
                config.eq_properties(),
                Partitioning::UnknownPartitioning(config.file_groups.len()),
                EmissionType::Incremental,
                Boundedness::Bounded,
            )
            .with_scheduling_type(config.scheduling_type()),
        )
    }

    fn with_config(&self, config: FileScanConfig) -> Self {
        Self {
            properties: Self::properties_of(&config),
            config,
            execution: Arc::default(),
            ..self.clone()
        }
    }

    /// The queue that the read's partitions share in this execution, which a task fills with
    /// the files of every partition of the listing.
    fn source(&self, context: &Arc<TaskContext>) -> Result<Execution> {
        let mut execution = self
            .execution
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(execution) = execution.as_ref() {
            return Ok(execution.clone());
        }
        let (source, feed) = SharedWorkSource::fed(self.config.file_groups.len());
        let inputs = (0..self.input.output_partitioning().partition_count())
            .map(|partition| self.input.execute(partition, Arc::clone(context)))
            .collect::<Result<Vec<_>>>()?;
        let rows = Arc::clone(&self.rows);
        let url = &self.config.object_store_url;
        let store = context.runtime_env().object_store(url)?;
        let metadata_size_hint = self
            .config
            .file_source
            .downcast_ref::<ParquetSource>()
            .and_then(|parquet| parquet.table_parquet_options().global.metadata_size_hint);
        // A scan that prunes pages reads each file's page index: planning reads it with the
        // footer, ahead of the streams, which then find both cached. A predicate prunes pages if
        // it tests columns' values: a static one, or a dynamic filter with the summaries of a
        // join's keys, which go with bounds that prune.
        let page_index = self
            .config
            .file_source
            .downcast_ref::<ParquetSource>()
            .is_some_and(|parquet| {
                parquet.table_parquet_options().global.enable_page_index
                    && parquet.filter().is_some_and(|predicate| {
                        dynamic_filters(&predicate).is_empty() || parquet.statistics_bounds()
                    })
            });
        let footers = file_metadata_cache_for(&context.runtime_env().cache_manager, url);
        let (told, joining) = watch::channel(None);
        let joining_streams = self.overlap.as_ref().map(|overlap| Joining {
            overlap: overlap.clone(),
            added: self
                .config
                .file_groups
                .len()
                .saturating_sub(overlap.streams),
            files: self.files_listed,
            store: Arc::clone(&store),
            footers: Arc::clone(&footers),
            columns: read_columns(&self.config),
            sample: FetchSample::default(),
            told,
            joined: MetricBuilder::new(&self.metrics).global_counter("streams_joined"),
        });
        let planner = Arc::new(ArrivingFilePlanner::new(
            store,
            footers,
            metadata_size_hint,
            Some(Arc::clone(self.config.file_schema())),
            page_index,
        ));
        let concurrency = if self.rows.limited {
            LIMITED_FOOTERS_IN_FLIGHT
        } else {
            FOOTERS_IN_FLIGHT
        };
        let file_source = Arc::clone(&self.config.file_source);
        let selection = Arc::new(FileSelection {
            lookup_budget: rows
                .lookup
                .as_ref()
                .map(|_| ProbeBudget::new(probe_deadline())),
            rows,
            source: file_source,
            planner,
            concurrency,
            listed: MetricBuilder::new(&self.metrics).global_counter("files_listed"),
            ruled_out: MetricBuilder::new(&self.metrics).global_counter("files_ruled_out"),
        });
        let feeding = SpawnedTask::spawn(feed_files(
            select_all(inputs),
            selection,
            feed,
            joining_streams,
        ));
        let started = Execution {
            source,
            feeding: Arc::new(feeding),
            joining,
        };
        *execution = Some(started.clone());
        Ok(started)
    }
}

/// What a read does with the files that its input lists, before its streams take them: it leaves
/// out those that the scan's predicate, as it stands, rules out by their statistics, and plans the
/// others from their footers, `concurrency` at a time. Whatever lists the files, here or another
/// process, the read selects them alike.
struct FileSelection {
    rows: Arc<FileRows>,
    lookup_budget: Option<ProbeBudget>,
    /// The scan's Parquet source, whose predicate, with the dynamic filters that joins and top-Ns
    /// above the scan fill in, rules files out.
    source: Arc<dyn FileSource>,
    planner: Arc<ArrivingFilePlanner>,
    concurrency: usize,
    listed: Count,
    ruled_out: Count,
}

impl FileSelection {
    /// `files`, without those that the predicate rules out as it stands.
    fn keep(&self, mut files: Vec<PartitionedFile>) -> Result<Vec<PartitionedFile>> {
        self.listed.add(files.len());
        let Some(parquet) = self.source.downcast_ref::<ParquetSource>() else {
            return Ok(files);
        };
        let ruled_out = parquet.rules_out(&files)?;
        let mut index = 0;
        files.retain(|_| {
            let keep = !ruled_out[index];
            index += 1;
            keep
        });
        self.ruled_out.add(ruled_out.len() - files.len());
        Ok(files)
    }

    /// `file` planned from its footer, `None` if planning rules it out. A file whose footer is
    /// cached goes to the streams as it is; the others are planned on a task of their own each,
    /// as decoding footers is CPU work for every worker.
    async fn plan(&self, mut file: PartitionedFile) -> Result<Option<PartitionedFile>> {
        if let (Some(lookup), Some(budget)) = (&self.rows.lookup, &self.lookup_budget)
            && !lookup
                .select(&self.rows.store_ctx.base, &mut file, budget)
                .await
        {
            self.ruled_out.add(1);
            return Ok(None);
        }
        if self.planner.footer_cached(&file) {
            return Ok(Some(file));
        }
        let planner = Arc::clone(&self.planner);
        SpawnedTask::spawn(async move { planner.plan(file).await })
            .join_unwind()
            .await
            .map_err(|error| DataFusionError::ExecutionJoin(Box::new(error)))?
    }
}

/// The dynamic filters of `predicate`.
fn dynamic_filters(predicate: &Arc<dyn PhysicalExpr>) -> Vec<Arc<dyn PhysicalExpr>> {
    let mut filters = vec![];
    let _ = predicate.apply(|expr| {
        if expr.downcast_ref::<DynamicFilterPhysicalExpr>().is_some() {
            filters.push(Arc::clone(expr));
            return Ok(TreeNodeRecursion::Jump);
        }
        Ok(TreeNodeRecursion::Continue)
    });
    filters
}

/// Gives `feed` the files of the rows of `listing` that `selection` keeps, each planned as it
/// arrives. The listing is read only as fast as the selection plans its files, so a read that
/// ends early stops listing too. With `joining`, the first files planned tell how many of the
/// read's added streams join.
async fn feed_files(
    listing: futures::stream::SelectAll<SendableRecordBatchStream>,
    selection: Arc<FileSelection>,
    feed: FileFeed,
    mut joining: Option<Joining>,
) {
    let kept = listing
        .map(|batch| {
            batch
                .and_then(|batch| selection.rows.files(&batch))
                .and_then(|files| selection.keep(files))
        })
        .map_ok(|files| stream::iter(files.into_iter().map(Ok::<_, DataFusionError>)))
        .try_flatten();
    let mut planned = std::pin::pin!(
        kept.map(|file| {
            let selection = Arc::clone(&selection);
            async move { selection.plan(file?).await }
        })
        .buffer_unordered(selection.concurrency.max(1))
        .ready_chunks(64)
    );
    while let Some(chunk) = planned.next().await {
        let mut files = Vec::with_capacity(chunk.len());
        for file in chunk {
            match file {
                Ok(Some(file)) => files.push(file),
                Ok(None) => {}
                Err(error) => {
                    feed.fail(error);
                    return;
                }
            }
        }
        if let Some(joining) = joining.as_mut() {
            joining.sample(&files);
        }
        feed.push(files);
    }
    // A listing of fewer files than a sample is told by all of them.
    if let Some(joining) = &joining {
        joining.tell(None);
    }
    feed.finish();
}

impl DisplayAs for IcebergReadFilesExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "IcebergReadFilesExec: partitions={}, ",
            self.config.file_groups.len()
        )?;
        if let Some(overlap) = &self.overlap {
            let added = self
                .config
                .file_groups
                .len()
                .saturating_sub(overlap.streams);
            write!(f, "added_streams={added}, ")?;
        }
        // The scan's projection, predicate and limit, as a Parquet scan shows them.
        let mut scan = String::new();
        let _ =
            std::fmt::Write::write_fmt(&mut scan, format_args!("{}", DisplayScan(&self.config, t)));
        let scan = scan
            .split_once(", projection=")
            .map_or(scan.as_str(), |(_, rest)| rest);
        write!(f, "projection={scan}")
    }
}

struct DisplayScan<'a>(&'a FileScanConfig, DisplayFormatType);

impl fmt::Display for DisplayScan<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        DataSource::fmt_as(self.0, self.1, f)
    }
}

impl ExecutionPlan for IcebergReadFilesExec {
    fn name(&self) -> &'static str {
        "IcebergReadFilesExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        // The read takes its files from every partition of the listing as they come: spreading
        // the listing over more partitions only delays its rows.
        vec![false]
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        self.config.apply_expressions(f)
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if children.len() != 1 {
            return internal_err!("IcebergReadFilesExec has one child");
        }
        Ok(Arc::new(Self {
            input: children.swap_remove(0),
            execution: Arc::default(),
            ..self.as_ref().clone()
        }))
    }

    fn reset_state(self: Arc<Self>) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(Self {
            execution: Arc::default(),
            ..self.as_ref().clone()
        }))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let Execution {
            source,
            feeding,
            mut joining,
        } = self.source(&context)?;
        let open = {
            let config = self.config.clone();
            move || {
                config.open_with_args(
                    OpenArgs::new(partition, context)
                        .with_shared_state(Some(Arc::new(source) as Arc<dyn Any + Send + Sync>)),
                )
            }
        };
        let stream: SendableRecordBatchStream = match &self.overlap {
            // An added stream waits to be told whether it joins.
            Some(overlap) if partition >= overlap.streams => {
                let index = partition - overlap.streams;
                let schema = self.schema();
                let empty = Arc::clone(&schema);
                let joined = async move {
                    let joins = joining
                        .wait_for(Option::is_some)
                        .await
                        .is_ok_and(|told| told.is_some_and(|joining| index < joining));
                    if joins {
                        open()
                    } else {
                        Ok(Box::pin(EmptyRecordBatchStream::new(empty))
                            as SendableRecordBatchStream)
                    }
                };
                Box::pin(RecordBatchStreamAdapter::new(
                    schema,
                    stream::once(joined).try_flatten(),
                ))
            }
            _ => open()?,
        };
        let schema = stream.schema();
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            schema,
            stream.inspect(move |_| {
                let _ = &feeding;
            }),
        )))
    }

    fn partition_statistics(&self, partition: Option<usize>) -> Result<Arc<Statistics>> {
        // A partition reads whichever files its stream takes.
        Ok(match partition {
            Some(_) => Arc::new(Statistics::new_unknown(&self.schema())),
            None => Arc::clone(&self.statistics),
        })
    }

    fn metrics(&self) -> Option<MetricsSet> {
        let mut metrics = self.config.metrics().clone_inner();
        for metric in self.metrics.clone_inner().iter() {
            metrics.push(Arc::clone(metric));
        }
        Some(metrics)
    }

    fn fetch(&self) -> Option<usize> {
        self.config.limit
    }

    fn with_fetch(&self, limit: Option<usize>) -> Option<Arc<dyn ExecutionPlan>> {
        let config = self.config.with_fetch(limit)?;
        let config = config.downcast_ref::<FileScanConfig>()?.clone();
        Some(Arc::new(self.with_config(config)))
    }

    fn gather_filters_for_pushdown(
        &self,
        _phase: FilterPushdownPhase,
        parent_filters: Vec<Arc<dyn PhysicalExpr>>,
        _config: &ConfigOptions,
    ) -> Result<FilterDescription> {
        // The listing's rows are files, not the read's rows: no filter of these goes to it.
        Ok(FilterDescription::all_unsupported(
            &parent_filters,
            &self.children(),
        ))
    }

    fn handle_child_pushdown_result(
        &self,
        _phase: FilterPushdownPhase,
        child_pushdown_result: ChildPushdownResult,
        config: &ConfigOptions,
    ) -> Result<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
        let parent_filters = child_pushdown_result
            .parent_filters
            .into_iter()
            .map(|filter| filter.filter)
            .collect();
        let pushed = self.config.try_pushdown_filters(parent_filters, config)?;
        let updated_node = pushed.updated_node.and_then(|source| {
            source
                .downcast_ref::<FileScanConfig>()
                .map(|config| Arc::new(self.with_config(config.clone())) as Arc<dyn ExecutionPlan>)
        });
        Ok(FilterPushdownPropagation {
            filters: pushed.filters,
            updated_node,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::{FetchSample, ReadOverlap};

    #[test]
    fn added_streams_join_by_the_share_their_read_fetches() {
        let overlap = ReadOverlap {
            streams: 8,
            cached: None,
            budget: 8 << 20,
            least_fetched: 64 << 20,
        };
        let sample = |files, read, fetched| FetchSample {
            files,
            read,
            fetched,
            largest: 1 << 20,
        };
        // Files the cache holds none of: every added stream joins; all of them: none does.
        assert_eq!(overlap.joining(8, &sample(64, 64 << 20, 64 << 20), None), 8);
        assert_eq!(overlap.joining(8, &sample(64, 64 << 20, 0), None), 0);
        // A quarter fetched: a quarter of them, rounded up.
        assert_eq!(
            overlap.joining(8, &sample(64, 256 << 20, 64 << 20), None),
            2
        );
        assert_eq!(
            overlap.joining(8, &sample(64, 256 << 20, 65 << 20), None),
            3
        );
        // Fewer fetched bytes than the least, unless each file of the sample stands for more.
        assert_eq!(overlap.joining(8, &sample(64, 32 << 20, 32 << 20), None), 0);
        assert_eq!(
            overlap.joining(8, &sample(64, 32 << 20, 32 << 20), Some(128)),
            8
        );
        // The budget holds as many files as large as the sample's largest.
        let tight = ReadOverlap {
            budget: 3 << 20,
            ..overlap.clone()
        };
        assert_eq!(tight.joining(8, &sample(64, 64 << 20, 64 << 20), None), 3);
        // Nothing to add, or nothing sampled.
        assert_eq!(overlap.joining(0, &sample(64, 64 << 20, 64 << 20), None), 0);
        assert_eq!(overlap.joining(8, &FetchSample::default(), Some(100)), 0);
    }
}
