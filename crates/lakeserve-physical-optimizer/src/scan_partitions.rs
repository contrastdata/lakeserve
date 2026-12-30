use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap, HashSet};
use std::sync::{Arc, LazyLock, Mutex, PoisonError, Weak};

use datafusion::common::pruning::PrunableStatistics;
use datafusion::common::stats::Precision;
use datafusion::common::{ColumnStatistics, Result, Statistics};
use datafusion::config::ConfigOptions;
use datafusion::datasource::physical_plan::ParquetSource;
use datafusion::physical_expr::expressions::DynamicFilterTracking;
use datafusion::physical_expr_common::physical_expr::is_volatile;
use datafusion::physical_optimizer::pruning::PruningPredicateBuilder;
use datafusion::physical_optimizer::{
    ConfigOnlyContext, PhysicalOptimizerContext, PhysicalOptimizerRule,
};
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::{HashJoinExec, NestedLoopJoinExec, PartitionMode};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{
    ExecutionPlan, ExecutionPlanProperties, Partitioning, replace_children_if_necessary,
};
use datafusion_datasource::file_groups::FileGroup;
use datafusion_datasource::file_scan_config::{FileScanConfig, FileScanConfigBuilder};
use datafusion_datasource::source::DataSourceExec;
use datafusion_datasource::{FileRange, PartitionedFile, ScanCost};
use lakeserve_common_datafusion::options::PlanResources;
use lakeserve_common_datafusion::scan::{
    ParquetScanMetadata, RowGroupStatistics, StatisticsForBounds, read_columns,
};

use crate::join_shape::{CollectThresholds, InputSize};
use crate::statistics::{SessionStatistics, session_statistics};

/// Correct automatic parallelism using Parquet's actual units of scan work.
/// Runs after EnsureRequirements, which otherwise splits files by byte size and
/// treats filtered (inexact) row counts as a reason to add round-robin exchanges.
///
/// A scan of fewer partitions that a collected hash join above it, in the same pipeline, probes
/// with keeps a round-robin exchange, or gains one, where the join is estimated to multiply the
/// rows it probes with (see [`multiplies_rows`]) or its build side is large enough that it would
/// otherwise exchange both its inputs (see [`EXCHANGED_BUILD_ROWS`]): the scan's few row groups
/// would otherwise leave the join's probing, and the rows it makes, to as few threads.
///
/// A scan of any partitions gains one below a collected join whose build side passes the
/// session's thresholds for collecting one, which join selection would have partitioned (see
/// [`crate::collect_small_builds`]): the filters such a join's build hands the scan prune its row
/// groups as it runs, and the few that a narrow range of keys keeps, of a table its files order
/// by them, would leave the probing to as few threads, which the partitioned join's exchange
/// spread over all.
///
/// So does a scan below the probe side of a nested loop join that compares many pairs of rows (see
/// [`compares_many_pairs`]), which cost far more than the exchange: byte ranges of a file with
/// fewer row groups are empty, and leave the join to the few streams that have rows.
#[derive(Debug)]
pub struct OptimizeScanPartitions;

/// The fewest rows a join must be estimated to make for its probe side's exchange to stay.
const FAN_OUT_MIN_ROWS: usize = 1 << 20;
/// How many times the rows of its probe side a join must be estimated to make for the exchange
/// below it to stay.
const FAN_OUT_FACTOR: usize = 2;
/// The fewest estimated build rows of a collected join that spread its probe side over the
/// query's partitions: DataFusion's own threshold for collecting a build, below which probing is
/// cheap next to the scan.
const EXCHANGED_BUILD_ROWS: usize = 128 * 1024;
/// The fewest estimated pairs of rows that a nested loop join compares for its probe side to be
/// spread: some 50 ms of work for one thread.
const NESTED_LOOP_PAIRS: usize = 1 << 24;
/// The fewest estimated build rows of such a join. With fewer, as the one row of a scalar
/// subquery, a probe row costs little more to join than to exchange.
const NESTED_LOOP_BUILD_ROWS: usize = 1000;
/// The least memory for each partition with which the probe side of such a join is spread. Each
/// partition that joins holds batches of its input and its output, of some 15 MiB, and freed
/// memory of as much again that the allocator keeps.
const NESTED_LOOP_PARTITION_MEMORY: u64 = 64 << 20;

impl PhysicalOptimizerRule for OptimizeScanPartitions {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.optimize_with_context(plan, &ConfigOnlyContext::new(config))
    }

    fn optimize_with_context(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        context: &dyn PhysicalOptimizerContext,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let statistics = session_statistics(context);
        rewrite(
            plan,
            context.config_options(),
            &statistics,
            FanOut::None,
            false,
        )
    }

    fn name(&self) -> &str {
        "OptimizeScanPartitions"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// How the rows a plan outputs are spread over the query's partitions for a collected join that
/// probes with them in the same pipeline.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum FanOut {
    /// As their scan's partitions hold them.
    None,
    /// Over all partitions if their scan has fewer.
    Narrow,
    /// Over all partitions whatever their scan's partitions, which filters may empty as they run.
    Always,
}

/// `plan` with its scans' partitions corrected. `fan_out` tells whether the rows `plan` outputs
/// reach, in the same pipeline, the probe side of a join that spreads them.
fn rewrite(
    plan: Arc<dyn ExecutionPlan>,
    config: &ConfigOptions,
    statistics: &SessionStatistics<'_>,
    fan_out: FanOut,
    dynamic_parent: bool,
) -> Result<Arc<dyn ExecutionPlan>> {
    let children = plan.children();
    // Dynamic filters are pushed after partitioning. Preserve the original
    // read-ahead granularity below a producer, including filters that the
    // local preparation pass can restore after seeing the scan queue.
    let dynamic_parent = dynamic_parent || !plan.dynamic_expressions_produced().is_empty();
    let fan_out_below = children_fan_out(&plan, statistics, fan_out, config);
    // Unknown scan partition counts may shrink through unary operators and
    // union/collect-left joins. Keep partition alignment for other multi-input
    // operators (e.g. InterleaveExec). Explicit exchanges retain their outputs.
    let allow_count_change = children.len() <= 1
        || plan.is::<UnionExec>()
        || plan
            .downcast_ref::<HashJoinExec>()
            .is_some_and(|join| join.mode == PartitionMode::CollectLeft)
        // Its build side is one partition.
        || plan.is::<NestedLoopJoinExec>();
    let children = children
        .into_iter()
        .zip(fan_out_below)
        .map(|(child, fan_out)| {
            let rewritten = rewrite(
                Arc::clone(child),
                config,
                statistics,
                fan_out,
                dynamic_parent,
            )?;
            if !allow_count_change
                && rewritten.output_partitioning().partition_count()
                    != child.output_partitioning().partition_count()
            {
                Ok(Arc::clone(child))
            } else {
                Ok(rewritten)
            }
        })
        .collect::<Result<Vec<_>>>()?;
    let plan = replace_children_if_necessary(plan, children)?;
    let partitions = config.execution.target_partitions;
    if fan_out != FanOut::None
        && scan_partition_count(&plan)
            .is_some_and(|count| count < partitions || fan_out == FanOut::Always)
        && plan.is::<DataSourceExec>()
    {
        // A scan of a probe side that should be spread with no exchange of its own above it.
        let scan = rewrite_scan(plan, config, FanOut::None, dynamic_parent)?;
        if fan_out == FanOut::Always || scan.output_partitioning().partition_count() < partitions {
            return Ok(Arc::new(RepartitionExec::try_new(
                scan,
                Partitioning::RoundRobinBatch(partitions),
            )?));
        }
        return Ok(scan);
    }
    rewrite_scan(plan, config, fan_out, dynamic_parent)
}

/// `plan`, a scan with its files regrouped by row groups, or a round-robin exchange over a scan
/// that its row groups spread already, without it; any other plan as it is.
fn rewrite_scan(
    plan: Arc<dyn ExecutionPlan>,
    config: &ConfigOptions,
    fan_out: FanOut,
    dynamic_parent: bool,
) -> Result<Arc<dyn ExecutionPlan>> {
    if config.optimizer.repartition_file_scans
        && let Some(source) = plan.downcast_ref::<DataSourceExec>()
        && let Some(scan) = source.data_source().downcast_ref::<FileScanConfig>()
        && scan.file_source.is::<ParquetSource>()
        // A scan whose streams take its files from one queue as they run, of enough files for
        // each and none too large, is balanced by them: regrouping its row groups would copy
        // every file and balance it little better.
        && !scan.balanced_as_it_runs(config.execution.target_partitions, config)
        && let Some(groups) =
            repartition_row_groups(scan, config.optimizer.repartition_file_min_size, dynamic_parent)
    {
        let scan = FileScanConfigBuilder::from(scan.clone())
            .with_file_groups(groups)
            .build();
        return Ok(DataSourceExec::from_data_source(scan));
    }
    if plan.is::<UnionExec>()
        && let Some(union) = without_branch_exchanges(&plan, config.execution.target_partitions)?
    {
        return Ok(union);
    }
    if let Some(exchange) = plan.downcast_ref::<RepartitionExec>()
        && matches!(exchange.partitioning(), Partitioning::RoundRobinBatch(_))
        && !exchange.preserve_order()
        && fan_out != FanOut::Always
        && scan_partition_count(exchange.input()).is_some_and(|count| {
            count == exchange.partitioning().partition_count()
                || (count < exchange.partitioning().partition_count() && fan_out == FanOut::None)
        })
    {
        // ExplicitRepartitionExec is intentionally not matched. Preserve the
        // scan's row-group parallelism even when it produces multiple batches,
        // without making filtered statistics exact.
        return Ok(Arc::clone(exchange.input()));
    }
    Ok(plan)
}

/// `union` without the round-robin exchanges on its branches, if its branches give at least
/// `target_partitions` partitions without them: EnsureRequirements spreads each branch of fewer
/// partitions over `target_partitions`, so a union of many single-file branches, as a row-level
/// scan of files with deletes is, runs each branch's stream into `target_partitions` more and
/// holds the batches of all of them at once.
fn without_branch_exchanges(
    union: &Arc<dyn ExecutionPlan>,
    target_partitions: usize,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let mut changed = false;
    let mut partitions = 0;
    let mut branches = Vec::new();
    for branch in union.children() {
        let branch = match without_round_robin(branch)? {
            Some(branch) => {
                changed = true;
                branch
            }
            None => Arc::clone(branch),
        };
        partitions += branch.output_partitioning().partition_count();
        branches.push(branch);
    }
    if !changed || partitions < target_partitions {
        return Ok(None);
    }
    Ok(Some(replace_children_if_necessary(
        Arc::clone(union),
        branches,
    )?))
}

/// `plan` without the round-robin exchange at its top, or below the projections and filters
/// at its top, if it has one.
fn without_round_robin(plan: &Arc<dyn ExecutionPlan>) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    if let Some(exchange) = plan.downcast_ref::<RepartitionExec>()
        && matches!(exchange.partitioning(), Partitioning::RoundRobinBatch(_))
        && !exchange.preserve_order()
    {
        return Ok(Some(Arc::clone(exchange.input())));
    }
    if plan.is::<FilterExec>() || plan.is::<ProjectionExec>() || plan.is::<CooperativeExec>() {
        let children = plan.children();
        let [child] = children.as_slice() else {
            return Ok(None);
        };
        if let Some(child) = without_round_robin(child)? {
            return Ok(Some(replace_children_if_necessary(
                Arc::clone(plan),
                vec![child],
            )?));
        }
    }
    Ok(None)
}

/// For each child of `plan`, whether the rows it outputs reach, in the same pipeline, the probe
/// side of a collected join that should spread it over the query's partitions: `plan`'s own if
/// it streams them on as filters and projections do, or if it is such a join and they are its
/// probe side.
fn children_fan_out(
    plan: &Arc<dyn ExecutionPlan>,
    statistics: &SessionStatistics<'_>,
    fan_out: FanOut,
    config: &ConfigOptions,
) -> Vec<FanOut> {
    let count = plan.children().len();
    if let Some(join) = plan.downcast_ref::<HashJoinExec>() {
        if join.mode != PartitionMode::CollectLeft {
            return vec![FanOut::None; count];
        }
        // The build side is collected before the join; the probe side streams. Its estimates are
        // taken only for a scan it would spread.
        let partitions = config.execution.target_partitions;
        let own = if probes_with_scan(join.right(), usize::MAX)
            && past_collect_thresholds(join, statistics, config)
        {
            FanOut::Always
        } else if probes_with_scan(join.right(), partitions)
            && (large_build(join, statistics) || multiplies_rows(join, statistics))
        {
            FanOut::Narrow
        } else {
            FanOut::None
        };
        return vec![FanOut::None, fan_out.max(own)];
    }
    if let Some(join) = plan.downcast_ref::<NestedLoopJoinExec>() {
        let own = if probes_with_scan(join.right(), usize::MAX)
            && join.right().output_ordering().is_none()
            && PlanResources::have_memory_per_partition(config, NESTED_LOOP_PARTITION_MEMORY)
            && compares_many_pairs(join, statistics)
        {
            FanOut::Always
        } else {
            FanOut::None
        };
        return vec![FanOut::None, own];
    }
    if streams(plan) {
        return vec![fan_out; count];
    }
    vec![FanOut::None; count]
}

/// Whether `plan` passes its input's rows on as it reads them, without a join or an exchange.
fn streams(plan: &Arc<dyn ExecutionPlan>) -> bool {
    plan.is::<FilterExec>() || plan.is::<ProjectionExec>() || plan.is::<CooperativeExec>()
}

/// Whether `plan` streams the rows of a Parquet scan of fewer than `partitions` partitions, or of
/// a round-robin exchange over one, to its output, through filters, projections and the probe
/// sides of collected joins: a scan this rule spreads over the query's partitions, or an exchange
/// it might remove.
fn probes_with_scan(plan: &Arc<dyn ExecutionPlan>, partitions: usize) -> bool {
    if let Some(exchange) = plan.downcast_ref::<RepartitionExec>() {
        return matches!(exchange.partitioning(), Partitioning::RoundRobinBatch(_))
            && scan_partition_count(exchange.input()).is_some_and(|count| count < partitions);
    }
    if plan.is::<DataSourceExec>() {
        return scan_partition_count(plan).is_some_and(|count| count < partitions);
    }
    if let Some(join) = plan.downcast_ref::<HashJoinExec>() {
        return join.mode == PartitionMode::CollectLeft
            && probes_with_scan(join.right(), partitions);
    }
    streams(plan)
        && plan
            .children()
            .first()
            .is_some_and(|child| probes_with_scan(child, partitions))
}

/// Whether the build side of `join` is estimated past the session's thresholds for collecting a
/// build, as join selection tells them (see [`InputSize::below`]).
fn past_collect_thresholds(
    join: &HashJoinExec,
    statistics: &SessionStatistics<'_>,
    config: &ConfigOptions,
) -> bool {
    let Ok(build) = statistics.compute(join.left().as_ref()) else {
        return false;
    };
    let size = InputSize::of(join.left().as_ref(), &build);
    (size.rows.is_some() || size.bytes.is_some())
        && !size.below(&CollectThresholds::of(&config.optimizer))
}

/// Whether the build side of `join` is estimated to hold at least [`EXCHANGED_BUILD_ROWS`] rows.
fn large_build(join: &HashJoinExec, statistics: &SessionStatistics<'_>) -> bool {
    statistics
        .compute(join.left().as_ref())
        .ok()
        .and_then(|statistics| statistics.num_rows.get_value().copied())
        .is_some_and(|rows| rows >= EXCHANGED_BUILD_ROWS)
}

/// Whether `join` is estimated to make at least [`FAN_OUT_MIN_ROWS`] rows and
/// [`FAN_OUT_FACTOR`] times the rows of its probe side: by the rows earlier queries observed of
/// it, where the session keeps them, or by its estimate.
fn multiplies_rows(join: &HashJoinExec, statistics: &SessionStatistics<'_>) -> bool {
    let rows = |plan: &dyn ExecutionPlan| {
        statistics
            .compute(plan)
            .ok()
            .and_then(|statistics| statistics.num_rows.get_value().copied())
    };
    let (Some(output), Some(probe)) = (rows(join), rows(join.right().as_ref())) else {
        return false;
    };
    output >= FAN_OUT_MIN_ROWS && output >= probe.saturating_mul(FAN_OUT_FACTOR)
}

/// Whether `join` is estimated to compare at least [`NESTED_LOOP_PAIRS`] pairs of rows, and each
/// row of its probe side with at least [`NESTED_LOOP_BUILD_ROWS`].
fn compares_many_pairs(join: &NestedLoopJoinExec, statistics: &SessionStatistics<'_>) -> bool {
    let rows = |plan: &Arc<dyn ExecutionPlan>| {
        statistics
            .compute(plan.as_ref())
            .ok()
            .and_then(|statistics| statistics.num_rows.get_value().copied())
    };
    let (Some(build), Some(probe)) = (rows(join.left()), rows(join.right())) else {
        return false;
    };
    build >= NESTED_LOOP_BUILD_ROWS && build.saturating_mul(probe) >= NESTED_LOOP_PAIRS
}

fn scan_partition_count(plan: &Arc<dyn ExecutionPlan>) -> Option<usize> {
    if plan.is::<FilterExec>() || plan.is::<ProjectionExec>() || plan.is::<CooperativeExec>() {
        let children = plan.children();
        let [child] = children.as_slice() else {
            return None;
        };
        return scan_partition_count(child);
    }
    let source = plan.downcast_ref::<DataSourceExec>()?;
    let scan = source.data_source().downcast_ref::<FileScanConfig>()?;
    if !scan.file_source.is::<ParquetSource>() {
        return None;
    }
    // Only apply this to scans with row-group planning metadata.
    scan.file_groups
        .iter()
        .flat_map(FileGroup::iter)
        .all(|file| file.extensions.get::<ParquetScanMetadata>().is_some())
        .then_some(plan.output_partitioning().partition_count())
}

/// The files whose row groups' statistics [`shared_row_group_statistics`] keeps, at most.
const ROW_GROUP_STATISTICS_FILES: usize = 512;

/// The row groups' statistics of files, by the address of the files' statistics, each with the
/// statistics whose address it is, then by rows.
type RowGroupStatisticsMemo = HashMap<usize, (Weak<Statistics>, HashMap<u64, Arc<Statistics>>)>;

static ROW_GROUP_STATISTICS: LazyLock<Mutex<RowGroupStatisticsMemo>> =
    LazyLock::new(Default::default);

/// [`row_group_statistics`], made once for the cached statistics of a file: a wide table's
/// bounds are otherwise copied for every row group of every scan.
fn shared_row_group_statistics(file: &Arc<Statistics>, rows: u64) -> Arc<Statistics> {
    let key = Arc::as_ptr(file) as usize;
    let mut memo = ROW_GROUP_STATISTICS
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    // Statistics dropped since may have left their address to these.
    if memo
        .get(&key)
        .is_some_and(|(held, _)| !held.upgrade().is_some_and(|held| Arc::ptr_eq(&held, file)))
    {
        memo.remove(&key);
    }
    if memo.len() >= ROW_GROUP_STATISTICS_FILES && !memo.contains_key(&key) {
        memo.retain(|_, (held, _)| held.strong_count() > 0);
        if memo.len() >= ROW_GROUP_STATISTICS_FILES {
            memo.clear();
        }
    }
    let (_, groups) = memo
        .entry(key)
        .or_insert_with(|| (Arc::downgrade(file), HashMap::new()));
    Arc::clone(
        groups
            .entry(rows)
            .or_insert_with(|| Arc::new(row_group_statistics(file, rows))),
    )
}

/// The statistics of a row group of `rows` rows of a file of `file` statistics: its rows, and
/// the file's bounds as inexact bounds of its columns.
fn row_group_statistics(file: &Statistics, rows: u64) -> Statistics {
    let rows = usize::try_from(rows).unwrap_or(usize::MAX);
    Statistics {
        num_rows: match file.num_rows {
            Precision::Exact(_) => Precision::Exact(rows),
            _ => Precision::Inexact(rows),
        },
        total_byte_size: Precision::Absent,
        column_statistics: file
            .column_statistics
            .iter()
            .map(|column| ColumnStatistics {
                min_value: column.min_value.clone().to_inexact(),
                max_value: column.max_value.clone().to_inexact(),
                ..ColumnStatistics::new_unknown()
            })
            .collect(),
    }
}

/// Test the original files together, before splitting discards their exact statistics.
/// As in `ParquetSource::rules_out`, but borrow the groups and collect only statistics:
/// copying every file (and its extensions) would cost even scans that prune nothing.
fn matching_files(scan: &FileScanConfig, source: &ParquetSource) -> Option<Vec<bool>> {
    // Scans with bounds keep them on each unit for pruning as files open.
    if source.statistics_bounds() || !source.table_parquet_options().global.pruning {
        return None;
    }
    let filter = scan.file_source.filter()?;
    if is_volatile(&filter) {
        return None;
    }
    let schema = scan.file_source.table_schema().table_schema();
    let predicate = PruningPredicateBuilder::new()
        .with_file_schema(Arc::clone(schema))
        .with_max_in_list_size(source.max_in_list_size())
        .build(filter)?;
    let mut unknown = None;
    let statistics = scan
        .file_groups
        .iter()
        .flat_map(FileGroup::iter)
        .map(|file| {
            Arc::clone(file.statistics.as_ref().unwrap_or_else(|| {
                unknown.get_or_insert_with(|| Arc::new(Statistics::new_unknown(schema)))
            }))
        })
        .collect();
    // A failure to evaluate this optional predicate leaves pruning to the reader.
    predicate
        .prune(&PrunableStatistics::new(statistics, Arc::clone(schema)))
        .ok()
}

fn repartition_row_groups(
    scan: &FileScanConfig,
    min_size: usize,
    dynamic_parent: bool,
) -> Option<Vec<FileGroup>> {
    // Retain file-group partitioning and ordering contracts. Limit pushdown can
    // also make the identity/order of a file group observable.
    if scan.file_groups.len() <= 1
        || scan.output_partitioning.is_some()
        || !scan.output_ordering.is_empty()
        || scan.preserve_order
        || scan.limit.is_some()
    {
        return None;
    }

    let source = scan.file_source.downcast_ref::<ParquetSource>()?;
    let bounds = source.statistics_bounds();
    let dynamic_filter = !bounds
        && scan.file_source.filter().is_some_and(|filter| {
            DynamicFilterTracking::classify(&filter).contains_dynamic_filter()
        });
    let matches = if dynamic_filter {
        None
    } else {
        matching_files(scan, source)
    };
    let read = read_columns(scan);
    let read: Option<Vec<&str>> = read
        .as_ref()
        .map(|columns| columns.iter().map(String::as_str).collect());
    // Price each admitted row group once. A file may already be cut into
    // several byte ranges, each carrying the same whole-file metadata.
    let mut inputs = Vec::new();
    let mut costs = Vec::new();
    for (i, file) in scan
        .file_groups
        .iter()
        .flat_map(FileGroup::iter)
        .enumerate()
    {
        let metadata = file.extensions.get::<ParquetScanMetadata>()?;
        if matches.as_ref().is_some_and(|keep| !keep[i]) {
            continue;
        }
        let file_end = i64::try_from(file.object_meta.size).ok()?;
        // Parquet range pruning uses the first column's first page, not the
        // row group's metadata offset or the projected column's offset.
        if metadata
            .row_groups
            .iter()
            .any(|group| group.offset < 0 || group.offset >= file_end)
            || metadata
                .row_groups
                .windows(2)
                .any(|groups| groups[0].offset >= groups[1].offset)
        {
            return None;
        }
        let groups = &metadata.row_groups;
        let range = match &file.range {
            None => 0..groups.len(),
            Some(range) => {
                groups.partition_point(|g| g.offset < range.start)
                    ..groups.partition_point(|g| g.offset < range.end)
            }
        };
        if !range.is_empty() {
            let first = costs.len();
            costs.extend(
                range
                    .clone()
                    .map(|index| metadata.read_bytes(index, read.as_deref()).max(1)),
            );
            inputs.push((file, metadata, file_end, range.start, first..costs.len()));
        }
    }
    // Opening a range sets up the reader and predicates for the whole file.
    // Share the target of eight units per stream across files. Cap additional
    // packing by the same share of projected bytes so many tiny files cannot
    // serialize the one file that does most of the work.
    let target = scan.file_groups.len().saturating_mul(8);
    let range_width = |groups: usize| {
        if bounds {
            1
        } else {
            (groups / target).clamp(1, 16)
        }
    };
    let shared_width = if dynamic_parent || dynamic_filter {
        1
    } else {
        range_width(costs.len())
    };
    let budget = if shared_width > 1 {
        costs.iter().copied().fold(0u64, u64::saturating_add) / target as u64
    } else {
        0
    };
    let mut units: Vec<(u64, u64, PartitionedFile)> = Vec::new();
    for (file, metadata, file_end, first, indices) in inputs {
        // Include the following offset to end the last range, even if that
        // next group belongs to another input. Only the priced groups are read.
        let groups = &metadata.row_groups[first..];
        let costs = &costs[indices];
        // Keep the existing per-file packing, including on partially read files.
        // A source that prunes by bounds at open still gets one group per unit.
        let per_file = range_width(metadata.row_groups.len());
        let width = shared_width.max(per_file);
        let mut next = 0;
        while next < costs.len() {
            let start = next;
            let group = &groups[start];
            let mut size = group.compressed_size.max(1);
            let mut rows = group.num_rows;
            let mut cost = costs[start];
            next += 1;
            while next - start < width && next < costs.len() {
                let more = &groups[next];
                let bytes = costs[next];
                let combined = cost.saturating_add(bytes);
                if combined > 8 << 20 || (next - start >= per_file && combined > budget) {
                    break;
                }
                size = size.checked_add(more.compressed_size.max(1))?;
                rows = rows.checked_add(more.num_rows)?;
                cost = combined;
                next += 1;
            }
            let mut unit = file.clone();
            unit.range = Some(FileRange {
                start: group.offset,
                end: groups.get(next).map_or(file_end, |group| group.offset),
            });
            // Whole-file statistics are not valid for an individual row group, but the file's
            // bounds bound its rows: a scan that prunes files by bounds as they open (Iceberg's,
            // see `ParquetSource::with_statistics_bounds`) has each unit carry them, so that its
            // join filters skip units without opening them. Other scans' units carry none, with
            // which the reader would prune them again by the bounds planning pruned the file by.
            // The scan's aggregate statistics remain unchanged.
            unit.statistics = None;
            if let Some(statistics) = &file.statistics {
                let statistics = shared_row_group_statistics(statistics, rows);
                if bounds {
                    unit.statistics = Some(Arc::clone(&statistics));
                    unit.extensions.insert(StatisticsForBounds);
                }
                unit.extensions.insert(RowGroupStatistics(statistics));
            }
            unit.extensions.insert(ScanCost(cost));
            units.push((size, cost, unit));
        }
    }
    if units.is_empty() {
        // Keep one executable partition for a proven miss. Falling back to the
        // original groups here would reopen every file we just ruled out.
        return matches
            .filter(|keep| !keep.is_empty() && !keep.contains(&true))
            .map(|_| vec![FileGroup::default()]);
    }
    let total_size = units
        .iter()
        .try_fold(0u64, |total, (size, _, _)| total.checked_add(*size))?;
    let by_size = total_size.div_ceil(min_size.max(1) as u64).max(1);
    // Each file costs its streams a request however few bytes it holds, which remote stores
    // answer in milliseconds: a scan of many small files keeps a group per file, up to the groups
    // it was planned in, for its streams to open them together. Spark packs small files alike,
    // each weighing at least `spark.sql.files.openCostInBytes`.
    let files = units
        .iter()
        .map(|(_, _, unit)| unit.object_meta.location.as_ref())
        .collect::<HashSet<_>>()
        .len();
    let count = scan
        .file_groups
        .len()
        .min(units.len())
        .min(usize::try_from(by_size).unwrap_or(usize::MAX).max(files));
    // Even when the count does not decrease, align byte ranges to row groups to
    // eliminate empty ranges caused by unevenly sized row groups.
    units.sort_by_key(|(_, cost, _)| Reverse(*cost));
    let mut groups = vec![vec![]; count];
    let mut costs: BinaryHeap<_> = (0..count).map(|index| Reverse((0u64, index))).collect();
    for (_, cost, file) in units {
        let Reverse((used, index)) = costs.pop()?;
        groups[index].push(file);
        costs.push(Reverse((used.saturating_add(cost), index)));
    }
    Some(groups.into_iter().map(FileGroup::new).collect())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::common::Result;
    use datafusion::datasource::physical_plan::ParquetSource;
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::expressions::{BinaryExpr, col, lit};
    use datafusion_datasource::file_groups::FileGroup;
    use datafusion_datasource::file_scan_config::FileScanConfigBuilder;
    use datafusion_datasource::{PartitionedFile, ScanCost};
    use lakeserve_common_datafusion::scan::{ParquetRowGroup, ParquetScanMetadata};

    use super::{
        EXCHANGED_BUILD_ROWS, ExecutionPlan, FanOut, NESTED_LOOP_PARTITION_MEMORY, PlanResources,
        repartition_row_groups, rewrite,
    };
    use crate::statistics::SessionStatistics;

    /// A union of single-partition branches, each spread over 16 partitions by an exchange
    /// below a projection, as EnsureRequirements plans a row-level scan of files with deletes.
    fn union_of_spread_branches(branches: usize) -> Result<Arc<dyn ExecutionPlan>> {
        use datafusion::physical_plan::Partitioning;
        use datafusion::physical_plan::empty::EmptyExec;
        use datafusion::physical_plan::projection::ProjectionExec;
        use datafusion::physical_plan::repartition::RepartitionExec;
        use datafusion::physical_plan::union::UnionExec;

        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]));
        let branches = (0..branches)
            .map(|_| {
                let exchange = Arc::new(RepartitionExec::try_new(
                    Arc::new(EmptyExec::new(Arc::clone(&schema))),
                    Partitioning::RoundRobinBatch(16),
                )?);
                let projection =
                    ProjectionExec::try_new(vec![(col("a", &schema)?, "a".to_string())], exchange)?;
                Ok(Arc::new(projection) as Arc<dyn ExecutionPlan>)
            })
            .collect::<Result<Vec<_>>>()?;
        UnionExec::try_new(branches)
    }

    fn exchanges(plan: &Arc<dyn ExecutionPlan>) -> Result<usize> {
        use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
        use datafusion::physical_plan::repartition::RepartitionExec;

        let mut found = 0;
        plan.apply(|node| {
            found += usize::from(node.is::<RepartitionExec>());
            Ok(TreeNodeRecursion::Continue)
        })?;
        Ok(found)
    }

    /// A union whose branches give the plan's partitions without their exchanges runs each
    /// branch as it is; a union of fewer branches keeps them.
    #[test]
    fn a_union_of_enough_branches_drops_their_exchanges() -> Result<()> {
        use datafusion::common::config::ConfigOptions;
        use datafusion::physical_plan::ExecutionPlanProperties;

        let mut config = ConfigOptions::default();
        config.execution.target_partitions = 16;
        let many = rewrite(
            union_of_spread_branches(20)?,
            &config,
            &SessionStatistics::default(),
            FanOut::None,
            false,
        )?;
        assert_eq!(exchanges(&many)?, 0);
        assert_eq!(many.output_partitioning().partition_count(), 20);
        let few = rewrite(
            union_of_spread_branches(4)?,
            &config,
            &SessionStatistics::default(),
            FanOut::None,
            false,
        )?;
        assert_eq!(exchanges(&few)?, 4);
        assert_eq!(few.output_partitioning().partition_count(), 64);
        Ok(())
    }

    /// A file of two row groups of 100 bytes each: column `a` takes `a` bytes of each, `b` the
    /// rest.
    fn file(name: &str, a: [u64; 2]) -> PartitionedFile {
        let row_groups = a
            .iter()
            .enumerate()
            .map(|(index, &a)| ParquetRowGroup {
                offset: 4 + 100 * index as i64,
                compressed_size: 100,
                num_rows: 10,
                column_sizes: vec![a, 100 - a],
            })
            .collect();
        PartitionedFile::new(name, 300).with_extension(ParquetScanMetadata {
            dictionaries: None,
            row_groups,
            columns: vec!["a".to_string(), "b".to_string()].into(),
        })
    }

    #[test]
    #[expect(clippy::expect_used)]
    fn neighboring_groups_share_a_range_without_crossing_the_input() {
        use datafusion::common::Statistics;
        use datafusion_datasource::FileRange;
        use lakeserve_common_datafusion::scan::RowGroupStatistics;
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]));
        let pack = |bounds, bytes, groups: i64| {
            let metadata = ParquetScanMetadata {
                dictionaries: None,
                row_groups: (0..groups)
                    .map(|i| ParquetRowGroup {
                        offset: 4 + i * 100,
                        compressed_size: bytes,
                        num_rows: 10,
                        column_sizes: vec![bytes],
                    })
                    .collect(),
                columns: vec!["a".to_string()].into(),
            };
            let mut file = PartitionedFile::new("f", (groups as u64 + 2) * 100)
                .with_extension(metadata)
                .with_statistics(Arc::new(Statistics::new_unknown(&schema)));
            file.range = Some(FileRange {
                start: 103,
                end: 12304,
            });
            let source = ParquetSource::new(Arc::clone(&schema)).with_statistics_bounds(bounds);
            let config =
                FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), Arc::new(source))
                    .with_file_groups(vec![FileGroup::new(vec![file]), FileGroup::default()])
                    .build();
            repartition_row_groups(&config, 1, false).expect("local ranges")
        };
        let count = |groups: &[FileGroup]| groups.iter().map(FileGroup::len).sum::<usize>();
        // Only offsets 104 through 12204 belong to this range. A bounded scan
        // retains the 122 original units. At 3 MiB each, at most two fit.
        assert_eq!(count(&pack(true, 100, 512)), 122);
        assert_eq!(count(&pack(false, 3 << 20, 512)), 61);
        // The per-stream budget permits eight groups per unit at 128 groups.
        // With 512, the cap of sixteen limits the width even on a narrow projection.
        assert_eq!(count(&pack(false, 100, 128)), 16);
        let groups = pack(false, 100, 512);
        assert_eq!(count(&groups), 8);
        assert_eq!(groups.len(), 2);
        let mut offsets = vec![];
        for unit in groups.iter().flat_map(FileGroup::iter) {
            let range = unit.range.as_ref().expect("range");
            let n = (range.end - range.start) as usize / 100;
            assert!((1..=16).contains(&n));
            let stats = unit
                .extensions
                .get::<RowGroupStatistics>()
                .expect("statistics");
            assert_eq!(stats.0.num_rows.get_value(), Some(&(10 * n)));
            assert_eq!(
                unit.extensions.get::<ScanCost>().map(|c| c.0),
                Some(100 * n as u64)
            );
            offsets.extend((range.start..range.end).step_by(100));
        }
        offsets.sort_unstable();
        assert_eq!(offsets, (104..12304).step_by(100).collect::<Vec<_>>());
    }

    #[test]
    fn a_scan_shares_its_range_budget_after_pruning_and_clipping() -> Result<()> {
        use datafusion::common::stats::Precision::Exact;
        use datafusion::common::{ScalarValue, Statistics};
        use datafusion_datasource::FileRange;

        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Int64, false),
        ]));
        let mut excluded = Statistics::new_unknown(&schema);
        excluded.column_statistics[0].max_value = Exact(ScalarValue::from(5i64));
        let predicate = Arc::new(BinaryExpr::new(col("a", &schema)?, Operator::Gt, lit(5i64)));
        let source = ParquetSource::new(Arc::clone(&schema)).with_predicate(predicate);
        let scan = |files: Vec<PartitionedFile>, bounds| {
            let source = source.clone().with_statistics_bounds(bounds);
            FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), Arc::new(source))
                .with_file_groups(vec![FileGroup::new(files), FileGroup::default()])
                .with_projection_indices(Some(vec![0]))
                .map(FileScanConfigBuilder::build)
        };
        let files: Vec<_> = (0..16).map(|i| file(&format!("f{i}"), [10, 10])).collect();
        let count = |groups: Vec<FileGroup>| groups.iter().map(FileGroup::len).sum::<usize>();
        // 32 small row groups across two streams allow pairs. Both groups of each
        // file are still read exactly once, with their combined projection cost.
        let whole = scan(files.clone(), false)?;
        let groups = repartition_row_groups(&whole, 1, false).unwrap_or_default();
        assert_eq!(groups.len(), 2);
        let mut paths = Vec::new();
        for unit in groups.iter().flat_map(FileGroup::iter) {
            assert_eq!(unit.range, Some(FileRange { start: 4, end: 300 }));
            assert_eq!(
                unit.extensions.get::<ScanCost>().map(|cost| cost.0),
                Some(20)
            );
            paths.push(unit.path().to_string());
        }
        paths.sort();
        let mut expected: Vec<_> = files.iter().map(|f| f.path().to_string()).collect();
        expected.sort();
        assert_eq!(paths, expected);
        assert_eq!(repartition_row_groups(&whole, 1, true).map(count), Some(32));
        assert_eq!(
            repartition_row_groups(&scan(files.clone(), true)?, 1, false).map(count),
            Some(32)
        );

        // Excluding even one group drops the shared budget below two.
        let mut partial = files.clone();
        partial[0].range = Some(FileRange { start: 4, end: 104 });
        assert_eq!(
            repartition_row_groups(&scan(partial, false)?, 1, false).map(count),
            Some(31)
        );
        let mut pruned = files.clone();
        pruned[0].statistics = Some(Arc::new(excluded));
        assert_eq!(
            repartition_row_groups(&scan(pruned, false)?, 1, false).map(count),
            Some(30)
        );

        // With the same file sizes, one heavy projection needs both streams.
        let mut skewed = files;
        skewed[0] = file("heavy", [90, 90]);
        let groups = repartition_row_groups(&scan(skewed, false)?, 1, false).unwrap_or_default();
        assert_eq!(groups.len(), 2);
        for group in &groups {
            assert_eq!(
                group
                    .iter()
                    .filter(|f| f.path().as_ref() == "heavy")
                    .count(),
                1
            );
        }
        assert_eq!(count(groups), 17);
        Ok(())
    }

    #[test]
    fn a_running_bound_keeps_short_reads_before_filter_pushdown() -> Result<()> {
        use datafusion::config::ConfigOptions;
        use datafusion::functions_aggregate::min_max::min_udaf;
        use datafusion::physical_expr::aggregate::AggregateExprBuilder;
        use datafusion::physical_plan::aggregates::{
            AggregateExec, AggregateMode, PhysicalGroupBy,
        };
        use datafusion_datasource::source::DataSourceExec;
        use lakeserve_common_datafusion::scan::parquet_scan;

        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Int64, false),
        ]));
        let source = ParquetSource::new(Arc::clone(&schema));
        let files = (0..16).map(|i| file(&format!("f{i}"), [50, 50])).collect();
        let scan = FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), Arc::new(source))
            .with_file_groups(vec![FileGroup::new(files), FileGroup::default()])
            .build();
        let scan: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(scan);
        let bound = AggregateExprBuilder::new(min_udaf(), vec![col("a", &schema)?])
            .schema(Arc::clone(&schema))
            .alias("min")
            .build()?;
        let aggregate: Arc<dyn ExecutionPlan> = Arc::new(AggregateExec::try_new(
            AggregateMode::Partial,
            PhysicalGroupBy::new_single(vec![]),
            vec![Arc::new(bound)],
            vec![None],
            Arc::clone(&scan),
            schema,
        )?);
        let mut config = ConfigOptions::default();
        config.execution.target_partitions = 4;
        let optimize = |plan| {
            rewrite(
                plan,
                &config,
                &SessionStatistics::default(),
                FanOut::None,
                false,
            )
        };
        let count = |plan: &Arc<dyn ExecutionPlan>| {
            parquet_scan(plan)
                .map(|(scan, _)| scan.file_groups.iter().map(FileGroup::len).sum::<usize>())
        };
        assert_eq!(count(&optimize(scan)?), Some(16));
        let optimized = optimize(aggregate)?;
        assert_eq!(
            optimized.children().first().and_then(|child| count(child)),
            Some(32)
        );
        Ok(())
    }

    #[test]
    fn row_group_statistics_are_made_once_per_file_and_rows() {
        use datafusion::common::stats::Precision;
        use datafusion::common::{ScalarValue, Statistics};

        use super::shared_row_group_statistics;

        let schema = Schema::new(vec![Field::new("a", DataType::Int64, true)]);
        let mut file = Statistics::new_unknown(&schema);
        file.num_rows = Precision::Exact(30);
        file.column_statistics[0].max_value = Precision::Exact(ScalarValue::from(7i64));
        let file = Arc::new(file);
        let first = shared_row_group_statistics(&file, 10);
        assert!(Arc::ptr_eq(&first, &shared_row_group_statistics(&file, 10)));
        assert_eq!(first.num_rows, Precision::Exact(10));
        assert_eq!(
            first.column_statistics[0].max_value,
            Precision::Inexact(ScalarValue::from(7i64))
        );
        let other = shared_row_group_statistics(&file, 20);
        assert_eq!(other.num_rows, Precision::Exact(20));
        // Equal statistics of another file are that file's own.
        let copy = Arc::new(file.as_ref().clone());
        assert!(!Arc::ptr_eq(
            &first,
            &shared_row_group_statistics(&copy, 10)
        ));
    }

    #[test]
    fn prune_files_before_sizing_row_group_partitions() -> Result<()> {
        use datafusion::common::stats::Precision::{Exact, Inexact};
        use datafusion::common::{ScalarValue, Statistics};
        use datafusion_datasource::FileRange;

        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Int64, false),
        ]));
        let predicate = Arc::new(BinaryExpr::new(col("b", &schema)?, Operator::Gt, lit(5i64)));
        let source = ParquetSource::new(Arc::clone(&schema)).with_predicate(predicate);
        let bounded = |name: &str, max| {
            let mut stats = Statistics::new_unknown(&schema);
            stats.column_statistics[1].max_value = max;
            file(name, [50, 50]).with_statistics(Arc::new(stats))
        };
        let mut ranged = bounded("ranged", Exact(ScalarValue::from(6i64)));
        ranged.range = Some(FileRange {
            start: 104,
            end: 300,
        });
        let scan = FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), Arc::new(source))
            .with_file_groups(vec![
                FileGroup::new(vec![
                    bounded("excluded", Exact(ScalarValue::from(5i64))),
                    bounded("estimate", Inexact(ScalarValue::from(2i64))),
                ]),
                FileGroup::new(vec![file("unknown", [50, 50]), ranged]),
                FileGroup::default(),
                FileGroup::default(),
            ])
            .with_projection_indices(Some(vec![0]))?
            .build();

        // Filter on a non-output column. Keep both row groups when statistics are
        // missing or inexact, and only the assigned range of the matching file.
        let groups = repartition_row_groups(&scan, 1024, false).unwrap_or_default();
        assert_eq!(groups.len(), 3);
        let mut units = groups
            .iter()
            .flat_map(FileGroup::iter)
            .filter_map(|unit| Some((unit.path().to_string(), unit.range.as_ref()?.start)))
            .collect::<Vec<_>>();
        units.sort();
        assert_eq!(
            units,
            [
                ("estimate".into(), 4),
                ("estimate".into(), 104),
                ("ranged".into(), 104),
                ("unknown".into(), 4),
                ("unknown".into(), 104),
            ]
        );
        Ok(())
    }

    #[test]
    fn only_static_pruning_can_leave_one_empty_partition() -> Result<()> {
        use datafusion::common::stats::Precision::Exact;
        use datafusion::common::{ScalarValue, Statistics};
        use datafusion::physical_expr::expressions::DynamicFilterPhysicalExpr;

        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Int64, false),
        ]));
        let mut stats = Statistics::new_unknown(&schema);
        stats.column_statistics[0].max_value = Exact(ScalarValue::from(5i64));
        let stats = Arc::new(stats);
        let groups = |source| {
            let config =
                FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), Arc::new(source))
                    .with_file_groups(
                        ["x", "y"]
                            .map(|name| {
                                FileGroup::new(vec![
                                    file(name, [50, 50]).with_statistics(Arc::clone(&stats)),
                                ])
                            })
                            .into(),
                    )
                    .build();
            repartition_row_groups(&config, 1, false).unwrap_or_default()
        };
        let a = col("a", &schema)?;
        let filter = Arc::new(BinaryExpr::new(Arc::clone(&a), Operator::Gt, lit(5i64)));
        let source = ParquetSource::new(schema).with_predicate(filter.clone());
        let empty = groups(source.clone());
        assert_eq!(empty.len(), 1);
        assert!(empty[0].is_empty());

        let mut options = source.table_parquet_options().clone();
        options.global.pruning = false;
        let dynamic = DynamicFilterPhysicalExpr::new(vec![a], filter);
        for retained in [
            source.clone().with_table_parquet_options(options),
            source.with_predicate(Arc::new(dynamic)),
            source.with_statistics_bounds(true),
        ] {
            assert_eq!(
                groups(retained).iter().map(FileGroup::len).sum::<usize>(),
                4
            );
        }
        Ok(())
    }

    #[test]
    fn row_groups_cost_the_columns_the_scan_reads() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Int64, false),
        ]));
        // The scan outputs nothing but filters on `a`.
        let predicate = Arc::new(BinaryExpr::new(col("a", &schema)?, Operator::Gt, lit(1i64)));
        let source = ParquetSource::new(Arc::clone(&schema)).with_predicate(predicate);
        let scan = FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), Arc::new(source))
            .with_file_groups(vec![
                FileGroup::new(vec![file("x", [10, 60])]),
                FileGroup::new(vec![file("y", [90, 30])]),
            ])
            .with_projection_indices(Some(vec![]))?
            .build();
        let costs = repartition_row_groups(&scan, 1, false).map(|groups| {
            groups
                .iter()
                .map(|group| {
                    group
                        .iter()
                        .map(|unit| unit.extensions.get::<ScanCost>().map(|cost| cost.0))
                        .collect::<Vec<_>>()
                })
                .collect::<Vec<_>>()
        });
        // The costliest row groups by the bytes of `a` come first, one to each group.
        assert_eq!(
            costs,
            Some(vec![vec![Some(90), Some(10)], vec![Some(60), Some(30)]])
        );
        Ok(())
    }

    /// A scan whose streams take its files as they run, and of enough files for each, keeps
    /// its groups: they share its files with the groups it was planned in.
    #[test]
    fn scans_balanced_as_they_run_keep_their_groups() -> Result<()> {
        use datafusion::common::config::ConfigOptions;
        use datafusion::physical_plan::ExecutionPlan;
        use datafusion_datasource::file_scan_config::FileScanConfig;
        use datafusion_datasource::source::DataSourceExec;

        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Int64, false),
        ]));
        let groups = (0..4)
            .map(|group| {
                FileGroup::new(
                    (0..8)
                        .map(|index| file(&format!("{group}/{index}"), [50, 50]))
                        .collect(),
                )
            })
            .collect::<Vec<_>>();
        let plan: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(
            FileScanConfigBuilder::new(
                ObjectStoreUrl::local_filesystem(),
                Arc::new(ParquetSource::new(Arc::clone(&schema))),
            )
            .with_file_groups(groups.clone())
            .build(),
        );
        let shares = |plan: &Arc<dyn ExecutionPlan>| {
            let Some(scan) = plan
                .downcast_ref::<DataSourceExec>()
                .and_then(|source| source.data_source().downcast_ref::<FileScanConfig>())
            else {
                return false;
            };
            scan.file_groups.len() == groups.len()
                && scan
                    .file_groups
                    .iter()
                    .zip(&groups)
                    .all(|(group, planned)| {
                        Arc::ptr_eq(group.shared_files(), planned.shared_files())
                    })
        };
        let mut config = ConfigOptions::default();
        config.execution.target_partitions = 4;
        config.optimizer.repartition_file_min_size = 1;
        assert!(shares(&rewrite(
            Arc::clone(&plan),
            &config,
            &SessionStatistics::default(),
            FanOut::None,
            false
        )?));
        // Streams that read only their own groups are balanced by their row groups.
        config.execution.enable_file_stream_work_stealing = false;
        assert!(!shares(&rewrite(
            Arc::clone(&plan),
            &config,
            &SessionStatistics::default(),
            FanOut::None,
            false
        )?));
        Ok(())
    }

    /// The round-robin exchange over a scan of one row group stays below a join that multiplies
    /// the rows it probes with, and goes below one that does not; a scan of more row groups gains
    /// one below a join of a large build.
    #[test]
    fn exchanges_stay_below_joins_that_multiply_rows() -> Result<()> {
        use datafusion::common::config::ConfigOptions;
        use datafusion::common::stats::Precision;
        use datafusion::common::tree_node::TreeNode;
        use datafusion::common::{
            ColumnStatistics, JoinType, NullEquality, ScalarValue, Statistics,
        };
        use datafusion::physical_expr::expressions::Column;
        use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
        use datafusion::physical_plan::repartition::RepartitionExec;
        use datafusion::physical_plan::{ExecutionPlan, Partitioning};
        use datafusion_datasource::source::DataSourceExec;

        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Int64, false),
        ]));
        // 1,000 rows of key 1.
        let column = ColumnStatistics {
            distinct_count: Precision::Inexact(1),
            null_count: Precision::Exact(0),
            min_value: Precision::Exact(ScalarValue::Int64(Some(1))),
            max_value: Precision::Exact(ScalarValue::Int64(Some(1))),
            ..ColumnStatistics::new_unknown()
        };
        let scan: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(
            FileScanConfigBuilder::new(
                ObjectStoreUrl::local_filesystem(),
                Arc::new(ParquetSource::new(Arc::clone(&schema))),
            )
            .with_file_groups(vec![FileGroup::new(vec![file("x", [50, 50])])])
            .with_statistics(Statistics {
                num_rows: Precision::Exact(1000),
                total_byte_size: Precision::Absent,
                column_statistics: vec![column, ColumnStatistics::new_unknown()],
            })
            .build(),
        );
        let probe: Arc<dyn ExecutionPlan> = Arc::new(RepartitionExec::try_new(
            Arc::clone(&scan),
            Partitioning::RoundRobinBatch(4),
        )?);
        // A join of `probe` to `rows` build rows of `keys` keys, from 1.
        let joined_to = |probe: &Arc<dyn ExecutionPlan>,
                         rows: usize,
                         keys: usize|
         -> Result<Arc<dyn ExecutionPlan>> {
            let build = crate::statistics::tests::table("k", rows, &[keys]);
            let on = vec![(
                Arc::new(Column::new("k0", 0)) as _,
                Arc::new(Column::new("a", 0)) as _,
            )];
            Ok(Arc::new(HashJoinExec::try_new(
                build,
                Arc::clone(probe),
                on,
                None,
                &JoinType::Inner,
                None,
                PartitionMode::CollectLeft,
                NullEquality::NullEqualsNothing,
                false,
            )?))
        };
        let joined = |rows: usize, keys: usize| joined_to(&probe, rows, keys);
        let exchanges = |plan: &Arc<dyn ExecutionPlan>| -> Result<bool> {
            plan.exists(|node| Ok(node.is::<RepartitionExec>()))
        };
        let mut config = ConfigOptions::default();
        config.execution.target_partitions = 4;
        let statistics = SessionStatistics::default();
        // Each probe row matches the one build row of its key: as many rows as it probes with.
        let plan = rewrite(joined(1, 1)?, &config, &statistics, FanOut::None, false)?;
        assert!(!exchanges(&plan)?);
        // Each probe row matches all 5,000 build rows, which hold only key 1.
        let plan = rewrite(joined(5000, 1)?, &config, &statistics, FanOut::None, false)?;
        assert!(exchanges(&plan)?);
        // A scan without an exchange gains one below such a join, and below one whose build side
        // would otherwise be exchanged, and not below a small one.
        let bare = |rows: usize, keys: usize| joined_to(&scan, rows, keys);
        for (rows, keys, exchanged) in [
            (5000, 1, true),
            (EXCHANGED_BUILD_ROWS, EXCHANGED_BUILD_ROWS, true),
            (1000, 1000, false),
        ] {
            let plan = rewrite(bare(rows, keys)?, &config, &statistics, FanOut::None, false)?;
            assert_eq!(exchanges(&plan)?, exchanged, "{rows} rows of {keys} keys");
        }
        // A scan of as many partitions as the query has gains one below a join whose build side
        // join selection would have partitioned, of 16 MB, and not below a small one.
        let spread: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(
            FileScanConfigBuilder::new(
                ObjectStoreUrl::local_filesystem(),
                Arc::new(ParquetSource::new(Arc::clone(&schema))),
            )
            .with_file_groups(
                (0..4)
                    .map(|index| FileGroup::new(vec![file(&format!("s{index}"), [50, 50])]))
                    .collect(),
            )
            .build(),
        );
        for (rows, exchanged) in [(2_000_000, true), (1000, false)] {
            let plan = rewrite(
                joined_to(&spread, rows, rows)?,
                &config,
                &statistics,
                FanOut::None,
                false,
            )?;
            assert_eq!(exchanges(&plan)?, exchanged, "{rows} build rows");
        }
        Ok(())
    }

    /// The probe side of a nested loop join of many pairs is spread by an exchange, as its file's
    /// two row groups fill two of its four byte ranges, and that of a join of few pairs, of a large
    /// table to the row of a scalar subquery, or with little memory, is not.
    #[test]
    fn nested_loops_over_many_pairs_spread_their_probe_side() -> Result<()> {
        use datafusion::common::config::ConfigOptions;
        use datafusion::common::stats::Precision;
        use datafusion::common::{JoinType, Statistics};
        use datafusion::physical_plan::ExecutionPlanProperties;
        use datafusion::physical_plan::joins::NestedLoopJoinExec;
        use datafusion_datasource::FileRange;
        use datafusion_datasource::source::DataSourceExec;

        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Int64, false),
        ]));
        let joined = |build: usize, probe: usize| -> Result<Arc<dyn ExecutionPlan>> {
            let ranges = (0..4).map(|index| {
                let mut range = file("x", [50, 50]);
                range.range = Some(FileRange {
                    start: index * 75,
                    end: (index + 1) * 75,
                });
                FileGroup::new(vec![range])
            });
            let scan: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(
                FileScanConfigBuilder::new(
                    ObjectStoreUrl::local_filesystem(),
                    Arc::new(ParquetSource::new(Arc::clone(&schema))),
                )
                .with_file_groups(ranges.collect())
                .with_statistics(
                    Statistics::new_unknown(&schema).with_num_rows(Precision::Inexact(probe)),
                )
                .build(),
            );
            let build = crate::statistics::tests::table("k", build, &[build]);
            Ok(Arc::new(NestedLoopJoinExec::try_new(
                build,
                scan,
                None,
                &JoinType::Inner,
                None,
            )?))
        };
        let mut config = ConfigOptions::default();
        config.execution.target_partitions = 4;
        config.optimizer.repartition_file_min_size = 1;
        let with_memory = |bytes: u64| -> Result<ConfigOptions> {
            let mut config = config.clone();
            config.extensions.insert(PlanResources::default());
            config.set(
                "lakeserve_plan_resources.memory_per_partition",
                &bytes.to_string(),
            )?;
            Ok(config)
        };
        let small = with_memory(NESTED_LOOP_PARTITION_MEMORY - 1)?;
        let large = with_memory(NESTED_LOOP_PARTITION_MEMORY)?;
        for (config, build, probe, spread) in [
            (&config, 40_000, 40_000, true),
            (&large, 40_000, 40_000, true),
            (&small, 40_000, 40_000, false),
            (&config, 1000, 1000, false),
            (&config, 1, 100_000_000, false),
        ] {
            let plan = rewrite(
                joined(build, probe)?,
                config,
                &SessionStatistics::default(),
                FanOut::None,
                false,
            )?;
            assert_eq!(exchanges(&plan)?, usize::from(spread), "{build} x {probe}");
            assert_eq!(
                plan.output_partitioning().partition_count(),
                if spread { 4 } else { 2 },
                "{build} x {probe}"
            );
        }
        Ok(())
    }

    /// A scan of small files keeps a group for each, up to the groups it was planned in, however
    /// few bytes they hold: each costs its stream a request. A file's row groups alone fold into
    /// as many groups as their bytes fill.
    #[test]
    fn small_files_keep_a_group_each() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Int64, false),
        ]));
        let scan = |groups: Vec<FileGroup>| {
            FileScanConfigBuilder::new(
                ObjectStoreUrl::local_filesystem(),
                Arc::new(ParquetSource::new(Arc::clone(&schema))),
            )
            .with_file_groups(groups)
            .build()
        };
        let files: Vec<_> = (0..6).map(|i| file(&format!("f{i}"), [50, 50])).collect();
        let planned = scan(vec![
            FileGroup::new(files[..5].to_vec()),
            FileGroup::new(files[5..].to_vec()),
            FileGroup::new(vec![]),
            FileGroup::new(vec![]),
        ]);
        // 1,200 bytes fill a fraction of one group of 10 MiB, but they are six files.
        let groups = repartition_row_groups(&planned, 10 << 20, false).unwrap_or_default();
        assert_eq!(groups.len(), 4);
        let mut units: Vec<(String, i64)> = groups
            .iter()
            .flat_map(FileGroup::iter)
            .filter_map(|unit| Some((unit.path().to_string(), unit.range.as_ref()?.start)))
            .collect();
        units.sort();
        units.dedup();
        assert_eq!(units.len(), 12);
        assert!(groups.iter().all(|group| !group.is_empty()));

        // Two files fill two groups of four.
        let two = scan(vec![
            FileGroup::new(files[..2].to_vec()),
            FileGroup::new(vec![]),
            FileGroup::new(vec![]),
            FileGroup::new(vec![]),
        ]);
        assert_eq!(
            repartition_row_groups(&two, 10 << 20, false).map(|groups| groups.len()),
            Some(2)
        );
        // One file's two row groups stay together.
        let one = scan(vec![
            FileGroup::new(files[..1].to_vec()),
            FileGroup::new(vec![]),
        ]);
        assert_eq!(
            repartition_row_groups(&one, 10 << 20, false).map(|groups| groups.len()),
            Some(1)
        );
        Ok(())
    }
}
