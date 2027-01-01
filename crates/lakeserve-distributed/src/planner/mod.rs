//! Cutting a physical plan into stages that run on the workers.
//!
//! A cut goes below a node that gathers partitions: `CoalescePartitionsExec`,
//! `SortPreservingMergeExec` or a hash repartition. The subtree below it runs as a stage on the
//! workers and the coordinator runs the rest over a [`GatherExec`] of the stage's tasks. The
//! highest qualifying cut wins.

mod exchange_unions;
mod group_once;
pub(crate) mod join_distribution;
#[cfg(test)]
mod join_pruning_worker_tests;
mod operator_cost;
mod partition_collected_joins;
mod placement;
pub(crate) use spread::{History, Memory};
pub(crate) mod portability;
mod qualify;
mod runtime_filters;
mod split;
#[cfg(test)]
mod split_build_worker_tests;
mod spread;
mod stages;
mod steering;
mod write;
#[cfg(test)]
mod write_tests;
#[cfg(test)]
mod write_worker_tests;

use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{JoinType, Result};
use datafusion::config::ConfigOptions;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::{FileScanConfig, FileSource};
use datafusion::datasource::source::DataSourceExec;
use datafusion::physical_expr::expressions::{Column, KeySetExpr};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_optimizer::sanity_checker::check_plan_tree_sanity;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::fingerprint::PlanFingerprints;
use datafusion::physical_plan::joins::HashJoinExec;
use datafusion::physical_plan::limit::{GlobalLimitExec, LocalLimitExec};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{ChildrenPropertiesMode, ExecutionPlan, ReplaceChildrenOptions};
use datafusion::prelude::SessionConfig;
use lakeserve_common::storage_credentials::is_scoped_scheme;
use lakeserve_common_datafusion::history::CardinalityHistory;
use lakeserve_common_datafusion::scan::{parquet_scan, without_statistics_bounds};
use lakeserve_common_datafusion::session::policy::QueryPolicy;
use lakeserve_common_datafusion::session::topology::{Classification, PlacementClass, Role};
use lakeserve_common_datafusion::statistics::Estimates;
use lakeserve_common_datafusion::utils::plan::node_id;
use lakeserve_execution::group_limit::GroupLimitExec;
use lakeserve_execution::options::{DistributedOptions, JoinBuildReuse, LakeserveOptions};
use lakeserve_execution::reuse::query_fingerprints;
use lakeserve_iceberg::physical_plan::IcebergCommitExec;
use lakeserve_mesh::WorkerInfo;
use lakeserve_mesh::proto::FileTable;

use self::exchange_unions::ExchangeUnionBranches;
use self::group_once::group_once;
use self::join_distribution::exchange_bytes;
use self::partition_collected_joins::PartitionCollectedJoins;
pub(crate) use self::placement::FanoutStats;
use self::placement::planned_files;
pub(crate) use self::qualify::{
    Effects, JoinPruned, Reason, WhyNot, effects, mark_evaluated_build, replicated_build_bytes,
    runs_in_process, scan_bytes_of, scan_rows_of, uses_scalar_subquery,
};
use self::qualify::{
    PartitionedScan, StageInputs, bytes_before_pruning, co_partitioned, evaluated_build_bytes,
    fetched_top_n, in_memory_rows_bytes, intermediate_qualifies, is_shippable_leaf, key_groups,
    leaf_qualifies, replicated_scan_bytes, scan_files,
};
pub(crate) use self::split::{
    RANGE_BYTES, peer_readable, placement_ranges, ranked_workers, run_bounds,
};
use self::split::{Split, split_files};
use self::spread::Read;
pub(crate) use self::stages::strip_orphaned_dynamic_filters;
use self::stages::{PlannedExchange, StagePlan};
use self::write::writer_partitions;
pub(crate) use self::write::{Buffered, keep_writer_here, small_write};
use crate::cluster::Cluster;
#[cfg(test)]
use crate::fingerprint::build_fingerprint;
use crate::gather::{GatherExec, GatherMode, Placement, StageTask};
use crate::ownership::{Ownership, capacities, weight};
use crate::partitioned_union::PartitionedUnionExec;
use crate::placements::Unplaced;
use crate::query::Query;
use crate::runner::{JOIN_PRUNING, JoinPruningCounters};
use crate::scan_predicates::FilteredScan;
use crate::{ExecutionCodecs, ExecutionPlacement, ScanUnit};

/// A query with no more ranges than a worker has cores runs on a single worker up to this many
/// times `single_worker_threshold`, as one worker reading each range on several cores is about as
/// fast.
const FEW_RANGES_FACTOR: u64 = 4;

/// Whether `plan` scans a store that was registered for a read with storage credentials of its
/// own, which only the session that registered it can read: a file scan of such a store, or an
/// Iceberg plan that reads a table through one.
pub(crate) fn reads_scoped_store(plan: &Arc<dyn ExecutionPlan>) -> Result<bool> {
    let mut scoped = false;
    plan.apply(|node| {
        // Iceberg's own plans, such as the listing of a snapshot's files, read its store too.
        if lakeserve_iceberg::scoped::exec_reads_scoped_store(node) {
            scoped = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        let url = node
            .downcast_ref::<DataSourceExec>()
            .and_then(|exec| exec.data_source().downcast_ref::<FileScanConfig>())
            .map(|config| config.object_store_url.as_str());
        if url.is_some_and(|url| {
            url.split_once(':')
                .is_some_and(|(scheme, _)| is_scoped_scheme(scheme))
        }) {
            scoped = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(scoped)
}

/// Where [`distribute`] put a plan.
#[derive(Debug)]
pub(crate) enum Distributed {
    /// Its stages run on the workers; the coordinator runs what is left above their gathers.
    Placed {
        plan: Arc<dyn ExecutionPlan>,
        summary: PlacementSummary,
    },
    /// It runs whole on the coordinator, for this reason; for a plan none of whose parts
    /// qualified, with why the last part tried did not.
    Unplaced(Unplaced, Option<WhyNot>),
}

impl Distributed {
    /// The placed plan, if the plan was placed.
    #[cfg(test)]
    pub(crate) fn into_plan(self) -> Option<Arc<dyn ExecutionPlan>> {
        match self {
            Self::Placed { plan, .. } => Some(plan),
            Self::Unplaced(..) => None,
        }
    }

    /// `placed`, which the cut of `planned` made, with what it says of the placement.
    fn placed(
        planned: &Arc<dyn ExecutionPlan>,
        placed: Arc<dyn ExecutionPlan>,
        class: PlacementClass,
        codecs: &ExecutionCodecs,
    ) -> Result<Self> {
        let summary = PlacementSummary {
            class,
            residue: coordinator_residue(&placed)?,
            stripped_filters: stripped_dynamic_filters(planned, &placed, codecs)?,
        };
        Ok(Self::Placed {
            plan: placed,
            summary,
        })
    }
}

/// What a placement left on the coordinator and what it cost the plan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PlacementSummary {
    /// On how many workers the plan runs.
    pub(crate) class: PlacementClass,
    /// The operators left on the coordinator above the gathers beyond those that only gather,
    /// merge, order, limit or finish an aggregate (see [`coordinator_residue`]): none when the
    /// workers compute everything.
    pub(crate) residue: Vec<String>,
    /// The dynamic filters that the scans of the plan lost, as their producer ended up in a
    /// different piece of the plan than they did.
    pub(crate) stripped_filters: usize,
}

impl PlacementSummary {
    /// Whether the workers compute everything but the gathering and finishing of the rows.
    pub(crate) fn full(&self) -> bool {
        self.residue.is_empty()
    }
}

impl std::fmt::Display for PlacementSummary {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.class {
            PlacementClass::FanOut { workers } => write!(f, "fan_out({workers})")?,
            PlacementClass::SingleWorker => write!(f, "single_worker")?,
            PlacementClass::Local => write!(f, "coordinator")?,
        }
        if self.full() {
            write!(f, ", full")?;
        } else {
            write!(f, ", partial ({})", self.residue.join(", "))?;
        }
        match self.stripped_filters {
            0 => Ok(()),
            1 => write!(f, "; 1 dynamic filter stripped"),
            n => write!(f, "; {n} dynamic filters stripped"),
        }
    }
}

/// The operators of `placed` that the coordinator runs above the gathers, by name, other than
/// those that only move, order, limit or project the rows of the stages, or finish an aggregate
/// whose partial runs on the workers. A `Single` aggregate is residue: it aggregates gathered
/// rows whole.
pub(crate) fn coordinator_residue(placed: &Arc<dyn ExecutionPlan>) -> Result<Vec<String>> {
    let mut residue = vec![];
    placed.apply(|node| {
        if node.is::<GatherExec>() {
            return Ok(TreeNodeRecursion::Jump);
        }
        if !moves_or_finishes(node) {
            residue.push(node.name().to_string());
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(residue)
}

/// Whether `node` only moves, orders, limits or projects rows, or finishes an aggregate whose
/// partial runs elsewhere.
fn moves_or_finishes(node: &Arc<dyn ExecutionPlan>) -> bool {
    let finishes = node
        .downcast_ref::<AggregateExec>()
        .is_some_and(|aggregate| {
            matches!(
                aggregate.mode(),
                AggregateMode::Final | AggregateMode::FinalPartitioned
            )
        });
    finishes
        || node.is::<CoalescePartitionsExec>()
        || node.is::<SortPreservingMergeExec>()
        || node.is::<SortExec>()
        || node.is::<GlobalLimitExec>()
        || node.is::<LocalLimitExec>()
        || node.is::<ProjectionExec>()
        || node.is::<CooperativeExec>()
        || node.is::<IcebergCommitExec>()
}

/// The estimated bytes of the stages' rows that the coordinator computes over in `placed`: of
/// the stages it gathers under an operator other than those that only move or finish rows
/// ([`moves_or_finishes`]). A stage's rows are its statistics' bytes, else the bytes its tasks read
/// of files; `u64::MAX` for a stage with neither.
fn coordinator_input_bytes(placed: &Arc<dyn ExecutionPlan>, estimates: &Estimates<'_>) -> u64 {
    gathered_bytes(placed, false, estimates)
}

/// [`coordinator_input_bytes`], or with each stage counted at most the bytes of the inputs it
/// returns rows of, if `bounded` ([`bytes_at_most`]).
fn gathered_bytes(
    placed: &Arc<dyn ExecutionPlan>,
    bounded: bool,
    estimates: &Estimates<'_>,
) -> u64 {
    fn add(
        node: &Arc<dyn ExecutionPlan>,
        computed: bool,
        bounded: bool,
        estimates: &Estimates<'_>,
        bytes: &mut u64,
    ) {
        if let Some(gather) = node.downcast_ref::<GatherExec>() {
            if computed {
                let read: u64 = gather.tasks().iter().map(|task| task.bytes).sum();
                let estimate = match bounded {
                    true => bytes_at_most(gather.stage(), estimates),
                    false => estimated_bytes(gather.stage(), estimates),
                }
                .or((read > 0).then_some(read));
                *bytes = bytes.saturating_add(estimate.unwrap_or(u64::MAX));
            }
            return;
        }
        let computed = computed || !moves_or_finishes(node);
        for child in node.children() {
            add(child, computed, bounded, estimates, bytes);
        }
    }
    let mut bytes = 0;
    add(placed, false, bounded, estimates, &mut bytes);
    bytes
}

/// The bytes of `plan`'s rows by the query's estimates.
fn estimated_bytes(plan: &Arc<dyn ExecutionPlan>, estimates: &Estimates<'_>) -> Option<u64> {
    estimates.bytes(plan).map(|bytes| bytes as u64)
}

/// The bytes `plan` returns by its statistics, but at most those of the input it returns rows
/// of, for operators that return at most their input's rows and columns: a semi or anti join
/// returns rows of one input, as a filter, an aggregation by keys or a projection of columns do
/// of theirs. Statistics of joins without the distinct counts of their keys may be far above.
fn bytes_at_most(plan: &Arc<dyn ExecutionPlan>, estimates: &Estimates<'_>) -> Option<u64> {
    // A scan without statistics of its bytes by the sizes of its files, as its tasks read them.
    let own = estimated_bytes(plan, estimates).or_else(|| file_bytes(plan));
    let through = rows_of(plan).and_then(|input| bytes_at_most(input, estimates));
    match (own, through) {
        (Some(own), Some(through)) => Some(own.min(through)),
        (own, through) => own.or(through),
    }
}

/// The bytes of the files `plan` scans, if it is a scan of files.
fn file_bytes(plan: &Arc<dyn ExecutionPlan>) -> Option<u64> {
    let config = plan
        .downcast_ref::<DataSourceExec>()?
        .data_source()
        .downcast_ref::<FileScanConfig>()?;
    let bytes = config
        .file_groups
        .iter()
        .flat_map(|group| group.iter())
        .map(|file| file.object_meta.size)
        .sum::<u64>();
    (bytes > 0).then_some(bytes)
}

/// The input whose rows, and of them at most its columns, `plan` returns, if any.
fn rows_of(plan: &Arc<dyn ExecutionPlan>) -> Option<&Arc<dyn ExecutionPlan>> {
    let input = if let Some(join) = plan.downcast_ref::<HashJoinExec>() {
        match join.join_type() {
            JoinType::LeftSemi | JoinType::LeftAnti => join.left(),
            JoinType::RightSemi | JoinType::RightAnti => join.right(),
            _ => return None,
        }
    } else if let Some(projection) = plan.downcast_ref::<ProjectionExec>() {
        let columns_only = projection
            .expr()
            .iter()
            .all(|expr| expr.expr.is::<Column>());
        if !columns_only {
            return None;
        }
        projection.input()
    } else if let Some(aggregate) = plan.downcast_ref::<AggregateExec>() {
        // Groups of their keys, without values computed for each.
        if !aggregate.aggr_expr().is_empty() {
            return None;
        }
        aggregate.input()
    } else if plan.is::<FilterExec>()
        || plan.is::<RepartitionExec>()
        || plan.is::<CoalescePartitionsExec>()
        || plan.is::<CooperativeExec>()
    {
        plan.children()[0]
    } else {
        return None;
    };
    Some(input)
}

/// The dynamic filters that the scans of `planned` read and that the scans of `placed`, the plan
/// as the cut placed it, no longer do: in a stage, a filter survives when a node of the stage
/// produces it or a runtime filter fills it in the producers' scans; above the gathers, when the
/// scan still reads it.
fn stripped_dynamic_filters(
    planned: &Arc<dyn ExecutionPlan>,
    placed: &Arc<dyn ExecutionPlan>,
    codecs: &ExecutionCodecs,
) -> Result<usize> {
    Ok(stripped_filter_ids(planned, placed, codecs)?.len())
}

/// The ids of the dynamic filters that [`stripped_dynamic_filters`] counts.
fn stripped_filter_ids(
    planned: &Arc<dyn ExecutionPlan>,
    placed: &Arc<dyn ExecutionPlan>,
    codecs: &ExecutionCodecs,
) -> Result<HashSet<u64>> {
    let read = scan_dynamic_filters(planned, codecs)?;
    if read.is_empty() {
        return Ok(read);
    }
    let mut kept = HashSet::new();
    let mut stages = vec![];
    placed.apply(|node| {
        if let Some(gather) = node.downcast_ref::<GatherExec>() {
            stages.push(Arc::clone(gather.stage()));
            let uses = gather.tasks().iter().flat_map(|task| &task.filter_uses);
            kept.extend(uses.filter_map(|used| used.scan_filter));
            return Ok(TreeNodeRecursion::Jump);
        }
        kept.extend(node_scan_dynamic_filters(node, codecs));
        Ok(TreeNodeRecursion::Continue)
    })?;
    for stage in stages {
        let mut produced = HashSet::new();
        stage.apply(|node| {
            produced.extend(
                node.dynamic_expressions_produced()
                    .iter()
                    .filter_map(|expr| expr.expression_id()),
            );
            Ok(TreeNodeRecursion::Continue)
        })?;
        kept.extend(
            scan_dynamic_filters(&stage, codecs)?
                .into_iter()
                .filter(|id| produced.contains(id)),
        );
    }
    Ok(read.difference(&kept).copied().collect())
}

/// The bytes of the scans of `planned` that read a dynamic filter that `placed`, the plan as cut,
/// strips (see [`stripped_dynamic_filters`]), as a worker decodes them: what the filter would have
/// kept them from reading, at most all of it, which they now read. A placement that keeps a join here, away from the
/// scans its filter reaches, costs that as well as the gathered rows the join computes over.
fn unfiltered_scan_bytes(
    planned: &Arc<dyn ExecutionPlan>,
    placed: &Arc<dyn ExecutionPlan>,
    estimates: &Estimates<'_>,
    codecs: &ExecutionCodecs,
) -> Result<u64> {
    let stripped = stripped_filter_ids(planned, placed, codecs)?;
    if stripped.is_empty() {
        return Ok(0);
    }
    let mut bytes = 0u64;
    planned.apply(|node| {
        if node_scan_dynamic_filters(node, codecs)
            .iter()
            .any(|id| stripped.contains(id))
        {
            let scanned = node
                .downcast_ref::<DataSourceExec>()
                .and_then(|scan| scan.data_source().downcast_ref::<FileScanConfig>())
                .map(qualify::scan_bytes_of)
                .or_else(|| estimated_bytes(node, estimates));
            bytes = bytes.saturating_add(scanned.unwrap_or(u64::MAX));
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(bytes)
}

/// The ids of the dynamic filters that the scans of `plan` read.
fn scan_dynamic_filters(
    plan: &Arc<dyn ExecutionPlan>,
    codecs: &ExecutionCodecs,
) -> Result<HashSet<u64>> {
    let mut ids = HashSet::new();
    plan.apply(|node| {
        ids.extend(node_scan_dynamic_filters(node, codecs));
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(ids)
}

/// The ids of the dynamic filters in the predicate of `node`, if it is a scan with one.
fn node_scan_dynamic_filters(node: &Arc<dyn ExecutionPlan>, codecs: &ExecutionCodecs) -> Vec<u64> {
    FilteredScan::of(node, codecs).map_or(vec![], |scan| scan.dynamic_filters())
}

/// The plan of a query with its stages placed on the live workers, or why it runs whole on the
/// coordinator. The session's [`QueryPolicy`] goes with the query to its workers.
pub(crate) fn distribute(
    cluster: &Cluster,
    plan: Arc<dyn ExecutionPlan>,
    session: &SessionConfig,
) -> Result<Distributed> {
    let summaries = session.options().optimizer.hash_join_key_summary_pushdown;
    distribute_summarizing(cluster, plan, session, summaries)
}

/// As [`distribute`], with runtime filters that carry summaries of their keys only if
/// `summaries`: the session's `datafusion.optimizer.hash_join_key_summary_pushdown` as the
/// query was planned, which the workers' own joins may do without.
pub(crate) fn distribute_summarizing(
    cluster: &Cluster,
    plan: Arc<dyn ExecutionPlan>,
    session: &SessionConfig,
    summaries: bool,
) -> Result<Distributed> {
    let config = session.options().as_ref();
    let workers = operator_cost::workers_for(cluster, &plan)?;
    if workers.is_empty() {
        return Ok(Distributed::Unplaced(Unplaced::NoWorkers, None));
    }
    let lakeserve = LakeserveOptions::of(config)?;
    let options = &lakeserve.distributed;
    let buffered = Buffered::of(&plan, options);
    if buffered.is_none()
        && let Some(why) = kept_here(&workers, &plan, options, cluster.codecs())?
    {
        return Ok(Distributed::Unplaced(why, None));
    }
    let query = Arc::new(Query {
        id: cluster.next_query_id(),
        cluster: cluster.clone(),
        policy: QueryPolicy::of(session),
        options: cluster.changed_options(config),
        shared_sent: Default::default(),
    });
    if let Some(buffered) = buffered {
        return match buffered.place(query, &workers, options)? {
            Some(placed) => Distributed::placed(
                &plan,
                placed,
                PlacementClass::SingleWorker,
                cluster.codecs(),
            ),
            None => Ok(Distributed::Unplaced(Unplaced::SmallWrite, None)),
        };
    }
    // The joins that keep the tables they build tell them by the rows of the exchanges and
    // stages that they read, as the parts of plans that keep their rows do: by the fingerprints
    // of the query, if it carries them.
    let reuse = &lakeserve.reuse;
    let fingerprints = (reuse.enabled
        && (reuse.subplans || reuse.join_builds != JoinBuildReuse::Off))
        .then(|| {
            session
                .get_extension::<PlanFingerprints>()
                .unwrap_or_else(|| Arc::new(query_fingerprints(config)))
        });
    let mut planner = StagePlanner::new(query, &workers, options);
    planner.summaries = summaries;
    planner.config = Some(config);
    planner.estimates = Estimates::of_session(session);
    planner.history = session.get_extension::<CardinalityHistory>();
    planner.reuse = fingerprints.as_deref();
    planner.build_session =
        (reuse.enabled && reuse.join_builds != JoinBuildReuse::Off && !reuse.verify)
            .then_some(session);
    if let Some(single) = planner.single_worker_plan(&plan)? {
        return Distributed::placed(
            &plan,
            single,
            PlacementClass::SingleWorker,
            cluster.codecs(),
        );
    }
    // A group limit that admits the groups its partitions see does so in one process: the
    // partial aggregations of several workers would each admit others. The filters it handed the
    // scans below are left out where their stages are encoded.
    let plan = without_group_limits_as_seen(plan)?;
    let fan_out = PlacementClass::FanOut {
        workers: workers.len(),
    };
    // The client reads one stream: gathering it explicitly lets a plan that ends in a scan be cut.
    let root = if plan.properties().partitioning.partition_count() > 1
        || planner.row_work(&plan).is_some_and(|work| work.local > 0)
    {
        Arc::new(CoalescePartitionsExec::new(plan)) as Arc<dyn ExecutionPlan>
    } else {
        plan
    };
    // Partitioned joins are an improvement the plan can do without, should they not be placed.
    // Each cut tried places its split stages; only the one that runs counts them.
    let mut placed = None;
    if planner.shuffle_partitions.is_some() {
        let rewritten = PartitionCollectedJoins::new(
            options.replicated_scan_max_size,
            options.replicated_rows_inline_max_size,
        )
        .optimize(Arc::clone(&root), config)?;
        if !Arc::ptr_eq(&rewritten, &root)
            && let (Some(cut), stats) =
                planner.counting(|p| p.cut_checked(Arc::clone(&rewritten), config))?
        {
            placed = Some((rewritten, cut, stats));
        }
    }
    let placed = match placed {
        Some(placed) => Some(placed),
        None => match planner.counting(|p| p.cut_checked(Arc::clone(&root), config))? {
            (Some(cut), stats) => Some((Arc::clone(&root), cut, stats)),
            (None, _) => None,
        },
    };
    if planner.shuffle_partitions.is_some() {
        let (planned, cut) = match &placed {
            Some((planned, cut, _)) => (planned, Some(cut)),
            None => (&root, None),
        };
        if let (Some((rewritten, cut)), stats) =
            planner.counting(|p| p.exchanged_unions(planned, cut, config))?
        {
            cluster.placements().fanout(stats);
            return Distributed::placed(&rewritten, cut, fan_out, cluster.codecs());
        }
        if let (Some(branches), stats) =
            planner.counting(|p| p.union_branch_stages(planned, cut, config))?
        {
            cluster.placements().fanout(stats);
            return Distributed::placed(planned, branches, fan_out, cluster.codecs());
        }
    }
    match placed {
        Some((planned, cut, stats)) => {
            cluster.placements().fanout(stats);
            Distributed::placed(&planned, cut, fan_out, cluster.codecs())
        }
        None => Ok(Distributed::Unplaced(
            Unplaced::NotStaged,
            planner.refusal.into_inner(),
        )),
    }
}

/// The workers of another build that the warning about them names; it counts the rest.
const OTHER_BUILDS_NAMED: usize = 10;

/// The live workers that hash rows and talk to one another as this binary does, so that a
/// rolling upgrade runs queries on the workers already upgraded.
pub(crate) fn compatible_workers(cluster: &Cluster) -> Vec<WorkerInfo> {
    let fingerprint = cluster.codecs().fingerprint();
    let membership = cluster.membership();
    let (workers, others): (Vec<WorkerInfo>, Vec<WorkerInfo>) = membership
        .workers
        .iter()
        .cloned()
        .partition(|w| w.build_fingerprint == fingerprint);
    if !others.is_empty() && cluster.report_other_builds(membership.version) {
        let mut names: Vec<String> = others
            .iter()
            .take(OTHER_BUILDS_NAMED)
            .map(|w| format!("{} at {}", w.id, w.address))
            .collect();
        if others.len() > OTHER_BUILDS_NAMED {
            names.push(format!("{} more", others.len() - OTHER_BUILDS_NAMED));
        }
        log::warn!(
            "{} of {} workers run a build different from the coordinator's and take no queries \
             ({}); all nodes of a cluster must run the same Lakeserve build",
            others.len(),
            membership.workers.len(),
            names.join(", ")
        );
    }
    workers
}

/// Whether a join may sit beside the scan its filter reaches in a stage of `plan`: join pruning
/// put a build's rows in it, cut a scan, or put keys in a scan's predicate in place of a join's
/// filter; or `plan` holds rows in memory that a stage carries (`rows_inline_max`), which build a
/// join beside its probe as an evaluated build does.
pub(crate) fn touched_by_join_pruning(
    plan: &Arc<dyn ExecutionPlan>,
    rows_inline_max: usize,
) -> Result<bool> {
    let mut touched = false;
    plan.apply(|node| {
        touched |= evaluated_build_bytes(node).is_some()
            || in_memory_rows_bytes(node)
                .is_some_and(|bytes| rows_inline_max > 0 && bytes <= rows_inline_max as u64)
            || shared_build_reference(node)
            || parquet_scan(node).is_some_and(|(config, source)| {
                bytes_before_pruning(config).is_some()
                    || source.filter().is_some_and(|predicate| {
                        predicate
                            .exists(|expr| Ok(expr.is::<KeySetExpr>()))
                            .unwrap_or(false)
                    })
            });
        Ok(if touched {
            TreeNodeRecursion::Stop
        } else {
            TreeNodeRecursion::Continue
        })
    })?;
    Ok(touched)
}

/// Whether `plan` is a reference to a shared build's rows.
fn shared_build_reference(plan: &Arc<dyn ExecutionPlan>) -> bool {
    plan.is::<crate::shared_build::SharedBuildExec>()
}

/// `plan` without what the summaries of join keys need of its scans: they no longer prune files
/// by bounds as they open, and their units cut from files carry no statistics for it, as with
/// `datafusion.optimizer.hash_join_key_summary_pushdown` off.
pub(crate) fn without_key_summary_scans(
    plan: Arc<dyn ExecutionPlan>,
) -> Result<Arc<dyn ExecutionPlan>> {
    // A small indexed top-N has a single scan whose dynamic filter and
    // reader queue can use the same bounds even in the absence of joins.
    if crate::parts::uses_index_bounds(&plan) {
        return Ok(plan);
    }
    plan.transform_up(|node| {
        Ok(match without_statistics_bounds(&node) {
            Some(scan) => Transformed::yes(scan),
            None => Transformed::no(node),
        })
    })
    .map(|transformed| transformed.data)
}

/// Why `plan` runs whole on the coordinator by design, before any part of it is tried as a stage:
/// there are no `workers`, it reads with storage credentials of its own, it is a small write, or
/// it reads no table files (a query of values, metadata or catalogs, which the coordinator
/// answers faster than it would send it). [`distribute`] and [`classify`] both start here, so a
/// query planned for the coordinator is placed there.
pub(crate) fn kept_here(
    workers: &[WorkerInfo],
    plan: &Arc<dyn ExecutionPlan>,
    options: &DistributedOptions,
    codecs: &ExecutionCodecs,
) -> Result<Option<Unplaced>> {
    if workers.is_empty() {
        return Ok(Some(Unplaced::NoWorkers));
    }
    // Storage credentials that a read gave stay in this process: workers would neither have
    // them nor read the table with others.
    if reads_scoped_store(plan)? {
        return Ok(Some(Unplaced::ScopedStore));
    }
    if small_write(plan, options.single_worker_threshold)? {
        return Ok(Some(Unplaced::SmallWrite));
    }
    if !reads_splittable_input(plan, codecs)? {
        return Ok(Some(Unplaced::NoFiles));
    }
    Ok(None)
}

/// Whether a stage could split files or provider-defined units between workers.
fn reads_splittable_input(plan: &Arc<dyn ExecutionPlan>, codecs: &ExecutionCodecs) -> Result<bool> {
    plan.exists(|node| {
        Ok(parquet_scan(node)
            .is_some_and(|(config, _)| config.file_groups.iter().any(|group| !group.is_empty()))
            || matches!(
                codecs.placement(node.as_ref()),
                Some(ExecutionPlacement::Scan(_))
            ))
    })
}

/// Where `plan` would run, before join pruning: on the coordinator if it stays there by design
/// ([`kept_here`]), on a single worker if it would (as [`StagePlanner::single_worker_plan`]
/// decides with what join pruning leaves of its scans), else fanned out over every compatible
/// worker.
pub(crate) fn classify(
    cluster: &Cluster,
    plan: &Arc<dyn ExecutionPlan>,
    options: &DistributedOptions,
) -> Result<Classification> {
    let workers = operator_cost::workers_for(cluster, plan)?;
    if !workers.is_empty() && Buffered::of(plan, options).is_some() {
        return Ok(Classification {
            class: PlacementClass::SingleWorker,
        });
    }
    if kept_here(&workers, plan, options, cluster.codecs())?.is_some() {
        return Ok(Classification::local());
    }
    let workers = expected_workers(cluster, plan, options, &workers)?;
    Ok(Classification {
        class: match workers {
            0 => PlacementClass::Local,
            1 => PlacementClass::SingleWorker,
            workers => PlacementClass::FanOut { workers },
        },
    })
}

/// The workers that would run `plan`: one if it would run on a single worker, weighed by the bytes
/// placement weighs ([`SingleWorkerScans::placement_bytes`]), else every compatible worker. Before
/// join pruning, a plan whose scans pruning may still cut is not taken as few-ranged.
fn expected_workers(
    cluster: &Cluster,
    plan: &Arc<dyn ExecutionPlan>,
    options: &DistributedOptions,
    workers: &[WorkerInfo],
) -> Result<usize> {
    if workers.len() <= 1 || effects(plan)? != Effects::None {
        return Ok(workers.len());
    }
    let Some(scans) = SingleWorkerScans::with_codecs(
        plan,
        options.replicated_rows_inline_max_size,
        cluster.codecs(),
    )?
    else {
        return Ok(workers.len());
    };
    // After pruning, placement no longer takes the few ranges left for few.
    let ranges = match options.join_pruning_placement {
        true => usize::MAX,
        false => scans.ranges(),
    };
    let single = runs_on_single_worker(
        scans.placement_bytes(options),
        ranges,
        workers,
        options.single_worker_threshold,
    );
    let whole = single_worker_ranking(
        cluster,
        plan,
        &scans,
        single,
        workers,
        options,
        Weighing::Predict,
    );
    Ok(if whole.ranking.is_some() {
        1
    } else {
        workers.len()
    })
}

/// The workers ranked for running `plan`, which reads `scans`, whole on one of them, if it runs
/// on one worker; `None` if it is spread over the workers.
///
/// It may run on one worker if it is `small` enough ([`runs_on_single_worker`]); then it does
/// where that is estimated to cost less than spreading it ([`whole_or_spread`]), weighed by the
/// bytes placement weighs ([`SingleWorkerScans::placement_bytes`]).
fn single_worker_ranking(
    cluster: &Cluster,
    plan: &Arc<dyn ExecutionPlan>,
    scans: &SingleWorkerScans<'_>,
    small: bool,
    workers: &[WorkerInfo],
    options: &DistributedOptions,
    weighing: Weighing,
) -> Weighed {
    if options.spread_by_cost && !cluster.codecs().is_empty() && (small || scans.ranges() == 1) {
        let shares = options
            .fanout_load_aware
            .then(|| cluster.shares().of(workers))
            .flatten();
        let sites = shares.map_or(workers.len() as f64, |s| s.iter().sum());
        if operator_cost::estimate(qualify::without_coalesce(plan), cluster.codecs(), sites)
            .is_some_and(|work| work.split)
        {
            return Weighed::default();
        }
    }
    // A provider's only unit cannot be divided even for a large scan. For small
    // whole plans, prefer the largest unit's owner without inventing Parquet reads.
    if let Some(unit) = scans.largest_unit {
        if !small && scans.ranges() > 1 {
            return Weighed::default();
        }
        let ranking = ranked_workers(workers, &unit.locality, 0)
            .into_iter()
            .enumerate()
            .map(|(i, w)| (w, if i == 0 { unit.bytes } else { 0 }))
            .collect();
        return Weighed {
            ranking: Some(ranking),
            ..Default::default()
        };
    }
    if !small {
        return Weighed::default();
    }
    // Peer reads where they happen: of files of stores the caches serve, on workers that serve.
    let stores = scans.files.iter().map(|&(store, _)| store);
    let peer_reads = split::reads_peers(options.peer_cache_reads, workers, stores);
    let (stages, collects) = spread_stages(plan);
    let single_scan = workers.len() > 1
        && options.spread_by_cost
        && !scans.pruned
        && scans.build_bytes == 0
        && scans.splits.len() == 1
        && scans.ranges() > 1
        && stages == 1
        && !collects;
    let reads = if workers.len() > 1 && options.spread_by_cost && collects {
        spread_reads(plan, scans, options, workers)
    } else {
        HashMap::new()
    };
    let mut choice = whole_or_spread(
        cluster,
        scans.splits.iter().flat_map(|(node, splits)| {
            let read = reads.get(node).copied().unwrap_or_default();
            splits.iter().map(move |split| (split, read))
        }),
        scans.placement_bytes(options),
        stages,
        workers,
        options,
        weighing,
        peer_reads,
        single_scan.then_some((plan, scans)),
    );
    // A limit can rule out learning without changing the input to placement.
    if single_scan {
        choice.scan_node = Some(scans.splits[0].0);
    }
    choice
}

/// The idle costs of the chosen placement and, for a whole run, its worker ranking.
#[derive(Default)]
struct Weighed {
    ranking: Option<Vec<(usize, u64)>>,
    idle: Vec<f64>,
    /// Reuse the choice only at the very same independently partitioned leaf.
    scan_node: Option<usize>,
    work: Option<u64>,
    /// Confirmed core seconds of the complete scan, when used instead of the decode rate.
    measured: Option<f64>,
    /// This decision relies on shared file pages, not worker block caches.
    shared_pages: bool,
}

/// The stages that `plan` runs in on every worker if it is spread over them: one, and one more
/// for each hash repartition, which becomes an exchange between stages. Also whether
/// any join could repeat a scan on several workers, worth inspecting the stages for.
fn spread_stages(plan: &Arc<dyn ExecutionPlan>) -> (usize, bool) {
    let mut collects = false;
    let mut stages = 1;
    let _ = plan.apply(|node| {
        collects =
            collects || portability::split(node.as_ref()) == portability::Split::CollectsBuild;
        if node
            .downcast_ref::<datafusion::physical_plan::repartition::RepartitionExec>()
            .is_some_and(|repartition| {
                matches!(
                    repartition.partitioning(),
                    datafusion::physical_expr::Partitioning::Hash(..)
                )
            })
        {
            stages += 1;
        }
        Ok(TreeNodeRecursion::Continue)
    });
    (stages, collects)
}

/// Distinguish computations over the same columns. Only a single chain
/// over an independently splittable scan can use a whole-query sample.
fn execution_key(
    plan: &Arc<dyn ExecutionPlan>,
    scans: &SingleWorkerScans<'_>,
    ranges: u64,
    decoded: u64,
) -> Option<u64> {
    use std::hash::{Hash, Hasher};

    use datafusion::physical_expr::Partitioning;

    let mut hash = twox_hash::XxHash3_64::default();
    (ranges, decoded).hash(&mut hash);
    let visited = plan
        .apply(|node| {
            if node.fetch().is_some() || node.is::<GlobalLimitExec>() {
                return Ok(TreeNodeRecursion::Stop);
            }
            if let Some((config, _)) = parquet_scan(node) {
                // As in leaf qualification, a limit or ordering can require
                // a single task. A bucket can also tie multiple ranges together.
                if config.limit.is_some()
                    || !config.output_ordering.is_empty()
                    || matches!(
                        config.output_partitioning,
                        Some(Partitioning::KeyGrouped(_))
                    )
                {
                    return Ok(TreeNodeRecursion::Stop);
                }
            } else if !(node.is::<CoalescePartitionsExec>()
                || node.is::<RepartitionExec>()
                || node.is::<CooperativeExec>()
                || node.is::<AggregateExec>()
                || node.is::<FilterExec>()
                || node.is::<ProjectionExec>())
            {
                return Ok(TreeNodeRecursion::Stop);
            }
            node.name().hash(&mut hash);
            if let Some(aggregate) = node.downcast_ref::<AggregateExec>() {
                for expression in aggregate.aggr_expr() {
                    expression.fun().name().hash(&mut hash);
                    expression.is_distinct().hash(&mut hash);
                }
            }
            node.apply_expressions(&mut |expression| {
                expression.hash(&mut hash);
                Ok(TreeNodeRecursion::Continue)
            })?;
            Ok(TreeNodeRecursion::Continue)
        })
        .ok()?;
    if visited == TreeNodeRecursion::Stop {
        return None;
    }
    for (store, file) in &scans.files {
        store.hash(&mut hash);
        file.object_meta.e_tag.hash(&mut hash);
        file.object_meta.version.hash(&mut hash);
    }
    Some(hash.finish())
}

/// Whether weighing a piece of work places it, and so records the choice that the next weighing
/// of it continues from ([`spread::Memory`]), or only predicts where it will be placed, as
/// classifying a plan before planning it does, any number of times.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Weighing {
    Predict,
    Place,
}

/// The workers ranked for running work small enough for one worker, which reads `splits` and
/// decodes `decoded` bytes, whole on the first; `None` if it is to be spread over the owners of
/// its ranges instead, in `stages` stages, as [`spread::choose`] weighs it by where its ranges
/// were read and how busy the workers are. Without `spread_by_cost`, or with one worker, it
/// runs whole on the worker owning the most of it.
#[expect(clippy::too_many_arguments)]
fn whole_or_spread<'a>(
    cluster: &Cluster,
    splits: impl Iterator<Item = (&'a Split, Read)> + Clone,
    decoded: u64,
    stages: usize,
    workers: &[WorkerInfo],
    options: &DistributedOptions,
    weighing: Weighing,
    peer_reads: bool,
    scan: Option<(&Arc<dyn ExecutionPlan>, &SingleWorkerScans<'_>)>,
) -> Weighed {
    if workers.len() < 2 || !options.spread_by_cost {
        let ranges = splits.map(|(split, _)| split);
        return Weighed {
            ranking: Some(split::by_owned_bytes(workers, ranges)),
            ..Weighed::default()
        };
    }
    let splits: Vec<_> = splits.collect();
    let mut recent = cluster.recent(workers);
    let ranges = work_key(&splits);
    // A long scan can use the idle workers to finish sooner. Once queries
    // overlap, splitting it can leave a later short query no worker of
    // its own. Use the usual locality and queue costs then, without even
    // hashing the expressions or asking the worker for a sample.
    let work = scan
        .filter(|_| {
            recent.iter().all(|worker| worker.running == 0.0)
                && cluster.quiet(weighing == Weighing::Place)
        })
        .and_then(|(plan, scans)| execution_key(plan, scans, ranges, decoded));
    let (previous, history) = cluster.previous_choice(ranges, work);
    // During overlapping queries a request's latency includes the wait
    // already represented by the task histories. Keep the shared rates
    // for that aggregate estimate. Individual ranges still use each
    // worker's observed prices in placement and steering.
    if history.is_some() && crate::steer::model::Priors::new(options, peer_reads).measure {
        let reports = cluster.routing();
        for (info, load) in workers.iter().zip(&mut recent) {
            load.timings = reports.get(&info.id).and_then(|r| r.routing.scan_timings);
        }
    }
    let measured =
        history.and_then(|history| history.price(&recent, decoded, workers, options, peer_reads));
    // Locality is common to all users of these ranges. Savings predicted
    // for an expensive expression do not pay to move a cheaper one.
    let previous = match measured {
        Some(_) => history.map(|history| history.placement),
        None => previous,
    };
    let distribution = if let Some(cpu) = measured
        && peer_reads
        && options.fanout_load_bound == 0.0
    {
        placement::Distribution::Timed {
            cluster,
            options,
            cpu,
        }
    } else {
        placement::Distribution::Bytes(split::load_bound(options.fanout_load_bound, peer_reads))
    };
    // Only a confirmed price for an isolated scan can use the host's page cache.
    // Keep the ordinary locality estimate for unmeasured work and under load.
    let fetch = if peer_reads {
        spread::Fetch::Peer
    } else if measured.is_some()
        // If even one worker can start every range at once, the extra tasks
        // may duplicate setup without adding any scan parallelism. Leave the
        // ordinary switching cost in place for those scans.
        && workers.iter().all(|worker| splits.len() > worker.cores as usize)
        && scan.is_some_and(|(_, scans)| scans.shares_page_cache(workers))
    {
        spread::Fetch::PageCache
    } else {
        spread::Fetch::Store
    };
    let (choice, idle, memory) = spread::choose(
        splits,
        decoded,
        stages,
        workers,
        distribution,
        &recent,
        cluster.locality(),
        previous,
        fetch,
        measured,
    );
    if weighing == Weighing::Place {
        cluster.remember_choice(ranges, measured.and(work), memory);
    }
    let (ranking, shared_pages) = match choice {
        spread::Choice::Whole(ranking) => (Some(ranking), false),
        spread::Choice::Spread => (None, false),
        spread::Choice::SharedPages => (None, true),
    };
    Weighed {
        work,
        measured,
        shared_pages,
        ranking,
        idle,
        scan_node: None,
    }
}

/// What identifies a piece of work across queries: the ranges and columns it reads,
/// and which it repeats when spread.
fn work_key(splits: &[(&Split, Read)]) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut hasher = twox_hash::XxHash3_64::default();
    for (split, read) in splits {
        read.hash(&mut hasher);
        split.file.object_meta.location.as_ref().hash(&mut hasher);
        split.range.hash(&mut hasher);
        split.columns.hash(&mut hasher);
    }
    hasher.finish()
}

/// The scans of `plan` that every worker of a stage reads whole, as the build sides of collected
/// joins, in the stages it would be cut into on more than one worker: what [`StagePlanner::cut`]
/// would find, without placing anything. A collected join outside any stage builds on the
/// coordinator, once, over the stages its build side is cut into.
pub(crate) fn replicated_scans(
    plan: &Arc<dyn ExecutionPlan>,
    rows_inline_max: usize,
) -> HashSet<usize> {
    replicating_stages(plan, rows_inline_max)
        .into_iter()
        .flat_map(|stage| stage.replicated)
        .collect()
}

/// A leaf can add a copy of an input only if at least two of the units that
/// `place_leaf` assigns have work. A bucket group is one unit across all its scans.
fn can_repeat_build(partitioned: &[PartitionedScan<'_>], ranges: &HashMap<usize, usize>) -> bool {
    match key_groups(partitioned) {
        None => false,
        Some(Some(groups)) => (0..groups)
            .filter(|&i| {
                partitioned
                    .iter()
                    .any(|scan| !scan.config.file_groups[i].is_empty())
            })
            .nth(1)
            .is_some(),
        Some(None) => {
            partitioned
                .iter()
                .filter_map(|scan| ranges.get(&scan.node))
                .sum::<usize>()
                > 1
        }
    }
}

/// Which scans would be read whole if the query were spread. An intermediate stage runs
/// on every worker. A leaf stage runs only where its partitioned ranges are placed.
fn spread_reads(
    plan: &Arc<dyn ExecutionPlan>,
    scans: &SingleWorkerScans<'_>,
    options: &DistributedOptions,
    workers: &[WorkerInfo],
) -> HashMap<usize, Read> {
    let ranges: HashMap<_, _> = scans
        .splits
        .iter()
        .map(|(node, splits)| (*node, splits.len()))
        .collect();
    let mut reads = HashMap::new();
    for (i, stage) in replicating_stages(plan, options.replicated_rows_inline_max_size)
        .into_iter()
        .enumerate()
    {
        if stage.replicated_bytes > options.replicated_scan_max_size {
            continue;
        }
        let read = if stage.exchanges.is_empty() {
            if !can_repeat_build(&stage.partitioned, &ranges) {
                continue;
            }
            for scan in stage.partitioned {
                reads.insert(scan.node, Read::Partitioned(i + 1));
            }
            Read::Repeated(i + 1)
        } else if workers.iter().all(|w| !w.address.is_empty())
            && co_partitioned(&stage.exchanges).unwrap_or(false)
        {
            Read::All
        } else {
            continue;
        };
        for node in stage.replicated {
            reads.insert(node, read);
        }
    }
    reads
}

/// Stages that could repeat scans if the planner cut this plan, without placing anything.
fn replicating_stages(
    plan: &Arc<dyn ExecutionPlan>,
    rows_inline_max: usize,
) -> Vec<StageInputs<'_>> {
    fn walk<'a>(
        plan: &'a Arc<dyn ExecutionPlan>,
        found: &mut Vec<StageInputs<'a>>,
        rows_inline_max: usize,
    ) {
        if GatherMode::of(plan).is_some() && stage(plan.children()[0], found, rows_inline_max) {
            return;
        }
        for child in plan.children() {
            walk(child, found, rows_inline_max);
        }
    }
    fn stage<'a>(
        plan: &'a Arc<dyn ExecutionPlan>,
        found: &mut Vec<StageInputs<'a>>,
        rows_inline_max: usize,
    ) -> bool {
        let mut leaf = StageInputs::carrying(rows_inline_max);
        if leaf_qualifies(plan, &mut leaf) && leaf.has_files() && leaf.disjoint() {
            if !leaf.replicated.is_empty() {
                found.push(leaf);
            }
            return true;
        }
        let mut intermediate = StageInputs::carrying(rows_inline_max);
        if !intermediate_qualifies(plan, &mut intermediate) || intermediate.exchanges.is_empty() {
            return false;
        }
        let before = found.len();
        for exchange in &intermediate.exchanges {
            if !stage(exchange.input, found, rows_inline_max) {
                found.truncate(before);
                return false;
            }
        }
        if !intermediate.replicated.is_empty() {
            found.push(intermediate);
        }
        true
    }
    let mut found = vec![];
    // The client reads one stream, which gathers a plan of several partitions.
    if plan.properties().partitioning.partition_count() > 1
        && stage(plan, &mut found, rows_inline_max)
    {
        return found;
    }
    walk(plan, &mut found, rows_inline_max);
    found
}

/// Whether a query whose scans read `bytes` in `splits` ranges runs on a single worker: with one
/// worker, a cut would leave its joins and aggregations to the coordinator.
fn runs_on_single_worker(
    bytes: u64,
    splits: usize,
    workers: &[WorkerInfo],
    threshold: u64,
) -> bool {
    let fewest_cores = workers.iter().map(|w| w.cores as usize).min();
    workers.len() == 1
        || bytes <= threshold
        || (fewest_cores.is_some_and(|cores| splits <= cores)
            && bytes <= FEW_RANGES_FACTOR * threshold)
}

/// `plan` without the group limits that admit the groups their partitions see, in one process.
fn without_group_limits_as_seen(plan: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
    plan.transform_up(|node| {
        Ok(match node.downcast_ref::<GroupLimitExec>() {
            Some(limit) if limit.admits_as_seen() => Transformed::yes(Arc::clone(limit.input())),
            _ => Transformed::no(node),
        })
    })
    .map(|transformed| transformed.data)
}

fn replace_children(
    plan: Arc<dyn ExecutionPlan>,
    children: Vec<Arc<dyn ExecutionPlan>>,
) -> Result<Arc<dyn ExecutionPlan>> {
    plan.replace_children(
        children,
        ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
    )
}

/// Cuts one query's plan into stages for the current workers.
struct StagePlanner<'a> {
    query: Arc<Query>,
    workers: &'a [WorkerInfo],
    options: &'a DistributedOptions,
    /// The partition count of exchanges; `None` with one worker or one that peers cannot reach.
    shuffle_partitions: Option<usize>,
    next_exchange: u32,
    /// The fingerprints of the query of a session that reuses what the parts of its plans
    /// compute: its stages and exchanges are planned with the fingerprints of their rows.
    reuse: Option<&'a PlanFingerprints>,
    build_session: Option<&'a SessionConfig>,
    /// The rows that earlier queries observed, if the session keeps them.
    history: Option<Arc<CardinalityHistory>>,
    /// Why the last part of the plan tried as a stage did not qualify.
    refusal: RefCell<Option<WhyNot>>,
    /// Whether each branch of a union kept here is tried as a stage of its own
    /// ([`StagePlanner::union_branch_stages`]).
    stage_union_branches: bool,
    /// The runtime filters forwarded so far ([`StagePlanner::forward_targets`]): the exchange
    /// node whose producers wait, and the nodes under the build side of the join they wait for.
    forwarded_waits: RefCell<Vec<(usize, Arc<HashSet<usize>>)>>,
    /// Whether runtime filters may carry summaries of their keys: the session's
    /// `datafusion.optimizer.hash_join_key_summary_pushdown` as the query was planned.
    summaries: bool,
    /// The query's estimates, by which the planner sizes stages, exchanges and filters as the
    /// optimizer rules sized the plan (see [`Estimates`]).
    estimates: Estimates<'static>,
    /// The workers' shares of split stages ([`Shares`]), taken once for the query so that its
    /// stages agree; `None` if they are placed by cores alone.
    ///
    /// [`Shares`]: crate::shedding::Shares
    shares: Option<Vec<f64>>,
    /// What placing split stages did since it was last taken: one cut's worth.
    fanout_stats: RefCell<FanoutStats>,
    /// The single scan already priced as a complete query, including its expressions.
    single_scan: RefCell<Option<Weighed>>,
    /// The session's options, by which a scan's streams share its files or not; scans are
    /// steered only with them (see [`crate::steer`]).
    config: Option<&'a ConfigOptions>,
}

/// A plan with its unions' branches exchanged, and that plan as cut.
type Exchanged = (Arc<dyn ExecutionPlan>, Arc<dyn ExecutionPlan>);

impl<'a> StagePlanner<'a> {
    /// The table versions of the files `stage` scans, for what the worker that runs it observes;
    /// none if the coordinator keeps no history.
    fn file_tables(&self, stage: &Arc<dyn ExecutionPlan>) -> Vec<FileTable> {
        if self.reuse.is_some() || self.query.cluster.reports().is_some() {
            crate::reports::file_tables(stage, self.reuse.is_some())
        } else {
            vec![]
        }
    }

    /// Whether the workers that run a stage report what it observed for the coordinator's
    /// history: if it keeps one, and the stage scans tables (`file_tables`) or `reads_exchanges`,
    /// whose rows the stage's operators are keyed by as the plans that feed them (see
    /// [`crate::reports::history_read`]).
    fn observes(&self, file_tables: &[FileTable], reads_exchanges: bool) -> bool {
        self.query.cluster.reports().is_some() && (!file_tables.is_empty() || reads_exchanges)
    }

    fn new(query: Arc<Query>, workers: &'a [WorkerInfo], options: &'a DistributedOptions) -> Self {
        // Exchanges hash rows over one partition per worker core.
        let shuffle_partitions = (workers.len() > 1
            && workers.iter().all(|w| !w.address.is_empty()))
        .then(|| workers.iter().map(|w| w.cores as usize).sum());
        let shares = (options.fanout_load_aware && workers.len() > 1)
            .then(|| query.cluster.shares().of(workers))
            .flatten();
        Self {
            query,
            workers,
            options,
            shuffle_partitions,
            next_exchange: 1,
            reuse: None,
            build_session: None,
            history: None,
            refusal: RefCell::new(None),
            stage_union_branches: false,
            forwarded_waits: RefCell::new(vec![]),
            summaries: true,
            estimates: Estimates::unregistered(),
            shares,
            fanout_stats: RefCell::default(),
            single_scan: RefCell::default(),
            config: None,
        }
    }

    /// The owners of the partitions of an exchange of `partitions` that a stage reads: by the
    /// workers' cores, memory and shares ([`crate::ownership`]), or equally for a stage that
    /// `writes`, whose writers' files would otherwise differ in size.
    pub(super) fn ownership(&self, partitions: usize, writes: bool) -> Ownership {
        if writes || !self.options.weighted_shuffle_ownership {
            return Ownership::round_robin(partitions, self.workers.len());
        }
        #[cfg(test)]
        if let Some(weights) = self.query.cluster.owner_weights() {
            return Ownership::weighted(partitions, &weights);
        }
        let weights: Vec<f64> = capacities(self.workers)
            .into_iter()
            .enumerate()
            .map(|(index, capacity)| {
                let share = self.shares.as_ref().and_then(|shares| shares.get(index));
                weight(capacity, share.copied())
            })
            .collect();
        Ownership::weighted(partitions, &weights)
    }

    /// What `cut` returns, with what placing the split stages of that cut did.
    fn counting<T>(
        &mut self,
        cut: impl FnOnce(&mut Self) -> Result<T>,
    ) -> Result<(T, FanoutStats)> {
        self.fanout_stats.take();
        let cut = cut(self)?;
        Ok((cut, self.fanout_stats.take()))
    }

    /// The plan with its stages cut out, or `None` if nothing qualifies or the cut plan no
    /// longer gives an operator the distribution or ordering it was planned for.
    fn cut_checked(
        &mut self,
        root: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        let root = match &self.history {
            Some(history) => group_once(root, history)?,
            None => root,
        };
        let placed = self.cut(root)?;
        if !placed.transformed {
            return Ok(None);
        }
        // Scans left here lose the dynamic filters no node produces, as a partitioned join's.
        let placed = strip_orphaned_dynamic_filters(placed.data, self.query.cluster.codecs())?;
        // The cut runs after the physical optimizer: check the plan again.
        match check_plan_tree_sanity(&placed, &config.optimizer) {
            Ok(_) => Ok(Some(placed)),
            Err(e) => {
                log::warn!("not distributing a plan that fails the sanity check once cut: {e}");
                self.refuse(WhyNot::of(Reason::SanityCheck));
                Ok(None)
            }
        }
    }

    /// Replaces the highest qualifying subtrees below gathering nodes with gathers of stages, in
    /// every input of what stays here: a join collected here builds over the stages of its build
    /// side, as it probes those of its probe side.
    fn cut(&mut self, plan: Arc<dyn ExecutionPlan>) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
        // A union of exchanges partition by partition runs only in the stage that reads them.
        if plan.is::<PartitionedUnionExec>() {
            return Ok(Transformed::no(plan));
        }
        if plan.is::<IcebergCommitExec>() {
            let input = plan.children()[0];
            let writer = qualify::without_coalesce(input);
            if let Some(stage) = self.gather_stage(writer, GatherMode::Union { fetch: None })? {
                let input = GatherMode::Union { fetch: None }.on_worker(stage);
                return Ok(Transformed::yes(replace_children(plan, vec![input])?));
            }
        }
        if let Some(gather) = GatherMode::of(&plan) {
            let child = Arc::clone(plan.children()[0]);
            if let Some(stage) = self.gather_stage(&child, gather)? {
                return Ok(Transformed::yes(replace_children(plan, vec![stage])?));
            }
        }
        // A union that stays here concatenates its branches' partitions, which need not come
        // from one process: each branch that no gathering node starts runs as a stage of its own
        // and is gathered, rather than only the inputs of its operators. Otherwise the joins and
        // aggregations at the top of a branch, between the union and the exchanges they read,
        // would run here over the gathered rows of those exchanges.
        let union_branches = self.stage_union_branches && plan.is::<UnionExec>();
        let mut changed = false;
        let mut children = vec![];
        for child in plan.children() {
            if union_branches
                && GatherMode::of(child).is_none()
                && let Some(stage) = self.gather_stage(child, GatherMode::Union { fetch: None })?
            {
                changed = true;
                children.push(stage);
                continue;
            }
            let child = self.cut(Arc::clone(child))?;
            changed |= child.transformed;
            children.push(child.data);
        }
        if changed {
            Ok(Transformed::yes(replace_children(plan, children)?))
        } else {
            Ok(Transformed::no(plan))
        }
    }

    /// The gather of `plan` run as a stage, if it qualifies and can be encoded.
    fn gather_stage(
        &mut self,
        plan: &Arc<dyn ExecutionPlan>,
        gather: GatherMode,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        if matches!(gather, GatherMode::Union { fetch: None })
            && let Some(work) = self.row_work(plan)
            && work.local > 0
            && let Some(stage) = self.gather_below(plan, work.local)?
        {
            return Ok(Some(stage));
        }
        self.gather_at(plan, gather)
    }

    fn gather_at(
        &mut self,
        plan: &Arc<dyn ExecutionPlan>,
        gather: GatherMode,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        let top = match &gather {
            GatherMode::Merge {
                ordering,
                fetch: Some(fetch),
            } => fetched_top_n(plan, ordering, *fetch),
            _ => None,
        };
        let stage = match top {
            Some(top) if !uses_scalar_subquery(plan)? => self.leaf_stage(plan, top),
            _ => self.stage_plan(plan)?,
        };
        match stage {
            Some(StagePlan::Leaf { plan, partitioned }) => {
                self.leaf_gather(plan, &partitioned, gather)
            }
            Some(StagePlan::Extension { plan, scans }) => {
                self.extension_gather(plan, &scans, gather)
            }
            Some(StagePlan::Intermediate {
                plan,
                inputs,
                partitions,
            }) => self.intermediate_gather(plan, &inputs, partitions, gather),
            None => Ok(None),
        }
    }

    /// `planned` with an exchange for each branch of its unions that no stage holds
    /// ([`ExchangeUnionBranches`]), and that plan as cut, when it moves work off the coordinator
    /// that is worth an exchange.
    ///
    /// The gate is the coordinator's input: the estimated bytes of gathered rows that it computes
    /// over in `cut` ([`coordinator_input_bytes`]), with the bytes of the scans that lose their
    /// dynamic filters as the joins producing them stay here ([`unfiltered_scan_bytes`]): a join
    /// over few gathered rows costs the coordinator little, but what its filter would have
    /// pruned is read whole. The rewrite is taken only when that is more
    /// than one exchange's price ([`exchange_bytes`], 128 MiB unless `costed_join_exchange_bytes`
    /// sets it), and the rewritten plan, as cut, leaves the coordinator less and runs every
    /// [`PartitionedUnionExec`] in a stage. The price is the join-distribution cost model's: what
    /// a stage boundary, its start on every worker and the pipeline it breaks cost. Below it the
    /// coordinator finishes the gathered rows sooner than another stage boundary lets the
    /// workers. A stage without an estimate counts as unbounded: an exchange added to small rows
    /// costs one stage boundary, a gather kept over large rows serializes the union on the
    /// coordinator. With no `cut`, nothing places the plan, and any placement of the rewritten
    /// one is taken.
    fn exchanged_unions(
        &mut self,
        planned: &Arc<dyn ExecutionPlan>,
        cut: Option<&Arc<dyn ExecutionPlan>>,
        config: &ConfigOptions,
    ) -> Result<Option<Exchanged>> {
        let here = match cut {
            Some(cut) if coordinator_residue(cut)?.is_empty() => return Ok(None),
            Some(cut) => coordinator_input_bytes(cut, &self.estimates).saturating_add(
                unfiltered_scan_bytes(planned, cut, &self.estimates, self.query.cluster.codecs())?,
            ),
            None => u64::MAX,
        };
        log::debug!(
            "query {}: the coordinator computes over {here} bytes of gathered rows and of scans \
             whose dynamic filters the placement strips; an exchange costs {}",
            self.query.id,
            exchange_bytes(self.options)
        );
        if here <= exchange_bytes(self.options) {
            return Ok(None);
        }
        let rewritten = ExchangeUnionBranches::new(
            self.options.replicated_scan_max_size,
            self.options.replicated_rows_inline_max_size,
        )
        .rewrite(Arc::clone(planned))?;
        if Arc::ptr_eq(&rewritten, planned) {
            return Ok(None);
        }
        let Some(exchanged) = self.cut_checked(Arc::clone(&rewritten), config)? else {
            return Ok(None);
        };
        let residue = coordinator_residue(&exchanged)?;
        let there = coordinator_input_bytes(&exchanged, &self.estimates).saturating_add(
            unfiltered_scan_bytes(
                &rewritten,
                &exchanged,
                &self.estimates,
                self.query.cluster.codecs(),
            )?,
        );
        if residue.iter().any(|name| name == "PartitionedUnionExec")
            || (cut.is_some() && there >= here)
        {
            return Ok(None);
        }
        log::debug!(
            "query {}: unions exchanged by branch; the coordinator computes over {there} bytes of \
             gathered rows, not {here}",
            self.query.id
        );
        Ok(Some((rewritten, exchanged)))
    }

    /// `planned` as cut with each branch of a union kept here run as a stage of its own, when
    /// that moves work off the coordinator worth more than a stage boundary: as
    /// [`StagePlanner::exchanged_unions`] does for a union under a hash repartition, gated by the
    /// estimated bytes of gathered rows the coordinator computes over in `cut` and of the scans
    /// that lose their dynamic filters, and taken only if those are then fewer, each stage
    /// counted at most the bytes of the input it returns rows of ([`bytes_at_most`]). A union under an aggregation without keys, as of
    /// `SELECT sum(x) FROM (... UNION ALL ...)`, has no repartition to exchange its branches by:
    /// the joins and aggregations at the top of its branches ran here over the gathered rows of
    /// the exchanges they read.
    fn union_branch_stages(
        &mut self,
        planned: &Arc<dyn ExecutionPlan>,
        cut: Option<&Arc<dyn ExecutionPlan>>,
        config: &ConfigOptions,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        let here = match cut {
            Some(cut)
                if !coordinator_residue(cut)?
                    .iter()
                    .any(|name| name == "UnionExec") =>
            {
                return Ok(None);
            }
            // Both placements count each gathered stage at most the bytes of the input it
            // returns rows of: a semi join of exchanges often has no statistics.
            Some(cut) => gathered_bytes(cut, true, &self.estimates).saturating_add(
                unfiltered_scan_bytes(planned, cut, &self.estimates, self.query.cluster.codecs())?,
            ),
            None => u64::MAX,
        };
        if here <= exchange_bytes(self.options) {
            return Ok(None);
        }
        self.stage_union_branches = true;
        let branches = self.cut_checked(Arc::clone(planned), config);
        self.stage_union_branches = false;
        let Some(branches) = branches? else {
            return Ok(None);
        };
        let there =
            gathered_bytes(&branches, true, &self.estimates).saturating_add(unfiltered_scan_bytes(
                planned,
                &branches,
                &self.estimates,
                self.query.cluster.codecs(),
            )?);
        if there >= here {
            return Ok(None);
        }
        log::debug!(
            "query {}: union branches staged; the coordinator computes over {there} bytes of \
             gathered rows, not {here}",
            self.query.id
        );
        Ok(Some(branches))
    }

    /// Records why a part of the plan does not run as a stage.
    fn refuse(&self, why: WhyNot) {
        log::debug!("not a stage: {why}");
        *self.refusal.borrow_mut() = Some(why);
    }

    /// A leaf stage and its partitioned inputs, looking below a fetched top-N if present.
    fn leaf_stage<'p>(
        &self,
        plan: &'p Arc<dyn ExecutionPlan>,
        input: &'p Arc<dyn ExecutionPlan>,
    ) -> Option<StagePlan<'p>> {
        let mut leaf = StageInputs::carrying(self.options.replicated_rows_inline_max_size);
        leaf.codecs = Some(Arc::clone(self.query.cluster.codecs()));
        let why = if !leaf_qualifies(input, &mut leaf) {
            leaf.refused
                .take()
                .unwrap_or_else(|| WhyNot::of(Reason::Operator))
        } else if leaf.replicated_bytes > self.options.replicated_scan_max_size {
            WhyNot::of(Reason::ReplicatedBytes)
        } else if !leaf.extensions.is_empty() {
            // The files of a table and the units of a provider have no key groups in common.
            // Writers size their output partitions from file assignments, which these scans
            // do not have.
            if !leaf.partitioned.is_empty() || qualify::is_writer(plan) {
                WhyNot::of(Reason::Operator)
            } else if !qualify::same_units(&leaf.extensions) {
                WhyNot::of(Reason::KeyGroups)
            } else {
                return Some(StagePlan::Extension {
                    plan,
                    scans: leaf.extensions,
                });
            }
        } else if !leaf.has_files() {
            WhyNot::of(Reason::NoFiles)
        } else if !leaf.disjoint() {
            WhyNot::of(Reason::OverlappingScans)
        } else if key_groups(&leaf.partitioned).is_none() {
            WhyNot::of(Reason::KeyGroups)
        } else {
            return Some(StagePlan::Leaf {
                plan,
                partitioned: leaf.partitioned,
            });
        };
        self.refuse(why);
        None
    }

    /// How `plan` runs as a stage on the workers, if it can.
    fn stage_plan<'p>(
        &mut self,
        plan: &'p Arc<dyn ExecutionPlan>,
    ) -> Result<Option<StagePlan<'p>>> {
        let effect = effects(plan)?;
        if effect == Effects::Immediate {
            self.refuse(WhyNot::of(Reason::Effect));
            return Ok(None);
        }
        if uses_scalar_subquery(plan)? {
            self.refuse(WhyNot::of(Reason::ScalarSubquery));
            return Ok(None);
        }
        let writers = writer_partitions(plan)?;
        if effect == Effects::Staged && writers.is_none() {
            self.refuse(WhyNot::of(Reason::Effect));
            return Ok(None);
        }
        if let Some(stage) = self.leaf_stage(plan, plan) {
            return Ok(Some(stage));
        }
        // Why the plan is no leaf stage stands unless it is an intermediate stage's.
        let Some(mut partitions) = self.shuffle_partitions else {
            return Ok(None);
        };
        let mut intermediate = StageInputs::carrying(self.options.replicated_rows_inline_max_size);
        intermediate.codecs = Some(Arc::clone(self.query.cluster.codecs()));
        let qualifies = intermediate_qualifies(plan, &mut intermediate);
        if intermediate.exchanges.is_empty() {
            return Ok(None);
        }
        let why = if !qualifies {
            intermediate.refused.take()
        } else if intermediate.replicated_bytes > self.options.replicated_scan_max_size {
            Some(WhyNot::of(Reason::ReplicatedBytes))
        } else if !co_partitioned(&intermediate.exchanges)? {
            Some(WhyNot::of(Reason::NotCoPartitioned))
        } else {
            None
        };
        if let Some(why) = why {
            self.refuse(why);
            return Ok(None);
        }
        if !qualifies {
            return Ok(None);
        }
        if let Some(writers) = writers {
            if writers < self.workers.len() {
                self.refuse(WhyNot::of(Reason::FewWriters));
                return Ok(None);
            }
            partitions = writers;
        }
        let mut inputs = vec![];
        for exchange in intermediate.exchanges {
            let Some(input) = self.stage_plan(exchange.input)? else {
                return Ok(None);
            };
            let id = self.next_exchange;
            self.next_exchange += 1;
            let rows = self.estimates.rows(exchange.input);
            inputs.push(PlannedExchange {
                id,
                rows,
                node: exchange.node,
                hash_exprs: exchange.hash_exprs,
                schema: exchange.input.schema(),
                input,
            });
        }
        Ok(Some(StagePlan::Intermediate {
            plan,
            inputs,
            partitions,
        }))
    }

    /// The whole query as one task on a single worker, when its scans are small or one worker is
    /// live: nothing but the result on the coordinator. `None` for queries that scan nothing, have
    /// effects or need the coordinator.
    fn single_worker_plan(
        &self,
        plan: &Arc<dyn ExecutionPlan>,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        if effects(plan)? != Effects::None || runs_in_process(plan, self.query.cluster.codecs())? {
            return Ok(None);
        }
        let Some(scans) = SingleWorkerScans::with_codecs(
            plan,
            self.options.replicated_rows_inline_max_size,
            self.query.cluster.codecs(),
        )?
        else {
            return Ok(None);
        };
        let ranges = scans.ranges();
        if ranges == 0 {
            return Ok(None);
        }
        let whole = single_worker_ranking(
            &self.query.cluster,
            plan,
            &scans,
            scans.on_single_worker(self.workers, self.options),
            self.workers,
            self.options,
            Weighing::Place,
        );
        let single = whole.ranking.is_some();
        if scans.pruned {
            let counter = match single {
                true => &JOIN_PRUNING.single_worker,
                false => &JOIN_PRUNING.fanned_out,
            };
            JoinPruningCounters::add(counter, 1);
            log::info!(
                "join pruning: query {}: {}; scans read {} bytes in {ranges} ranges after \
                 pruning, {} before, builds in the plan {} bytes",
                self.query.id,
                if single {
                    "single worker"
                } else {
                    "fanned out"
                },
                scans.bytes,
                scans.bytes_before,
                scans.build_bytes
            );
        }
        let work = whole.work;
        let Some(ranking) = whole.ranking else {
            // A single splittable scan has one decision. Charging it again
            // at the leaf could spend or erase its switching savings twice.
            if whole.scan_node.is_some() {
                *self.single_scan.borrow_mut() = Some(whole);
            }
            log::debug!(
                "query {}: scans read about {} bytes in {ranges} ranges; fanning out",
                self.query.id,
                scans.bytes
            );
            return Ok(None);
        };
        let expected = ranking
            .first()
            .and_then(|&(worker, _)| whole.idle.get(worker).copied());
        let ranking = ranking
            .into_iter()
            .map(|(w, bytes)| (self.workers[w].id.clone(), bytes))
            .collect();
        let root = GatherMode::Union { fetch: None }.on_worker(Arc::clone(plan));
        let file_tables = self.file_tables(&root);
        let owned_ranges = self.owned_ranges(&root, None);
        let Some(encoded) = self.encode_stage(Arc::clone(&root), &HashSet::new())? else {
            return Ok(None);
        };
        let placement = Placement::Balanced {
            ranking,
            load_aware: self.options.single_load_aware,
        };
        let task = StageTask {
            splits: ranges,
            bytes: scans.bytes,
            planned_files: planned_files(scans.files),
            observe: self.observes(&file_tables, false),
            file_tables,
            shared_builds: encoded.builds,
            routing_builds: encoded.routing_builds,
            reads: split::reads(scans.splits.iter().flat_map(|(_, splits)| splits)),
            expected,
            work,
            owned_ranges: owned_ranges.into(),
            ..StageTask::new(Role::WorkerWhole, placement, encoded.plan)
        };
        let peers = match task.owned_ranges.is_empty() {
            true => vec![],
            false => self.peers(),
        };
        let gather = GatherExec::try_new(
            Arc::clone(&self.query),
            root,
            GatherMode::Union { fetch: None },
            vec![task],
        )?
        .with_peers(peers)
        .with_fingerprint(self.fingerprint_of(plan)?);
        Ok(Some(Arc::new(gather)))
    }

    fn worker_ids(&self, workers: &[usize]) -> Vec<String> {
        workers
            .iter()
            .map(|&w| self.workers[w].id.clone())
            .collect()
    }
}

/// Hash joins in stage traversal order, as used for runtime-filter placement. Empty slots
/// preserve the ordinal of later joins when a build cannot be fingerprinted.
pub(crate) fn join_build_keys(
    plan: &Arc<dyn ExecutionPlan>,
    config: &SessionConfig,
) -> Result<Vec<Option<datafusion::physical_plan::fingerprint::Fingerprint>>> {
    let mut keys = Vec::new();
    plan.apply(|node| {
        if let Some(join) = node.downcast_ref::<datafusion::physical_plan::joins::HashJoinExec>() {
            keys.push(join.build_artifact_key(config));
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    if keys.iter().all(Option::is_none) {
        keys.clear();
    }
    Ok(keys)
}

/// What a query on a single worker reads.
struct SingleWorkerScans<'a> {
    /// The decoded bytes of the columns the scans read.
    bytes: u64,
    /// Whether join pruning cut a scan or put a build's rows in the plan.
    pruned: bool,
    /// The decoded bytes the scans read before join pruning cut them.
    bytes_before: u64,
    /// The bytes of the evaluated builds' rows the plan carries.
    build_bytes: u64,
    /// Provider partitions are never subdivided into file ranges.
    unit_count: usize,
    largest_unit: Option<&'a ScanUnit>,
    /// The ranges of each scan, by node to distinguish different reads of the same file.
    splits: Vec<(usize, Vec<Split>)>,
    /// The scans' files, each with the URL of the object store it is read through.
    files: Vec<(&'a str, &'a PartitionedFile)>,
}

impl<'a> SingleWorkerScans<'a> {
    fn ranges(&self) -> usize {
        self.unit_count
            + self
                .splits
                .iter()
                .map(|(_, splits)| splits.len())
                .sum::<usize>()
    }

    /// Workers on one host share the kernel page cache for local files. Use their
    /// advertised mesh addresses as a placement hint, leaving unknown hosts out.
    fn shares_page_cache(&self, workers: &[WorkerInfo]) -> bool {
        if self.files.is_empty() || !self.files.iter().all(|&(url, _)| url == "file:///") {
            return false;
        }
        let mut hosts = workers.iter().map(|worker| {
            worker
                .address
                .parse::<std::net::SocketAddr>()
                .ok()
                .map(|addr| addr.ip())
        });
        let Some(Some(first)) = hosts.next() else {
            return false;
        };
        !first.is_unspecified()
            && hosts.all(|host| {
                host.is_some_and(|ip| ip == first || (first.is_loopback() && ip.is_loopback()))
            })
    }

    /// The bytes placement weighs these scans by: what their joins see, the scans as their own
    /// filters would have cut them and the build rows they carry, if join pruning cut them; else
    /// what they read.
    fn placement_bytes(&self, options: &DistributedOptions) -> u64 {
        match self.pruned && options.join_pruning_placement {
            true => self.bytes_before + self.build_bytes,
            false => self.bytes,
        }
    }

    /// Whether the query of these scans runs on a single worker of `workers`: weighed by
    /// [`Self::placement_bytes`], and the few ranges left after join pruning do not make it
    /// few-ranged.
    fn on_single_worker(&self, workers: &[WorkerInfo], options: &DistributedOptions) -> bool {
        let ranges = match self.pruned && options.join_pruning_placement {
            true => usize::MAX,
            false => self.ranges(),
        };
        runs_on_single_worker(
            self.placement_bytes(options),
            ranges,
            workers,
            options.single_worker_threshold,
        )
    }

    /// The scans of `plan`, or `None` if one of its leaves needs the coordinator. Rows held in
    /// memory ride in the plan up to `rows_inline_max` bytes, counted as a build's rows.
    fn of(plan: &'a Arc<dyn ExecutionPlan>, rows_inline_max: usize) -> Result<Option<Self>> {
        Self::with_codecs(plan, rows_inline_max, &crate::extension::BUILTINS)
    }

    fn with_codecs(
        plan: &'a Arc<dyn ExecutionPlan>,
        rows_inline_max: usize,
        codecs: &ExecutionCodecs,
    ) -> Result<Option<Self>> {
        let mut scans = Self {
            unit_count: 0,
            largest_unit: None,
            bytes: 0,
            pruned: false,
            bytes_before: 0,
            build_bytes: 0,
            splits: vec![],
            files: vec![],
        };
        let mut seen = HashSet::new();
        let mut shippable = true;
        // The bytes of rows held in memory the plan carries, all told.
        let mut carried = 0u64;
        plan.apply(|node| {
            if !node.children().is_empty() {
                return Ok(TreeNodeRecursion::Continue);
            }
            if let Some(bytes) = in_memory_rows_bytes(node) {
                carried = carried.saturating_add(bytes);
                if rows_inline_max == 0 || carried > rows_inline_max as u64 {
                    shippable = false;
                    return Ok(TreeNodeRecursion::Stop);
                }
                scans.build_bytes += bytes;
                return Ok(TreeNodeRecursion::Continue);
            }
            if let Some(ExecutionPlacement::Scan(scan)) = codecs.placement(node.as_ref()) {
                if seen.insert(node_id(node)) {
                    scans.unit_count += scan.units().len();
                    for unit in scan.units() {
                        scans.bytes = scans.bytes.saturating_add(unit.bytes);
                        scans.bytes_before = scans.bytes_before.saturating_add(unit.bytes);
                        if scans
                            .largest_unit
                            .is_none_or(|largest| unit.bytes > largest.bytes)
                        {
                            scans.largest_unit = Some(unit);
                        }
                    }
                }
                return Ok(TreeNodeRecursion::Continue);
            }
            if !is_shippable_leaf(node) {
                shippable = false;
                return Ok(TreeNodeRecursion::Stop);
            }
            if let Some(bytes) = evaluated_build_bytes(node) {
                scans.pruned = true;
                scans.build_bytes += bytes;
            }
            if let Some((config, _)) = parquet_scan(node)
                && seen.insert(node_id(node))
            {
                let files = scan_files(config);
                let bytes = replicated_scan_bytes(config, &files);
                scans.bytes += bytes;
                match bytes_before_pruning(config) {
                    Some(before) => {
                        scans.pruned = true;
                        scans.bytes_before += before;
                    }
                    None => scans.bytes_before += bytes,
                }
                let url = config.object_store_url.as_str();
                scans.files.extend(files.iter().map(|file| (url, *file)));
                let columns = qualify::read_column_names(config);
                scans
                    .splits
                    .push((node_id(node), split::reading(split_files(files), &columns)));
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        Ok(shippable.then_some(scans))
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used, clippy::panic)]
mod tests;
