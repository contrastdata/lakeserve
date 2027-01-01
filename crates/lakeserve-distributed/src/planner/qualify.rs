//! Which subtrees of a plan can run as stages on workers.
//!
//! A stage qualifies if the union of its tasks' outputs is its output: it may hold operators that
//! run each partition on its own, partial aggregation, and joins that collect a build side every
//! worker reads whole and do not preserve it. A leaf stage splits its scans' files between
//! workers; an intermediate stage reads hash repartitions through exchanges.
//!
//! A leaf stage whose scans group their files by the buckets of a key (`Partitioning::KeyGrouped`)
//! may also hold the joins and aggregations that read those groups: placement keeps each group of
//! every scan on one worker, which then holds all the rows of its keys.

use std::collections::HashSet;
use std::sync::{Arc, Mutex, PoisonError, Weak};

use datafusion::arrow::datatypes::{DataType, Schema};
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{JoinType, Result};
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::datasource::physical_plan::FileScanConfig;
use datafusion::datasource::source::DataSourceExec;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::scalar_subquery::ScalarSubqueryExpr;
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_expr::{Distribution, LexOrdering, Partitioning, PhysicalExprRef};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::joins::{HashJoinExec, NestedLoopJoinExec};
use datafusion::physical_plan::placeholder_row::PlaceholderRowExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
use lakeserve_common_datafusion::input_file::is_volatile;
pub(crate) use lakeserve_common_datafusion::scan::JoinPruned;
use lakeserve_common_datafusion::scan::{ParquetScanMetadata, parquet_scan};
use lakeserve_common_datafusion::statistics::decoded_size_estimate;
use lakeserve_common_datafusion::utils::plan::node_id;
use lakeserve_execution::row_fetch::RowFetchExec;
use lakeserve_physical_plan::reverse_runs::reads_backwards;

use super::portability::{Split, entry, split};
use crate::proto::scalar_subquery_value;
use crate::{DistributedScan, ExecutionCodecs, ExecutionPlacement};

pub(super) fn scan_files(config: &FileScanConfig) -> Vec<&PartitionedFile> {
    config.file_groups.iter().flat_map(|g| g.iter()).collect()
}

/// Whether a worker can run `leaf` as planned; other leaves need the coordinator's session. The
/// in-memory scan of a join's build side that the query evaluated first travels in the stage's
/// plan.
pub(super) fn is_shippable_leaf(leaf: &Arc<dyn ExecutionPlan>) -> bool {
    parquet_scan(leaf).is_some()
        || leaf.is::<EmptyExec>()
        || leaf.is::<PlaceholderRowExec>()
        || leaf
            .downcast_ref::<DataSourceExec>()
            .and_then(|source| source.data_source().downcast_ref::<MemorySourceConfig>())
            .is_some_and(is_evaluated_build)
}

/// The schemas of the in-memory scans that hold build sides evaluated before their queries were
/// placed: other in-memory scans, such as those of `VALUES`, stay on the coordinator.
static EVALUATED_BUILDS: Mutex<Vec<Weak<Schema>>> = Mutex::new(Vec::new());

/// Marks `scan`, a scan of a join's build side that the query evaluated first, as one that
/// workers may run: it holds all its rows and needs no session. Its schema must be its own.
pub(crate) fn mark_evaluated_build(scan: &MemorySourceConfig) {
    let mut builds = EVALUATED_BUILDS
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    builds.retain(|schema| schema.strong_count() > 0);
    builds.push(Arc::downgrade(&scan.original_schema()));
}

/// The bytes of the rows of `plan`, if it is a scan of rows held in memory other than a build
/// evaluated first: a `VALUES` list or a local relation, whose rows a stage's plan may carry.
pub(super) fn in_memory_rows_bytes(plan: &Arc<dyn ExecutionPlan>) -> Option<u64> {
    let source = plan.downcast_ref::<DataSourceExec>()?;
    let memory = source.data_source().downcast_ref::<MemorySourceConfig>()?;
    (!is_evaluated_build(memory)).then(|| memory_bytes(memory))
}

/// The Arrow bytes of every row that `memory` holds, whichever columns it projects.
fn memory_bytes(memory: &MemorySourceConfig) -> u64 {
    memory
        .partitions()
        .iter()
        .flatten()
        .map(|batch| batch.get_array_memory_size() as u64)
        .sum()
}

/// The bytes of the rows of `plan`, if it is the scan of a build evaluated first.
pub(super) fn evaluated_build_bytes(plan: &Arc<dyn ExecutionPlan>) -> Option<u64> {
    let source = plan.downcast_ref::<DataSourceExec>()?;
    let memory = source.data_source().downcast_ref::<MemorySourceConfig>()?;
    is_evaluated_build(memory).then(|| memory_bytes(memory))
}

fn is_evaluated_build(scan: &MemorySourceConfig) -> bool {
    let schema = scan.original_schema();
    EVALUATED_BUILDS
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .iter()
        .any(|build| std::ptr::eq(build.as_ptr(), Arc::as_ptr(&schema)))
}

/// Why a part of a plan does not run as a stage on the workers: a fixed set, as a label.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Reason {
    /// An operator runs neither split between workers nor whole on each.
    Operator,
    /// A scan promises an order or a limit across its files.
    ScanOrderOrLimit,
    /// A subtree every worker would run whole may return different rows on each.
    NotRepeatable,
    /// The part writes, or acts at once.
    Effect,
    /// The part uses the value of a scalar subquery that is not evaluated yet.
    ScalarSubquery,
    /// The scans a stage would split have no files.
    NoFiles,
    /// A scan would be both split and read whole.
    OverlappingScans,
    /// Scans group their files by key, but not in the same groups.
    KeyGroups,
    /// Every worker would read more than `replicated_scan_max_size` whole.
    ReplicatedBytes,
    /// An inner join would run its larger side whole on every worker that holds a share of the
    /// other side.
    LargerSideRepeated,
    /// The exchanges of a stage do not partition equal keys alike.
    NotCoPartitioned,
    /// A write has fewer writers than workers.
    FewWriters,
    /// The stage cannot be encoded for a worker.
    Unencodable,
    /// The plan as cut fails DataFusion's sanity check.
    SanityCheck,
}

impl Reason {
    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::Operator => "operator",
            Self::ScanOrderOrLimit => "scan_order_or_limit",
            Self::NotRepeatable => "not_repeatable",
            Self::Effect => "effect",
            Self::ScalarSubquery => "scalar_subquery",
            Self::NoFiles => "no_files",
            Self::OverlappingScans => "overlapping_scans",
            Self::KeyGroups => "key_groups",
            Self::ReplicatedBytes => "replicated_bytes",
            Self::LargerSideRepeated => "larger_side_repeated",
            Self::NotCoPartitioned => "not_co_partitioned",
            Self::FewWriters => "few_writers",
            Self::Unencodable => "unencodable",
            Self::SanityCheck => "sanity_check",
        }
    }
}

/// Why a part of a plan does not run as a stage, and the operator that stopped it, if one did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct WhyNot {
    pub(crate) reason: Reason,
    pub(crate) operator: Option<String>,
}

impl WhyNot {
    pub(crate) fn of(reason: Reason) -> Self {
        Self {
            reason,
            operator: None,
        }
    }
}

impl std::fmt::Display for WhyNot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.operator {
            Some(operator) => write!(f, "{} at {operator}", self.reason.label()),
            None => write!(f, "{}", self.reason.label()),
        }
    }
}

/// What a candidate stage reads, borrowed from its plan.
#[derive(Default, Clone)]
pub(super) struct StageInputs<'a> {
    /// The registry of the cluster making the placement decision, if any.
    pub(super) codecs: Option<Arc<ExecutionCodecs>>,
    /// The scans of linked-in providers, whose units the stage divides between workers.
    pub(super) extensions: Vec<ExtensionScan<'a>>,
    /// The most bytes of rows held in memory that the stage's plan may carry to every worker
    /// (`replicated_rows_inline_max_size`), all told; none by default.
    pub(super) rows_inline_max: u64,
    /// The bytes of rows held in memory that the candidate's plan carries so far.
    pub(super) rows_inline: u64,
    /// Why the candidate does not qualify, from the first check that failed.
    pub(super) refused: Option<WhyNot>,
    /// Scans whose files are split between workers.
    pub(super) partitioned: Vec<PartitionedScan<'a>>,
    /// Scans that every worker reads whole, by node.
    pub(super) replicated: Vec<usize>,
    pub(super) replicated_bytes: u64,
    /// The hash repartitions an intermediate stage reads through exchanges.
    pub(super) exchanges: Vec<ExchangeInput<'a>>,
}

impl StageInputs<'_> {
    /// The inputs of a candidate stage whose plan may carry `rows_inline_max` bytes of rows held
    /// in memory.
    pub(super) fn carrying(rows_inline_max: usize) -> Self {
        Self {
            rows_inline_max: rows_inline_max as u64,
            ..Self::default()
        }
    }

    /// Records why `plan` stops the candidate, unless a check already did; `false`, for the
    /// check to return.
    pub(super) fn refuse(&mut self, reason: Reason, plan: &Arc<dyn ExecutionPlan>) -> bool {
        self.refused.get_or_insert_with(|| WhyNot {
            reason,
            operator: Some(plan.name().to_string()),
        });
        false
    }

    /// Whether no scan is both split and read whole, which a reused subplan would be.
    pub(super) fn disjoint(&self) -> bool {
        self.partitioned
            .iter()
            .all(|scan| !self.replicated.contains(&scan.node))
    }

    /// The bytes a worker would decode to read whole the split scans from the `from`th on.
    fn split_bytes(&mut self, from: usize) -> u64 {
        self.partitioned[from..]
            .iter_mut()
            .map(|scan| {
                *scan
                    .bytes
                    .get_or_insert_with(|| whole_scan_bytes(scan.config))
            })
            .fold(0, u64::saturating_add)
    }

    /// The files, or ranges of files, of the split scans from the `from`th on.
    fn split_units(&self, from: usize) -> usize {
        self.partitioned[from..]
            .iter()
            .flat_map(|scan| scan.config.file_groups.iter())
            .map(|group| group.len())
            .sum()
    }

    /// Whether the split scans have files, without which a leaf stage would have no tasks.
    pub(super) fn has_files(&self) -> bool {
        self.partitioned
            .iter()
            .any(|scan| scan.config.file_groups.iter().any(|g| !g.is_empty()))
    }
}

/// An extension owns one indivisible unit per original output partition.
#[derive(Clone, Copy)]
pub(super) struct ExtensionScan<'a> {
    pub(super) node: &'a Arc<dyn ExecutionPlan>,
    pub(super) scan: &'a dyn DistributedScan,
}

/// A Parquet scan whose files a leaf stage splits between workers.
#[derive(Clone, Copy)]
pub(super) struct PartitionedScan<'a> {
    pub(super) node: usize,
    pub(super) config: &'a FileScanConfig,
    /// The bytes that decoding it whole takes ([`whole_scan_bytes`]), once a join asked.
    bytes: Option<u64>,
}

/// The count of the bucket groups that every scan of `partitioned` reads, `Some(None)` if none
/// groups its files, or `None` if only some do or they group them differently: the groups must
/// line up for a worker to hold every row of a key.
pub(super) fn key_groups(partitioned: &[PartitionedScan<'_>]) -> Option<Option<usize>> {
    let mut counts = partitioned
        .iter()
        .map(|scan| match &scan.config.output_partitioning {
            Some(Partitioning::KeyGrouped(grouped))
                if grouped.partition_count() == scan.config.file_groups.len() =>
            {
                Some(grouped.partition_count())
            }
            Some(Partitioning::KeyGrouped(_)) => Some(0),
            _ => None,
        });
    let first = counts.next().flatten();
    if first == Some(0) {
        return None;
    }
    counts.all(|count| count == first).then_some(first)
}

/// Whether unit `i` of every scan holds the same keys, so that one worker can read it of all of
/// them: their partitions are the same groups, under the same schemes. One scan always can.
pub(super) fn same_units(scans: &[ExtensionScan<'_>]) -> bool {
    let grouped = |scan: &ExtensionScan<'_>| match scan.node.output_partitioning() {
        Partitioning::KeyGrouped(grouped) => {
            Some((grouped.partition_count(), grouped.schemes().to_vec()))
        }
        _ => None,
    };
    let [first, rest @ ..] = scans else {
        return true;
    };
    rest.is_empty()
        || grouped(first).is_some_and(|first| {
            rest.iter()
                .all(|scan| grouped(scan).as_ref() == Some(&first))
        })
}

/// A hash repartition that an intermediate stage reads through an exchange.
#[derive(Clone)]
pub(super) struct ExchangeInput<'a> {
    pub(super) node: usize,
    pub(super) input: &'a Arc<dyn ExecutionPlan>,
    pub(super) hash_exprs: &'a [PhysicalExprRef],
    pub(super) partitions: usize,
}

/// Join types under which each probe (right) row joins the whole build side on its own, so that
/// the probe side can be split.
pub(super) fn build_side_not_preserved(join_type: &JoinType) -> bool {
    matches!(
        join_type,
        JoinType::Inner
            | JoinType::Right
            | JoinType::RightSemi
            | JoinType::RightAnti
            | JoinType::RightMark
    )
}

/// Join types under which each build (left) row joins the whole probe side on its own and probe
/// rows yield nothing of their own, so that the build side can be split.
fn probe_side_not_preserved(join_type: &JoinType) -> bool {
    matches!(
        join_type,
        JoinType::Inner
            | JoinType::Left
            | JoinType::LeftSemi
            | JoinType::LeftAnti
            | JoinType::LeftMark
    )
}

/// The join type of a join that collects its left side; a cross join has none.
fn collected_join_type(plan: &Arc<dyn ExecutionPlan>) -> Option<JoinType> {
    if let Some(join) = plan.downcast_ref::<HashJoinExec>() {
        Some(*join.join_type())
    } else {
        plan.downcast_ref::<NestedLoopJoinExec>()
            .map(|join| *join.join_type())
    }
}

/// The input of a coalesce without a limit, which on a worker gathers only its own partitions.
pub(super) fn without_coalesce(plan: &Arc<dyn ExecutionPlan>) -> &Arc<dyn ExecutionPlan> {
    match plan.downcast_ref::<CoalescePartitionsExec>() {
        Some(coalesce) if coalesce.fetch().is_none() => coalesce.input(),
        _ => plan,
    }
}

/// The top-N of partitions whose merged rows `plan` fetches, if it is such a fetch and a merge
/// of the first `fetch` rows by `ordering` gathers it without asking for more rows or another
/// order.
///
/// A worker then fetches the rows of the top-N of its own splits, where it caches their files,
/// and the merge gathers the top-N of all.
pub(super) fn fetched_top_n<'a>(
    plan: &'a Arc<dyn ExecutionPlan>,
    ordering: &LexOrdering,
    fetch: usize,
) -> Option<&'a Arc<dyn ExecutionPlan>> {
    // The fetches of the rows of each narrowed scan, stacked.
    let mut below = plan.downcast_ref::<RowFetchExec>()?.input();
    while let Some(fetch) = below.downcast_ref::<RowFetchExec>() {
        below = fetch.input();
    }
    let merge = below.downcast_ref::<SortPreservingMergeExec>()?;
    (merge.fetch().is_some_and(|rows| fetch <= rows)
        && plan.properties().output_ordering() == Some(ordering))
    .then(|| merge.input())
}

/// Whether `plan` runs each partition on its own.
fn runs_per_partition(plan: &Arc<dyn ExecutionPlan>) -> bool {
    split(plan.as_ref()) == Split::PerPartition
}

/// Whether `plan` needs each input partitioned by its keys and reads inputs grouped by the buckets
/// of those keys, so that it runs partition by partition where each partition of its inputs is.
fn reads_key_groups(plan: &Arc<dyn ExecutionPlan>) -> bool {
    let children = plan.children();
    let requirements = plan.input_distribution_requirements().into_per_child();
    !children.is_empty()
        && requirements.len() == children.len()
        && requirements
            .iter()
            .all(|required| matches!(required, Distribution::KeyPartitioned(_)))
        && children
            .iter()
            .all(|child| matches!(child.output_partitioning(), Partitioning::KeyGrouped(_)))
}

/// Whether `plan` needs every input partitioned by its keys, as DataFusion's operators that
/// compute each output partition from the same partition of each input do (a window partitioned
/// by keys, a sort-merge join), so that it runs partition by partition over exchanges that hash
/// its inputs by those keys. One that keeps at most a number of rows keeps that many of each
/// partition, which would change with the partitions, so it does not.
fn reads_key_partitions(plan: &Arc<dyn ExecutionPlan>) -> bool {
    let children = plan.children();
    let requirements = plan.input_distribution_requirements().into_per_child();
    !children.is_empty()
        && requirements.len() == children.len()
        && requirements
            .iter()
            .all(|required| matches!(required, Distribution::KeyPartitioned(_)))
        && plan.fetch().is_none()
}

/// Whether `plan` qualifies as (part of) a leaf stage; collects its scans.
pub(super) fn leaf_qualifies<'a>(
    plan: &'a Arc<dyn ExecutionPlan>,
    inputs: &mut StageInputs<'a>,
) -> bool {
    if is_writer(plan) {
        return plan
            .children()
            .into_iter()
            .all(|child| leaf_writer_input(child, inputs));
    }
    let local = match split(plan.as_ref()) {
        Split::FileScan => {
            // Regrouping files would break an ordering the scan promises across its files, the
            // order of a scan read backwards that an operator above reverses, or a limit it
            // applies across them.
            return match parquet_scan(plan) {
                Some((config, _))
                    if config.output_ordering.is_empty()
                        && !reads_backwards(config)
                        && config.limit.is_none() =>
                {
                    inputs.partitioned.push(PartitionedScan {
                        node: node_id(plan),
                        config,
                        bytes: None,
                    });
                    true
                }
                _ => inputs.refuse(Reason::ScanOrderOrLimit, plan),
            };
        }
        Split::CollectsBuild => return collected_join_qualifies(plan, inputs, leaf_qualifies),
        Split::PerPartition | Split::LeafPerPartition => true,
        Split::KeyPartitioned | Split::Exchange | Split::ByRequirement => reads_key_groups(plan),
        Split::InProcess => match inputs
            .codecs
            .as_ref()
            .and_then(|c| c.placement(plan.as_ref()))
        {
            Some(ExecutionPlacement::Scan(scan)) => {
                inputs.extensions.push(ExtensionScan { node: plan, scan });
                return true;
            }
            Some(ExecutionPlacement::PerPartition) => true,
            _ => return inputs.refuse(Reason::Operator, plan),
        },
    };
    if !local {
        return inputs.refuse(Reason::Operator, plan);
    }
    plan.children()
        .into_iter()
        .all(|c| leaf_qualifies(c, inputs))
}

fn leaf_writer_input<'a>(plan: &'a Arc<dyn ExecutionPlan>, inputs: &mut StageInputs<'a>) -> bool {
    if let Some(coalesce) = plan.downcast_ref::<CoalescePartitionsExec>() {
        return coalesce.fetch().is_none() && leaf_writer_input(coalesce.input(), inputs);
    }
    if runs_per_partition(plan) || plan.is::<UnionExec>() {
        return plan
            .children()
            .into_iter()
            .all(|child| leaf_writer_input(child, inputs));
    }
    leaf_qualifies(plan, inputs)
}

/// Whether `plan` qualifies as (part of) an intermediate stage, which runs partition by partition
/// over the hash repartitions it reads; collects them and its replicated scans.
///
/// Every allowed operator drains its input or reads its partitions independently, so a slow
/// reader of an exchange partition stalls only its producers, never a cycle.
pub(super) fn intermediate_qualifies<'a>(
    plan: &'a Arc<dyn ExecutionPlan>,
    inputs: &mut StageInputs<'a>,
) -> bool {
    let local = match split(plan.as_ref()) {
        Split::Exchange => {
            let Some(repartition) = plan.downcast_ref::<RepartitionExec>() else {
                return inputs.refuse(Reason::Operator, plan);
            };
            let Partitioning::Hash(hash_exprs, partitions) = repartition.partitioning() else {
                return inputs.refuse(Reason::Operator, plan);
            };
            inputs.exchanges.push(ExchangeInput {
                node: node_id(plan),
                input: repartition.input(),
                hash_exprs,
                partitions: *partitions,
            });
            return true;
        }
        Split::CollectsBuild => {
            return collected_join_qualifies(plan, inputs, intermediate_qualifies);
        }
        Split::PerPartition | Split::KeyPartitioned => true,
        Split::LeafPerPartition | Split::FileScan | Split::ByRequirement => {
            reads_key_partitions(plan)
        }
        Split::InProcess => matches!(
            inputs
                .codecs
                .as_ref()
                .and_then(|c| c.placement(plan.as_ref())),
            Some(ExecutionPlacement::PerPartition)
        ),
    };
    if !local {
        return inputs.refuse(Reason::Operator, plan);
    }
    plan.children()
        .into_iter()
        .all(|c| intermediate_qualifies(c, inputs))
}

/// Whether a join that collects its left side qualifies with one side read whole by every worker
/// and the other qualifying by `split`.
fn collected_join_qualifies<'a>(
    plan: &'a Arc<dyn ExecutionPlan>,
    inputs: &mut StageInputs<'a>,
    split_side: fn(&'a Arc<dyn ExecutionPlan>, &mut StageInputs<'a>) -> bool,
) -> bool {
    let join_type = collected_join_type(plan);
    let children = plan.children();
    let (build, probe) = (children[0], children[1]);
    // Usually the build side is small: every worker reads it whole and its share of the probe.
    let mut tried = inputs.clone();
    let build_repeatable =
        join_type.is_none_or(|t| build_side_not_preserved(&t)) && replicated(build, &mut tried);
    if build_repeatable && split_side(probe, &mut tried) {
        *inputs = match join_type {
            Some(JoinType::Inner) => {
                split_build_instead(plan, inputs, &mut tried, split_side).unwrap_or(tried)
            }
            _ => tried,
        };
        return true;
    }
    let first = tried.refused;
    // A join that keeps its build side, such as a null-aware anti join against a small
    // subquery: every worker reads the probe side whole and joins its share of the build side.
    // Each worker then holds part of every key group of the probe, so the join cannot pass the
    // probe's key groups on to the operators above.
    //
    // An inner join whose build side every worker could run whole, but whose probe side cannot
    // be split here, as when it reads an exchange, is placed so only if that repeats the smaller
    // side: see [`repeats_smaller_side`].
    let mut tried = inputs.clone();
    if join_type.is_some_and(|t| probe_side_not_preserved(&t))
        && !matches!(plan.output_partitioning(), Partitioning::KeyGrouped(_))
        && split_side(without_coalesce(build), &mut tried)
        && replicated(probe, &mut tried)
        && (!build_repeatable
            || repeats_smaller_side(probe, build)
            || tried.refuse(Reason::LargerSideRepeated, plan))
    {
        *inputs = tried;
        return true;
    }
    // An inner join refused only because its probe side is the larger reports that, not the
    // operator of the probe side that the first placement could not split.
    let why = tried
        .refused
        .clone()
        .filter(|why| why.reason == Reason::LargerSideRepeated)
        .or(first)
        .or(tried.refused);
    match why {
        Some(why) if inputs.refused.is_none() => {
            inputs.refused = Some(why);
            false
        }
        _ => inputs.refuse(Reason::Operator, plan),
    }
}

/// What a leaf stage of the inner join `plan` reads if it splits the build side and every worker
/// reads the probe side whole, where that leaves a worker less to decode than `probe_split`, which
/// splits the probe side.
///
/// The optimizer collects the side with fewer rows, which its joins with filtered dimensions can
/// make that of the fact table: the probe side is then a dimension, often of one file. Split,
/// it would run the stage on one worker, or have each worker read the whole fact table. Either
/// side of an inner join can be the one split: the union of the workers' matches is the same.
/// What a worker decodes is what the stage repeats and its part of what the stage splits, and
/// the two placements read the same scans, so the one that repeats less is the better on any
/// number of workers, cold or cached.
fn split_build_instead<'a>(
    plan: &'a Arc<dyn ExecutionPlan>,
    inputs: &StageInputs<'a>,
    probe_split: &mut StageInputs<'a>,
    split_side: fn(&'a Arc<dyn ExecutionPlan>, &mut StageInputs<'a>) -> bool,
) -> Option<StageInputs<'a>> {
    // The groups of bucketed scans, and exchanges, divide more than one scan at once.
    let leaf = |inputs: &StageInputs<'_>| {
        inputs.exchanges.is_empty()
            && inputs.extensions.is_empty()
            && key_groups(&inputs.partitioned) == Some(None)
    };
    if !leaf(probe_split) || matches!(plan.output_partitioning(), Partitioning::KeyGrouped(_)) {
        return None;
    }
    let children = plan.children();
    let (build, probe) = (children[0], children[1]);
    let before = inputs.partitioned.len();
    // Splitting the build side repeats at least what is split now.
    let repeated = probe_split.replicated_bytes - inputs.replicated_bytes;
    if probe_split.split_bytes(before) >= repeated {
        return None;
    }
    let mut build_split = inputs.clone();
    (split_side(without_coalesce(build), &mut build_split)
        && replicated(probe, &mut build_split)
        && leaf(&build_split)
        && build_split.disjoint()
        && build_split.split_units(before) > 1
        && build_split.replicated_bytes < probe_split.replicated_bytes)
        .then_some(build_split)
}

/// Whether a stage that runs `repeated` whole on every worker and splits `split` between them
/// repeats the smaller input of a join whose two sides could each be the one repeated.
///
/// Distributed joins replicate their smaller side (Spark's broadcast build side, Trino's
/// replicated join distribution). An inner join whose probe side cannot be split in its stage
/// would otherwise split a build side that is often a dimension's only file, and run on as many
/// workers as that has splits, each reading the whole probe side, mostly where other workers
/// cache it. Refused, the join's inputs are cut into stages of their own, the probe side's scans
/// split between the workers below an exchange, and the join runs above them; on a cluster whose
/// workers cannot exchange rows, where they are gathered.
///
/// The sides are weighed by the bytes a worker decodes to run each whole
/// ([`decoded_input_bytes`]), as `replicated_scan_max_size` weighs what a stage reads whole; a
/// tie repeats either.
fn repeats_smaller_side(repeated: &Arc<dyn ExecutionPlan>, split: &Arc<dyn ExecutionPlan>) -> bool {
    decoded_input_bytes(repeated) <= decoded_input_bytes(split)
}

/// The bytes a worker decodes to run `plan` whole, as [`replicated`] counts them: those of each of
/// its Parquet scans ([`whole_scan_bytes`]) and of the rows held in memory that its plan carries.
fn decoded_input_bytes(plan: &Arc<dyn ExecutionPlan>) -> u64 {
    let mut bytes = 0u64;
    let _ = plan.apply(|node| {
        if let Some((config, _)) = parquet_scan(node) {
            bytes = bytes.saturating_add(whole_scan_bytes(config));
        } else if let Some(rows) = in_memory_rows_bytes(node) {
            bytes = bytes.saturating_add(rows);
        }
        Ok(TreeNodeRecursion::Continue)
    });
    bytes
}

/// The bytes a worker decodes to read `config` whole, as a stage that replicates it counts them.
///
/// A scan that join pruning cut weighs what it read before, as placement does: the stages are cut
/// as they would be without pruning, rather than every worker of a stage reading whole a scan
/// that pruning only brought under the limit.
fn whole_scan_bytes(config: &FileScanConfig) -> u64 {
    config
        .file_groups
        .iter()
        .flat_map(|group| group.iter())
        .find_map(|unit| unit.extensions.get::<JoinPruned>())
        .filter(|pruned| pruned.replicate_by_before)
        .map(|pruned| pruned.bytes_before)
        .unwrap_or_else(|| replicated_scan_bytes(config, &scan_files(config)))
}

/// Whether every worker can run `plan` whole, reading its scans in full, and return the same
/// rows as every other; adds its scans to `inputs`.
///
/// A node that keeps a number of rows keeps whichever arrive first, an operator whose entry says
/// it is not repeatable returns what depends on the process that runs it, and a volatile
/// expression differs between calls: workers that ran such a subtree each would join different
/// rows.
pub(super) fn replicated(plan: &Arc<dyn ExecutionPlan>, inputs: &mut StageInputs<'_>) -> bool {
    if node_effect(plan) != Effects::None {
        return inputs.refuse(Reason::Effect, plan);
    }
    if plan.fetch().is_some()
        || !entry(plan.as_ref()).repeatable_of(plan.as_ref())
        || has_volatile_expression(plan)
    {
        return inputs.refuse(Reason::NotRepeatable, plan);
    }
    let children = plan.children();
    if children.is_empty() {
        // Rows held in memory are fixed: every worker that reads them whole reads the same rows,
        // which the stage's plan carries to it, as Spark's `LocalTableScanExec` carries a `VALUES`
        // list or a local relation.
        if let Some(bytes) = in_memory_rows_bytes(plan) {
            let carried = inputs.rows_inline.saturating_add(bytes);
            if inputs.rows_inline_max == 0 || carried > inputs.rows_inline_max {
                return inputs.refuse(Reason::ReplicatedBytes, plan);
            }
            inputs.rows_inline = carried;
            inputs.replicated_bytes += bytes;
            return true;
        }
        if let Some((config, _)) = parquet_scan(plan) {
            inputs.replicated.push(node_id(plan));
            inputs.replicated_bytes += whole_scan_bytes(config);
        }
        return is_shippable_leaf(plan) || inputs.refuse(Reason::Operator, plan);
    }
    children.into_iter().all(|c| replicated(c, inputs))
}

/// Whether an expression of `plan` itself, not of its children, is volatile.
fn has_volatile_expression(plan: &Arc<dyn ExecutionPlan>) -> bool {
    let mut volatile = false;
    let _ = plan.apply_expressions(&mut |expr| {
        volatile |= is_volatile(expr);
        Ok(match volatile {
            true => TreeNodeRecursion::Stop,
            false => TreeNodeRecursion::Continue,
        })
    });
    volatile
}

/// The bytes every worker decodes to run `build` whole, as a collected join's build side that
/// each worker's task of the join runs, if its plan may carry `rows_inline_max` bytes of rows
/// held in memory; `None` if a worker cannot run it whole.
pub(crate) fn replicated_build_bytes(
    build: &Arc<dyn ExecutionPlan>,
    rows_inline_max: usize,
) -> Option<u64> {
    let mut inputs = StageInputs::carrying(rows_inline_max);
    replicated(build, &mut inputs).then_some(inputs.replicated_bytes)
}

/// The bytes a worker decodes to scan `config` whole, as [`replicated_scan_bytes`] counts them.
pub(crate) fn scan_bytes_of(config: &FileScanConfig) -> u64 {
    replicated_scan_bytes(config, &scan_files(config))
}

/// The rows of the files and row groups that a worker reads to scan `config` whole, whatever its
/// filter keeps, if they are all known.
pub(crate) fn scan_rows_of(config: &FileScanConfig) -> Option<u64> {
    parts_read(&scan_files(config)).map(file_rows).sum()
}

/// The bytes a scan pruned by joins decoded before it was pruned, if it was.
pub(super) fn bytes_before_pruning(config: &FileScanConfig) -> Option<u64> {
    config
        .file_groups
        .iter()
        .flat_map(|group| group.iter())
        .find_map(|unit| unit.extensions.get::<JoinPruned>())
        .map(|pruned| pruned.bytes_before)
}

/// The bytes a worker decodes to scan `config` whole: what its files' statistics or row groups
/// give for the columns it reads, else the bytes of the files.
pub(super) fn replicated_scan_bytes(config: &FileScanConfig, files: &[&PartitionedFile]) -> u64 {
    let schema = config.file_schema();
    let columns = read_columns(config);
    parts_read(files)
        .map(|file| {
            decoded_bytes(file, schema, &columns).unwrap_or_else(|| match &file.range {
                Some(range) => (range.end - range.start).max(0) as u64,
                None => file.object_meta.size,
            })
        })
        .sum()
}

/// The files and parts of files in `files`, each once.
fn parts_read<'a>(files: &[&'a PartitionedFile]) -> impl Iterator<Item = &'a PartitionedFile> {
    let mut seen = HashSet::new();
    files.iter().copied().filter(move |file| {
        let start = file.range.as_ref().map(|range| range.start);
        seen.insert((file.object_meta.location.as_ref(), start))
    })
}

/// The table columns a scan decodes: those of its projection and of its filter.
/// The names of the columns a scan of `config` reads, as its splits record them.
pub(super) fn read_column_names(config: &FileScanConfig) -> Arc<[Arc<str>]> {
    let schema = config.file_schema();
    read_columns(config)
        .into_iter()
        .filter_map(|index| schema.fields().get(index))
        .map(|field| Arc::from(field.name().as_str()))
        .collect()
}

fn read_columns(config: &FileScanConfig) -> Vec<usize> {
    let source = config.file_source();
    let mut columns = match source.projection() {
        Some(projection) => projection.column_indices(),
        None => (0..config.file_schema().fields().len()).collect(),
    };
    if let Some(filter) = source.filter() {
        columns.extend(collect_columns(&filter).iter().map(Column::index));
    }
    columns.sort_unstable();
    columns.dedup();
    columns
}

/// The decoded bytes of `columns` in what a scan reads of `file`: from its statistics if it
/// reads the file whole, else from the row groups of its range.
fn decoded_bytes(file: &PartitionedFile, schema: &Schema, columns: &[usize]) -> Option<u64> {
    if file.range.is_none()
        && let Some(statistics) = &file.statistics
    {
        return columns
            .iter()
            .map(|&index| {
                let size = statistics.column_statistics.get(index)?.byte_size;
                size.get_value().map(|&bytes| bytes as u64)
            })
            .sum();
    }
    let metadata = file.extensions.get::<ParquetScanMetadata>()?;
    metadata
        .row_groups
        .iter()
        .filter(|group| {
            file.range
                .as_ref()
                .is_none_or(|range| range.contains(group.offset))
        })
        .map(|group| {
            columns
                .iter()
                .map(|&index| {
                    let field = schema.fields().get(index)?;
                    let compressed = metadata
                        .columns
                        .iter()
                        .position(|name| name == field.name())
                        .and_then(|position| group.column_sizes.get(position).copied());
                    decoded_size_estimate(field.data_type(), group.num_rows, compressed)
                        .get_value()
                        .map(|&bytes| bytes as u64)
                })
                .sum::<Option<u64>>()
        })
        .sum()
}

/// The rows in what a scan reads of `file`, counted as [`decoded_bytes`] counts their bytes.
fn file_rows(file: &PartitionedFile) -> Option<u64> {
    if file.range.is_none()
        && let Some(statistics) = &file.statistics
    {
        return statistics.num_rows.get_value().map(|&rows| rows as u64);
    }
    let metadata = file.extensions.get::<ParquetScanMetadata>()?;
    let read = metadata.row_groups.iter().filter(|group| {
        file.range
            .as_ref()
            .is_none_or(|range| range.contains(group.offset))
    });
    Some(read.map(|group| group.num_rows).sum())
}

/// Whether the plan uses the value of a scalar subquery that is not evaluated yet, which a
/// `ScalarSubqueryExec` above any stage computes.
pub(crate) fn uses_scalar_subquery(plan: &Arc<dyn ExecutionPlan>) -> Result<bool> {
    let mut found = false;
    plan.apply(|node| {
        node.apply_expressions(&mut |expr| {
            found = expr.exists(|e| {
                Ok(e.downcast_ref::<ScalarSubqueryExpr>()
                    .is_some_and(|subquery| scalar_subquery_value(subquery).is_none()))
            })?;
            Ok(if found {
                TreeNodeRecursion::Stop
            } else {
                TreeNodeRecursion::Continue
            })
        })
    })?;
    Ok(found)
}

/// Whether a node of `plan` runs only in the process that runs another (see
/// [`Split::InProcess`]): no worker runs the plan whole.
pub(crate) fn runs_in_process(
    plan: &Arc<dyn ExecutionPlan>,
    codecs: &ExecutionCodecs,
) -> Result<bool> {
    plan.exists(|node| {
        Ok(split(node.as_ref()) == Split::InProcess && codecs.placement(node.as_ref()).is_none())
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Effects {
    None,
    Staged,
    Immediate,
}

/// Whether `plan` writes the rows of a stage, which the coordinator then commits.
pub(super) fn is_writer(plan: &Arc<dyn ExecutionPlan>) -> bool {
    node_effect(plan) == Effects::Staged
}

fn node_effect(plan: &Arc<dyn ExecutionPlan>) -> Effects {
    entry(plan.as_ref()).effects
}

pub(crate) fn effects(plan: &Arc<dyn ExecutionPlan>) -> Result<Effects> {
    let mut effect = Effects::None;
    plan.apply(|node| {
        effect = effect.max(node_effect(node));
        Ok(if effect == Effects::Immediate {
            TreeNodeRecursion::Stop
        } else {
            TreeNodeRecursion::Continue
        })
    })?;
    Ok(effect)
}

/// Whether the exchanges of one stage hash keys of the same types into as many partitions, so
/// that equal keys meet in equal partitions.
pub(super) fn co_partitioned(exchanges: &[ExchangeInput<'_>]) -> Result<bool> {
    let mut keys = exchanges
        .iter()
        .map(|exchange| -> Result<(Vec<DataType>, usize)> {
            let schema = exchange.input.schema();
            let types = exchange
                .hash_exprs
                .iter()
                .map(|e| e.data_type(&schema))
                .collect::<Result<Vec<_>>>()?;
            Ok((types, exchange.partitions))
        });
    let Some(first) = keys.next().transpose()? else {
        return Ok(true);
    };
    for key in keys {
        if key? != first {
            return Ok(false);
        }
    }
    Ok(true)
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::arrow::array::RecordBatch;
    use datafusion::arrow::datatypes::{Field, Schema};
    use datafusion::common::Statistics;
    use datafusion::common::stats::Precision;
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::datasource::physical_plan::{FileGroup, FileScanConfigBuilder, ParquetSource};
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion::physical_plan::joins::PartitionMode;
    use lakeserve_common_datafusion::scan::ParquetRowGroup;

    use super::*;
    use crate::test::{files, hash_join, parquet_scan_of};

    #[test]
    fn scans_are_sized_by_the_decoded_bytes_of_the_columns_they_read() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, true),
            Field::new("b", DataType::Int64, true),
            Field::new("c", DataType::Int64, true),
        ]));
        let mut statistics = Statistics::new_unknown(&schema);
        for (column, size) in statistics.column_statistics.iter_mut().zip([10, 20, 40]) {
            column.byte_size = Precision::Inexact(size);
        }
        let known =
            PartitionedFile::new("known.parquet", 1000).with_statistics(Arc::new(statistics));
        let unknown = PartitionedFile::new("unknown.parquet", 1000);
        let source =
            ParquetSource::new(Arc::clone(&schema)).with_predicate(Arc::new(Column::new("b", 1)));
        let config =
            FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), Arc::new(source))
                .with_file_group(FileGroup::new(vec![known.clone(), known, unknown]))
                .with_projection_indices(Some(vec![0]))
                .unwrap()
                .build();
        // Columns a and b of the known file, counted once, and the whole unknown file.
        assert_eq!(
            replicated_scan_bytes(&config, &scan_files(&config)),
            30 + 1000
        );
    }

    #[test]
    fn row_group_units_are_sized_by_their_rows() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, true),
            Field::new("b", DataType::Int32, true),
        ]));
        let group = |offset, num_rows| ParquetRowGroup {
            offset,
            compressed_size: 100,
            num_rows,
            column_sizes: vec![],
        };
        let unit = |start, end| {
            PartitionedFile::new("units.parquet", 300)
                .with_range(start, end)
                .with_extension(ParquetScanMetadata {
                    pages: None,
                    row_groups: vec![group(4, 10), group(104, 20)],
                    columns: vec![].into(),
                })
        };
        let source = ParquetSource::new(Arc::clone(&schema));
        let config =
            FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), Arc::new(source))
                .with_file_group(FileGroup::new(vec![unit(0, 104), unit(104, 300)]))
                .build();
        // 30 rows of an 8-byte and a 4-byte column.
        assert_eq!(
            replicated_scan_bytes(&config, &scan_files(&config)),
            30 * 12
        );
    }

    /// A scan of an `a` column over one file of `bytes` per path, in one group.
    fn sized_scan(paths: &[&str], bytes: u64) -> Arc<dyn ExecutionPlan> {
        let files = paths
            .iter()
            .map(|path| PartitionedFile::new(*path, bytes))
            .collect();
        parquet_scan_of(files, None)
    }

    /// `input` hashed by its first column, as a partitioned join or aggregation reads it: a leaf
    /// stage cannot split it, though every worker can run it whole.
    fn hashed(input: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
        let key: PhysicalExprRef = Arc::new(Column::new("a", 0));
        Arc::new(RepartitionExec::try_new(input, Partitioning::Hash(vec![key], 4)).unwrap())
    }

    #[test]
    fn an_inner_join_runs_its_probe_side_whole_on_every_worker_only_if_it_is_the_smaller() {
        let join = |build, probe, join_type| -> Arc<dyn ExecutionPlan> {
            hash_join(build, probe, join_type, PartitionMode::CollectLeft)
                .build_exec()
                .unwrap()
        };
        let small = || sized_scan(&["dim.parquet"], 1000);
        let large = || sized_scan(&["fact/0.parquet", "fact/1.parquet"], 1 << 30);
        // A large probe side that a leaf stage cannot split, under a small build side: every
        // worker holding a share of the build side would run the whole probe side.
        let inner = join(small(), hashed(large()), JoinType::Inner);
        let mut inputs = StageInputs::default();
        assert!(!leaf_qualifies(&inner, &mut inputs));
        assert_eq!(inputs.refused.unwrap().reason, Reason::LargerSideRepeated);
        // A join that preserves its build side cannot run it whole on every worker: it still
        // splits its build side, whatever the sizes.
        for join_type in [JoinType::LeftSemi, JoinType::LeftAnti, JoinType::Left] {
            let preserving = join(small(), hashed(large()), join_type);
            let mut inputs = StageInputs::default();
            assert!(leaf_qualifies(&preserving, &mut inputs));
            assert_eq!((inputs.partitioned.len(), inputs.replicated.len()), (1, 1));
        }
        // A build side that every worker would compute differently, as one with a volatile
        // expression, cannot be repeated: its inner join still splits it, whatever the sizes.
        let schema = small().schema();
        let random: PhysicalExprRef = Arc::new(
            datafusion::physical_expr::ScalarFunctionExpr::try_new(
                datafusion::functions::math::random(),
                vec![],
                &schema,
                Arc::new(datafusion::config::ConfigOptions::default()),
            )
            .unwrap(),
        );
        let volatile: Arc<dyn ExecutionPlan> = Arc::new(
            datafusion::physical_plan::projection::ProjectionExec::try_new(
                vec![
                    (
                        Arc::new(Column::new("a", 0)) as PhysicalExprRef,
                        "a".to_string(),
                    ),
                    (random, "r".to_string()),
                ],
                small(),
            )
            .unwrap(),
        );
        let unrepeatable = join(volatile, hashed(large()), JoinType::Inner);
        let mut inputs = StageInputs::default();
        assert!(leaf_qualifies(&unrepeatable, &mut inputs));
        assert_eq!((inputs.partitioned.len(), inputs.replicated.len()), (1, 1));
        // The smaller probe side of an inner join, or one as large as its build side, runs
        // whole on every worker that holds a share of the build side.
        for (build, probe) in [(large(), hashed(small())), (small(), hashed(small()))] {
            let built = node_id(&build);
            let inner = join(build, probe, JoinType::Inner);
            let mut inputs = StageInputs::default();
            assert!(leaf_qualifies(&inner, &mut inputs));
            let split: Vec<usize> = inputs.partitioned.iter().map(|scan| scan.node).collect();
            assert_eq!(split, [built]);
            assert_eq!(inputs.replicated.len(), 1);
        }
    }

    /// The scans of `plan`, a leaf stage, that it splits between the workers, and those that every
    /// worker reads whole.
    fn split_and_repeated(plan: &Arc<dyn ExecutionPlan>) -> (Vec<usize>, Vec<usize>) {
        let mut inputs = StageInputs::default();
        assert!(leaf_qualifies(plan, &mut inputs));
        let split = inputs.partitioned.iter().map(|scan| scan.node).collect();
        (split, inputs.replicated)
    }

    /// `join_type` of `build`, which every worker of a stage collects, and `probe`.
    fn collected(
        build: &Arc<dyn ExecutionPlan>,
        probe: &Arc<dyn ExecutionPlan>,
        join_type: JoinType,
    ) -> Arc<dyn ExecutionPlan> {
        hash_join(
            Arc::clone(build),
            Arc::clone(probe),
            join_type,
            PartitionMode::CollectLeft,
        )
        .build_exec()
        .unwrap()
    }

    #[test]
    fn an_inner_join_splits_the_side_that_leaves_a_worker_less_to_read() {
        let fact = sized_scan(&["fact/0.parquet", "fact/1.parquet"], 1 << 30);
        let [a, b, c] = ["a.parquet", "b.parquet", "c.parquet"].map(|d| sized_scan(&[d], 1000));
        let [fact_id, a_id, b_id, c_id] = [&fact, &a, &b, &c].map(node_id);
        fn inner(
            build: &Arc<dyn ExecutionPlan>,
            probe: &Arc<dyn ExecutionPlan>,
        ) -> Arc<dyn ExecutionPlan> {
            collected(build, probe, JoinType::Inner)
        }
        // Whichever side it is on, and however many joins are above it.
        assert_eq!(
            split_and_repeated(&inner(&a, &fact)),
            (vec![fact_id], vec![a_id])
        );
        assert_eq!(
            split_and_repeated(&inner(&fact, &a)),
            (vec![fact_id], vec![a_id])
        );
        let chain = inner(&inner(&inner(&a, &fact), &b), &c);
        let (split, repeated) = split_and_repeated(&chain);
        assert_eq!(split, [fact_id]);
        assert_eq!(repeated, [a_id, b_id, c_id]);
        // A join that a worker may only run with all of its build side repeats it.
        for join_type in [JoinType::Right, JoinType::RightSemi, JoinType::RightAnti] {
            let join = collected(&fact, &a, join_type);
            assert_eq!(split_and_repeated(&join), (vec![a_id], vec![fact_id]));
        }
        // Of two sides as large, the probe side is split.
        let same = sized_scan(&["same/0.parquet", "same/1.parquet"], 1 << 30);
        let join = inner(&fact, &same);
        assert_eq!(
            split_and_repeated(&join),
            (vec![node_id(&same)], vec![fact_id])
        );
        // A build side of one file or range keeps one worker busy, split or not.
        let one = sized_scan(&["one.parquet"], 1 << 30);
        let join = inner(&one, &a);
        assert_eq!(split_and_repeated(&join), (vec![a_id], vec![node_id(&one)]));
    }

    #[test]
    fn a_build_side_is_not_split_below_a_probe_side_no_worker_can_repeat() {
        let fact = sized_scan(&["fact/0.parquet", "fact/1.parquet"], 1 << 30);
        let small = sized_scan(&["a.parquet"], 1000);
        let random: PhysicalExprRef = Arc::new(
            datafusion::physical_expr::ScalarFunctionExpr::try_new(
                datafusion::functions::math::random(),
                vec![],
                &small.schema(),
                Arc::new(datafusion::config::ConfigOptions::default()),
            )
            .unwrap(),
        );
        let key: PhysicalExprRef = Arc::new(Column::new("a", 0));
        let volatile: Arc<dyn ExecutionPlan> = Arc::new(
            datafusion::physical_plan::projection::ProjectionExec::try_new(
                vec![(key, "a".to_string()), (random, "r".to_string())],
                Arc::clone(&small),
            )
            .unwrap(),
        );
        let join = collected(&fact, &volatile, JoinType::Inner);
        assert_eq!(
            split_and_repeated(&join),
            (vec![node_id(&small)], vec![node_id(&fact)])
        );
        // One scan read on both sides would be both split and read whole.
        let other = sized_scan(&["b/0.parquet", "b/1.parquet"], 1000);
        let probe = collected(&small, &other, JoinType::Inner);
        let build = collected(&small, &fact, JoinType::Inner);
        let join = collected(&build, &probe, JoinType::Inner);
        let mut inputs = StageInputs::default();
        assert!(leaf_qualifies(&join, &mut inputs) && inputs.disjoint());
        let twice = collected(
            &fact,
            &collected(&fact, &other, JoinType::Inner),
            JoinType::Inner,
        );
        let mut inputs = StageInputs::default();
        assert!(leaf_qualifies(&twice, &mut inputs) && inputs.disjoint());
        assert_eq!(inputs.partitioned[0].node, node_id(&other));
    }

    #[test]
    fn a_side_is_weighed_by_the_bytes_a_worker_reads_to_run_it_whole() {
        let probe = hashed(sized_scan(&["fact/0.parquet", "fact/1.parquet"], 1 << 30));
        assert_eq!(decoded_input_bytes(&probe), 2 << 30);
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, true)]));
        let rows = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(datafusion::arrow::array::Int64Array::from(vec![
                1, 2, 3,
            ]))],
        )
        .unwrap();
        let values: Arc<dyn ExecutionPlan> =
            MemorySourceConfig::try_new_exec(&[vec![rows]], schema, None).unwrap();
        let held = in_memory_rows_bytes(&values).unwrap();
        let union: Arc<dyn ExecutionPlan> =
            UnionExec::try_new(vec![values, sized_scan(&["dim.parquet"], 1000)]).unwrap();
        assert_eq!(decoded_input_bytes(&union), held + 1000);
    }

    #[test]
    fn build_sides_only_the_coordinator_can_run_are_not_replicated() {
        let join = |build: Arc<dyn ExecutionPlan>| -> Arc<dyn ExecutionPlan> {
            let probe = parquet_scan_of(files(&["probe.parquet"]), None);
            hash_join(build, probe, JoinType::Inner, PartitionMode::CollectLeft)
                .build_exec()
                .unwrap()
        };
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, true)]));
        let shipped = [
            parquet_scan_of(files(&["build.parquet"]), None),
            Arc::new(EmptyExec::new(Arc::clone(&schema))) as Arc<dyn ExecutionPlan>,
        ];
        for build in shipped {
            assert!(leaf_qualifies(&join(build), &mut StageInputs::default()));
        }
        let memory =
            MemorySourceConfig::try_new_exec(&[vec![]], Arc::clone(&schema), None).unwrap();
        assert!(!leaf_qualifies(&join(memory), &mut StageInputs::default()));
        // Rows held in memory, as a `VALUES` list's, travel with the stage as a build that every
        // worker holds whole, up to the bytes its plan carries.
        let values = || -> Arc<dyn ExecutionPlan> {
            let rows = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(datafusion::arrow::array::Int64Array::from(vec![
                    1, 2, 3,
                ]))],
            )
            .unwrap();
            MemorySourceConfig::try_new_exec(&[vec![rows]], Arc::clone(&schema), None).unwrap()
        };
        assert!(leaf_qualifies(
            &join(values()),
            &mut StageInputs::carrying(256 << 10)
        ));
        let joined = join(values());
        let mut past = StageInputs::carrying(8);
        assert!(!leaf_qualifies(&joined, &mut past));
        assert_eq!(past.refused.unwrap().reason, Reason::ReplicatedBytes);
        // The bytes are a stage's all told: two lists that each fit but not together do not.
        let one = in_memory_rows_bytes(&values()).unwrap() as usize;
        let both: Arc<dyn ExecutionPlan> =
            join(UnionExec::try_new(vec![values(), values()]).unwrap());
        assert!(leaf_qualifies(&both, &mut StageInputs::carrying(2 * one)));
        let mut over = StageInputs::carrying(2 * one - 1);
        assert!(!leaf_qualifies(&both, &mut over));
        assert_eq!(over.refused.unwrap().reason, Reason::ReplicatedBytes);
        // Where the workers split their inputs, every worker would return the rows: they stay on
        // the coordinator.
        let union: Arc<dyn ExecutionPlan> = UnionExec::try_new(vec![
            values(),
            parquet_scan_of(files(&["union.parquet"]), None),
        ])
        .unwrap();
        assert!(!leaf_qualifies(
            &union,
            &mut StageInputs::carrying(256 << 10)
        ));
        // A build side the query evaluated first travels with the stage.
        let evaluated = MemorySourceConfig::try_new(&[vec![]], schema, None).unwrap();
        mark_evaluated_build(&evaluated);
        let evaluated = DataSourceExec::from_data_source(evaluated);
        assert!(leaf_qualifies(
            &join(evaluated),
            &mut StageInputs::default()
        ));
    }
}
