//! Prices the distribution of each inner hash join of a coordinator with workers.
//!
//! The session's thresholds collect a join's build side when its estimated output is small. On
//! workers, a collected build runs whole on each worker of its stage, so a filtered scan and a
//! subtree ending in DISTINCT can have equally small outputs but very different costs to repeat:
//! the second may read and hash a 100-million-row dimension once per worker. A build that
//! aggregates, unions or joins a fact table is repeated the same way: the stage planner runs any
//! collected build within `replicated_scan_max_size` whole on every worker. [`Pricing`] compares
//! that repeated work, the reads and hash table every extra worker builds, with exchanging both
//! inputs, their bytes plus a fixed cost per exchange. It exchanges a build the thresholds
//! collected only when repeating it clearly costs more ([`DEMOTION_MARGIN`]), and collects one they
//! rejected when repeating it costs less, within a per-worker hash-table budget derived from the
//! workers' memory ([`build_budget`]).
//!
//! A second pass ([`filter_groups`]) copies the keys of a selective dimension below a DISTINCT or
//! grouping on the probe side, where join enumeration's own reduction does not reach, when
//! `lakeserve_physical_optimizer::reduce_join_groups` estimates that the grouping work saved
//! outweighs building the keys again.
//!
//! Between the two, [`exchange_for_grouping`] exchanges a collected join where that spares the
//! aggregation above it more than it costs: rows hashed by the join's key bring those of a group
//! together (see [`lakeserve_physical_optimizer::grouping_locality`]), which each partition would
//! otherwise send to be finished elsewhere.
use std::sync::Arc;

use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{JoinType, Result, internal_err};
use datafusion::config::ConfigOptions;
use datafusion::datasource::physical_plan::FileSource;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::expressions::{
    BinaryExpr, Column, DynamicFilterPhysicalExpr, InListExpr,
};
use datafusion::physical_expr::scalar_subquery::ScalarSubqueryExpr;
use datafusion::physical_expr::{Distribution, Partitioning, PhysicalExpr};
use datafusion::physical_optimizer::{
    ConfigOnlyContext, PhysicalOptimizerContext, PhysicalOptimizerRule,
};
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{
    ExecutionPlan, ExecutionPlanProperties, replace_children_if_necessary,
};
use lakeserve_common_datafusion::input_file::is_volatile;
use lakeserve_common_datafusion::scan::parquet_scan;
use lakeserve_common_datafusion::statistics::Estimates;
use lakeserve_execution::options::{DistributedOptions, LakeserveOptions};
use lakeserve_physical_optimizer::grouping_locality;

use super::classify;
use super::qualify::{build_side_not_preserved, replicated_build_bytes};
use crate::Cluster;

/// The share of a worker's memory limit one estimated collected hash table may take. A worker
/// holds a collected build whole for each query that runs the join, beside the query's other
/// operators and the other queries it runs, and an estimate can be low; a hash join that outgrows
/// its reservation spills, so this bounds the common case, not the worst one.
const BUILD_MEMORY_SHARE: u64 = 256;

/// The budget when no worker reports a memory limit: what the share gives a worker of 128 GiB.
const UNKNOWN_MEMORY_BUDGET: u64 = 512 << 20;

/// Most dimension key sets one plan copies below its groupings: each copy runs its build again.
const MAX_GROUP_REDUCTIONS: usize = 4;

/// How much more repeating a collected build must be estimated to cost than exchanging both sides
/// before the join leaves the collection the session's thresholds chose. Estimates of rows, widths
/// and pruning are often off by this much, and near the break-even point the exchanges' latency
/// decides. A build the thresholds rejected is collected as soon as repeating it costs less than
/// the exchanges: a collected build also filters the probe by its keys where it is read and, below
/// a grouping, by its groups ([`filter_groups`]), which the comparison of bytes does not credit.
const DEMOTION_MARGIN: f64 = 2.0;

/// How many times the price of exchanging a join the groups that it spares must be worth. A group
/// costs more than its bytes, being hashed and merged again where it arrives: of TPC-DS at SF 10
/// on two workers, joins worth 0.7 of their price or more took a third to a half of their query's
/// time away, and those worth a tenth of it none.
const GROUPING_MARGIN: f64 = 0.5;

/// The fewest keys for each partition of a join that is exchanged to spare a grouping. Few keys
/// leave some partitions without rows and others with those of several: of 32 each, the fullest
/// partition has about a third more than an even share.
const KEYS_PER_PARTITION: usize = 32;

/// What an exchanged input costs beyond its bytes, as bytes of reads and builds: a stage boundary,
/// its start on every worker and the pipeline it breaks. Repeated builds of a few hundred MiB
/// cost about as much as that; builds of gigabytes cost far more than the exchanges.
const EXCHANGE_FIXED_BYTES: u64 = 128 << 20;

/// What an exchanged input costs beyond its bytes: `costed_join_exchange_bytes`, else
/// [`EXCHANGE_FIXED_BYTES`].
pub(super) fn exchange_bytes(options: &DistributedOptions) -> u64 {
    match options.costed_join_exchange_bytes {
        0 => EXCHANGE_FIXED_BYTES,
        bytes => bytes,
    }
}

/// The estimated hash-table bytes a collected build may take on each worker: `configured` if set,
/// else [`BUILD_MEMORY_SHARE`] of the smallest worker memory limit, never below `threshold`,
/// the session's own bound for collecting a build's output.
fn build_budget(configured: u64, threshold: u64, least_memory: Option<u64>) -> u64 {
    if configured > 0 {
        return configured;
    }
    least_memory
        .map_or(UNKNOWN_MEMORY_BUDGET, |limit| limit / BUILD_MEMORY_SHARE)
        .max(threshold)
}

#[derive(Debug)]
pub struct CostedJoinDistribution {
    cluster: Cluster,
}

impl CostedJoinDistribution {
    pub fn new(cluster: Cluster) -> Self {
        Self { cluster }
    }
}

/// The estimates of one side of a join.
#[derive(Debug)]
struct Input {
    rows: usize,
    /// The bytes of its output: what exchanging it moves.
    bytes: u64,
    /// Its hash table as a build: the output and 32 bytes per row; `None` without a usable width.
    table: Option<u64>,
    /// The hash table of its fixed-width columns alone.
    minimum_table: u64,
    /// The bytes a worker decodes to run it whole; `None` if a worker cannot.
    scan: Option<u64>,
}

impl Input {
    fn estimate(
        plan: &Arc<dyn ExecutionPlan>,
        estimates: &Estimates<'_>,
        config: &ConfigOptions,
    ) -> Result<Option<Self>> {
        let stats = estimates.statistics(plan)?;
        let Some(&rows) = stats.num_rows.get_value() else {
            return Ok(None);
        };
        let schema = plan.schema();
        let widths = schema
            .fields()
            .iter()
            .map(|f| f.data_type().primitive_width());
        let minimum = rows.saturating_mul(widths.clone().flatten().sum()) as u64;
        let payload = stats
            .total_byte_size
            .get_value()
            .map(|&bytes| bytes as u64)
            .filter(|bytes| *bytes >= minimum)
            .or_else(|| widths.into_iter().all(|w| w.is_some()).then_some(minimum));
        // DISTINCT followed by a join often has rows but no byte estimate. Its
        // fixed columns alone can justify avoiding the shuffle. Never use this
        // lower bound to admit a variable-width build for replication.
        let bytes = payload.unwrap_or(minimum);
        let table = payload.map(|bytes| bytes.saturating_add((rows as u64).saturating_mul(32)));
        Ok(Some(Self {
            rows,
            bytes,
            table,
            minimum_table: minimum.saturating_add((rows as u64).saturating_mul(32)),
            scan: replicated_build_bytes(plan, rows_inline_max(config)?),
        }))
    }

    // For a plain scan with an unknown variable-width payload, charge the
    // entire decoded projection as well as the fixed-width table estimate.
    fn cheap_scan_build(&self, byte_budget: u64, table_cap: u64, scan_cap: u64) -> bool {
        let Some(scan) = self.scan else { return false };
        let table = self
            .table
            .unwrap_or_else(|| self.minimum_table.saturating_add(scan));
        table <= table_cap
            && scan <= scan_cap
            && u128::from(scan) + u128::from(table) <= u128::from(byte_budget)
    }

    fn replication_floor(&self, extra_workers: u64) -> u128 {
        (u128::from(self.scan.unwrap_or(0)) + u128::from(self.table.unwrap_or(self.minimum_table)))
            * u128::from(extra_workers)
    }

    fn replication_cost(&self, extra_workers: u64, table_cap: u64, scan_cap: u64) -> Option<u128> {
        let scan = self.scan?;
        let table = self.table?;
        (table <= table_cap && scan <= scan_cap).then(|| self.replication_floor(extra_workers))
    }
}

/// What pricing chooses for one inner join.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Choice {
    Keep,
    Partition,
    CollectLeft,
    /// Collect the right side, swapping the inputs.
    CollectRight,
}

/// The prices of one join's distributions on `extra` workers besides the first.
#[derive(Debug)]
struct Pricing {
    extra: u64,
    /// Whether a collected build other than a scan pipeline may move: see
    /// `costed_join_every_replicated_build`.
    every_build: bool,
    /// See [`DEMOTION_MARGIN`].
    demotion_margin: f64,
    /// See [`GROUPING_MARGIN`].
    grouping_margin: f64,
    /// See [`EXCHANGE_FIXED_BYTES`].
    exchange_bytes: u64,
    /// See [`build_budget`].
    budget: u64,
    /// `replicated_scan_max_size`: the most a worker may read whole for one stage.
    scan_cap: u64,
}

impl Pricing {
    /// Exchanging both sides moves their bytes and adds a stage boundary per side.
    fn shuffle(&self, left: &Input, right: &Input) -> u128 {
        u128::from(left.bytes) + u128::from(right.bytes) + 2 * u128::from(self.exchange_bytes)
    }

    /// `left_repeatable` tells whether the left side returns the same rows on every worker that
    /// runs it, `right_repeatable` the same of the right side, if the inputs may swap.
    /// `left_replicated` tells whether every worker of the stage runs the left side whole when it
    /// is collected, as the stage planner runs any build within the replicated budget.
    fn choose(
        &self,
        mode: PartitionMode,
        left: &Input,
        right: &Input,
        left_repeatable: bool,
        right_repeatable: Option<bool>,
        left_replicated: bool,
    ) -> Choice {
        let shuffle = self.shuffle(left, right);
        match mode {
            PartitionMode::CollectLeft => {
                // The session's thresholds chose to collect this build, which bounds its output.
                // Only work every worker repeats can make that a mistake. Every worker runs a
                // build it can read whole, an aggregation or a join as much as a filtered scan;
                // one past the replicated budget is exchanged when the plan is cut.
                let replicated = (left_repeatable || self.every_build && left_replicated)
                    && left.scan.is_some_and(|scan| scan <= self.scan_cap);
                if replicated
                    && left.replication_floor(self.extra) as f64
                        > self.demotion_margin * shuffle as f64
                {
                    Choice::Partition
                } else {
                    Choice::Keep
                }
            }
            PartitionMode::Partitioned => {
                // Collect a side the thresholds rejected when repeating it on every worker costs
                // less than exchanging both sides and its estimated hash table fits each worker's
                // budget.
                let cost = |input: &Input, repeatable: bool| {
                    input
                        .replication_cost(self.extra, self.budget, self.scan_cap)
                        .filter(|&cost| repeatable && cost <= shuffle)
                };
                let l = cost(left, left_repeatable);
                let r = right_repeatable.and_then(|repeatable| cost(right, repeatable));
                match (l, r) {
                    (_, Some(r)) if l.is_none_or(|l| r < l) => Choice::CollectRight,
                    (Some(_), _) => Choice::CollectLeft,
                    _ => Choice::Keep,
                }
            }
            PartitionMode::Auto => Choice::Keep,
        }
    }
}

fn scan_pipeline(plan: &Arc<dyn ExecutionPlan>) -> bool {
    if let Some(projection) = plan.downcast_ref::<ProjectionExec>() {
        scan_pipeline(projection.input())
    } else if let Some(filter) = plan.downcast_ref::<FilterExec>() {
        scan_pipeline(filter.input())
    } else {
        parquet_scan(plan).is_some()
    }
}

/// A newly replicated subtree must return the same rows at every worker.
fn repeatable_build(plan: &Arc<dyn ExecutionPlan>) -> Result<bool> {
    let unsafe_node = plan.exists(|node| {
        if node.fetch().is_some()
            || !(parquet_scan(node).is_some()
                || node.is::<ProjectionExec>()
                || node.is::<FilterExec>()
                || node.is::<HashJoinExec>())
        {
            return Ok(true);
        }
        let mut volatile = false;
        node.apply_expressions(&mut |expr| {
            volatile |= is_volatile(expr);
            Ok(if volatile {
                TreeNodeRecursion::Stop
            } else {
                TreeNodeRecursion::Continue
            })
        })?;
        Ok(volatile)
    })?;
    Ok(!unsafe_node)
}

/// Charge all input rows of a copied dimension. A join-generated IS NOT NULL
/// alone does not establish selectivity. A dynamic predicate belongs to the
/// original consumer and cannot be copied into a second scan.
fn selective_build_scan_rows(plan: &Arc<dyn ExecutionPlan>) -> Result<Option<usize>> {
    if !repeatable_build(plan)? {
        return Ok(None);
    }
    let mut input_rows = Some(0usize);
    let mut selective = false;
    let inspect = |expr: &Arc<dyn PhysicalExpr>| {
        expr.exists(|e| {
            Ok(e.is::<DynamicFilterPhysicalExpr>()
                || e.is::<ScalarSubqueryExpr>()
                || lakeserve_common_datafusion::input_file::is_volatile_node(e.as_ref()))
        })
    };
    plan.apply(|node| {
        let mut unsafe_expr = false;
        node.apply_expressions(&mut |expr| {
            unsafe_expr |= inspect(expr)?;
            Ok(TreeNodeRecursion::Continue)
        })?;
        let scan = parquet_scan(node);
        let predicate = node
            .downcast_ref::<FilterExec>()
            .map(|f| Arc::clone(f.predicate()))
            .or_else(|| scan.and_then(|(_, source)| source.filter()));
        if let Some(expr) = predicate {
            unsafe_expr |= inspect(&expr)?;
            selective |= expr.exists(|e| {
                Ok(e.is::<InListExpr>()
                    || e.downcast_ref::<BinaryExpr>().is_some_and(|b| {
                        matches!(
                            b.op(),
                            Operator::Eq
                                | Operator::Lt
                                | Operator::LtEq
                                | Operator::Gt
                                | Operator::GtEq
                        )
                    }))
            })?;
        }
        if unsafe_expr {
            input_rows = None;
            return Ok(TreeNodeRecursion::Stop);
        }
        if let Some((config, _)) = scan {
            input_rows = input_rows
                .zip(config.statistics().num_rows.get_value())
                .and_then(|(n, m)| n.checked_add(*m));
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(input_rows.filter(|_| selective))
}

/// The most bytes of rows held in memory that a stage's plan carries to every worker.
fn rows_inline_max(config: &ConfigOptions) -> Result<usize> {
    Ok(LakeserveOptions::of(config)?
        .distributed
        .replicated_rows_inline_max_size)
}

/// Chooses the distribution of `node` if it is an eligible inner hash join, by [`Pricing`].
fn place_join(
    node: Arc<dyn ExecutionPlan>,
    pricing: &Pricing,
    estimates: &Estimates<'_>,
    config: &ConfigOptions,
) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
    let Some(join) = node.downcast_ref::<HashJoinExec>() else {
        return Ok(Transformed::no(node));
    };
    // Of other join types, only a collected build that every worker of the stage runs, one the
    // join does not keep, may move to exchanges; the others are exchanged when the plan is cut,
    // and only an inner join may swap or newly collect a side.
    let inner = *join.join_type() == JoinType::Inner;
    if !(inner
        || pricing.every_build
            && *join.partition_mode() == PartitionMode::CollectLeft
            && build_side_not_preserved(join.join_type()))
        || join.null_aware
        || join.fetch().is_some()
        || [join.left(), join.right()]
            .iter()
            .any(|side| side.boundedness().is_unbounded())
        || [true, false]
            .into_iter()
            .any(|left| partitioned_on_keys(join, left))
    {
        return Ok(Transformed::no(node));
    }
    let mode = *join.partition_mode();
    let Some(left) = Input::estimate(join.left(), estimates, config)? else {
        return Ok(Transformed::no(node));
    };
    // The stage can occupy fewer workers after pruning. Preserve an established streaming build
    // if a whole read plus a hash table fits the session's existing small-input budget on a
    // worker.
    if mode == PartitionMode::CollectLeft
        && scan_pipeline(join.left())
        && left.cheap_scan_build(
            config.optimizer.hash_join_single_partition_threshold as u64,
            pricing.budget,
            pricing.scan_cap,
        )
    {
        return Ok(Transformed::no(node));
    }
    let Some(right) = Input::estimate(join.right(), estimates, config)? else {
        return Ok(Transformed::no(node));
    };
    let left_repeatable = repeatable_build(join.left())?;
    let right_repeatable = if mode == PartitionMode::Partitioned && config.optimizer.join_reordering
    {
        Some(repeatable_build(join.right())?)
    } else {
        None
    };
    let left_replicated = replicated_build_bytes(join.left(), rows_inline_max(config)?).is_some();
    let choice = pricing.choose(
        mode,
        &left,
        &right,
        left_repeatable,
        right_repeatable,
        left_replicated,
    );
    log::debug!(
        "join on {:?}: {pricing:?}, left {left:?}, right {right:?}, shuffle {}: {mode:?} -> \
         {choice:?}",
        join.on(),
        pricing.shuffle(&left, &right),
    );
    let with_mode = |mode| {
        join.builder()
            .with_partition_mode(mode)
            .reset_state()
            .build_exec()
    };
    Ok(match choice {
        Choice::Keep => Transformed::no(node),
        Choice::Partition => Transformed::yes(with_mode(PartitionMode::Partitioned)?),
        Choice::CollectLeft => Transformed::yes(with_mode(PartitionMode::CollectLeft)?),
        Choice::CollectRight => Transformed::yes(join.swap_inputs(PartitionMode::CollectLeft)?),
    })
}

/// What a value of a type without a fixed width is taken to add to a group: a view and a few
/// bytes of text.
const VARIABLE_WIDTH: u64 = 24;

/// `node`, if it is an aggregation that groups each partition's rows before their groups are
/// exchanged, over a pipeline of collected joins, with the one of them exchanged that spares it
/// the most, if that is estimated to be worth more than exchanging both sides of the join.
///
/// Only the topmost exchange decides where the aggregation's rows are, so at most one join moves,
/// and it must spare more than the exchange that the rows have already been through, if any.
/// The groups alone must be worth it: whether the join's build is too dear to repeat was
/// [`place_join`]'s to decide. A grouping by the join's key exchanges nothing itself, which
/// offsets one of the two exchanges.
fn exchange_for_grouping(
    node: Arc<dyn ExecutionPlan>,
    pricing: &Pricing,
    partitions: usize,
    estimates: &Estimates<'_>,
    config: &ConfigOptions,
) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
    let Some(aggregate) = node.downcast_ref::<AggregateExec>() else {
        return Ok(Transformed::no(node));
    };
    if *aggregate.mode() != AggregateMode::Partial || aggregate.group_expr().is_true_no_grouping() {
        return Ok(Transformed::no(node));
    }
    let group_width = 32 + row_width(&aggregate.schema());
    // The collected joins of the pipeline, by their depth, and what it reads.
    let mut joins = vec![];
    let mut below = Arc::clone(aggregate.input());
    let mut depth = 0;
    while let Some((next, collects)) = probed(&below) {
        if collects {
            joins.push((depth, below));
        }
        below = next;
        depth += 1;
    }
    // What the rows' own exchange spares the aggregation already.
    let spared = match below.downcast_ref::<HashJoinExec>() {
        Some(join) if *join.partition_mode() == PartitionMode::Partitioned => {
            grouping_locality(aggregate, join, partitions, estimates)?.map_or(0, |s| s.groups)
        }
        // Groups are hashed by their keys, which this does not weigh.
        _ if below.is::<AggregateExec>() => return Ok(Transformed::no(node)),
        _ => 0,
    };
    let mut best: Option<(f64, usize)> = None;
    for (depth, join) in &joins {
        if let Some(join) = join.downcast_ref::<HashJoinExec>()
            && *join.join_type() == JoinType::Inner
            && !join.null_aware
            && join.fetch().is_none()
            && ![join.left(), join.right()]
                .iter()
                .any(|side| side.boundedness().is_unbounded())
            && ![true, false]
                .into_iter()
                .any(|left| partitioned_on_keys(join, left))
            && let Some(saved) = grouping_locality(aggregate, join, partitions, estimates)?
            && saved.keys >= partitions.saturating_mul(KEYS_PER_PARTITION)
            && let Some(left) = Input::estimate(join.left(), estimates, config)?
            && let Some(right) = Input::estimate(join.right(), estimates, config)?
        {
            let mut price = pricing.shuffle(&left, &right);
            if saved.finished {
                price = price.saturating_sub(u128::from(pricing.exchange_bytes));
            }
            let worth = u128::from(saved.groups.saturating_sub(spared)) * u128::from(group_width);
            let gain = worth as f64 - pricing.grouping_margin * price as f64;
            log::debug!(
                "grouping over the join on {:?}: {saved:?} of {group_width} bytes, {spared} spared already, worth {worth}, \
                 price {price}",
                join.on(),
            );
            if gain > 0.0 && best.is_none_or(|(most, _)| gain > most) {
                best = Some((gain, *depth));
            }
        }
    }
    let Some((_, depth)) = best else {
        return Ok(Transformed::no(node));
    };
    let input = with_join_exchanged(aggregate.input(), depth)?;
    Ok(Transformed::yes(replace_children_if_necessary(
        node,
        vec![input],
    )?))
}

pub(super) fn row_width(schema: &datafusion::arrow::datatypes::Schema) -> u64 {
    let widths = schema.fields().iter().map(|field| {
        let width = field.data_type().primitive_width();
        width.map_or(VARIABLE_WIDTH, |width| width as u64)
    });
    widths.sum()
}

/// The input whose rows `node` passes on where they are, and whether `node` is a join that probes
/// with them; `None` if `node` does more to them, or moves them.
fn probed(node: &Arc<dyn ExecutionPlan>) -> Option<(Arc<dyn ExecutionPlan>, bool)> {
    if node.fetch().is_some() {
        return None;
    }
    if let Some(projection) = node.downcast_ref::<ProjectionExec>() {
        return Some((Arc::clone(projection.input()), false));
    }
    if let Some(filter) = node.downcast_ref::<FilterExec>() {
        return Some((Arc::clone(filter.input()), false));
    }
    let join = node.downcast_ref::<HashJoinExec>()?;
    (*join.partition_mode() == PartitionMode::CollectLeft
        && build_side_not_preserved(join.join_type()))
    .then(|| (Arc::clone(join.right()), true))
}

/// `node` with the join `depth` nodes below it on its pipeline (see [`probed`]) exchanged.
fn with_join_exchanged(
    node: &Arc<dyn ExecutionPlan>,
    depth: usize,
) -> Result<Arc<dyn ExecutionPlan>> {
    if depth == 0 {
        let Some(join) = node.downcast_ref::<HashJoinExec>() else {
            return internal_err!("no join to exchange at {}", node.name());
        };
        return join
            .builder()
            .with_partition_mode(PartitionMode::Partitioned)
            .reset_state()
            .build_exec();
    }
    let mut children = node.children().into_iter().cloned().collect::<Vec<_>>();
    let Some(below) = children.last_mut() else {
        return internal_err!("no input below {}", node.name());
    };
    *below = with_join_exchanged(below, depth - 1)?;
    replace_children_if_necessary(Arc::clone(node), children)
}

/// Whether one side of `join` (the left if `left`) already arrives partitioned on its keys, which
/// leaves nothing to exchange on that side.
fn partitioned_on_keys(join: &HashJoinExec, left: bool) -> bool {
    let side = if left { join.left() } else { join.right() };
    match side.output_partitioning() {
        Partitioning::KeyGrouped(_) => true,
        hash @ Partitioning::Hash(_, _) => {
            let keys = join
                .on()
                .iter()
                .map(|(l, r)| Arc::clone(if left { l } else { r }))
                .collect();
            hash.satisfaction(
                &Distribution::KeyPartitioned(keys),
                side.equivalence_properties(),
                false,
            )
            .is_satisfied()
        }
        _ => false,
    }
}

/// Removes the groups of the probe side of `node`, an inner join after [`place_join`], whose keys
/// its selective dimension does not hold, before a grouping on those keys; `remaining` bounds how
/// many key sets a plan copies.
fn filter_groups(
    node: Arc<dyn ExecutionPlan>,
    pricing: &Pricing,
    estimates: &Estimates<'_>,
    config: &ConfigOptions,
    remaining: &mut usize,
) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
    let Some(join) = node.downcast_ref::<HashJoinExec>() else {
        return Ok(Transformed::no(node));
    };
    if *remaining == 0
        || *join.partition_mode() == PartitionMode::Auto
        || *join.join_type() != JoinType::Inner
        || join.null_aware
        || join.fetch().is_some()
        || join.right().boundedness().is_unbounded()
        || !join.right().exists(|p| Ok(p.is::<AggregateExec>()))?
    {
        return Ok(Transformed::no(node));
    }
    let Some(build) = Input::estimate(join.left(), estimates, config)? else {
        return Ok(Transformed::no(node));
    };
    let Some(rows) = selective_build_scan_rows(join.left())? else {
        return Ok(Transformed::no(node));
    };
    let workers = u128::from(pricing.extra) + 1;
    let partitioned_groups = if *join.partition_mode() == PartitionMode::Partitioned {
        // A large, filtered scan can still send each worker its own share of the keys, and keep
        // the probe on the join key for both grouping and the original join.
        if !scan_pipeline(join.left()) || !build.scan.is_some_and(|n| n <= pricing.scan_cap) {
            return Ok(Transformed::no(node));
        }
        let schema = join.left().schema();
        let width = join.on().iter().try_fold(32u64, |width, (l, _)| {
            let c = l.downcast_ref::<Column>()?;
            let size = schema.field(c.index()).data_type().primitive_width()?;
            width.checked_add(size as u64)
        });
        let Some(bytes) = width.map(|w| u128::from(w) * build.rows as u128) else {
            return Ok(Transformed::no(node));
        };
        // Allow 25% for skew above an even partition of the key table.
        if 5 * bytes > 4 * u128::from(pricing.budget) * workers {
            return Ok(Transformed::no(node));
        }
        let Some(probe) = Input::estimate(join.right(), estimates, config)? else {
            return Ok(Transformed::no(node));
        };
        Some(probe.rows)
    } else {
        // Join enumeration's own reduction already copies a filtered dimension scan of at most
        // the session's row threshold, except into a union, which it does not enter.
        let reduced_by_enumeration = !join.left().exists(|p| Ok(p.is::<HashJoinExec>()))?
            && (rows > config.optimizer.hash_join_single_partition_threshold_rows
                || !join.right().exists(|p| Ok(p.is::<UnionExec>()))?);
        if reduced_by_enumeration
            || build
                .replication_cost(pricing.extra, pricing.budget, pricing.scan_cap)
                .is_none()
        {
            return Ok(Transformed::no(node));
        }
        None
    };
    let Some(reduced) = lakeserve_physical_optimizer::reduce_join_groups(
        join,
        build.rows,
        rows,
        partitioned_groups,
        estimates,
    )?
    else {
        return Ok(Transformed::no(node));
    };
    *remaining -= 1;
    let left = Arc::clone(join.left());
    Ok(Transformed::yes(replace_children_if_necessary(
        node,
        vec![left, reduced],
    )?))
}

impl PhysicalOptimizerRule for CostedJoinDistribution {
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
        let config = context.config_options();
        let options = &LakeserveOptions::of(config)?.distributed;
        if !options.costed_join_distribution
            || config.optimizer.hash_join_single_partition_threshold == 0
            || config.optimizer.hash_join_single_partition_threshold_rows == 0
            || !plan.exists(|node| Ok(node.is::<HashJoinExec>()))?
        {
            return Ok(plan);
        }
        let topology = crate::topology::of_workers(&self.cluster);
        // Nothing is repeated on one process: a plan that would run whole on one worker, or on
        // the coordinator, keeps the session's choices.
        let class = classify(&self.cluster, &plan, options)?.class;
        if topology.default_class().single_process() || class.single_process() {
            return Ok(plan);
        }
        let pricing = Pricing {
            extra: (class.processes() - 1) as u64,
            every_build: options.costed_join_every_replicated_build,
            demotion_margin: match options.costed_join_demotion_margin {
                margin if margin > 0.0 => margin,
                _ => DEMOTION_MARGIN,
            },
            grouping_margin: match options.costed_join_grouping_margin {
                margin if margin > 0.0 => margin,
                _ => GROUPING_MARGIN,
            },
            exchange_bytes: exchange_bytes(options),
            budget: build_budget(
                options.costed_join_max_build_bytes,
                config.optimizer.hash_join_single_partition_threshold as u64,
                topology.least_memory(class),
            ),
            scan_cap: options.replicated_scan_max_size,
        };
        // The joins are priced by the estimates of the optimizer run, which chose their modes.
        let estimates = Estimates::of_optimizer(context);
        let plan = plan
            .transform_up(|node| place_join(node, &pricing, &estimates, config))?
            .data;
        let plan = if options.costed_join_grouping_locality {
            let partitions = topology.spread_partitions(class);
            plan.transform_up(|node| {
                exchange_for_grouping(node, &pricing, partitions, &estimates, config)
            })?
            .data
        } else {
            plan
        };
        if !options.costed_join_filter_groups {
            return Ok(plan);
        }
        let mut remaining = MAX_GROUP_REDUCTIONS;
        Ok(plan
            .transform_up(|node| filter_groups(node, &pricing, &estimates, config, &mut remaining))?
            .data)
    }

    fn name(&self) -> &str {
        "CostedJoinDistribution"
    }
    fn schema_check(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::common::stats::Precision;
    use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
    use datafusion::common::{ColumnStatistics, JoinType, Result, ScalarValue, Statistics};
    use datafusion::datasource::physical_plan::{FileScanConfigBuilder, ParquetSource};
    use datafusion::datasource::source::DataSourceExec;
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion::physical_expr::expressions::{Column, lit};
    use datafusion::physical_plan::ExecutionPlan;
    use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
    use datafusion::physical_plan::joins::{HashJoinExec, HashJoinExecBuilder, PartitionMode};
    use datafusion::physical_plan::limit::GlobalLimitExec;
    use lakeserve_common_datafusion::statistics::Estimates;
    use lakeserve_execution::options::default_session_options;

    use super::{
        Choice, DEMOTION_MARGIN, EXCHANGE_FIXED_BYTES, GROUPING_MARGIN, Input, Pricing,
        UNKNOWN_MEMORY_BUDGET, build_budget, exchange_for_grouping, repeatable_build,
    };

    const MIB: u64 = 1 << 20;
    const GIB: u64 = 1 << 30;

    /// An input of `bytes` output whose whole read decodes `scan` bytes into a `table`-byte hash
    /// table.
    fn input(bytes: u64, table: u64, scan: Option<u64>) -> Input {
        Input {
            rows: (bytes / 16) as usize,
            bytes,
            table: Some(table),
            minimum_table: table,
            scan,
        }
    }

    fn four_workers() -> Pricing {
        Pricing {
            extra: 3,
            every_build: false,
            demotion_margin: DEMOTION_MARGIN,
            grouping_margin: GROUPING_MARGIN,
            exchange_bytes: EXCHANGE_FIXED_BYTES,
            budget: 512 * MIB,
            scan_cap: 2 * GIB,
        }
    }

    #[test]
    fn a_collected_build_moves_to_exchanges_only_when_repeating_it_clearly_costs_more() {
        let p = four_workers();
        let fact = input(GIB, 3 * GIB, Some(4 * GIB));
        // A dimension read whole on each worker for a few hundred MiB stays collected: an
        // exchange per side costs more than that.
        let dimension = input(10 * MIB, 20 * MIB, Some(100 * MIB));
        let collected = PartitionMode::CollectLeft;
        assert_eq!(
            p.choose(collected, &dimension, &fact, true, None, true),
            Choice::Keep
        );
        // A small result of a large read and build, as a filtered 100M-row dimension, is
        // repeated by each of three more workers: exchange it.
        let repeated = input(50 * MIB, 400 * MIB, Some(1536 * MIB));
        assert_eq!(
            p.choose(collected, &repeated, &fact, true, None, true),
            Choice::Partition
        );
        // Near the break-even point, the thresholds' choice stands.
        let close = input(50 * MIB, 200 * MIB, Some(600 * MIB));
        assert_eq!(
            p.choose(collected, &close, &fact, true, None, true),
            Choice::Keep
        );
        // Without `every_build`, only a scan pipeline moves; a read past the replicated budget,
        // or of unknown size, is exchanged when the plan is cut, and never repeated.
        assert_eq!(
            p.choose(collected, &repeated, &fact, false, None, true),
            Choice::Keep
        );
        let past_cap = input(50 * MIB, 400 * MIB, Some(3 * GIB));
        assert_eq!(
            p.choose(collected, &past_cap, &fact, true, None, true),
            Choice::Keep
        );
        let unknown_read = input(50 * MIB, 400 * MIB, None);
        assert_eq!(
            p.choose(collected, &unknown_read, &fact, true, None, true),
            Choice::Keep
        );
    }

    #[test]
    fn a_partitioned_join_collects_a_side_that_is_cheap_to_repeat_and_fits_the_budget() {
        let p = four_workers();
        let partitioned = PartitionMode::Partitioned;
        let fact = input(24 * GIB, 40 * GIB, Some(60 * GIB));
        // A filtered dimension: about 5.6 GiB of repeated reads and builds against 24 GiB of
        // exchanged input.
        let dimension = input(78 * MIB, 256 * MIB, Some(1600 * MIB));
        assert_eq!(
            p.choose(partitioned, &dimension, &fact, true, None, true),
            Choice::CollectLeft
        );
        // Collected even when repeating it is close to the exchanges' cost: 5.6 GiB against
        // 9.2 GiB of exchanged probe.
        let filtered_fact = input(9 * GIB, 30 * GIB, Some(40 * GIB));
        assert_eq!(
            p.choose(partitioned, &dimension, &filtered_fact, true, None, true),
            Choice::CollectLeft
        );
        let small_fact = input(4 * GIB, 30 * GIB, Some(40 * GIB));
        assert_eq!(
            p.choose(partitioned, &dimension, &small_fact, true, None, true),
            Choice::Keep
        );
        // Not past the per-worker budget, nor for a build that differs between workers.
        let large = input(78 * MIB, 600 * MIB, Some(1600 * MIB));
        assert_eq!(
            p.choose(partitioned, &large, &fact, true, None, true),
            Choice::Keep
        );
        assert_eq!(
            p.choose(partitioned, &dimension, &fact, false, None, true),
            Choice::Keep
        );
        // A cheaper right side swaps in as the build when the session may reorder.
        assert_eq!(
            p.choose(partitioned, &fact, &dimension, false, Some(true), true),
            Choice::CollectRight
        );
        assert_eq!(
            p.choose(partitioned, &fact, &dimension, false, None, true),
            Choice::Keep
        );
        // Of two sides both cheap to repeat, the cheaper is the build.
        let (small, smaller) = (
            input(40 * MIB, 40 * MIB, Some(0)),
            input(30 * MIB, 30 * MIB, Some(0)),
        );
        assert_eq!(
            p.choose(partitioned, &smaller, &small, true, Some(true), true),
            Choice::CollectLeft
        );
        assert_eq!(
            p.choose(partitioned, &small, &smaller, true, Some(true), true),
            Choice::CollectRight
        );
    }
    use crate::test::{files, hash_join, parquet_scan_of};

    #[test]
    fn every_replicated_build_may_move() {
        let p = Pricing {
            every_build: true,
            ..four_workers()
        };
        let collected = PartitionMode::CollectLeft;
        let fact = input(GIB, 3 * GIB, Some(4 * GIB));
        // An aggregation of a fact table, small in output: every worker runs it whole.
        let aggregated = input(50 * MIB, 400 * MIB, Some(1536 * MIB));
        assert_eq!(
            p.choose(collected, &aggregated, &fact, false, None, true),
            Choice::Partition
        );
        // Not unless the stage planner replicates it, nor with the option off.
        assert_eq!(
            p.choose(collected, &aggregated, &fact, false, None, false),
            Choice::Keep
        );
        assert_eq!(
            four_workers().choose(collected, &aggregated, &fact, false, None, true),
            Choice::Keep
        );
        // A build cheap to repeat stays.
        let dimension = input(MIB, 2 * MIB, Some(4 * MIB));
        let small = input(10 * MIB, 20 * MIB, Some(100 * MIB));
        assert_eq!(
            p.choose(collected, &small, &dimension, false, Some(true), true),
            Choice::Keep
        );
    }

    #[test]
    fn the_budget_is_a_share_of_the_smallest_reported_worker_memory() {
        let gib = 1u64 << 30;
        // The least of the workers' memories: here 128 GiB of 256 and 128.
        let least = Some(128 * gib);
        assert_eq!(build_budget(0, 64 << 20, least), 512 << 20);
        // A setting wins; small workers keep the session's own collection threshold.
        assert_eq!(build_budget(7, 64 << 20, least), 7);
        assert_eq!(build_budget(0, 64 << 20, Some(4 * gib)), 64 << 20);
        // Workers that report no limit do not lower it (`Topology::least_memory`); none at all
        // falls back.
        assert_eq!(build_budget(0, 64 << 20, Some(256 * gib)), gib);
        assert_eq!(build_budget(0, 64 << 20, None), UNKNOWN_MEMORY_BUDGET);
    }

    #[test]
    fn a_limit_inside_a_build_disqualifies_the_whole_subtree() -> Result<()> {
        let scan = parquet_scan_of(vec![], None);
        let inner_join = |build| {
            hash_join(
                build,
                Arc::clone(&scan),
                JoinType::Inner,
                PartitionMode::Partitioned,
            )
            .build_exec()
        };
        assert!(repeatable_build(&inner_join(Arc::clone(&scan))?)?);
        let limited: Arc<dyn ExecutionPlan> =
            Arc::new(GlobalLimitExec::new(Arc::clone(&scan), 0, Some(1)));
        assert!(!repeatable_build(&inner_join(limited)?)?);
        Ok(())
    }

    #[test]
    fn collected_build_charges_each_extra_copy_and_checks_per_worker_caps() {
        let build = Input {
            rows: 2,
            bytes: 16,
            table: Some(80),
            minimum_table: 80,
            scan: Some(160),
        };
        assert!(build.cheap_scan_build(240, 80, 160));
        assert!(!build.cheap_scan_build(239, 80, 160));
        let unknown_width = Input {
            table: None,
            ..build
        };
        assert!(unknown_width.cheap_scan_build(400, 240, 160));
        assert!(!unknown_width.cheap_scan_build(399, 240, 160));
        assert!(!unknown_width.cheap_scan_build(400, 239, 160));
        assert_eq!(
            Input {
                table: None,
                ..build
            }
            .replication_floor(3),
            720
        );
        assert_eq!(build.replication_cost(1, 80, 160), Some(240));
        assert_eq!(build.replication_cost(3, 80, 160), Some(720));
        assert_eq!(build.replication_cost(1, 79, 160), None);
        assert_eq!(build.replication_cost(1, 80, 159), None);
        assert_eq!(
            Input {
                table: None,
                ..build
            }
            .replication_cost(1, 80, 160),
            None
        );
        let session_local = Input {
            scan: None,
            ..build
        };
        assert_eq!(session_local.replication_cost(1, 80, 160), None);
    }

    /// A scan of `rows` rows of a column of as many values as each of `distinct`.
    fn table(rows: usize, distinct: &[usize]) -> Arc<dyn ExecutionPlan> {
        let fields =
            (0..distinct.len()).map(|i| Field::new(format!("c{i}"), DataType::Int64, false));
        let schema = Arc::new(Schema::new(fields.collect::<Vec<_>>()));
        let columns = distinct.iter().map(|&distinct| ColumnStatistics {
            distinct_count: Precision::Inexact(distinct),
            null_count: Precision::Exact(0),
            ..ColumnStatistics::new_unknown()
        });
        let statistics = Statistics {
            num_rows: Precision::Exact(rows),
            total_byte_size: Precision::Exact(rows * distinct.len() * 8),
            column_statistics: columns.collect(),
        };
        let source = Arc::new(ParquetSource::new(schema));
        let config = FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), source)
            .with_statistics(statistics)
            .with_file_group(files(&["t.parquet"]).into_iter().collect())
            .build();
        DataSourceExec::from_data_source(config)
    }

    /// A partial aggregation of `rows` sales, of (4) a product, (5) a month and (6) a customer,
    /// joined with (2) their 200,000 products of (3) a name each, a join in mode `products`, and
    /// then with (0) their 150,000 customers of (1) a name each, collected. The modes of the two
    /// joins, from the top, once it is priced for `partitions` partitions.
    fn joins_below_grouping(
        rows: usize,
        products: PartitionMode,
        partitions: usize,
        sets: &[&[usize]],
    ) -> Result<Vec<PartitionMode>> {
        let join = |build: Arc<dyn ExecutionPlan>, probe: Arc<dyn ExecutionPlan>, key, mode| {
            let probe_key = Column::new(probe.schema().field(key).name(), key);
            let on = vec![(
                Arc::new(Column::new("c0", 0)) as _,
                Arc::new(probe_key) as _,
            )];
            HashJoinExecBuilder::new(build, probe, on, JoinType::Inner)
                .with_partition_mode(mode)
                .build_exec()
        };
        let sales = table(rows, &[200_000, 12, 150_000]);
        let input = join(table(200_000, &[200_000, 200_000]), sales, 0, products)?;
        let customers = table(150_000, &[150_000, 150_000]);
        let input = join(customers, input, 4, PartitionMode::CollectLeft)?;

        let schema = input.schema();
        let mut columns = sets.concat();
        columns.sort_unstable();
        columns.dedup();
        let named = |index: usize| schema.field(index).name().clone();
        let group = PhysicalGroupBy::new(
            columns
                .iter()
                .map(|&i| (Arc::new(Column::new(&named(i), i)) as _, named(i)))
                .collect(),
            columns
                .iter()
                .map(|&i| (lit(ScalarValue::Int64(None)), named(i)))
                .collect(),
            sets.iter()
                .map(|set| columns.iter().map(|column| !set.contains(column)).collect())
                .collect(),
            sets.len() > 1,
        );
        let mode = AggregateMode::Partial;
        let plan = AggregateExec::try_new(mode, group, vec![], vec![], input, schema)?;
        let estimates = Estimates::unregistered();
        let config = default_session_options();
        let pricing = four_workers();
        let plan =
            exchange_for_grouping(Arc::new(plan), &pricing, partitions, &estimates, &config)?.data;
        let mut modes = vec![];
        plan.apply(|node| {
            if let Some(join) = node.downcast_ref::<HashJoinExec>() {
                modes.push(*join.partition_mode());
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        Ok(modes)
    }

    const KEPT: PartitionMode = PartitionMode::CollectLeft;
    const MOVED: PartitionMode = PartitionMode::Partitioned;

    #[test]
    fn a_grouping_that_a_join_brings_together_exchanges_that_join() -> Result<()> {
        let modes = |rows, group: &[usize]| joins_below_grouping(rows, KEPT, 512, &[group]);
        // By a product's name and the month: each of 512 partitions would send about as many
        // groups as it has rows. Only the join that brings them together moves.
        assert_eq!(modes(100_000_000, &[3, 5])?, [KEPT, MOVED]);
        assert_eq!(modes(100_000_000, &[1, 5])?, [MOVED, KEPT]);
        // Of few rows, the groups cost less than the exchanges.
        assert_eq!(modes(1_000_000, &[3, 5])?, [KEPT, KEPT]);
        // By the sales' own column, no join brings anything together.
        assert_eq!(modes(100_000_000, &[5])?, [KEPT, KEPT]);
        // By the join's key, fewer rows are worth it: the grouping exchanges nothing.
        assert_eq!(modes(4_000_000, &[2, 5])?, [KEPT, MOVED]);
        assert_eq!(modes(4_000_000, &[3, 5])?, [KEPT, KEPT]);
        Ok(())
    }

    #[test]
    fn a_join_of_few_keys_is_not_exchanged_for_a_grouping() -> Result<()> {
        // 200,000 products are 32 for each of 6250 partitions.
        let modes = |partitions| joins_below_grouping(100_000_000, KEPT, partitions, &[&[2, 5]]);
        assert_eq!(modes(6250)?, [KEPT, MOVED]);
        assert_eq!(modes(6251)?, [KEPT, KEPT]);
        Ok(())
    }

    #[test]
    fn rows_exchanged_already_are_not_exchanged_again_for_as_much() -> Result<()> {
        // By the products' names and by the customers', apart: either exchange spares one of the
        // two, and loses what the other spares.
        let modes =
            |products| joins_below_grouping(100_000_000, products, 512, &[&[3, 5], &[1, 5]]);
        assert_eq!(modes(KEPT)?, [KEPT, MOVED]);
        assert_eq!(modes(MOVED)?, [KEPT, MOVED]);
        // An exchange that spares the grouping nothing does not count.
        let customers = joins_below_grouping(100_000_000, MOVED, 512, &[&[1, 5]])?;
        assert_eq!(customers, [MOVED, MOVED]);
        Ok(())
    }
}
