//! The rows of parts of plans, kept for the parts of later plans that return the same rows.
//!
//! A query that differs from an earlier one in a filter, a join or a limit often has parts
//! that the earlier one had too, over the same data: the aggregation that one of its joins
//! reads, say. [`ReuseRowsExec`] sits above such a part. The first query to run the part keeps
//! the rows it returns, by the fingerprint of the part and how it lays its rows out, and a later
//! query whose plan has that part takes the rows, and runs nothing below the node.
//!
//! [`reuse_subplans`] places the nodes where the rows are few for the work under them: above
//! the aggregations that finish, and under the nodes at the top of a plan that only arrange its
//! rows, so that a query that orders, cuts or names the rows of an earlier one otherwise takes
//! them. In a session whose hash joins keep no tables, it also places one above what the build
//! side of a partitioned hash join computes; in the others the join keeps the tables that it
//! builds of those rows, and the rows are not kept beside them. A part that returns more rows
//! than a session keeps of one passes them on as if the node were not there.
//!
//! Whether the rows of a part are few enough to keep is known only as it runs, and what was
//! kept may be gone when a later query asks for it. A part above another part is therefore left
//! out only where it would hold the same rows, and be kept or not as the other is: above a
//! node that names, reorders or drops columns, lays the rows out, or orders all of them. A node
//! that returns fewer rows than it reads, as a filter does, or an order that returns the first
//! of its rows, has a part of its own: the ten rows of a query that orders a million groups are
//! kept where the groups are too many to keep, and a query that asks for them again runs
//! nothing. So has the first of the nodes at the top of a plan that cuts the rows which a part
//! under them keeps, unless it is the top itself, whose rows are those of the query.
//!
//! A window of pages ([`paginate`](crate::pagination::paginate)) is a part that cuts the first rows
//! of those under it: its node reads them all whatever page reads it, and the rows under it are
//! a part of their own where they are work to compute.
//!
//! A worker of a cluster runs a stage of a plan over its share of the files and of the rows
//! that other workers send it, and sends what the stage returns to the workers that read it.
//! [`reuse_stage`] also places a node above the whole of such a stage: each worker keeps what
//! it computed of its share, and a later query whose stage reads the same share there sends the
//! rows kept, whatever the other workers do. Each worker keeps its own, so that what the
//! workers of a stage return together is one result only if the rows of each follow from what
//! it read: a worker keeps no part that returns one of several valid results, which the process
//! that runs all of a plan does keep, as the only copy of them in its query.
//!
//! The nodes under a node that takes its rows do not run, and are told so
//! ([`ExecutionPlan::not_run`]): one that reads what other workers send lets them stop. The node
//! at the top of them is told the rows ([`ExecutionPlan::output_reused`]): one that does more
//! with its rows than return them, as one that collects their keys for a filter that other
//! workers wait for, does it with those.

use std::fmt::{Debug, Formatter};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};

use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion::common::{DataFusionError, Result, internal_err};
use datafusion::config::ConfigOptions;
use datafusion::execution::memory_pool::MemoryConsumer;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::execution_plan::CardinalityEffect;
use datafusion::physical_plan::fingerprint::{Fingerprinter, NoFingerprint, NodeFingerprint};
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::limit::{GlobalLimitExec, LocalLimitExec};
use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, MetricsSet};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::reuse::output_reused;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::windows::{BoundedWindowAggExec, WindowAggExec};
use datafusion::physical_plan::{
    ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties,
    PlanProperties, ReplaceChildrenOptions,
};
use futures::{StreamExt, TryStreamExt, stream};

use crate::kept_rows::{Keeper, KeptRows, RowsReuse};
use crate::options::{JoinBuildReuse, LakeserveOptions};

/// What an execution of a [`ReuseRowsExec`] does with the rows of its input.
enum Rows {
    /// Returns those that an earlier query kept, and does not run the input.
    Taken(Arc<KeptRows>),
    /// Keeps them for later queries as it returns them.
    Kept(Arc<Keeper>),
    /// Returns them: the input has no fingerprint, or the session reuses no rows.
    Passed,
}

/// Where a part of a plan runs, which tells what rows of it stand in for those of another run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Part {
    /// In the process that runs all of the plan: its rows are the only copy of them in the
    /// query, so that one of several valid results stands in for another.
    OfPlan,
    /// On a worker, in a stage that other workers run too: only rows that follow from what the
    /// part reads stand in for those of another run.
    OfStage,
    /// On a worker, all of a stage, which may return the states of an aggregation: only the
    /// node that finishes it reads them.
    Stage,
}

/// What tells of a node that it returns rows that took work elsewhere to compute: one that
/// reads what other processes computed and sent.
pub type Remote<'a> = dyn Fn(&Arc<dyn ExecutionPlan>) -> bool + 'a;

/// Returns the rows of its input, a part of a plan: those that an earlier query kept of the
/// same part over the same data, if any, and otherwise those the input returns, which it keeps
/// for later queries.
pub struct ReuseRowsExec {
    input: Arc<dyn ExecutionPlan>,
    part: Part,
    /// Whether the input is a window of pages ([`paginate`](crate::pagination::paginate)),
    /// whose rows the node reads to their end before it returns the first: the page that
    /// reads them cuts a few, and the rows are kept only if all are read.
    window: bool,
    /// Whether the rows of the input are those that its query returns, and are kept as such:
    /// see [`keep_as_result`].
    as_result: AtomicBool,
    /// What this execution does with the rows, which the first partition to start settles for
    /// all of them: a part of whose rows some are taken and some computed would be the rows of
    /// two runs.
    rows: OnceLock<Rows>,
    metrics: ExecutionPlanMetricsSet,
}

impl ReuseRowsExec {
    /// The node above `input`, a part of a plan that this process runs all of.
    pub fn new(input: Arc<dyn ExecutionPlan>) -> Self {
        Self::of(input, Part::OfPlan)
    }

    /// The node above `input`, a window of pages of a plan that this process runs all of.
    pub fn window(input: Arc<dyn ExecutionPlan>) -> Self {
        Self {
            window: true,
            ..Self::new(input)
        }
    }

    /// The node above `input`, a part of a stage of a plan that a worker runs.
    #[cfg(test)]
    fn in_stage(input: Arc<dyn ExecutionPlan>) -> Self {
        Self::of(input, Part::OfStage)
    }

    /// The node above `input`, all of a stage of a plan that a worker runs, which may return
    /// the states of an aggregation to the stage that finishes it.
    pub fn of_stage(input: Arc<dyn ExecutionPlan>) -> Self {
        Self::of(input, Part::Stage)
    }

    fn of(input: Arc<dyn ExecutionPlan>, part: Part) -> Self {
        Self {
            input,
            part,
            window: false,
            as_result: AtomicBool::new(false),
            rows: OnceLock::new(),
            metrics: ExecutionPlanMetricsSet::new(),
        }
    }

    fn rows(&self, context: &Arc<TaskContext>) -> Rows {
        let (config, pool) = (context.session_config(), context.memory_pool());
        let (states, sole) = (self.part == Part::Stage, self.part == Part::OfPlan);
        let Some(mut reuse) = RowsReuse::of_subplan(config, pool, &self.input, states, sole) else {
            return Rows::Passed;
        };
        reuse = reuse.counted_in(&self.metrics);
        if self.as_result.load(Ordering::Relaxed) {
            reuse = reuse.kept_as_result(config);
        }
        let schema = self.input.schema();
        let partitions = self.input.output_partitioning().partition_count();
        if let Some(rows) = reuse.take_partitions(&schema, partitions) {
            // The nodes of the input do not run. The one at its top is told the rows, which it
            // may do more with than return them, and every one that it does not run, so that
            // those that others wait for let them know. One that cannot be told changes no
            // row: the rows are taken all the same.
            if let Err(e) = output_reused(&self.input, &rows.batches(), context) {
                log::warn!("a part of a plan whose rows were taken could not be told: {e}");
            }
            return Rows::Taken(rows);
        }
        Rows::Kept(reuse.keep_partitions(schema, partitions))
    }
}

impl Debug for ReuseRowsExec {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReuseRowsExec")
            .field("input", &self.input)
            .finish_non_exhaustive()
    }
}

impl DisplayAs for ReuseRowsExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        match t {
            DisplayFormatType::Default | DisplayFormatType::Verbose if self.part == Part::Stage => {
                write!(f, "{}: stage", self.name())
            }
            DisplayFormatType::Default | DisplayFormatType::Verbose if self.window => {
                write!(f, "{}: window", self.name())
            }
            DisplayFormatType::Default | DisplayFormatType::Verbose => {
                write!(f, "{}", self.name())
            }
            DisplayFormatType::TreeRender => Ok(()),
        }
    }
}

impl ExecutionPlan for ReuseRowsExec {
    fn name(&self) -> &'static str {
        "ReuseRowsExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        // The rows of the input, laid out as the input lays them out: the rows kept are those
        // of a plan with the same partitions, keys and orders.
        self.input.properties()
    }

    fn fingerprint(&self, _state: &mut Fingerprinter) -> Result<NodeFingerprint, NoFingerprint> {
        let Self {
            input: _,
            part: _,
            window: _,
            as_result: _,
            rows: _,
            metrics: _,
        } = self;
        Ok(NodeFingerprint::Transparent)
    }

    fn partitions_by_fingerprint(&self) -> bool {
        self.input.partitions_by_fingerprint()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        _options: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let [input] = children.as_slice() else {
            return internal_err!("{} has one child", self.name());
        };
        // Another input, or another execution of this one, settles anew what it does with the
        // rows.
        let node = Self {
            window: self.window,
            ..Self::of(Arc::clone(input), self.part)
        };
        let as_result = self.as_result.load(Ordering::Relaxed);
        node.as_result.store(as_result, Ordering::Relaxed);
        Ok(Arc::new(node))
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.replace_children(
            children,
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        match self.rows.get_or_init(|| self.rows(&context)) {
            Rows::Taken(rows) => Ok(rows.stream(partition)),
            Rows::Kept(keeper) => {
                let rows = keeper.stream(
                    partition,
                    self.input.execute(partition, Arc::clone(&context))?,
                );
                Ok(match self.window {
                    true => read_whole(rows, partition, &context),
                    false => rows,
                })
            }
            Rows::Passed => self.input.execute(partition, context),
        }
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn cardinality_effect(&self) -> CardinalityEffect {
        CardinalityEffect::Equal
    }
}

/// `rows`, the rows of `partition` of a part, all read before the first is returned, in memory
/// of the pool of `context` while they are held.
fn read_whole(
    mut rows: SendableRecordBatchStream,
    partition: usize,
    context: &Arc<TaskContext>,
) -> SendableRecordBatchStream {
    let schema = rows.schema();
    let consumer = MemoryConsumer::new(format!("ReuseRowsExec[{partition}]"));
    let reservation = consumer.register(context.memory_pool());
    let read = async move {
        let mut batches = vec![];
        while let Some(batch) = rows.try_next().await? {
            reservation.try_grow(batch.get_array_memory_size())?;
            batches.push(batch);
        }
        Ok::<_, DataFusionError>(stream::iter(batches).map(move |batch| {
            reservation.shrink(batch.get_array_memory_size());
            Ok(batch)
        }))
    };
    Box::pin(RecordBatchStreamAdapter::new(
        schema,
        stream::once(read).try_flatten(),
    ))
}

/// `plan`, which this process is about to run all of, with a [`ReuseRowsExec`] above each part
/// whose rows a session with `options` keeps and takes, if it reuses the rows of parts of
/// plans: for a plan that is about to run, as the nodes are no part of what the optimizer knows.
pub fn reuse_subplans(
    plan: Arc<dyn ExecutionPlan>,
    options: &ConfigOptions,
    remote: &Remote<'_>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let reuse = &LakeserveOptions::of(options)?.reuse;
    if !reuse.enabled || !reuse.subplans {
        return Ok(plan);
    }
    let plan = place(
        plan,
        Part::OfPlan,
        reuse.join_builds == JoinBuildReuse::Eager,
        remote,
    )?;
    // The rows of the plan itself are kept as those of its query.
    if !arranges(&plan) {
        return Ok(plan);
    }
    // A query that differs from an earlier one only in how it arranges the rows takes them.
    let plan = above_work(&plan, &arranges, Part::OfPlan, remote)?.unwrap_or(plan);
    // The first of them that the plan itself returns are kept as the rows of its query too.
    if cuts(&plan) {
        return Ok(plan);
    }
    // A query that returns the first of them under other nodes takes those, whether or not
    // all of them were few enough to keep.
    Ok(above_cut(&plan)?.unwrap_or(plan))
}

/// `plan`, all of a stage of a plan that a worker is about to run, with a [`ReuseRowsExec`] above
/// it and above each part whose rows a session with `options` keeps and takes, as
/// [`reuse_subplans`] places them.
pub fn reuse_stage(
    plan: Arc<dyn ExecutionPlan>,
    options: &ConfigOptions,
    remote: &Remote<'_>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let reuse = &LakeserveOptions::of(options)?.reuse;
    if !reuse.enabled || !reuse.subplans {
        return Ok(plan);
    }
    let plan = place(
        plan,
        Part::OfStage,
        reuse.join_builds == JoinBuildReuse::Eager,
        remote,
    )?;
    // What the stage returns of this worker's share, unless a node keeps that already.
    Ok(match !repeats(&plan) && computes(&plan, remote)? {
        true => Arc::new(ReuseRowsExec::of_stage(plan)),
        false => plan,
    })
}

/// Tells the node that keeps the rows that `placed` returns, a plan as [`reuse_subplans`] placed
/// it, that they are the rows of its query, and returns whether there is such a node: one
/// above all of the plan, or under the nodes that only lay its rows out or select columns of
/// them, under any names and in any order. A node that computes a column of its own returns
/// rows that are not those of the part.
///
/// For the caller that keeps the rows of the query itself ([`RowsReuse::of`]), which need not
/// when this returns true: the rows are then held once, as those of the part, of which the
/// node keeps as many bytes as the session keeps of the rows of a query, and a query of the
/// same plan takes them there and runs no more than the nodes above the part, which compute
/// nothing. The bytes are those of the part, with the columns that the plan above it drops.
///
/// The part has a key if the plan has one, which the caller has if it keeps rows: the nodes
/// above the part have a fingerprint only if the part has, and theirs say nothing of the rows
/// that its does not, so that the rows of the plan are one of several valid results, or the
/// states of an aggregation, if and only if those of the part are. This returns false if no
/// node keeps the rows, as in a session that keeps no rows of parts, or if the part lays its
/// rows out in a way that has no key.
pub fn keep_as_result(placed: &Arc<dyn ExecutionPlan>) -> bool {
    let Some(node) = keeping(placed, &|node| lays_out(node) || selects(node)) else {
        return false;
    };
    if node.part != Part::OfPlan || !RowsReuse::lays_out(node.input.as_ref()) {
        return false;
    }
    node.as_result.store(true, Ordering::Relaxed);
    true
}

/// The node that keeps the rows that `plan` returns, if one does: above all of it, or under the
/// nodes that pass its rows on as `passes` tells, which cost little to run over the rows kept.
fn keeping<'a>(
    plan: &'a Arc<dyn ExecutionPlan>,
    passes: &dyn Fn(&Arc<dyn ExecutionPlan>) -> bool,
) -> Option<&'a ReuseRowsExec> {
    if let Some(node) = plan.downcast_ref::<ReuseRowsExec>() {
        return Some(node);
    }
    match plan.children().as_slice() {
        [input] if passes(plan) => keeping(input, passes),
        _ => None,
    }
}

/// Whether `node` returns the rows of its input as they are, in other batches, partitions or
/// order.
fn lays_out(node: &Arc<dyn ExecutionPlan>) -> bool {
    matches!(
        node.fingerprint(&mut Fingerprinter::part()),
        Ok(NodeFingerprint::Transparent)
    )
}

/// Whether `node` returns columns of its input as they are, under any names and in any order,
/// and computes none: its rows share the buffers of those of its input. By its fingerprint
/// such a node says nothing of its own of the rows, so that they are one of several valid
/// results, or the states of an aggregation, if and only if those of its input are.
fn selects(node: &Arc<dyn ExecutionPlan>) -> bool {
    let Some(projection) = node.downcast_ref::<ProjectionExec>() else {
        return false;
    };
    projection
        .expr()
        .iter()
        .all(|column| column.expr.is::<Column>())
        && matches!(
            node.fingerprint(&mut Fingerprinter::part()),
            Ok(NodeFingerprint::Deterministic)
        )
}

/// Whether `node` returns all the rows of its input in an order.
fn orders(node: &Arc<dyn ExecutionPlan>) -> bool {
    (node.is::<SortExec>() || node.is::<SortPreservingMergeExec>()) && node.fetch().is_none()
}

/// Whether a part above `plan` would hold the rows that a node keeps already: `plan` is that
/// node, or only lays its rows out, selects columns of them or orders them all. Such a part
/// would be as large as the other but for the columns that it drops, and kept, declined and
/// evicted with it. Above any other node the rows are others, and often fewer: those are a
/// part of their own, which is there when the rows under it were too many to keep.
fn repeats(plan: &Arc<dyn ExecutionPlan>) -> bool {
    keeping(plan, &|node| {
        lays_out(node) || selects(node) || orders(node)
    })
    .is_some()
}

/// Whether `node` only arranges the rows of its input: lays them out, names, orders, gathers
/// or cuts them.
pub(crate) fn arranges(node: &Arc<dyn ExecutionPlan>) -> bool {
    lays_out(node)
        || node.is::<ProjectionExec>()
        || node.is::<SortExec>()
        || node.is::<SortPreservingMergeExec>()
        || node.is::<CoalescePartitionsExec>()
        || node.is::<GlobalLimitExec>()
        || node.is::<LocalLimitExec>()
}

/// Whether `node`, one that arranges the rows of its input, returns only some of them: the
/// first of them, or those after the first.
pub(crate) fn cuts(node: &Arc<dyn ExecutionPlan>) -> bool {
    node.fetch().is_some()
        || node
            .downcast_ref::<GlobalLimitExec>()
            .is_some_and(|limit| limit.skip() > 0)
}

fn place(
    plan: Arc<dyn ExecutionPlan>,
    part: Part,
    join_builds: bool,
    remote: &Remote<'_>,
) -> Result<Arc<dyn ExecutionPlan>> {
    plan.transform_up(|node| {
        if let Some(aggregate) = node.downcast_ref::<AggregateExec>() {
            // The groups of an aggregation are few for the rows it reads; the states of one
            // that another node finishes are no rows to keep.
            let finishes = matches!(
                aggregate.mode(),
                AggregateMode::Final
                    | AggregateMode::FinalPartitioned
                    | AggregateMode::Single
                    | AggregateMode::SinglePartitioned
            );
            return Ok(match finishes {
                true => Transformed::yes(Arc::new(ReuseRowsExec::of(node, part)) as _),
                false => Transformed::no(node),
            });
        }
        // What the build side of a partitioned hash join reads, under the nodes that only lay
        // the rows out for it: unless the join keeps the tables that it builds of those rows,
        // which would be the same rows twice.
        if !join_builds
            && let Some(join) = node.downcast_ref::<HashJoinExec>()
            && *join.partition_mode() == PartitionMode::Partitioned
            && let Some(left) = above_work(join.left(), &lays_out, part, remote)?
        {
            let right = Arc::clone(join.right());
            return Ok(Transformed::yes(
                node.replace_children(vec![left, right], recompute())?,
            ));
        }
        Ok(Transformed::no(node))
    })
    .data()
}

pub(crate) fn recompute() -> ReplaceChildrenOptions {
    ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute)
}

/// `node` with a [`ReuseRowsExec`] above the first node, under those that `passes` passes, that
/// does more with its rows: if that is work, and its rows are not those that a node keeps
/// already (see [`repeats`]).
fn above_work(
    node: &Arc<dyn ExecutionPlan>,
    passes: &dyn Fn(&Arc<dyn ExecutionPlan>) -> bool,
    part: Part,
    remote: &Remote<'_>,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    // A part that cuts the first rows of others that it arranges, as a window of pages does
    // (see [`paginate`](crate::pagination::paginate)), holds fewer rows than those under it,
    // which are a part of their own.
    let window = node
        .downcast_ref::<ReuseRowsExec>()
        .is_some_and(|part| part.window);
    if repeats(node) && !window {
        return Ok(None);
    }
    if let [input] = node.children().as_slice()
        && passes(node)
    {
        return match above_work(input, passes, part, remote)? {
            Some(input) => Ok(Some(
                Arc::clone(node).replace_children(vec![input], recompute())?,
            )),
            None => Ok(None),
        };
    }
    Ok(computes(node, remote)?.then(|| Arc::new(ReuseRowsExec::of(Arc::clone(node), part)) as _))
}

/// `node`, at the top of a plan, with a [`ReuseRowsExec`] above the first of the nodes that
/// arrange its rows which returns only some of them: if a node under those keeps the rows that
/// they arrange. The rows that such a query returns are few where those kept under them are
/// many: they are kept when the others are not, and a query that asks for them again runs
/// nothing under them. A plan that scans and cuts has no part under its top, and none here.
fn above_cut(node: &Arc<dyn ExecutionPlan>) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let children = node.children();
    let [input] = children.as_slice() else {
        return Ok(None);
    };
    if node.is::<ReuseRowsExec>() || !arranges(node) {
        return Ok(None);
    }
    if cuts(node) {
        let kept = keeping(input, &arranges).is_some();
        return Ok(kept.then(|| Arc::new(ReuseRowsExec::new(Arc::clone(node))) as _));
    }
    match above_cut(input)? {
        Some(input) => Ok(Some(
            Arc::clone(node).replace_children(vec![input], recompute())?,
        )),
        None => Ok(None),
    }
}

/// Whether `plan` does more than scan files: a scan with its filters and projections returns
/// what the files hold, which the server caches as such. A plan that reads rows that a node
/// keeps does: whether they are there to take is known only as it runs.
fn computes(plan: &Arc<dyn ExecutionPlan>, remote: &Remote<'_>) -> Result<bool> {
    plan.exists(|node| {
        Ok(node.children().len() > 1
            || node.is::<AggregateExec>()
            || node.is::<WindowAggExec>()
            || node.is::<BoundedWindowAggExec>()
            || remote(node))
    })
}

/// A [`Remote`] for a process that reads the rows of no other.
pub fn none_remote(_node: &Arc<dyn ExecutionPlan>) -> bool {
    false
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests;
