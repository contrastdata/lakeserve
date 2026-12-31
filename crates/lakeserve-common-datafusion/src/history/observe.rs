//! What a plan's scans and inner joins computed, described before it runs and observed after.
//!
//! An operator's output is what its key names only if it ran whole and nothing outside it made
//! it smaller. Dynamic filters break the second: a hash join hands its build side's keys to the
//! scans that its probe keys come from, so an operator over such a scan may output fewer rows than
//! its key names; operators over the other scans of the probe side do not. Limits break the first:
//! an operator below one may stop early, as may the probe side of a join whose build side is
//! empty, but not an operator below one that reads its input whole before it outputs, such as a
//! sort. The rows of such an operator are kept as a lower bound only (see
//! [`Observation::exact`]): the rows its key names are at least as many.
//!
//! A dynamic filter drops only rows that cannot reach the output of the operator that produces it:
//! a hash join's, rows of its probe side without a match; a top-k sort's, rows past its k; an
//! aggregation's of `min` and `max`, rows past the extremes. So it makes smaller the operators
//! between the one that applies it and its producer, and none above its producer: a join records
//! what it joined whatever its own filter dropped below it, and so do the operators over it. Such
//! a reduction is part of what the producer computes. Any other is not: a filter that a join of
//! another stage of a distributed query filled, which a producer stage's scans apply; a filter of
//! an operator whose filters are not followed here; a filter that an operator holds apart from
//! its producer, which another may have filled. An operator that applies one of those makes every
//! operator over it a lower bound.

use std::collections::{HashMap, HashSet};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::Arc;

use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{JoinSide, JoinType, NullEquality, ScalarValue};
use datafusion::datasource::physical_plan::{FileScanConfig, ParquetSource};
use datafusion::datasource::source::DataSourceExec;
use datafusion::physical_expr::expressions::{Column, DynamicFilterPhysicalExpr, Literal};
use datafusion::physical_expr::{PhysicalExpr, split_conjunction};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::HashJoinExec;
use datafusion::physical_plan::metrics::MetricValue;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::sorts::sort::SortExec;

use crate::history::key::{
    ColumnRef, Conditions, JoinKey, describe_scan_in, join_key, render_in, row_preserving_input,
    unwrapped,
};
use crate::scan::{ScanTable, scan_table};

/// A relation the history keys as a whole: a scan, an aggregation, or a filter over a relation
/// that is not a scan; with the table versions it reads.
#[derive(Debug, Clone)]
pub struct Leaf {
    pub key: JoinKey,
    pub tables: Vec<ScanTable>,
}

/// An inner join of leaves with its conditions, or a leaf alone.
#[derive(Debug, Clone)]
pub struct Description {
    leaves: Vec<Leaf>,
    conditions: Conditions,
    /// The column of a leaf that each output column is, if it is one.
    columns: Vec<Option<ColumnRef>>,
}

impl Description {
    /// The description of the inner join of `leaves` on `conditions`, whose output columns are
    /// `columns`: what [`Self::leaves`], [`Self::conditions`] and [`Self::columns`] return, as
    /// a description that travels with a plan is rebuilt.
    pub fn from_parts(
        leaves: Vec<Leaf>,
        conditions: Conditions,
        columns: Vec<Option<ColumnRef>>,
    ) -> Self {
        Self {
            leaves,
            conditions,
            columns,
        }
    }

    pub fn leaves(&self) -> &[Leaf] {
        &self.leaves
    }

    pub fn conditions(&self) -> &Conditions {
        &self.conditions
    }

    pub fn columns(&self) -> &[Option<ColumnRef>] {
        &self.columns
    }

    pub fn key(&self) -> JoinKey {
        join_key(&self.leaf_keys(), &self.conditions)
    }

    /// The keys of the leaves it joins, in order.
    pub fn leaf_keys(&self) -> Vec<JoinKey> {
        self.leaves.iter().map(|leaf| leaf.key).collect()
    }

    /// The table versions the leaves read, each once.
    pub fn tables(&self) -> Vec<ScanTable> {
        let mut tables = self
            .leaves
            .iter()
            .flat_map(|leaf| leaf.tables.iter().cloned())
            .collect::<Vec<_>>();
        tables.sort_by(|a, b| a.table.cmp(&b.table).then(a.snapshot.cmp(&b.snapshot)));
        tables.dedup();
        tables
    }

    /// The leaf this is, if it is one leaf alone.
    pub fn leaf(&self) -> Option<&Leaf> {
        match self.leaves.as_slice() {
            [leaf]
                if self.conditions.equalities.is_empty()
                    && self.conditions.residuals.is_empty() =>
            {
                Some(leaf)
            }
            _ => None,
        }
    }

    /// The leaf column that output column `index` is, if it is one.
    pub fn column(&self, index: usize) -> Option<ColumnRef> {
        self.columns.get(index).cloned().flatten()
    }

    /// This, keyed as one leaf `key` whose output columns are its own.
    fn into_leaf(self, key: JoinKey) -> Self {
        let tables = self.tables();
        Self {
            leaves: vec![Leaf { key, tables }],
            conditions: Conditions::default(),
            columns: self.columns,
        }
    }
}

/// What the keys of a plan's operators see beyond the plan, where it runs apart from the plan it
/// was planned in, as a stage on a worker does: the rows that other stages computed, which it
/// reads, and the values of the scalar subqueries that the coordinator evaluated, which it reads
/// as literals. Planning keys the operators by the whole plan; with these, a stage keys its own as
/// planning did, so that what it observes is what planning looks up.
pub trait KeyContext {
    /// What `plan` reads, if it is a node that reads rows computed elsewhere.
    fn read(&self, plan: &dyn ExecutionPlan) -> Option<&ReadRows>;

    /// The index of the scalar subquery whose value `expr` is, if it is one.
    fn subquery(&self, expr: &Arc<dyn PhysicalExpr>) -> Option<usize>;
}

/// What a node reads that reads rows another stage computed (see [`KeyContext`]).
#[derive(Debug, Clone, Default)]
pub struct ReadRows {
    /// The rows, as the plan that computes them is described, if it is.
    pub rows: Option<Description>,
    /// If the rows are the states of an aggregation, the aggregation that finishing them
    /// computes, as a final aggregation over the node is described ([`describe_finished`]).
    pub finished: Option<Description>,
    /// The dynamic filters, by id, that reduced the rows before they were read: an operator over
    /// the node outputs what its key names only if the operator that produces the filter, which
    /// accounts for what it drops, is above it. An id that no operator produces stands for a
    /// reduction of unknown origin.
    pub filters: Vec<u64>,
    /// What tells the rows this node reads from those that another node, on another worker,
    /// reads of the same: the shares of all such nodes add up to the rows.
    pub share: u64,
}

/// An outer, semi or anti join as a leaf of its own: inner joins do not reorder across it. Its
/// key is its type's, with the join of its sides that an inner join on its conditions would be,
/// the side it keeps first: a right join is the left join of its sides swapped. Its columns are
/// those of the sides it outputs.
fn describe_other_join(
    join: &HashJoinExec,
    context: Option<&dyn KeyContext>,
) -> Option<Description> {
    let swapped = matches!(
        join.join_type(),
        JoinType::Right | JoinType::RightSemi | JoinType::RightAnti
    );
    let kept = match join.join_type() {
        JoinType::Inner | JoinType::LeftMark | JoinType::RightMark => return None,
        JoinType::Right => JoinType::Left,
        JoinType::RightSemi => JoinType::LeftSemi,
        JoinType::RightAnti => JoinType::LeftAnti,
        other => *other,
    };
    let left = describe_in(join.left().as_ref(), context)?;
    let right = describe_in(join.right().as_ref(), context)?;
    let mut conditions = Conditions::default();
    for (l, r) in join.on() {
        let l = l.downcast_ref::<Column>()?.index();
        let r = r.downcast_ref::<Column>()?.index();
        conditions.equalities.push((
            left.columns.get(l)?.clone()?,
            right.columns.get(r)?.clone()?,
        ));
    }
    if let Some(filter) = join.filter() {
        let indices = filter.column_indices();
        conditions.add_in(
            filter.expression(),
            |column| {
                let index = indices.get(column.index())?;
                let side = match index.side {
                    JoinSide::Left => &left.columns,
                    JoinSide::Right => &right.columns,
                    JoinSide::None => return None,
                };
                side.get(index.index)?.clone()
            },
            context,
        )?;
    }
    let (first, second) = if swapped {
        (&right, &left)
    } else {
        (&left, &right)
    };
    let mut hasher = DefaultHasher::new();
    "join".hash(&mut hasher);
    format!("{kept:?}").hash(&mut hasher);
    format!("{:?}", join.null_equality()).hash(&mut hasher);
    join.null_aware.hash(&mut hasher);
    first.key().hash(&mut hasher);
    second.key().hash(&mut hasher);
    let both = Description {
        leaves: left.leaves.iter().chain(&right.leaves).cloned().collect(),
        conditions,
        columns: vec![],
    };
    both.key().hash(&mut hasher);
    let mut columns = match join.join_type() {
        JoinType::LeftSemi | JoinType::LeftAnti => left.columns,
        JoinType::RightSemi | JoinType::RightAnti => right.columns,
        _ => left.columns.into_iter().chain(right.columns).collect(),
    };
    if let Some(projection) = &join.projection {
        columns = projection
            .iter()
            .map(|&i| columns.get(i).cloned().flatten())
            .collect();
    }
    Some(
        Description {
            leaves: both.leaves,
            conditions: Conditions::default(),
            columns,
        }
        .into_leaf(JoinKey(hasher.finish())),
    )
}

/// Where the history keeps the share of its kept side's rows that a semi or anti join keeps: the
/// rows its kept side read, and those it kept, under keys of their own (see [`semi_fraction`]).
#[derive(Debug, Clone)]
pub struct SemiFraction {
    pub input: JoinKey,
    pub output: JoinKey,
    /// The table versions the side that filters reads, which the share is of.
    pub tables: Vec<ScanTable>,
}

/// The keys of the share of its kept side's rows that the semi or anti `join` keeps: by its type,
/// the side that filters, and the columns of each side's keys, as the scans they come from read
/// them (see [`ColumnRef`]); not by the rest of the kept side. Rows of the same columns keep about the same share whatever else filtered them, as
/// planning's estimate of a semi join assumes: the share a join kept of some rows tells what it
/// keeps of others, which the history never saw it join.
///
/// A semi join's side that filters is nearly always the probe side of its join, below its
/// dynamic filter, and so a lower bound in the history (see [`Observation::exact`]): its own rows
/// tell the semi join nothing. The share is exact all the same, as the dynamic filter drops only
/// rows that match no kept row. None for a join with a filter, which keeps a share of what else
/// its rows hold, or a null-aware one.
pub fn semi_fraction(
    join: &HashJoinExec,
    context: Option<&dyn KeyContext>,
) -> Option<SemiFraction> {
    let (kept_type, kept_left) = match join.join_type() {
        JoinType::LeftSemi => (JoinType::LeftSemi, true),
        JoinType::RightSemi => (JoinType::LeftSemi, false),
        JoinType::LeftAnti => (JoinType::LeftAnti, true),
        JoinType::RightAnti => (JoinType::LeftAnti, false),
        _ => return None,
    };
    if join.filter().is_some() || join.null_aware {
        return None;
    }
    let (kept, filtering) = if kept_left {
        (join.left(), join.right())
    } else {
        (join.right(), join.left())
    };
    let kept = describe_in(kept.as_ref(), context)?;
    let filtering = describe_in(filtering.as_ref(), context)?;
    let mut hasher = DefaultHasher::new();
    "semi fraction".hash(&mut hasher);
    format!("{kept_type:?}").hash(&mut hasher);
    format!("{:?}", join.null_equality()).hash(&mut hasher);
    filtering.key().hash(&mut hasher);
    for (left, right) in join.on() {
        let (kept_key, filtering_key) = if kept_left {
            (left, right)
        } else {
            (right, left)
        };
        kept.column(kept_key.downcast_ref::<Column>()?.index())?
            .hash(&mut hasher);
        filtering
            .column(filtering_key.downcast_ref::<Column>()?.index())?
            .hash(&mut hasher);
    }
    let key = hasher.finish();
    let derived = |part: &str| {
        let mut hasher = DefaultHasher::new();
        key.hash(&mut hasher);
        part.hash(&mut hasher);
        JoinKey(hasher.finish())
    };
    Some(SemiFraction {
        input: derived("input"),
        output: derived("output"),
        tables: filtering.tables(),
    })
}

/// `plan` as a leaf or an inner join of leaves, if it is one: inner hash joins, with their
/// filters, of scans that [`describe_scan`] describes, of aggregations of such, and of filters
/// over such, with projections and operators that keep rows in between.
pub fn describe(plan: &dyn ExecutionPlan) -> Option<Description> {
    describe_in(plan, None)
}

/// [`describe`], with what the plan's keys see beyond it (see [`KeyContext`]): a node that reads
/// rows another stage computed is what that stage's plan is.
pub fn describe_in(
    plan: &dyn ExecutionPlan,
    context: Option<&dyn KeyContext>,
) -> Option<Description> {
    let plan = unwrapped(plan);
    if let Some(read) = context.and_then(|context| context.read(plan)) {
        return read.rows.clone();
    }
    if let Some(scan) = describe_scan_in(plan, context) {
        let columns = (0..scan.columns.len()).map(|i| scan.column(i)).collect();
        return Some(Description {
            leaves: vec![Leaf {
                key: scan.key,
                tables: vec![scan.table],
            }],
            conditions: Conditions::default(),
            columns,
        });
    }
    if let Some(join) = plan.downcast_ref::<HashJoinExec>() {
        if join.join_type() != &JoinType::Inner
            || join.null_equality() != NullEquality::NullEqualsNothing
        {
            return describe_other_join(join, context);
        }
        let left = describe_in(join.left().as_ref(), context)?;
        let right = describe_in(join.right().as_ref(), context)?;
        let mut conditions = left.conditions;
        conditions.extend(right.conditions);
        for (l, r) in join.on() {
            let l = l.downcast_ref::<Column>()?.index();
            let r = r.downcast_ref::<Column>()?.index();
            conditions.equalities.push((
                left.columns.get(l)?.clone()?,
                right.columns.get(r)?.clone()?,
            ));
        }
        if let Some(filter) = join.filter() {
            let indices = filter.column_indices();
            conditions.add_in(
                filter.expression(),
                |column| {
                    let index = indices.get(column.index())?;
                    let side = match index.side {
                        JoinSide::Left => &left.columns,
                        JoinSide::Right => &right.columns,
                        JoinSide::None => return None,
                    };
                    side.get(index.index)?.clone()
                },
                context,
            )?;
        }
        let mut leaves = left.leaves;
        leaves.extend(right.leaves);
        let mut columns = left.columns;
        columns.extend(right.columns);
        if let Some(projection) = &join.projection {
            columns = projection
                .iter()
                .map(|&i| columns.get(i).cloned().flatten())
                .collect();
        }
        return Some(Description {
            leaves,
            conditions,
            columns,
        });
    }
    if let Some(aggregate) = plan.downcast_ref::<AggregateExec>() {
        return describe_aggregate(aggregate, context);
    }
    if let Some(filter) = plan.downcast_ref::<FilterExec>() {
        // A filter over a scan is part of the scan's key (see `describe_scan`); over another
        // relation it makes a leaf of its own.
        let input = describe_in(filter.input().as_ref(), context)?;
        let mut conjuncts = split_conjunction(filter.predicate())
            .into_iter()
            .map(|conjunct| render_in(conjunct, &|c: &Column| input.column(c.index()), context))
            .collect::<Option<Vec<_>>>()?;
        conjuncts.sort_unstable();
        let mut hasher = DefaultHasher::new();
        "filter".hash(&mut hasher);
        input.key().hash(&mut hasher);
        conjuncts.hash(&mut hasher);
        let key = JoinKey(hasher.finish());
        let mut described = input.into_leaf(key);
        if let Some(projection) = filter.projection() {
            described.columns = projection
                .iter()
                .map(|&i| described.columns.get(i).cloned().flatten())
                .collect();
        }
        return Some(described);
    }
    if let Some(projection) = plan.downcast_ref::<ProjectionExec>() {
        let input = describe_in(projection.input().as_ref(), context)?;
        let columns = projection
            .expr()
            .iter()
            .map(|expr| {
                let index = expr.expr.downcast_ref::<Column>()?.index();
                input.columns.get(index).cloned().flatten()
            })
            .collect();
        return Some(Description { columns, ..input });
    }
    describe_in(row_preserving_input(plan)?, context)
}

/// An aggregation as a leaf: a single or final aggregation, the latter with the partial one it
/// merges below it, so that planning combining the two leaves the key unchanged. Its key holds
/// its input's, its groups and its aggregate functions; its output columns are its groups and
/// its values, by their text.
fn describe_aggregate(
    aggregate: &AggregateExec,
    context: Option<&dyn KeyContext>,
) -> Option<Description> {
    if aggregate.limit_options().is_some() {
        return None;
    }
    match aggregate.mode() {
        AggregateMode::Single | AggregateMode::SinglePartitioned => {
            describe_grouping(aggregate, context)
        }
        AggregateMode::Final | AggregateMode::FinalPartitioned => {
            let mut node = unwrapped(aggregate.input().as_ref());
            while let Some(input) = row_preserving_input(node) {
                node = unwrapped(input);
            }
            // The partial aggregation ran in another stage, which described what it finishes to.
            if let Some(read) = context.and_then(|context| context.read(node)) {
                return read.finished.clone();
            }
            describe_partial(node, context)
        }
        _ => None,
    }
}

/// The aggregation that a final aggregation over `plan` computes, if `plan` is a partial
/// aggregation below operators that keep its rows: as [`describe`] describes the final one.
pub fn describe_finished(plan: &dyn ExecutionPlan) -> Option<Description> {
    let mut node = unwrapped(plan);
    while let Some(input) = row_preserving_input(node) {
        node = unwrapped(input);
    }
    describe_partial(node, None)
}

/// The aggregation that `plan` is the partial of, if it is a partial aggregation.
fn describe_partial(
    plan: &dyn ExecutionPlan,
    context: Option<&dyn KeyContext>,
) -> Option<Description> {
    let partial = plan.downcast_ref::<AggregateExec>()?;
    if partial.mode() != &AggregateMode::Partial {
        return None;
    }
    describe_grouping(partial, context)
}

/// The aggregation whose groups and aggregate functions are those of `partial`, a single or
/// partial aggregation, over its input.
fn describe_grouping(
    partial: &AggregateExec,
    context: Option<&dyn KeyContext>,
) -> Option<Description> {
    if !partial.group_expr().is_single() || partial.filter_expr().iter().any(Option::is_some) {
        return None;
    }
    let input = describe_in(partial.input().as_ref(), context)?;
    let column = |c: &Column| input.column(c.index());
    let groups = partial
        .group_expr()
        .expr()
        .iter()
        .map(|(expr, _)| render_in(expr, &column, context))
        .collect::<Option<Vec<_>>>()?;
    let values = partial
        .aggr_expr()
        .iter()
        .map(|expr| {
            let arguments = expr
                .expressions()
                .iter()
                .map(|argument| render_in(argument, &column, context))
                .collect::<Option<Vec<_>>>()?;
            Some(format!(
                "{}({}{})",
                expr.fun().name(),
                if expr.is_distinct() { "DISTINCT " } else { "" },
                arguments.join(", ")
            ))
        })
        .collect::<Option<Vec<_>>>()?;
    let mut hasher = DefaultHasher::new();
    "aggregate".hash(&mut hasher);
    input.key().hash(&mut hasher);
    groups.hash(&mut hasher);
    values.hash(&mut hasher);
    let key = JoinKey(hasher.finish());
    let columns = groups
        .into_iter()
        .chain(values)
        .map(|text| {
            Some(ColumnRef {
                scan: key,
                column: Arc::from(text.as_str()),
            })
        })
        .collect();
    Some(Description {
        leaves: vec![Leaf {
            key,
            tables: input.tables(),
        }],
        conditions: Conditions::default(),
        columns,
    })
}

/// The rows an operator of a plan that ran output.
#[derive(Debug, Clone, PartialEq)]
pub struct Observation {
    pub key: JoinKey,
    /// The keys of the leaves the key joins: one for a leaf.
    pub leaves: Vec<JoinKey>,
    pub rows: u64,
    /// Whether the rows are those the key names. If not, they may be fewer: the operator was
    /// below the probe side of a hash join, whose dynamic filters reach the scans there, or
    /// below an operator that may stop reading early.
    pub exact: bool,
    pub tables: Vec<ScanTable>,
    /// A digest of the file ranges the operator read: operators of a key that read the same are
    /// the same work, as the replicated build side of a join is on each worker that runs it.
    pub files: u64,
}

/// What the scans and inner joins of `plan` output, once it has run to its end.
pub fn observe(plan: &Arc<dyn ExecutionPlan>) -> Vec<Observation> {
    observe_with(plan, None)
}

/// [`observe`] for a plan that runs apart from the plan it was planned in, as a stage on a
/// worker does, keyed as planning keyed it (see [`KeyContext`]).
pub fn observe_in(plan: &Arc<dyn ExecutionPlan>, context: &dyn KeyContext) -> Vec<Observation> {
    observe_with(plan, Some(context))
}

fn observe_with(
    plan: &Arc<dyn ExecutionPlan>,
    context: Option<&dyn KeyContext>,
) -> Vec<Observation> {
    let mut observations = vec![];
    // What follows adds up the metrics of every operator, partition by partition: a scan of
    // files without a table version, as of a directory, has no key to keep them under.
    if context.is_none() && !reads_a_table(plan.as_ref()) {
        return observations;
    }
    let filters = AppliedFilters::of(plan.as_ref(), context);
    let shared = SharedCounts::of(plan.as_ref());
    // A filled dynamic filter that no producer in `plan` accounts for, such as one that a join of
    // another stage filled, reduces every operator over the operator that applies it.
    let reductions = Reductions {
        nodes: filters.outside.clone(),
        ..Reductions::default()
    };
    walk(
        plan.as_ref(),
        &reductions,
        &filters,
        &shared,
        context,
        &mut observations,
    );
    observations
}

/// Whether a scan of `plan` reads a table version. Every key is made of the keys of such scans, or
/// of what another stage read, which only a context knows.
fn reads_a_table(plan: &dyn ExecutionPlan) -> bool {
    let plan = unwrapped(plan);
    plan.downcast_ref::<DataSourceExec>()
        .and_then(|scan| scan.data_source().downcast_ref::<FileScanConfig>())
        .is_some_and(|scan| scan_table(scan).is_some())
        || plan
            .children()
            .into_iter()
            .any(|child| reads_a_table(child.as_ref()))
}

/// The operators of a plan whose output row counters another operator of the plan holds too, by
/// address. A copy of a subplan made to run apart from it, as the join reorder copies the scan of a
/// dimension's keys below an aggregation, or a node that two parents share, may keep the counters
/// of the scan it was copied from: each then counts the rows of both, which are not what its key
/// names. Such operators are not observed; the operators over them count their own rows.
#[derive(Debug, Default)]
struct SharedCounts(HashSet<*const ()>);

impl SharedCounts {
    fn of(plan: &dyn ExecutionPlan) -> Self {
        let mut holders = HashMap::<*const (), Vec<*const ()>>::new();
        let mut pending = vec![(unwrapped(plan), vec![])];
        while let Some((node, above)) = pending.pop() {
            let counters = row_counters(node);
            // An operator that reports its input's counters as its own, as a wrapper may, is the
            // same position as its input.
            if counters != above {
                for counter in &counters {
                    holders.entry(*counter).or_default().push(address(node));
                }
            }
            for child in node.children() {
                pending.push((unwrapped(child.as_ref()), counters.clone()));
            }
        }
        Self(
            holders
                .into_values()
                .filter(|nodes| nodes.len() > 1)
                .flatten()
                .collect(),
        )
    }

    fn holds(&self, plan: &dyn ExecutionPlan) -> bool {
        !self.0.is_empty() && self.0.contains(&address(unwrapped(plan)))
    }
}

/// The output row counters of `plan`, by address.
fn row_counters(plan: &dyn ExecutionPlan) -> Vec<*const ()> {
    plan.metrics().map_or_else(Vec::new, |metrics| {
        metrics
            .iter()
            .filter(|metric| matches!(metric.value(), MetricValue::OutputRows(_)))
            .map(|metric| Arc::as_ptr(metric) as *const ())
            .collect()
    })
}

/// The filled dynamic filters that the operators of a plan apply, and which of them the operators
/// that produce them account for.
///
/// An operator is taken to apply a filter that its expressions or its scan's predicate hold
/// without producing it. The filter it applies is its producer's own if it shares the producer's
/// state, which the producer's updates change: so the producer's instance and those derived from
/// it as filter pushdown remaps it, and those that decoding a plan sent to a worker derives from
/// one decoded instance. An instance of the same id with a state of its own is filled by
/// something else, if at all, as a scan's in a producer stage is from another stage's join.
#[derive(Debug, Default)]
struct AppliedFilters {
    /// For each producer whose filter [`walk`] follows, by address: the operators of its filtered
    /// input that apply its filter, by address.
    covered: Vec<(*const (), Vec<*const ()>)>,
    /// The operators that apply a filled filter that no producer of the plan accounts for, by
    /// address.
    outside: Vec<*const ()>,
}

/// A filled dynamic filter that an operator applies: the instance it holds, or the id of one
/// that reduced the rows it reads from another stage (see [`ReadRows::filters`]).
#[derive(Debug)]
enum Applied {
    Instance(Arc<dyn PhysicalExpr>),
    Id(u64),
}

impl Applied {
    /// Whether `own`, a filter that an operator produces, is this one.
    fn is(&self, own: &Arc<dyn PhysicalExpr>) -> bool {
        match self {
            Applied::Instance(filter) => same_filter(own, filter),
            Applied::Id(id) => own.expression_id() == Some(*id),
        }
    }
}

impl AppliedFilters {
    fn of(plan: &dyn ExecutionPlan, context: Option<&dyn KeyContext>) -> Self {
        let mut applied = vec![];
        let mut producers = vec![];
        let mut all = vec![];
        let mut pending = vec![unwrapped(plan)];
        while let Some(node) = pending.pop() {
            all.push(address(node));
            for filter in filters_applied(node) {
                applied.push((address(node), Applied::Instance(filter)));
            }
            if let Some(read) = context.and_then(|context| context.read(node)) {
                for &id in &read.filters {
                    applied.push((address(node), Applied::Id(id)));
                }
            }
            if let Some(input) = filtered_input(node) {
                producers.push((node, input));
            }
            pending.extend(
                node.children()
                    .into_iter()
                    .map(|child| unwrapped(child.as_ref())),
            );
        }
        let occurrences = |nodes: &[*const ()], node: *const ()| {
            nodes.iter().filter(|other| **other == node).count()
        };
        let mut accounted = vec![false; applied.len()];
        let mut covered = vec![];
        for (producer, input) in producers {
            let produced = producer.dynamic_expressions_produced();
            let mut below = vec![];
            nodes_below(input, &mut below);
            let mut nodes = vec![];
            for (index, (node, filter)) in applied.iter().enumerate() {
                // An operator that the plan holds elsewhere too, as a subplan that two parents
                // share, applies the filter outside the producer's input as well.
                if occurrences(&below, *node) == occurrences(&all, *node)
                    && produced.iter().any(|own| filter.is(own))
                {
                    accounted[index] = true;
                    nodes.push(*node);
                }
            }
            covered.push((address(producer), nodes));
        }
        let outside = applied
            .iter()
            .zip(accounted)
            .filter(|(_, accounted)| !accounted)
            .map(|((node, _), _)| *node)
            .collect();
        Self { covered, outside }
    }

    /// The operators that apply the filter of `producer`, by address, if [`walk`] follows it.
    fn covered_by(&self, producer: &dyn ExecutionPlan) -> &[*const ()] {
        let producer = address(producer);
        self.covered
            .iter()
            .find(|(node, _)| *node == producer)
            .map_or(&[], |(_, nodes)| nodes.as_slice())
    }
}

/// The input of `plan` whose rows its own dynamic filter reduces without changing what `plan`
/// outputs, if `plan` produces a filter that [`walk`] follows: a hash join's probe side, a top-k
/// sort's input, and the input of an aggregation without groups, whose filter is of the `min` and
/// `max` it computes.
fn filtered_input(plan: &dyn ExecutionPlan) -> Option<&dyn ExecutionPlan> {
    if let Some(join) = plan.downcast_ref::<HashJoinExec>() {
        return Some(join.right().as_ref());
    }
    if let Some(sort) = plan.downcast_ref::<SortExec>() {
        return sort.fetch().is_some().then(|| sort.input().as_ref());
    }
    if let Some(aggregate) = plan.downcast_ref::<AggregateExec>() {
        return aggregate
            .group_expr()
            .expr()
            .is_empty()
            .then(|| aggregate.input().as_ref());
    }
    None
}

/// The filled dynamic filters that `plan` applies: those in its expressions, or in its scan's
/// predicate, that it does not produce and whose expression is not `true`, or cannot be told.
fn filters_applied(plan: &dyn ExecutionPlan) -> Vec<Arc<dyn PhysicalExpr>> {
    let mut roots = vec![];
    if let Some(scan) = plan.downcast_ref::<DataSourceExec>()
        && let Some(config) = scan.data_source().downcast_ref::<FileScanConfig>()
        && let Some(predicate) = config.file_source().filter()
    {
        roots.push(predicate);
    }
    let _ = plan.apply_expressions(&mut |expr: &Arc<dyn PhysicalExpr>| {
        roots.push(Arc::clone(expr));
        Ok(TreeNodeRecursion::Continue)
    });
    let produced = plan.dynamic_expressions_produced();
    let mut filters: Vec<Arc<dyn PhysicalExpr>> = vec![];
    for root in roots {
        let _ = root.apply(|expr| {
            if let Some(filter) = expr.downcast_ref::<DynamicFilterPhysicalExpr>()
                && is_filled(filter)
                && !produced.iter().any(|own| same_filter(own, expr))
                && !filters.iter().any(|known| Arc::ptr_eq(known, expr))
            {
                filters.push(Arc::clone(expr));
            }
            Ok(TreeNodeRecursion::Continue)
        });
    }
    filters
}

/// Whether `filter`'s expression is not `true`, or cannot be told.
fn is_filled(filter: &DynamicFilterPhysicalExpr) -> bool {
    filter.current().map_or(true, |current| {
        current
            .downcast_ref::<Literal>()
            .is_none_or(|literal| literal.value() != &ScalarValue::Boolean(Some(true)))
    })
}

/// Whether `applied` is an instance of dynamic filter `own`: one that shares its state, so that
/// what fills `own` fills it, with children of its own.
fn same_filter(own: &Arc<dyn PhysicalExpr>, applied: &Arc<dyn PhysicalExpr>) -> bool {
    let (Some(filter), Some(instance)) = (
        own.downcast_ref::<DynamicFilterPhysicalExpr>(),
        applied.downcast_ref::<DynamicFilterPhysicalExpr>(),
    ) else {
        return false;
    };
    // The id is the state's: instances of one state have one id.
    if filter.expression_id() != instance.expression_id() {
        return false;
    }
    if filter == instance {
        return true;
    }
    // Two instances are equal if they share their state and their children, original and
    // remapped: `own` remapped to the children of `applied` is equal to it if it shares its state.
    let children = PhysicalExpr::children(instance)
        .into_iter()
        .cloned()
        .collect();
    Arc::clone(own)
        .with_new_children(children)
        .is_ok_and(|remapped| {
            remapped
                .downcast_ref::<DynamicFilterPhysicalExpr>()
                .is_some_and(|remapped| remapped == instance)
        })
}

/// What may have made the operators of a subtree output fewer rows than their keys name.
#[derive(Debug, Clone, Default)]
struct Reductions {
    /// An operator above may have stopped reading early. An operator that reads its input whole
    /// before it outputs a row, as a sort or a final aggregation does, reads it whole all the same.
    early: bool,
    /// Every operator: a dynamic filter of unknown reach applies, or none of it was read.
    all: bool,
    /// The operators that dynamic filters reach, by address: scans, and operators that apply a
    /// filter; and so the operators over them.
    nodes: Vec<*const ()>,
}

impl Reductions {
    fn reach(&self, plan: &dyn ExecutionPlan) -> bool {
        self.early
            || self.all
            || (!self.nodes.is_empty() && {
                let mut below = vec![];
                nodes_below(plan, &mut below);
                below.iter().any(|node| self.nodes.contains(node))
            })
    }

    /// Adds the reach of a dynamic filter on column `index` of `plan`.
    fn filter_on(&mut self, plan: &dyn ExecutionPlan, index: Option<usize>) {
        match index.map_or(Reach::Unknown, |index| reach(plan, index)) {
            Reach::Scan(scan) => self.nodes.push(scan),
            Reach::Nowhere => {}
            Reach::Unknown => self.all = true,
        }
    }
}

/// Collects what the operators of `plan` output into `observations`, with `reductions` from
/// above it. The reach of a dynamic filter of an operator that `walk` follows is that which
/// [`reach`] predicts from the columns the filter is on, and the operators that apply the filter
/// (see [`AppliedFilters`]): a filter that is pushed further than predicted, as into each input of
/// a union, reaches where it is.
fn walk(
    plan: &dyn ExecutionPlan,
    reductions: &Reductions,
    filters: &AppliedFilters,
    shared: &SharedCounts,
    context: Option<&dyn KeyContext>,
    observations: &mut Vec<Observation>,
) {
    let plan = unwrapped(plan);
    // What another stage computed was observed there.
    if context.and_then(|context| context.read(plan)).is_some() {
        return;
    }
    if let Some(scan) = describe_scan_in(plan, context) {
        if let Some(rows) = chain_output_rows(plan, Some(shared)) {
            observations.push(Observation {
                key: scan.key,
                leaves: vec![scan.key],
                rows,
                exact: !reductions.reach(plan),
                tables: vec![scan.table],
                files: files_read(plan, context),
            });
        }
        return;
    }
    if let Some(join) = plan.downcast_ref::<HashJoinExec>() {
        let exact = !reductions.reach(plan);
        if let Some(description) = describe_in(plan, context)
            && let Some(rows) = output_rows(plan, Some(shared))
        {
            observations.push(Observation {
                key: description.key(),
                leaves: description.leaf_keys(),
                rows,
                exact,
                tables: description.tables(),
                files: files_read(plan, context),
            });
        }
        // The share a semi or anti join keeps of its kept side, when that is its build side, which
        // it reads whole. A kept probe side is read below the join's own dynamic filter, which has
        // dropped the rows the join would not keep.
        if exact
            && matches!(join.join_type(), JoinType::LeftSemi | JoinType::LeftAnti)
            && let Some(input) = chain_output_rows(join.left().as_ref(), Some(shared))
            && input > 0
            && let Some(output) = output_rows(plan, Some(shared))
            && let Some(fraction) = semi_fraction(join, context)
        {
            let files = files_read(plan, context);
            for (key, rows) in [(fraction.input, input), (fraction.output, output)] {
                observations.push(Observation {
                    key,
                    leaves: vec![key],
                    rows,
                    exact: true,
                    tables: fraction.tables.clone(),
                    files,
                });
            }
        }
        // The build side is read whole before the probe side.
        let build = Reductions {
            early: false,
            ..reductions.clone()
        };
        walk(
            join.left().as_ref(),
            &build,
            filters,
            shared,
            context,
            observations,
        );
        // The probe side's scans that its keys come from get the build side's dynamic filters;
        // and none of it is read if the build side is empty.
        let mut probe = reductions.clone();
        probe.all |= chain_output_rows(join.left().as_ref(), None).is_none_or(|rows| rows == 0);
        for (_, key) in join.on() {
            let index = key.downcast_ref::<Column>().map(Column::index);
            probe.filter_on(join.right().as_ref(), index);
        }
        probe.nodes.extend(filters.covered_by(plan));
        walk(
            join.right().as_ref(),
            &probe,
            filters,
            shared,
            context,
            observations,
        );
        return;
    }
    // An aggregation or a filter over a relation that is not a scan is a leaf of its own.
    let leaf = plan
        .downcast_ref::<AggregateExec>()
        .is_some_and(|aggregate| aggregate.mode() != &AggregateMode::Partial)
        || plan.is::<FilterExec>();
    if leaf
        && let Some(description) = describe_in(plan, context)
        && let Some(rows) = output_rows(plan, Some(shared))
    {
        observations.push(Observation {
            key: description.key(),
            leaves: description.leaf_keys(),
            rows,
            exact: !reductions.reach(plan),
            tables: description.tables(),
            files: files_read(plan, context),
        });
    }
    let mut inputs = reductions.clone();
    match reading(plan) {
        Reading::WholeBeforeOutput => inputs.early = false,
        Reading::Whole => {}
        Reading::MayStopEarly => inputs.early = true,
        Reading::Unknown => inputs.all = true,
    }
    // A top-k sort hands the scans of its keys a dynamic filter of the rows it has kept so far.
    if let Some(sort) = plan.downcast_ref::<SortExec>()
        && sort.fetch().is_some()
    {
        for expr in sort.expr().iter() {
            let index = expr.expr.downcast_ref::<Column>().map(Column::index);
            inputs.filter_on(sort.input().as_ref(), index);
        }
    }
    // An aggregation of `min` or `max` without groups hands the scans of their arguments a
    // dynamic filter of the extreme so far.
    if let Some(aggregate) = plan.downcast_ref::<AggregateExec>()
        && aggregate.group_expr().expr().is_empty()
    {
        for expr in aggregate.aggr_expr() {
            if matches!(
                expr.fun().name().to_ascii_lowercase().as_str(),
                "min" | "max"
            ) {
                for argument in expr.expressions() {
                    let index = argument.downcast_ref::<Column>().map(Column::index);
                    inputs.filter_on(aggregate.input().as_ref(), index);
                }
            }
        }
    }
    // A scan that an aggregation does not need every row of returns values of dictionaries, each
    // once: it and the operators up to the aggregation count fewer rows than their keys name.
    if plan.is::<AggregateExec>() {
        distinct_scans_below(plan, &mut inputs.nodes);
    }
    // The operators that apply the filter of a top-k sort or an aggregation, wherever it was
    // pushed.
    inputs.nodes.extend(filters.covered_by(plan));
    for child in plan.children() {
        walk(
            child.as_ref(),
            &inputs,
            filters,
            shared,
            context,
            observations,
        );
    }
}

/// Adds the scans below `plan`, by address, that may leave out rows that repeat others (see
/// `ParquetSource::with_distinct_values`).
fn distinct_scans_below(plan: &dyn ExecutionPlan, nodes: &mut Vec<*const ()>) {
    let mut pending = vec![unwrapped(plan)];
    while let Some(node) = pending.pop() {
        if let Some(scan) = node.downcast_ref::<DataSourceExec>()
            && let Some(config) = scan.data_source().downcast_ref::<FileScanConfig>()
            && let Some(source) = config.file_source().downcast_ref::<ParquetSource>()
            && source.distinct_values()
        {
            nodes.push(address(node));
        }
        let children = node.children();
        pending.extend(children.into_iter().map(|child| unwrapped(child.as_ref())));
    }
}

/// A digest of the file ranges the scans below `plan` read, and of the shares of other stages'
/// rows that the nodes below it read (see [`ReadRows::share`]).
fn files_read(plan: &dyn ExecutionPlan, context: Option<&dyn KeyContext>) -> u64 {
    let mut files = vec![];
    let mut shares = vec![];
    let mut pending = vec![unwrapped(plan)];
    while let Some(node) = pending.pop() {
        if let Some(read) = context.and_then(|context| context.read(node)) {
            shares.push(read.share);
            continue;
        }
        if let Some(scan) = node.downcast_ref::<DataSourceExec>()
            && let Some(config) = scan.data_source().downcast_ref::<FileScanConfig>()
        {
            for file in config.file_groups.iter().flat_map(|group| group.iter()) {
                let range = file.range.as_ref().map(|range| (range.start, range.end));
                files.push((file.object_meta.location.to_string(), range));
            }
        }
        pending.extend(
            node.children()
                .into_iter()
                .map(|child| unwrapped(child.as_ref())),
        );
    }
    files.sort();
    shares.sort_unstable();
    let mut hasher = DefaultHasher::new();
    files.hash(&mut hasher);
    if !shares.is_empty() {
        shares.hash(&mut hasher);
    }
    hasher.finish()
}

fn address(plan: &dyn ExecutionPlan) -> *const () {
    plan as *const dyn ExecutionPlan as *const ()
}

/// The addresses of `plan` and the operators below it, each as often as the plan holds it.
fn nodes_below(plan: &dyn ExecutionPlan, nodes: &mut Vec<*const ()>) {
    let plan = unwrapped(plan);
    nodes.push(address(plan));
    for child in plan.children() {
        nodes_below(child.as_ref(), nodes);
    }
}

/// Where a dynamic filter on a column reaches.
enum Reach {
    /// The scan, by address, that the column comes from as read.
    Scan(*const ()),
    /// No scan: the column is computed by an operator that a filter on it does not pass, such
    /// as an aggregate value.
    Nowhere,
    /// It cannot be told.
    Unknown,
}

/// Where a dynamic filter on output column `index` of `plan` reaches.
fn reach(plan: &dyn ExecutionPlan, index: usize) -> Reach {
    let plan = unwrapped(plan);
    let column = |expr: &Arc<dyn datafusion::physical_plan::PhysicalExpr>| {
        expr.downcast_ref::<Column>().map(Column::index)
    };
    if plan.downcast_ref::<DataSourceExec>().is_some() {
        return Reach::Scan(address(plan));
    }
    if let Some(projection) = plan.downcast_ref::<ProjectionExec>() {
        return match projection
            .expr()
            .get(index)
            .and_then(|expr| column(&expr.expr))
        {
            Some(index) => reach(projection.input().as_ref(), index),
            None => Reach::Unknown,
        };
    }
    if let Some(filter) = plan.downcast_ref::<FilterExec>() {
        let index = match filter.projection() {
            Some(projection) => match projection.get(index) {
                Some(index) => *index,
                None => return Reach::Unknown,
            },
            None => index,
        };
        return reach(filter.input().as_ref(), index);
    }
    if let Some(aggregate) = plan.downcast_ref::<AggregateExec>() {
        let groups = aggregate.group_expr().expr();
        if aggregate.group_expr().is_single() && index >= groups.len() {
            return Reach::Nowhere;
        }
        return match groups.get(index).and_then(|(expr, _)| column(expr)) {
            Some(index) => reach(aggregate.input().as_ref(), index),
            None => Reach::Unknown,
        };
    }
    if let Some(sort) = plan.downcast_ref::<SortExec>() {
        return reach(sort.input().as_ref(), index);
    }
    if let Some(join) = plan.downcast_ref::<HashJoinExec>() {
        let index = match &join.projection {
            Some(projection) => match projection.get(index) {
                Some(index) => *index,
                None => return Reach::Unknown,
            },
            None => index,
        };
        let left = join.left().schema().fields().len();
        return match join.join_type() {
            JoinType::Inner | JoinType::Left | JoinType::Right | JoinType::Full => {
                if index < left {
                    reach(join.left().as_ref(), index)
                } else {
                    reach(join.right().as_ref(), index - left)
                }
            }
            JoinType::LeftSemi | JoinType::LeftAnti => reach(join.left().as_ref(), index),
            JoinType::RightSemi | JoinType::RightAnti => reach(join.right().as_ref(), index),
            JoinType::LeftMark | JoinType::RightMark => Reach::Unknown,
        };
    }
    match row_preserving_input(plan) {
        Some(input) => reach(input, index),
        None => Reach::Unknown,
    }
}

/// How an operator reads its inputs, once it runs to its end.
enum Reading {
    /// All of them before it outputs a row, as a sort and an aggregation that is not partial do:
    /// what stops reading it early cannot stop it reading its inputs.
    WholeBeforeOutput,
    /// All of them, as it outputs.
    Whole,
    /// Perhaps not all of them: it has a limit, or stops once one input ends.
    MayStopEarly,
    /// It cannot be told: it may filter its inputs at runtime too.
    Unknown,
}

fn reading(plan: &dyn ExecutionPlan) -> Reading {
    let plan = unwrapped(plan);
    if plan.downcast_ref::<SortExec>().is_some() {
        return Reading::WholeBeforeOutput;
    }
    if let Some(aggregate) = plan.downcast_ref::<AggregateExec>() {
        return if aggregate.limit_options().is_some() {
            Reading::MayStopEarly
        } else if aggregate.mode() != &AggregateMode::Partial {
            Reading::WholeBeforeOutput
        } else {
            Reading::Whole
        };
    }
    match plan.name() {
        "ProjectionExec"
        | "FilterExec"
        | "RepartitionExec"
        | "CoalesceBatchesExec"
        | "CoalescePartitionsExec"
        | "CooperativeExec"
        | "BufferExec"
        | "RuntimeFilterBuildExec"
        | "StealJoinExec"
        | "SortPreservingMergeExec"
        | "UnionExec"
        | "InterleaveExec"
        | "WindowAggExec"
        | "BoundedWindowAggExec"
        | "DataSinkExec"
        | "ScalarSubqueryExec" => {
            if plan.fetch().is_some() {
                Reading::MayStopEarly
            } else {
                Reading::Whole
            }
        }
        "GlobalLimitExec" | "LocalLimitExec" | "SortMergeJoinExec" | "NestedLoopJoinExec"
        | "CrossJoinExec" => Reading::MayStopEarly,
        // A wrapper that preserves the rows for history keys also preserves
        // their count. Treating a representation change as an unknown filter
        // would downgrade every observation below it to a lower bound.
        _ if row_preserving_input(plan).is_some() => Reading::Whole,
        _ => Reading::Unknown,
    }
}

/// The rows `plan` output; none if its counters are `shared` with another operator's. A grouping
/// below an `ORDER BY` with a `LIMIT` leaves out groups that can't be among the first: they
/// count, as the key of a grouping does not tell of the limit above it.
fn output_rows(plan: &dyn ExecutionPlan, shared: Option<&SharedCounts>) -> Option<u64> {
    if shared.is_some_and(|shared| shared.holds(plan)) {
        return None;
    }
    let metrics = unwrapped(plan).metrics()?;
    let left_out = metrics
        .sum_by_name("fused_topk_pruned")
        .map_or(0, |groups| groups.as_usize());
    Some((metrics.output_rows()? + left_out) as u64)
}

/// The output rows of the first operator from `plan` down its single inputs that counts them:
/// some of the operators that keep rows count none.
fn chain_output_rows(plan: &dyn ExecutionPlan, shared: Option<&SharedCounts>) -> Option<u64> {
    let mut node = unwrapped(plan);
    loop {
        if shared.is_some_and(|shared| shared.holds(node)) {
            return None;
        }
        if let Some(rows) = output_rows(node, None) {
            return Some(rows);
        }
        let children = unwrapped(node).children();
        let &[child] = children.as_slice() else {
            return None;
        };
        node = unwrapped(child.as_ref());
    }
}
