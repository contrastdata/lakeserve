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

use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::Arc;

use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{JoinSide, JoinType, NullEquality, ScalarValue};
use datafusion::datasource::physical_plan::FileScanConfig;
use datafusion::datasource::source::DataSourceExec;
use datafusion::physical_expr::expressions::{Column, DynamicFilterPhysicalExpr, Literal};
use datafusion::physical_expr::{PhysicalExpr, split_conjunction};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::HashJoinExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::sorts::sort::SortExec;

use crate::history::key::{
    ColumnRef, Conditions, JoinKey, describe_scan, join_key, render, row_preserving_input,
    unwrapped,
};
use crate::scan::ScanTable;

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

/// An outer, semi or anti join as a leaf of its own: inner joins do not reorder across it. Its
/// key is its type's, with the join of its sides that an inner join on its conditions would be,
/// the side it keeps first: a right join is the left join of its sides swapped. Its columns are
/// those of the sides it outputs.
fn describe_other_join(join: &HashJoinExec) -> Option<Description> {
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
    let left = describe(join.left().as_ref())?;
    let right = describe(join.right().as_ref())?;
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
        conditions.add(filter.expression(), |column| {
            let index = indices.get(column.index())?;
            let side = match index.side {
                JoinSide::Left => &left.columns,
                JoinSide::Right => &right.columns,
                JoinSide::None => return None,
            };
            side.get(index.index)?.clone()
        })?;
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

/// `plan` as a leaf or an inner join of leaves, if it is one: inner hash joins, with their
/// filters, of scans that [`describe_scan`] describes, of aggregations of such, and of filters
/// over such, with projections and operators that keep rows in between.
pub fn describe(plan: &dyn ExecutionPlan) -> Option<Description> {
    let plan = unwrapped(plan);
    if let Some(scan) = describe_scan(plan) {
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
            return describe_other_join(join);
        }
        let left = describe(join.left().as_ref())?;
        let right = describe(join.right().as_ref())?;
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
            conditions.add(filter.expression(), |column| {
                let index = indices.get(column.index())?;
                let side = match index.side {
                    JoinSide::Left => &left.columns,
                    JoinSide::Right => &right.columns,
                    JoinSide::None => return None,
                };
                side.get(index.index)?.clone()
            })?;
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
        return describe_aggregate(aggregate);
    }
    if let Some(filter) = plan.downcast_ref::<FilterExec>() {
        // A filter over a scan is part of the scan's key (see `describe_scan`); over another
        // relation it makes a leaf of its own.
        let input = describe(filter.input().as_ref())?;
        let mut conjuncts = split_conjunction(filter.predicate())
            .into_iter()
            .map(|conjunct| render(conjunct, &|c: &Column| input.column(c.index())))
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
        let input = describe(projection.input().as_ref())?;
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
    describe(row_preserving_input(plan)?)
}

/// An aggregation as a leaf: a single or final aggregation, the latter with the partial one it
/// merges below it, so that planning combining the two leaves the key unchanged. Its key holds
/// its input's, its groups and its aggregate functions; its output columns are its groups and
/// its values, by their text.
fn describe_aggregate(aggregate: &AggregateExec) -> Option<Description> {
    let (input, partial) = match aggregate.mode() {
        AggregateMode::Single | AggregateMode::SinglePartitioned => {
            (aggregate.input().as_ref(), aggregate)
        }
        AggregateMode::Final | AggregateMode::FinalPartitioned => {
            let mut node = unwrapped(aggregate.input().as_ref());
            while let Some(input) = row_preserving_input(node) {
                node = unwrapped(input);
            }
            let partial = node.downcast_ref::<AggregateExec>()?;
            if partial.mode() != &AggregateMode::Partial {
                return None;
            }
            (partial.input().as_ref(), partial)
        }
        _ => return None,
    };
    if !partial.group_expr().is_single()
        || partial.filter_expr().iter().any(Option::is_some)
        || aggregate.limit_options().is_some()
    {
        return None;
    }
    let input = describe(input)?;
    let column = |c: &Column| input.column(c.index());
    let groups = partial
        .group_expr()
        .expr()
        .iter()
        .map(|(expr, _)| render(expr, &column))
        .collect::<Option<Vec<_>>>()?;
    let values = partial
        .aggr_expr()
        .iter()
        .map(|expr| {
            let arguments = expr
                .expressions()
                .iter()
                .map(|argument| render(argument, &column))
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
    let mut observations = vec![];
    let filters = AppliedFilters::of(plan.as_ref());
    // A filled dynamic filter that no producer in `plan` accounts for, such as one that a join of
    // another stage filled, reduces every operator over the operator that applies it.
    let reductions = Reductions {
        nodes: filters.outside.clone(),
        ..Reductions::default()
    };
    walk(plan.as_ref(), &reductions, &filters, &mut observations);
    observations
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

impl AppliedFilters {
    fn of(plan: &dyn ExecutionPlan) -> Self {
        let mut applied = vec![];
        let mut producers = vec![];
        let mut all = vec![];
        let mut pending = vec![unwrapped(plan)];
        while let Some(node) = pending.pop() {
            all.push(address(node));
            for filter in filters_applied(node) {
                applied.push((address(node), filter));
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
                    && produced.iter().any(|own| same_filter(own, filter))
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
    observations: &mut Vec<Observation>,
) {
    let plan = unwrapped(plan);
    if let Some(scan) = describe_scan(plan) {
        if let Some(rows) = chain_output_rows(plan) {
            observations.push(Observation {
                key: scan.key,
                leaves: vec![scan.key],
                rows,
                exact: !reductions.reach(plan),
                tables: vec![scan.table],
                files: files_read(plan),
            });
        }
        return;
    }
    if let Some(join) = plan.downcast_ref::<HashJoinExec>() {
        if let Some(description) = describe(plan)
            && let Some(rows) = output_rows(plan)
        {
            observations.push(Observation {
                key: description.key(),
                leaves: description.leaf_keys(),
                rows,
                exact: !reductions.reach(plan),
                tables: description.tables(),
                files: files_read(plan),
            });
        }
        // The build side is read whole before the probe side.
        let build = Reductions {
            early: false,
            ..reductions.clone()
        };
        walk(join.left().as_ref(), &build, filters, observations);
        // The probe side's scans that its keys come from get the build side's dynamic filters;
        // and none of it is read if the build side is empty.
        let mut probe = reductions.clone();
        probe.all |= chain_output_rows(join.left().as_ref()).is_none_or(|rows| rows == 0);
        for (_, key) in join.on() {
            let index = key.downcast_ref::<Column>().map(Column::index);
            probe.filter_on(join.right().as_ref(), index);
        }
        probe.nodes.extend(filters.covered_by(plan));
        walk(join.right().as_ref(), &probe, filters, observations);
        return;
    }
    // An aggregation or a filter over a relation that is not a scan is a leaf of its own.
    let leaf = plan
        .downcast_ref::<AggregateExec>()
        .is_some_and(|aggregate| aggregate.mode() != &AggregateMode::Partial)
        || plan.is::<FilterExec>();
    if leaf
        && let Some(description) = describe(plan)
        && let Some(rows) = output_rows(plan)
    {
        observations.push(Observation {
            key: description.key(),
            leaves: description.leaf_keys(),
            rows,
            exact: !reductions.reach(plan),
            tables: description.tables(),
            files: files_read(plan),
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
    // The operators that apply the filter of a top-k sort or an aggregation, wherever it was
    // pushed.
    inputs.nodes.extend(filters.covered_by(plan));
    for child in plan.children() {
        walk(child.as_ref(), &inputs, filters, observations);
    }
}

/// A digest of the file ranges the scans below `plan` read.
fn files_read(plan: &dyn ExecutionPlan) -> u64 {
    let mut files = vec![];
    let mut pending = vec![unwrapped(plan)];
    while let Some(node) = pending.pop() {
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
    let mut hasher = DefaultHasher::new();
    files.hash(&mut hasher);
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
        | "SortPreservingMergeExec"
        | "UnionExec"
        | "InterleaveExec"
        | "WindowAggExec"
        | "BoundedWindowAggExec"
        | "DataSinkExec" => {
            if plan.fetch().is_some() {
                Reading::MayStopEarly
            } else {
                Reading::Whole
            }
        }
        "GlobalLimitExec" | "LocalLimitExec" | "SortMergeJoinExec" | "NestedLoopJoinExec"
        | "CrossJoinExec" => Reading::MayStopEarly,
        _ => Reading::Unknown,
    }
}

fn output_rows(plan: &dyn ExecutionPlan) -> Option<u64> {
    unwrapped(plan)
        .metrics()?
        .output_rows()
        .map(|rows| rows as u64)
}

/// The output rows of the first operator from `plan` down its single inputs that counts them:
/// some of the operators that keep rows count none.
fn chain_output_rows(plan: &dyn ExecutionPlan) -> Option<u64> {
    let mut node = unwrapped(plan);
    loop {
        if let Some(rows) = output_rows(node) {
            return Some(rows);
        }
        let children = unwrapped(node).children();
        let &[child] = children.as_slice() else {
            return None;
        };
        node = unwrapped(child.as_ref());
    }
}
