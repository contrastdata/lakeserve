//! Aggregates over the same rows under different filters, computed in one pass:
//!
//! ```sql
//! SELECT (SELECT AVG(x) FROM t WHERE q BETWEEN 1 AND 20),
//!        (SELECT AVG(x) FROM t WHERE q BETWEEN 21 AND 40)
//! -- becomes
//! SELECT AVG(x) FILTER (WHERE q BETWEEN 1 AND 20), AVG(x) FILTER (WHERE q BETWEEN 21 AND 40)
//! FROM t WHERE q BETWEEN 1 AND 20 OR q BETWEEN 21 AND 40
//! ```
//!
//! An aggregate without groups returns one row, so the values of several, cross joined or read as
//! uncorrelated scalar subqueries of one projection, are the values of one aggregate over the rows
//! that any of them reads, each function filtered to the rows of its own: the scalar case of the
//! fusion of Bruno et al., "Computation Reuse via Fusion in Amazon Athena" (ICDE 2022). A dashboard
//! that counts the same facts for several periods, or TPC-DS q9, q28, q88 and q90, then reads and joins
//! them once.
//!
//! The aggregates must read the same tables joined and projected alike (their columns may have
//! other names) and differ in the conjuncts of the filters right below them alone. Conjuncts that
//! all share stay the filter of the rows. Those of its own become the filter of an aggregate's
//! functions, and the rows keep their disjunction, and the disjunction of their parts on each set
//! of columns (see [`within`]), so scans still prune by them.
//!
//! There is no cost gate on rows, which are never more than those of the separate inputs together.
//! What the separate inputs may do better is guarded by shape instead:
//! - The own filters of the aggregates that fuse read the same columns. A scan of the disjunction
//!   of filters on different columns could prune by none of them.
//! - `COUNT`, `MIN` and `MAX` of an unfiltered table are answered from its statistics, and stay
//!   apart.
//! - Distinct aggregates stay apart, unless statistics count at most [`MAX_DISTINCT_VALUES`] of
//!   their column: alone, many values are deduplicated in parallel, while the accumulators of a
//!   fused aggregate meet in one partition.
//! - At most [`MAX_FILTERS`] filters fuse, each of which is evaluated on every row.
//!
//! An own filter is evaluated on the rows of the others, so it may not fail on any row, nor may an
//! argument of a function, which common subexpressions can lift below the function's filter,
//! unless every one of the aggregates evaluates it.

use std::collections::{BTreeSet, HashMap};

use datafusion::functions_aggregate::count::Count;
use datafusion::functions_aggregate::min_max::{Max, Min};
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{Column, DFSchema, Result, ScalarValue};
use datafusion_expr::expr::AggregateFunction;
use datafusion_expr::utils::{conjunction, split_conjunction};
use datafusion_expr::{
    Aggregate, Expr, ExprSchemable, Join, JoinType, LogicalPlan, LogicalPlanBuilder, Projection,
    Subquery,
};
use lakeserve_common_datafusion::logical_expr::unalias_all;
use lakeserve_function::infallible::cannot_fail;

use crate::deduplicate::{repeatable_scalar, same_fields};
use crate::materialized_cte::within;
use crate::scalar_subquery_window::same_scan;

/// The most different filters that the functions of a fused aggregate have.
const MAX_FILTERS: usize = 16;

/// The most distinct values of a column that a fused aggregate may count, sum or average.
const MAX_DISTINCT_VALUES: usize = 1 << 16;

/// The distinct values of a column of a plan, by the statistics of its table, if they count them.
pub type DistinctCount = fn(&LogicalPlan, &Column) -> Option<usize>;

/// Whether a session with these options has the rewrite.
pub type Enabled = fn(&ConfigOptions) -> bool;

/// The rewrite described in the module documentation.
#[derive(Debug, Default)]
pub struct FuseScalarAggregates {
    distinct_count: Option<DistinctCount>,
    enabled: Option<Enabled>,
}

impl FuseScalarAggregates {
    /// The rule for sessions whose options turn it off if not `enabled`, and whose tables have the
    /// statistics that `distinct_count` reads. Without them it leaves distinct aggregates apart.
    pub fn new(distinct_count: DistinctCount, enabled: Enabled) -> Self {
        Self {
            distinct_count: Some(distinct_count),
            enabled: Some(enabled),
        }
    }

    /// Whether statistics count few enough values of `arg`, a column of `input`.
    fn has_few_values(&self, arg: &Expr, input: &LogicalPlan) -> bool {
        let (Some(distinct_count), Expr::Column(column)) = (self.distinct_count, arg) else {
            return false;
        };
        distinct_count(input, column).is_some_and(|values| values <= MAX_DISTINCT_VALUES)
    }
}

impl OptimizerRule for FuseScalarAggregates {
    fn name(&self) -> &str {
        "fuse_scalar_aggregates"
    }

    /// The topmost of a tree of cross joins sees all the aggregates it joins.
    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::TopDown)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        if self
            .enabled
            .is_some_and(|enabled| !enabled(&config.options()))
        {
            return Ok(Transformed::no(plan));
        }
        let fused = match &plan {
            LogicalPlan::Join(join) if is_cross(join) => fuse_joined(self, &plan, config)?,
            LogicalPlan::Projection(projection) => fuse_subqueries(self, projection, config)?,
            _ => None,
        };
        Ok(match fused {
            Some(fused) if same_fields(plan.schema(), fused.schema()) => Transformed::yes(fused),
            _ => Transformed::no(plan),
        })
    }
}

fn is_cross(join: &Join) -> bool {
    join.join_type == JoinType::Inner && join.on.is_empty() && join.filter.is_none()
}

/// The inputs of the tree of cross joins `plan`, from left to right.
fn cross_joined<'a>(plan: &'a LogicalPlan, inputs: &mut Vec<&'a LogicalPlan>) {
    match plan {
        LogicalPlan::Join(join) if is_cross(join) => {
            cross_joined(&join.left, inputs);
            cross_joined(&join.right, inputs);
        }
        _ => inputs.push(plan),
    }
}

/// The cross joins `plan` with the aggregates among their inputs fused.
fn fuse_joined(
    rule: &FuseScalarAggregates,
    plan: &LogicalPlan,
    config: &dyn OptimizerConfig,
) -> Result<Option<LogicalPlan>> {
    let mut inputs = vec![];
    cross_joined(plan, &mut inputs);
    let Fusion { plans, mut values } = fuse(rule, &inputs, config)?;
    if plans.is_empty() {
        return Ok(None);
    }
    let mut exprs = vec![];
    let mut joined = plans;
    for (index, input) in inputs.into_iter().enumerate() {
        let fused = values.remove(&index);
        for (position, (qualifier, field)) in input.schema().iter().enumerate() {
            exprs.push(match &fused {
                Some(values) => values[position].clone().alias_qualified_with_metadata(
                    qualifier.cloned(),
                    field.name(),
                    Some(field.metadata().into()),
                ),
                None => Expr::Column(Column::from((qualifier, field))),
            });
        }
        if fused.is_none() {
            joined.push(input.clone());
        }
    }
    cross_join(joined)?
        .map(|input| LogicalPlanBuilder::from(input).project(exprs)?.build())
        .transpose()
}

/// `projection` with the uncorrelated scalar subqueries of its expressions that aggregate the same
/// rows read from one aggregate, cross joined to its input.
fn fuse_subqueries(
    rule: &FuseScalarAggregates,
    projection: &Projection,
    config: &dyn OptimizerConfig,
) -> Result<Option<LogicalPlan>> {
    let mut subqueries: Vec<&Subquery> = vec![];
    for expr in &projection.expr {
        expr.apply(|expr| {
            if let Expr::ScalarSubquery(subquery) = expr
                && subquery.outer_ref_columns.is_empty()
                && !subqueries.contains(&subquery)
            {
                subqueries.push(subquery);
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
    }
    if subqueries.len() < 2 {
        return Ok(None);
    }
    let inputs = subqueries
        .iter()
        .map(|subquery| subquery.subquery.as_ref())
        .collect::<Vec<_>>();
    let Fusion { plans, values } = fuse(rule, &inputs, config)?;
    if plans.is_empty() {
        return Ok(None);
    }
    let exprs = projection
        .expr
        .iter()
        .zip(projection.schema.iter())
        .map(|(expr, (qualifier, field))| {
            let replaced = expr.clone().transform_down(|expr| {
                let value = match &expr {
                    Expr::ScalarSubquery(subquery) => subqueries
                        .iter()
                        .position(|other| *other == subquery)
                        .and_then(|index| values.get(&index)?.first()),
                    _ => None,
                };
                Ok(match value {
                    Some(value) => Transformed::new(value.clone(), true, TreeNodeRecursion::Jump),
                    None => Transformed::no(expr),
                })
            })?;
            Ok(if replaced.transformed {
                unalias_all(&replaced.data)
                    .clone()
                    .alias_qualified_with_metadata(
                        qualifier.cloned(),
                        field.name(),
                        Some(field.metadata().into()),
                    )
            } else {
                replaced.data
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let mut joined = vec![projection.input.as_ref().clone()];
    joined.extend(plans);
    cross_join(joined)?
        .map(|input| LogicalPlanBuilder::from(input).project(exprs)?.build())
        .transpose()
}

fn cross_join(plans: Vec<LogicalPlan>) -> Result<Option<LogicalPlan>> {
    let mut plans = plans.into_iter();
    let Some(first) = plans.next() else {
        return Ok(None);
    };
    plans
        .try_fold(LogicalPlanBuilder::from(first), |left, right| {
            left.cross_join(right)
        })?
        .build()
        .map(Some)
}

/// The aggregates that take the place of some plans.
#[derive(Default)]
struct Fusion {
    plans: Vec<LogicalPlan>,
    /// The values of the output columns of each plan that is replaced, by its index, over the
    /// columns of `plans`.
    values: HashMap<usize, Vec<Expr>>,
}

/// Fuses the aggregates without groups among `inputs` that read the same rows.
fn fuse(
    rule: &FuseScalarAggregates,
    inputs: &[&LogicalPlan],
    config: &dyn OptimizerConfig,
) -> Result<Fusion> {
    let mut same: Vec<Vec<Member>> = vec![];
    for (index, input) in inputs.iter().enumerate() {
        let Some(mut member) = member(rule, index, input)? else {
            continue;
        };
        let mut place = None;
        for (position, members) in same.iter().enumerate() {
            if let Some(first) = members.first()
                && same_rows(first.rows, member.rows)?
            {
                place = Some((position, first.rows));
                break;
            }
        }
        match place {
            Some((position, rows)) => {
                member.read(rows)?;
                same[position].push(member);
            }
            None => {
                let rows = member.rows;
                member.read(rows)?;
                same.push(vec![member]);
            }
        }
    }
    let mut fusion = Fusion::default();
    for members in same {
        for members in alike(members) {
            fuse_members(members, config, &mut fusion)?;
        }
    }
    Ok(fusion)
}

/// An aggregate without groups, under projections of its values.
struct Member<'a> {
    /// The position of its plan among those to fuse.
    index: usize,
    /// The output columns of the plan, over the positions of `functions` as columns.
    outputs: Vec<Expr>,
    aggregate: &'a Aggregate,
    /// The functions of the aggregate, over the columns of `rows`.
    functions: Vec<AggregateFunction>,
    /// The aggregate's input below its filters.
    rows: &'a LogicalPlan,
    /// The conjuncts of those filters, over the columns of `rows`.
    conjuncts: Vec<Expr>,
}

impl<'a> Member<'a> {
    /// Reads `rows`, which are the same as its own (see [`same_rows`]).
    fn read(&mut self, rows: &'a LogicalPlan) -> Result<()> {
        let (from, to) = (self.rows.schema(), rows.schema());
        for conjunct in &mut self.conjuncts {
            *conjunct = translate(conjunct, from, to)?;
        }
        for function in &mut self.functions {
            for arg in &mut function.params.args {
                *arg = translate(arg, from, to)?;
            }
        }
        self.rows = rows;
        Ok(())
    }

    /// The conjuncts of its filters that are not `shared`.
    fn own(&self, shared: &[Expr]) -> Vec<Expr> {
        let mut own: Vec<Expr> = vec![];
        for conjunct in &self.conjuncts {
            if !shared.contains(conjunct) && !own.contains(conjunct) {
                own.push(conjunct.clone());
            }
        }
        own
    }

    /// Whether the statistics of its table may answer it.
    fn is_metadata(&self) -> bool {
        fn is_table(plan: &LogicalPlan) -> bool {
            match plan {
                LogicalPlan::TableScan(_) => true,
                LogicalPlan::SubqueryAlias(alias) => is_table(&alias.input),
                LogicalPlan::Projection(projection) => is_table(&projection.input),
                _ => false,
            }
        }
        self.conjuncts.is_empty()
            && is_table(self.rows)
            && self.functions.iter().all(|function| {
                let function = function.func.inner();
                function.is::<Count>() || function.is::<Min>() || function.is::<Max>()
            })
    }
}

/// `plan` as an aggregate to fuse, if it is one.
fn member<'a>(
    rule: &FuseScalarAggregates,
    index: usize,
    plan: &'a LogicalPlan,
) -> Result<Option<Member<'a>>> {
    let Some((outputs, aggregate)) = one_row(plan)? else {
        return Ok(None);
    };
    let mut functions = vec![];
    for expr in &aggregate.aggr_expr {
        let Expr::AggregateFunction(function) = unalias_all(expr) else {
            return Ok(None);
        };
        let params = &function.params;
        let few_values = |arg| rule.has_few_values(arg, &aggregate.input);
        if (params.distinct && !params.args.iter().all(few_values))
            || params.filter.is_some()
            || !params.order_by.is_empty()
            || !params.args.iter().all(repeatable_scalar)
        {
            return Ok(None);
        }
        functions.push(function.clone());
    }
    let mut rows = aggregate.input.as_ref();
    let mut conjuncts = vec![];
    while let LogicalPlan::Filter(filter) = rows {
        conjuncts.extend(split_conjunction(&filter.predicate).into_iter().cloned());
        rows = &filter.input;
    }
    if !conjuncts.iter().all(repeatable_scalar) {
        return Ok(None);
    }
    let member = Member {
        index,
        outputs,
        aggregate,
        functions,
        rows,
        conjuncts,
    };
    Ok((!member.is_metadata()).then_some(member))
}

/// The aggregate without groups that `plan` projects, and the output columns of `plan` over the
/// columns of the aggregate.
fn one_row(plan: &LogicalPlan) -> Result<Option<(Vec<Expr>, &Aggregate)>> {
    match plan {
        LogicalPlan::Aggregate(aggregate) if aggregate.group_expr.is_empty() => {
            let columns = aggregate.schema.columns();
            Ok(Some((
                columns.into_iter().map(Expr::Column).collect(),
                aggregate,
            )))
        }
        LogicalPlan::SubqueryAlias(alias) => one_row(&alias.input),
        LogicalPlan::Projection(projection) if projection.expr.iter().all(repeatable_scalar) => {
            let Some((values, aggregate)) = one_row(&projection.input)? else {
                return Ok(None);
            };
            let outputs = projection
                .expr
                .iter()
                .map(|expr| {
                    replace_columns(unalias_all(expr), projection.input.schema(), |index| {
                        values[index].clone()
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            Ok(Some((outputs, aggregate)))
        }
        _ => Ok(None),
    }
}

/// `expr` with each column, one of `schema`, replaced by what `value` has for its position.
fn replace_columns(expr: &Expr, schema: &DFSchema, value: impl Fn(usize) -> Expr) -> Result<Expr> {
    expr.clone()
        .transform_up(|expr| {
            Ok(match &expr {
                Expr::Column(column) => Transformed::yes(value(schema.index_of_column(column)?)),
                _ => Transformed::no(expr),
            })
        })
        .map(|replaced| replaced.data)
}

/// `expr` over the columns of `from` as an expression over the columns of `to` at their positions.
fn translate(expr: &Expr, from: &DFSchema, to: &DFSchema) -> Result<Expr> {
    replace_columns(expr, from, |index| {
        Expr::Column(Column::from(to.qualified_field(index)))
    })
}

/// Whether `a` and `b` return the same rows, column by column, whatever the columns' names.
fn same_rows(a: &LogicalPlan, b: &LogicalPlan) -> Result<bool> {
    // Whether `b`, over the columns of `from`, is `a` over those of `to`.
    let same = |a: &Expr, b: &Expr, from: &DFSchema, to: &DFSchema| -> Result<bool> {
        let (a, b) = (unalias_all(a), unalias_all(b));
        Ok(repeatable_scalar(a) && translate(a, to, to)? == translate(b, from, to)?)
    };
    Ok(match (a, b) {
        (LogicalPlan::TableScan(a), LogicalPlan::TableScan(b)) => {
            same_scan(a, b) && a.filters.iter().all(repeatable_scalar)
        }
        (LogicalPlan::SubqueryAlias(a), LogicalPlan::SubqueryAlias(b)) => {
            same_rows(&a.input, &b.input)?
        }
        (LogicalPlan::Projection(a), LogicalPlan::Projection(b)) => {
            if a.expr.len() != b.expr.len() || !same_rows(&a.input, &b.input)? {
                return Ok(false);
            }
            let (from, to) = (b.input.schema(), a.input.schema());
            for (a, b) in a.expr.iter().zip(&b.expr) {
                if !same(a, b, from, to)? {
                    return Ok(false);
                }
            }
            true
        }
        (LogicalPlan::Filter(a), LogicalPlan::Filter(b)) => {
            same_rows(&a.input, &b.input)?
                && same(
                    &a.predicate,
                    &b.predicate,
                    b.input.schema(),
                    a.input.schema(),
                )?
        }
        (LogicalPlan::Join(a), LogicalPlan::Join(b)) => {
            if a.join_type != b.join_type
                || a.null_equality != b.null_equality
                || a.null_aware != b.null_aware
                || a.null_aware_value_keys != b.null_aware_value_keys
                || a.on.len() != b.on.len()
                || !same_rows(&a.left, &b.left)?
                || !same_rows(&a.right, &b.right)?
            {
                return Ok(false);
            }
            for ((al, ar), (bl, br)) in a.on.iter().zip(&b.on) {
                if !same(al, bl, b.left.schema(), a.left.schema())?
                    || !same(ar, br, b.right.schema(), a.right.schema())?
                {
                    return Ok(false);
                }
            }
            match (&a.filter, &b.filter) {
                (None, None) => true,
                (Some(af), Some(bf)) => {
                    let from = b.left.schema().join(b.right.schema())?;
                    let to = a.left.schema().join(a.right.schema())?;
                    same(af, bf, &from, &to)?
                }
                _ => false,
            }
        }
        _ => false,
    })
}

/// The conjuncts that the filters of all `members` have.
fn shared(members: &[Member]) -> Vec<Expr> {
    let Some((first, others)) = members.split_first() else {
        return vec![];
    };
    let mut shared: Vec<Expr> = vec![];
    for conjunct in &first.conjuncts {
        if !shared.contains(conjunct)
            && others
                .iter()
                .all(|member| member.conjuncts.contains(conjunct))
        {
            shared.push(conjunct.clone());
        }
    }
    shared
}

/// The groups of `members`, which read the same rows, that pay to fuse: whose own filters read the
/// same columns, and are few enough.
fn alike(members: Vec<Member>) -> Vec<Vec<Member>> {
    struct Group<'a> {
        columns: BTreeSet<Column>,
        filters: Vec<Vec<Expr>>,
        members: Vec<Member<'a>>,
    }
    let shared = shared(&members);
    let mut groups: Vec<Group> = vec![];
    for member in members {
        let own = member.own(&shared);
        let columns = own
            .iter()
            .flat_map(Expr::column_refs)
            .cloned()
            .collect::<BTreeSet<_>>();
        let group = groups.iter_mut().find(|group| {
            group.columns == columns
                && (group.filters.len() < MAX_FILTERS || group.filters.contains(&own))
        });
        match group {
            Some(group) => {
                if !group.filters.contains(&own) {
                    group.filters.push(own);
                }
                group.members.push(member);
            }
            None => groups.push(Group {
                columns,
                filters: vec![own],
                members: vec![member],
            }),
        }
    }
    groups.into_iter().map(|group| group.members).collect()
}

/// Whether evaluating `expr` cannot fail on any row on which its parts that are `evaluated` do not:
/// those may be below a cast of one function's argument, as `avg` casts an integer.
fn cannot_fail_beyond(expr: &Expr, evaluated: &impl Fn(&Expr) -> bool, schema: &DFSchema) -> bool {
    expr.clone()
        .transform_down(|expr| {
            if !evaluated(&expr) {
                return Ok(Transformed::no(expr));
            }
            let value = ScalarValue::try_from(&expr.get_type(schema)?)?;
            Ok(Transformed::new(
                Expr::Literal(value, None),
                true,
                TreeNodeRecursion::Jump,
            ))
        })
        .is_ok_and(|expr| cannot_fail(&expr.data, schema))
}

/// Those of `members` that can be evaluated on the rows of all: whose own filters cannot fail, nor
/// their functions' arguments, unless every member evaluates them.
fn evaluable(members: Vec<Member>) -> Vec<Member> {
    let shared = shared(&members);
    let everywhere = |arg: &Expr| {
        members.iter().all(|member| {
            member
                .functions
                .iter()
                .any(|function| function.params.args.contains(arg))
        })
    };
    let kept = members
        .iter()
        .map(|member| {
            let schema = member.rows.schema();
            member
                .own(&shared)
                .iter()
                .all(|conjunct| cannot_fail(conjunct, schema))
                && member
                    .functions
                    .iter()
                    .flat_map(|function| &function.params.args)
                    .all(|arg| cannot_fail_beyond(arg, &everywhere, schema))
        })
        .collect::<Vec<_>>();
    members
        .into_iter()
        .zip(kept)
        .filter_map(|(member, kept)| kept.then_some(member))
        .collect()
}

/// Adds the aggregate of all that `members` compute to `fusion`, if they are several.
fn fuse_members(
    members: Vec<Member>,
    config: &dyn OptimizerConfig,
    fusion: &mut Fusion,
) -> Result<()> {
    let members = evaluable(members);
    let Some(first) = members.first() else {
        return Ok(());
    };
    if members.len() < 2 {
        return Ok(());
    }
    let mut conjuncts = shared(&members);
    let filters = members
        .iter()
        .map(|member| member.own(&conjuncts))
        .collect::<Vec<_>>();
    // Without own filters the members read the shared rows alike.
    if filters.iter().any(|own| !own.is_empty()) {
        let Some(within) = within(&filters) else {
            return Ok(());
        };
        conjuncts.push(within);
    }
    let mut functions: Vec<Expr> = vec![];
    let mut positions = vec![];
    for (member, own) in members.iter().zip(filters) {
        let own = conjunction(own).map(Box::new);
        let mut of_member = vec![];
        for function in &member.functions {
            let mut function = function.clone();
            function.params.filter = own.clone();
            let function = Expr::AggregateFunction(function);
            let position = functions.iter().position(|other| *other == function);
            of_member.push(position.unwrap_or(functions.len()));
            if position.is_none() {
                functions.push(function);
            }
        }
        positions.push(of_member);
    }
    let mut input = LogicalPlanBuilder::from(first.rows.clone());
    if let Some(predicate) = conjunction(conjuncts) {
        input = input.filter(predicate)?;
    }
    let aggregate = input.aggregate(Vec::<Expr>::new(), functions)?.build()?;
    // Two fused aggregates may compute the same function, and their columns be joined.
    let name = config.alias_generator().next("__fused");
    let columns = aggregate
        .schema()
        .columns()
        .into_iter()
        .enumerate()
        .map(|(index, column)| Expr::Column(column).alias(format!("{name}_{index}")))
        .collect::<Vec<_>>();
    let fused = LogicalPlanBuilder::from(aggregate)
        .project(columns)?
        .build()?;
    let columns = fused.schema().columns();
    for (member, positions) in members.iter().zip(positions) {
        let values = member
            .outputs
            .iter()
            .map(|output| {
                replace_columns(output, &member.aggregate.schema, |index| {
                    Expr::Column(columns[positions[index]].clone())
                })
            })
            .collect::<Result<Vec<_>>>()?;
        fusion.values.insert(member.index, values);
    }
    fusion.plans.push(fused);
    Ok(())
}

#[cfg(test)]
mod tests;
