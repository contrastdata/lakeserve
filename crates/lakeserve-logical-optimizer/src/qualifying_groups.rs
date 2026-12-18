//! Reuse the sums that qualify keys for a join.
//!
//! ```sql
//! SELECT d.name, SUM(f.qty) FROM d JOIN f ON d.id = f.id
//! WHERE d.id IN (SELECT id FROM f GROUP BY id HAVING SUM(qty) > 100)
//! GROUP BY d.name
//! ```
//!
//! Join d directly to the qualifying groups. Every match contributes the whole
//! subtotal because nothing else tests individual fact rows. Keep an aggregate
//! above the join since several matches can contribute to the same output group.
//! Ordinary equality rejects null keys just as the positive IN filter does.

use std::sync::Arc;

use arrow::datatypes::DataType;
use datafusion::functions_aggregate::sum::Sum;
use datafusion::optimizer::aggregate_state::AggregateMerge;
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use datafusion_common::tree_node::Transformed;
use datafusion_common::{Column, ExprSchema, NullEquality, Result};
use datafusion_expr::utils::{conjunction, split_conjunction};
use datafusion_expr::{
    Aggregate, AggregateUDF, Expr, Filter, Join, JoinType, LogicalPlan, LogicalPlanBuilder,
    Operator, ScalarUDF,
};
use lakeserve_function::scalar::struct_function::StructFunction;

use crate::scalar_subquery_window::{base_relation, column_projection, same_scan};

#[derive(Debug)]
pub(super) struct ReuseQualifyingGroups;

impl OptimizerRule for ReuseQualifyingGroups {
    fn name(&self) -> &str {
        "reuse_qualifying_groups"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        if let LogicalPlan::Aggregate(outer) = &plan
            && let Some(replacement) = reuse(outer)
            && replacement.schema() == plan.schema()
        {
            return Ok(Transformed::yes(replacement));
        }
        Ok(Transformed::no(plan))
    }
}

fn sum_column(aggregate: &Aggregate) -> Option<&Column> {
    let [Expr::AggregateFunction(sum)] = aggregate.aggr_expr.as_slice() else {
        return None;
    };
    let params = &sum.params;
    let [Expr::Column(column)] = params.args.as_slice() else {
        return None;
    };
    (sum.func.inner().is::<Sum>()
        && !params.distinct
        && params.order_by.is_empty()
        && params.filter.is_none()
        && params.null_treatment.is_none())
    .then_some(column)
}

fn equality(expr: &Expr) -> Option<(&Column, &Column)> {
    let Expr::BinaryExpr(binary) = expr else {
        return None;
    };
    let (Expr::Column(left), Expr::Column(right)) = (&*binary.left, &*binary.right) else {
        return None;
    };
    (binary.op == Operator::Eq).then_some((left, right))
}

/// The fact column grouped and returned by the subquery, provided that it
/// computes the same sum over the same rows as the outer query.
fn matching_key(having: &Filter, fact: &LogicalPlan, value: &Column) -> Option<Column> {
    let LogicalPlan::Aggregate(inner) = having.input.as_ref() else {
        return None;
    };
    let [Expr::Column(inner_key)] = inner.group_expr.as_slice() else {
        return None;
    };
    let (source, positions) = base_relation(&inner.input)?;
    if !source.filters.is_empty()
        || source.fetch.is_some()
        || source.source.get_logical_plan().is_some()
    {
        return None;
    }

    // Resolve both aliases back to their source positions. Matching field names
    // alone does not establish that the quantities or the keys are the same.
    let (scan, fact_positions) = base_relation(fact)?;
    if !same_scan(source, scan) {
        return None;
    }
    let columns = fact.schema().columns();
    let map = |column: &Column| {
        let index = inner.input.schema().index_of_column(column).ok()?;
        let position = positions.get(index)?;
        columns.get(fact_positions.iter().position(|p| p == position)?)
    };
    let key = map(inner_key)?;
    if map(sum_column(inner)?)? != value || key == value {
        return None;
    }
    Some(key.clone())
}

/// Require an ordinary equality binding the IN expression to the fact key.
/// Reject any other access to the fact rows, including through the ON clause.
fn check_bindings(
    join: &Join,
    dim: &[Column],
    groups: &[Expr],
    rest: &[&Expr],
    probe: &Column,
    key: &Column,
) -> Option<()> {
    if !groups
        .iter()
        .all(|e| matches!(e, Expr::Column(c) if dim.contains(c)))
    {
        return None;
    }
    let mut bound = false;
    for expr in rest
        .iter()
        .copied()
        .chain(join.filter.iter().flat_map(split_conjunction))
    {
        let (a, b) = equality(expr)?;
        bound |= (a == probe && b == key) || (a == key && b == probe);
        if [a, b].iter().any(|c| *c != key && !dim.contains(c)) {
            return None;
        }
    }
    for (left, right) in &join.on {
        let (Expr::Column(a), Expr::Column(b)) = (left, right) else {
            return None;
        };
        if !((a == probe && b == key) || (a == key && b == probe)) {
            return None;
        }
        bound = true;
    }
    bound.then_some(())
}

fn reuse(outer: &Aggregate) -> Option<LogicalPlan> {
    let LogicalPlan::Filter(filter) = outer.input.as_ref() else {
        return None;
    };
    let LogicalPlan::Join(join) = filter.input.as_ref() else {
        return None;
    };
    if join.join_type != JoinType::Inner
        || join.null_aware
        || join.null_equality != NullEquality::NullEqualsNothing
    {
        return None;
    }
    let value = sum_column(outer)?;
    let (membership, rest): (Vec<_>, Vec<_>) = split_conjunction(&filter.predicate)
        .into_iter()
        .partition(|e| matches!(e, Expr::InSubquery(_)));
    let [Expr::InSubquery(query)] = membership.as_slice() else {
        return None;
    };
    let Expr::Column(probe) = &*query.expr else {
        return None;
    };
    if query.negated || !query.subquery.outer_ref_columns.is_empty() {
        return None;
    }
    let (groups @ LogicalPlan::Filter(having), projection) =
        column_projection(&query.subquery.subquery)?
    else {
        return None;
    };
    if projection != [0] || having.predicate.is_volatile() || having.predicate.contains_outer() {
        return None;
    }
    let (fact, dimension) = if join.right.schema().has_column(value) {
        (&join.right, &join.left)
    } else {
        (&join.left, &join.right)
    };
    let key = &matching_key(having, fact, value)?;
    let dim = dimension.schema().columns();
    if !dim.contains(probe) {
        return None;
    }
    check_bindings(join, &dim, &outer.group_expr, &rest, probe, key)?;
    let key_type = fact.schema().data_type(key).ok()?;
    if !key_type.is_integer() || dimension.schema().data_type(probe).ok()? != key_type {
        return None;
    }
    let field = fact.schema().field_from_column(value).ok()?;
    if !matches!(
        field.data_type(),
        DataType::Int64 | DataType::UInt64 | DataType::Decimal128(..)
    ) {
        return None;
    }
    let group_columns = groups.schema().columns();
    let project = |i: usize, c: &Column| {
        Expr::Column(group_columns[i].clone()).alias_qualified(c.relation.clone(), c.name.clone())
    };
    let grouped = Arc::new(
        LogicalPlanBuilder::from(groups.clone())
            .project([project(0, key), project(1, value)])
            .ok()?
            .build()
            .ok()?,
    );
    let (left, right) = if Arc::ptr_eq(fact, &join.right) {
        (Arc::clone(dimension), grouped)
    } else {
        (grouped, Arc::clone(dimension))
    };
    let joined = Join::try_new(
        left,
        right,
        join.on.clone(),
        join.filter.clone(),
        join.join_type,
        join.join_constraint,
        join.null_equality,
        false,
    )
    .ok()?;
    let mut input = LogicalPlanBuilder::from(LogicalPlan::Join(joined));
    if let Some(predicate) = conjunction(rest.into_iter().cloned()) {
        input = input.filter(predicate).ok()?;
    }

    // A nondistinct SUM's state is its nullable result. Merge those states
    // using the original input field so decimal precision widens exactly once.
    let state = ScalarUDF::from(StructFunction::new(vec!["sum".into()]))
        .call(vec![Expr::Column(value.clone())]);
    let merge = AggregateUDF::from(AggregateMerge::new(
        datafusion::functions_aggregate::sum::sum_udaf(),
        vec![Arc::clone(field)],
    ));
    let name = outer.schema.field(outer.group_expr.len()).name();
    input
        .aggregate(
            outer.group_expr.clone(),
            [merge.call(vec![state]).alias(name)],
        )
        .ok()?
        .build()
        .ok()
}
