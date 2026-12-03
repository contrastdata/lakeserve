//! A semi join that asks whether a group has a row unlike its extreme becomes a comparison of
//! the group's two extremes:
//!
//! ```sql
//! SELECT g.k, g.lo FROM (SELECT k, MIN(v) AS lo FROM t GROUP BY k) g
//! WHERE EXISTS (SELECT 1 FROM t r WHERE r.k = g.k AND r.v <> g.lo)
//! -- becomes
//! SELECT k, lo FROM (SELECT k, MIN(v) AS lo, MAX(v) AS hi FROM t GROUP BY k)
//! WHERE lo <> hi AND k IS NOT NULL
//! ```
//!
//! A group has a non-null value unequal to its minimum exactly when its minimum and maximum
//! differ (and symmetrically for `MAX`); null values match neither side, and a group of only
//! nulls has a null minimum and is dropped by both. Both sides must read the same scan,
//! without filters or a limit, be joined on every grouping key, and compare the same column,
//! which must be an integer so that equality is exact. Null keys never match unless the join treats nulls as
//! equal, hence the key test. There is no cost gate: the rewrite reads the table once and
//! removes the join.

use std::sync::Arc;

use datafusion::functions_aggregate::min_max::{Max, Min, max, min};
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use datafusion_common::tree_node::{Transformed, TreeNode};
use datafusion_common::{Column, NullEquality, Result};
use datafusion_expr::{Aggregate, Expr, Join, JoinType, LogicalPlan, LogicalPlanBuilder, Operator};

use crate::scalar_subquery_window::{base_relation, column_projection, same_scan};

/// The rewrite described in the module documentation.
#[derive(Debug)]
pub struct ExtremaMembership;

impl OptimizerRule for ExtremaMembership {
    fn name(&self) -> &str {
        "extrema_membership"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        let LogicalPlan::Join(join) = &plan else {
            return Ok(Transformed::no(plan));
        };
        let Some((aggregate, existing, other)) = opposite_extreme(join) else {
            return Ok(Transformed::no(plan));
        };
        let alias = config.alias_generator().next("__group_extreme");
        if aggregate.schema.has_column_with_unqualified_name(&alias) {
            return Ok(Transformed::no(plan));
        }
        let mut aggs = aggregate.aggr_expr.clone();
        aggs.push(other.alias(&alias));
        let fields = aggregate.schema.columns();
        let mut predicate =
            Expr::Column(fields[existing].clone()).not_eq(Expr::Column(Column::from_name(&alias)));
        if join.null_equality == NullEquality::NullEqualsNothing {
            for key in &fields[..aggregate.group_expr.len()] {
                predicate = predicate.and(Expr::Column(key.clone()).is_not_null());
            }
        }
        let filtered = LogicalPlanBuilder::from(Arc::clone(&aggregate.input))
            .aggregate(aggregate.group_expr.clone(), aggs)?
            .filter(predicate)?
            .project(fields.into_iter().map(Expr::Column))?
            .build()?;
        if filtered.schema() != &aggregate.schema {
            return Ok(Transformed::no(plan));
        }
        let rewritten = join.left.as_ref().clone().transform_down(|node| {
            if matches!(&node, LogicalPlan::Aggregate(a) if a == aggregate) {
                Ok(Transformed::new(
                    filtered.clone(),
                    true,
                    datafusion_common::tree_node::TreeNodeRecursion::Jump,
                ))
            } else {
                Ok(Transformed::no(node))
            }
        })?;
        Ok(Transformed::yes(rewritten.data))
    }
}

fn index(plan: &LogicalPlan, expr: &Expr) -> Option<usize> {
    let Expr::Column(column) = expr else {
        return None;
    };
    plan.schema().index_of_column(column).ok()
}

fn opposite_extreme(join: &Join) -> Option<(&Aggregate, usize, Expr)> {
    if join.join_type != JoinType::LeftSemi || join.null_aware {
        return None;
    }
    let (left, left_columns) = column_projection(&join.left)?;
    let LogicalPlan::Aggregate(aggregate) = left else {
        return None;
    };
    let (group_scan, inputs) = base_relation(&aggregate.input)?;
    let (scan, right_columns) = base_relation(&join.right)?;
    if !same_scan(group_scan, scan) || scan.fetch.is_some() || !scan.filters.is_empty() {
        return None;
    }
    let keys = &aggregate.group_expr;
    if keys.is_empty() || keys.len() != join.on.len() {
        return None;
    }
    let mut bound = vec![false; keys.len()];
    for (left, right) in &join.on {
        let group = *left_columns.get(index(&join.left, left)?)?;
        let input = index(&aggregate.input, keys.get(group)?)?;
        if inputs.get(input)? != right_columns.get(index(&join.right, right)?)? {
            return None;
        }
        bound[group] = true;
    }
    if !bound.into_iter().all(|v| v) {
        return None;
    }
    let Expr::BinaryExpr(ne) = join.filter.as_ref()? else {
        return None;
    };
    if ne.op != Operator::NotEq {
        return None;
    }
    let (left, right) = [(&ne.left, &ne.right), (&ne.right, &ne.left)]
        .into_iter()
        .find_map(|(l, r)| Some((index(&join.left, l)?, index(&join.right, r)?)))?;
    let existing = *left_columns.get(left)?;
    let mut expr = aggregate.aggr_expr.get(existing.checked_sub(keys.len())?)?;
    while let Expr::Alias(a) = expr {
        expr = &a.expr;
    }
    let Expr::AggregateFunction(fun) = expr else {
        return None;
    };
    let [arg] = fun.params.args.as_slice() else {
        return None;
    };
    let input = index(&aggregate.input, arg)?;
    if inputs.get(input)? != right_columns.get(right)?
        || !aggregate
            .input
            .schema()
            .field(input)
            .data_type()
            .is_integer()
        || fun.params.filter.is_some()
        || !fun.params.order_by.is_empty()
        || fun.params.null_treatment.is_some()
    {
        return None;
    }
    let opposite = if fun.func.inner().is::<Min>() {
        max(arg.clone())
    } else if fun.func.inner().is::<Max>() {
        min(arg.clone())
    } else {
        return None;
    };
    Some((aggregate, existing, opposite))
}

#[cfg(test)]
mod tests {
    use arrow::array::{ArrayRef, Int32Array, RecordBatch};
    use arrow::util::pretty::pretty_format_batches;
    use datafusion::datasource::{MemTable, provider_as_source};
    use datafusion::optimizer::OptimizerContext;
    use datafusion::prelude::{SessionContext, col};
    use datafusion_expr::TableSource;

    use super::*;

    fn source() -> Result<Arc<dyn TableSource>> {
        let ints = |values| Arc::new(Int32Array::from(values)) as ArrayRef;
        let batch = RecordBatch::try_from_iter([
            (
                "k",
                ints(vec![
                    Some(1),
                    Some(1),
                    Some(2),
                    Some(2),
                    None,
                    None,
                    Some(3),
                ]),
            ),
            (
                "v",
                ints(vec![
                    Some(2),
                    Some(8),
                    None,
                    Some(2),
                    Some(1),
                    Some(8),
                    None,
                ]),
            ),
        ])?;
        Ok(provider_as_source(Arc::new(MemTable::try_new(
            batch.schema(),
            vec![vec![batch]],
        )?)))
    }

    fn joined(
        left: Arc<dyn TableSource>,
        right: Arc<dyn TableSource>,
        extreme: Expr,
        nulls: NullEquality,
    ) -> Result<LogicalPlan> {
        let grouped = LogicalPlanBuilder::scan("events", left, None)?
            .aggregate(vec![col("k")], vec![extreme])?
            .project(vec![col("k"), col("lo").alias("sql_alias").alias("chosen")])?
            .alias("g")?;
        let rows = LogicalPlanBuilder::scan("events", right, None)?
            .alias("r")?
            .build()?;
        grouped
            .join_detailed(
                rows,
                JoinType::LeftSemi,
                (vec!["g.k"], vec!["r.k"]),
                Some(col("g.chosen").not_eq(col("r.v"))),
                nulls,
            )?
            .build()
    }

    #[tokio::test]
    async fn propagates_only_groups_with_different_nonnull_values() -> Result<()> {
        let table = source()?;
        for nulls in [
            NullEquality::NullEqualsNothing,
            NullEquality::NullEqualsNull,
        ] {
            for function in [min as fn(Expr) -> Expr, max] {
                let plan = joined(
                    Arc::clone(&table),
                    Arc::clone(&table),
                    function(col("v")).alias("lo"),
                    nulls,
                )?;
                let rewrite = ExtremaMembership.rewrite(plan.clone(), &OptimizerContext::new())?;
                assert!(rewrite.transformed);
                let ctx = SessionContext::new();
                let mut outputs = vec![];
                for plan in [plan, rewrite.data] {
                    let batches = ctx
                        .execute_logical_plan(plan)
                        .await?
                        .sort(vec![col("k").sort(true, true)])?
                        .collect()
                        .await?;
                    outputs.push(pretty_format_batches(&batches)?.to_string());
                }
                assert_eq!(outputs[0], outputs[1]);
            }
        }
        let different = joined(
            table,
            source()?,
            min(col("v")).alias("lo"),
            NullEquality::NullEqualsNothing,
        )?;
        assert!(
            !ExtremaMembership
                .rewrite(different, &OptimizerContext::new())?
                .transformed
        );
        Ok(())
    }
}
