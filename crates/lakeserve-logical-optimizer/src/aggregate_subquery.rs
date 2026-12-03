use std::sync::Arc;

use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{Column, Result};
use datafusion_expr::expr::{AggregateFunction, Sort};
use datafusion_expr::expr_rewriter::NamePreserver;
use datafusion_expr::{Aggregate, Expr, LogicalPlan, LogicalPlanBuilder};

/// Evaluate the correlated scalar subqueries in the arguments, filters and orderings
/// of aggregate functions in a projection below the aggregation. Those expressions
/// are evaluated per input row, and `ScalarSubqueryToJoin` decorrelates a projection's
/// subqueries into joins but not an aggregation's.
#[derive(Debug)]
pub struct ProjectAggregateSubqueries;

impl OptimizerRule for ProjectAggregateSubqueries {
    fn name(&self) -> &str {
        "project_aggregate_subqueries"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::TopDown)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        let LogicalPlan::Aggregate(aggregate) = plan else {
            return Ok(Transformed::no(plan));
        };
        if !aggregate
            .aggr_expr
            .iter()
            .any(has_correlated_scalar_subquery)
        {
            return Ok(Transformed::no(LogicalPlan::Aggregate(aggregate)));
        }
        let names = NamePreserver::new_for_projection();
        let mut inputs: Vec<Expr> = aggregate
            .input
            .schema()
            .columns()
            .into_iter()
            .map(Expr::Column)
            .collect();
        let mut project = |expr: Expr| -> Expr {
            if !has_correlated_scalar_subquery(&expr) {
                return expr;
            }
            let name = config.alias_generator().next("__lakeserve_aggregate_input");
            inputs.push(expr.alias(&name));
            Expr::Column(Column::new_unqualified(name))
        };
        let aggr_expr = aggregate
            .aggr_expr
            .into_iter()
            .map(|expr| {
                let name = names.save(&expr);
                expr.transform_down(|expr| {
                    let Expr::AggregateFunction(AggregateFunction { func, mut params }) = expr
                    else {
                        return Ok(Transformed::no(expr));
                    };
                    params.args = params.args.into_iter().map(&mut project).collect();
                    params.filter = params.filter.map(|filter| Box::new(project(*filter)));
                    params.order_by = params
                        .order_by
                        .into_iter()
                        .map(|sort| Sort {
                            expr: project(sort.expr),
                            ..sort
                        })
                        .collect();
                    Ok(Transformed::new(
                        Expr::AggregateFunction(AggregateFunction { func, params }),
                        true,
                        TreeNodeRecursion::Jump,
                    ))
                })
                .map(|result| name.restore(result.data))
            })
            .collect::<Result<Vec<_>>>()?;
        let input = LogicalPlanBuilder::from(Arc::unwrap_or_clone(aggregate.input))
            .project(inputs)?
            .build()?;
        Ok(Transformed::yes(LogicalPlan::Aggregate(
            Aggregate::try_new(Arc::new(input), aggregate.group_expr, aggr_expr)?,
        )))
    }
}

fn has_correlated_scalar_subquery(expr: &Expr) -> bool {
    expr.exists(|expr| {
        Ok(matches!(
            expr,
            Expr::ScalarSubquery(subquery) if !subquery.outer_ref_columns.is_empty()
        ))
    })
    .unwrap_or(false)
}
