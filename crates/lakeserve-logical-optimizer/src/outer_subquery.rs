use std::sync::Arc;

use arrow::datatypes::Field;
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{Column, DFSchema, Result};
use datafusion_expr::expr_rewriter::NamePreserver;
use datafusion_expr::logical_plan::Subquery;
use datafusion_expr::{Expr, LogicalPlan, LogicalPlanBuilder};

/// Evaluate a scalar subquery that refers only to the query enclosing its own enclosing
/// subquery in that query instead, below the node that holds the enclosing subquery.
/// Decorrelation joins a subquery with the query directly enclosing it, so it cannot
/// decorrelate a reference two queries up; in the enclosing query the scalar subquery is
/// an ordinary correlated subquery, and the enclosing subquery refers to its value.
#[derive(Debug)]
pub struct HoistOuterSubqueries;

impl OptimizerRule for HoistOuterSubqueries {
    fn name(&self) -> &str {
        "hoist_outer_subqueries"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::TopDown)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        let input = match &plan {
            LogicalPlan::Filter(filter) => Arc::clone(&filter.input),
            LogicalPlan::Projection(projection) => Arc::clone(&projection.input),
            _ => return Ok(Transformed::no(plan)),
        };
        let mut hoisted = vec![];
        let names = NamePreserver::new(&plan);
        let rewritten = plan.map_expressions(|expr| {
            let name = names.save(&expr);
            expr.transform_down(|expr| {
                let mut subquery = match &expr {
                    Expr::ScalarSubquery(subquery) => subquery.clone(),
                    Expr::Exists(exists) => exists.subquery.clone(),
                    Expr::InSubquery(in_subquery) => in_subquery.subquery.clone(),
                    _ => return Ok(Transformed::no(expr)),
                };
                let plan = Arc::unwrap_or_clone(subquery.subquery)
                    .transform_down(|node| hoist(node, input.schema(), &mut hoisted, config))?
                    .data;
                subquery = Subquery {
                    outer_ref_columns: plan.all_out_ref_exprs(),
                    subquery: Arc::new(plan),
                    spans: subquery.spans,
                };
                let expr = match expr {
                    Expr::ScalarSubquery(_) => Expr::ScalarSubquery(subquery),
                    Expr::Exists(mut exists) => {
                        exists.subquery = subquery;
                        Expr::Exists(exists)
                    }
                    Expr::InSubquery(mut in_subquery) => {
                        in_subquery.subquery = subquery;
                        Expr::InSubquery(in_subquery)
                    }
                    expr => expr,
                };
                Ok(Transformed::new(expr, true, TreeNodeRecursion::Jump))
            })
            .map(|result| result.update_data(|expr| name.restore(expr)))
        })?;
        if hoisted.is_empty() {
            return Ok(Transformed::no(rewritten.data));
        }
        let mut columns: Vec<Expr> = input
            .schema()
            .columns()
            .into_iter()
            .map(Expr::Column)
            .collect();
        let output = columns.clone();
        columns.extend(hoisted);
        let input = LogicalPlanBuilder::from(Arc::unwrap_or_clone(input))
            .project(columns)?
            .build()?;
        let plan = rewritten.data;
        let plan = plan.with_new_exprs(plan.expressions(), vec![input])?;
        let plan = match plan {
            LogicalPlan::Filter(_) => LogicalPlanBuilder::from(plan).project(output)?.build()?,
            plan => plan,
        };
        Ok(Transformed::yes(plan))
    }
}

/// Move the scalar subqueries of a node of an enclosing subquery that refer only to
/// `outer`, the schema of the query that encloses the subquery, into `hoisted`, and
/// refer to their values as outer columns instead.
fn hoist(
    node: LogicalPlan,
    outer: &DFSchema,
    hoisted: &mut Vec<Expr>,
    config: &dyn OptimizerConfig,
) -> Result<Transformed<LogicalPlan>> {
    let local = node
        .inputs()
        .iter()
        .map(|input| Arc::clone(input.schema()))
        .collect::<Vec<_>>();
    let refers_outer_only = |subquery: &Subquery| {
        !subquery.outer_ref_columns.is_empty()
            && subquery.outer_ref_columns.iter().all(|expr| {
                matches!(expr, Expr::OuterReferenceColumn(_, column)
                    if outer.has_column(column)
                        && !local.iter().any(|schema| schema.has_column(column)))
            })
    };
    let names = NamePreserver::new(&node);
    node.map_expressions(|expr| {
        let name = names.save(&expr);
        expr.transform_down(|expr| match expr {
            Expr::ScalarSubquery(subquery) if refers_outer_only(&subquery) => {
                let alias = config.alias_generator().next("__lakeserve_outer_subquery");
                let field = subquery.subquery.schema().field(0);
                let field = Arc::new(Field::new(&alias, field.data_type().clone(), true));
                hoisted.push(Expr::ScalarSubquery(subquery).alias(&alias));
                Ok(Transformed::new(
                    Expr::OuterReferenceColumn(field, Column::new_unqualified(alias)),
                    true,
                    TreeNodeRecursion::Jump,
                ))
            }
            Expr::ScalarSubquery(_) | Expr::Exists(_) | Expr::InSubquery(_) => {
                Ok(Transformed::new(expr, false, TreeNodeRecursion::Jump))
            }
            expr => Ok(Transformed::no(expr)),
        })
        .map(|result| result.update_data(|expr| name.restore(expr)))
    })
}
