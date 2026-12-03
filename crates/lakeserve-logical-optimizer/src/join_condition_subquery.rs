use std::sync::Arc;

use datafusion::optimizer::AnalyzerRule;
use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{Column, DFSchema, Result};
use datafusion_expr::{Expr, Join, LogicalPlan, LogicalPlanBuilder};

/// Evaluate a subquery of a join condition that refers to the columns
/// of one side only in a projection of that side. Its value depends on that side's row
/// alone, which keeps the meaning of every join type, and decorrelation rewrites the
/// subqueries of a projection but not those of a join.
#[derive(Debug)]
pub struct ProjectJoinConditionSubqueries;

impl AnalyzerRule for ProjectJoinConditionSubqueries {
    fn name(&self) -> &str {
        "project_join_condition_subqueries"
    }

    fn analyze(&self, plan: LogicalPlan, _: &ConfigOptions) -> Result<LogicalPlan> {
        let mut next = 0;
        Ok(plan
            .transform_up_with_subqueries(|plan| {
                let LogicalPlan::Join(join) = plan else {
                    return Ok(Transformed::no(plan));
                };
                let Some(filter) = join.filter.clone() else {
                    return Ok(Transformed::no(LogicalPlan::Join(join)));
                };
                let (mut left, mut right) = (vec![], vec![]);
                let filter = filter
                    .transform_down(|expr| {
                        let (subquery, probe) = match &expr {
                            Expr::ScalarSubquery(s) => (s, None),
                            Expr::Exists(s) => (&s.subquery, None),
                            Expr::InSubquery(s) => (&s.subquery, Some(&s.expr)),
                            _ => return Ok(Transformed::no(expr)),
                        };
                        // IN depends on its probe as well as on the subquery's correlations.
                        let probe_columns = probe.map(|e| e.column_refs()).unwrap_or_default();
                        let reads_only = |side: &DFSchema, other: &DFSchema| {
                            let belongs = |column: &Column| {
                                side.has_column(column) && !other.has_column(column)
                            };
                            (!subquery.outer_ref_columns.is_empty() || !probe_columns.is_empty())
                                && probe_columns.iter().all(|column| belongs(column))
                                && subquery.outer_ref_columns.iter().all(|e| {
                                    matches!(e, Expr::OuterReferenceColumn(_, column) if belongs(column))
                                })
                        };
                        let side = if reads_only(join.left.schema(), join.right.schema()) {
                            &mut left
                        } else if reads_only(join.right.schema(), join.left.schema()) {
                            &mut right
                        } else {
                            return Ok(Transformed::new(expr, false, TreeNodeRecursion::Jump));
                        };
                        let name = loop {
                            let name = format!("__lakeserve_join_subquery_{next}");
                            next += 1;
                            if !join.left.schema().has_column_with_unqualified_name(&name)
                                && !join.right.schema().has_column_with_unqualified_name(&name)
                            {
                                break name;
                            }
                        };
                        side.push(expr.alias(&name));
                        Ok(Transformed::new(
                            Expr::Column(Column::new_unqualified(name)),
                            true,
                            TreeNodeRecursion::Jump,
                        ))
                    })?
                    .data;
                if left.is_empty() && right.is_empty() {
                    return Ok(Transformed::no(LogicalPlan::Join(join)));
                }
                let output = join.schema.columns().into_iter().map(Expr::Column);
                let rewritten = Join::try_new(
                    extend(join.left, left)?,
                    extend(join.right, right)?,
                    join.on,
                    Some(filter),
                    join.join_type,
                    join.join_constraint,
                    join.null_equality,
                    join.null_aware,
                )?;
                Ok(Transformed::yes(
                    LogicalPlanBuilder::from(LogicalPlan::Join(rewritten))
                        .project(output)?
                        .build()?,
                ))
            })?
            .data)
    }
}

/// The plan with the values of `exprs` as further columns.
fn extend(plan: Arc<LogicalPlan>, exprs: Vec<Expr>) -> Result<Arc<LogicalPlan>> {
    if exprs.is_empty() {
        return Ok(plan);
    }
    let columns = plan.schema().columns().into_iter().map(Expr::Column);
    Ok(Arc::new(
        LogicalPlanBuilder::from(Arc::unwrap_or_clone(plan))
            .project(columns.chain(exprs))?
            .build()?,
    ))
}
