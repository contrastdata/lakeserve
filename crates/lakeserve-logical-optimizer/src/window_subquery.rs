use std::sync::Arc;

use datafusion::optimizer::AnalyzerRule;
use datafusion_common::alias::AliasGenerator;
use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::{Transformed, TreeNode};
use datafusion_common::{Column, Result};
use datafusion_expr::expr_rewriter::NamePreserver;
use datafusion_expr::{Expr, LogicalPlan, LogicalPlanBuilder, Window};

/// Decorrelate subqueries in a window's arguments, partition keys, order keys
/// and filters through a projection, where the existing subquery rules apply.
#[derive(Debug)]
pub struct ProjectWindowSubqueries;

impl AnalyzerRule for ProjectWindowSubqueries {
    fn name(&self) -> &str {
        "project_window_subqueries"
    }

    fn analyze(&self, plan: LogicalPlan, _: &ConfigOptions) -> Result<LogicalPlan> {
        let aliases = AliasGenerator::new();
        Ok(plan
            .transform_up_with_subqueries(|plan| project_inputs(plan, &aliases))?
            .data)
    }
}

fn project_inputs(plan: LogicalPlan, aliases: &AliasGenerator) -> Result<Transformed<LogicalPlan>> {
    let LogicalPlan::Window(window) = plan else {
        return Ok(Transformed::no(plan));
    };
    let has_subquery = |e: &Expr| {
        e.exists(|e| {
            Ok(matches!(
                e,
                Expr::Exists(_) | Expr::InSubquery(_) | Expr::ScalarSubquery(_)
            ))
        })
    };
    if !window
        .window_expr
        .iter()
        .any(|e| has_subquery(e).unwrap_or(false))
    {
        return Ok(Transformed::no(LogicalPlan::Window(window)));
    }
    let mut projected = Vec::new();
    let mut exprs = Vec::new();
    let names = NamePreserver::new_for_projection();
    for expr in &window.window_expr {
        if !has_subquery(expr)? {
            exprs.push(expr.clone());
            continue;
        }
        let name = names.save(expr);
        let expr = expr.clone().transform_down(|e| {
            let Expr::WindowFunction(f) = e else {
                return Ok(Transformed::no(e));
            };
            // Move entire operands to preserve conditional evaluation inside them.
            Expr::WindowFunction(f).map_children(|child| {
                if !has_subquery(&child)? {
                    return Ok(Transformed::no(child));
                }
                let alias = loop {
                    let alias = aliases.next("__lakeserve_window_input");
                    if !window.schema.has_column_with_unqualified_name(&alias) {
                        break alias;
                    }
                };
                projected.push(child.alias(&alias));
                Ok(Transformed::yes(Expr::Column(Column::from_name(alias))))
            })
        })?;
        exprs.push(name.restore(expr.data));
    }
    if projected.is_empty() {
        return Ok(Transformed::no(LogicalPlan::Window(window)));
    }
    let columns = window
        .input
        .schema()
        .columns()
        .into_iter()
        .map(Expr::Column);
    let input = LogicalPlanBuilder::from(Arc::unwrap_or_clone(window.input))
        .project(columns.chain(projected))?
        .build()?;
    let window_plan = LogicalPlan::Window(Window::try_new(exprs, Arc::new(input))?);
    let output = window.schema.columns().into_iter().map(Expr::Column);
    Ok(Transformed::yes(
        LogicalPlanBuilder::from(window_plan)
            .project(output)?
            .build()?,
    ))
}
