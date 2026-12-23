use datafusion_common::Result;
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_expr::{Expr, LogicalPlan};

/// A logical expression with an optional SQL source string.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd)]
pub struct ExprWithSource {
    /// The logical expression.
    pub expr: Expr,
    /// The optional SQL source string for information purposes.
    pub source: Option<String>,
}

impl ExprWithSource {
    pub fn new(expr: Expr, source: Option<String>) -> Self {
        Self { expr, source }
    }
}

/// The expression under all of `expr`'s aliases.
pub fn unalias_all(mut expr: &Expr) -> &Expr {
    while let Expr::Alias(alias) = expr {
        expr = &alias.expr;
    }
    expr
}

/// Whether `matches` holds for any expression of `plan`, or of the subqueries in it, at any depth.
/// Rules for expressions that few queries have ask this before they rewrite a plan.
pub fn plan_has_expression(
    plan: &LogicalPlan,
    mut matches: impl FnMut(&Expr) -> bool,
) -> Result<bool> {
    let mut found = false;
    plan.apply_with_subqueries(|node| {
        node.apply_expressions(|expression| {
            found = expression.exists(|expression| Ok(matches(expression)))?;
            Ok(if found {
                TreeNodeRecursion::Stop
            } else {
                TreeNodeRecursion::Continue
            })
        })
    })?;
    Ok(found)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::logical_expr::{LogicalPlanBuilder, exists, lit};

    use super::*;

    #[test]
    fn finds_an_expression_at_any_depth_and_in_subqueries() -> Result<()> {
        let is_seven = |expression: &Expr| *expression == lit(7);
        let one_row = || LogicalPlanBuilder::empty(true);
        let seven = Arc::new(one_row().project([(lit(1) + lit(7)).alias("n")])?.build()?);
        assert!(plan_has_expression(&seven, is_seven)?);
        // Below other nodes, and in a subquery that comes before expressions without one.
        let above = one_row()
            .filter(exists(seven))?
            .project([lit(1)])?
            .project([lit(2)])?
            .build()?;
        assert!(plan_has_expression(&above, is_seven)?);
        let without = one_row().filter(lit(true))?.project([lit(1)])?.build()?;
        assert!(!plan_has_expression(&without, is_seven)?);
        Ok(())
    }
}
