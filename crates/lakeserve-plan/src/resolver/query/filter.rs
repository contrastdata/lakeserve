use std::sync::Arc;

use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_expr::{Expr, Filter, LogicalPlan};
use lakeserve_common::spec;
use lakeserve_common_datafusion::utils::items::ItemTaker;
use lakeserve_function::scalar::explode::Explode;

use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::query::aggregate::is_outer_aggregate;
use crate::resolver::state::PlanResolverState;

impl PlanResolver<'_> {
    pub(super) async fn resolve_query_filter(
        &self,
        input: spec::QueryPlan,
        condition: spec::Expr,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let input = self
            .resolve_query_plan_with_hidden_fields(input, state)
            .await?;
        let output_schema = Arc::clone(input.schema());
        let written = condition.clone();
        let (predicate, input) = self
            .resolve_expressions_with_missing_inputs(vec![condition], input, state)
            .await?;
        if predicate.iter().any(contains_window_function) {
            return Err(PlanError::condition(
                "WINDOW_FUNCTION_NOT_ALLOWED_IN_CLAUSE",
                &[("clauseName", "WHERE")],
            ));
        }
        let invalid = Self::not_of_one_row(&predicate)?;
        if !invalid.is_empty() {
            let condition = self
                .resolve_named_expression(written, input.schema(), state)
                .await?;
            return Err(PlanError::condition(
                "INVALID_WHERE_CONDITION",
                &[
                    ("condition", &format!("\"{}\"", condition.name.join(", "))),
                    ("expressionList", &invalid.join(", ")),
                ],
            ));
        }
        let (input, predicate) = self.rewrite_partition_expressions(input, predicate, state)?;
        let filter = LogicalPlan::Filter(Filter::try_new(predicate.one()?, Arc::new(input))?);
        Self::restore_missing_input_output(filter, output_schema)
    }

    /// The functions in `predicate` whose value is not that of one row.
    pub(super) fn not_of_one_row(predicate: &[Expr]) -> PlanResult<Vec<String>> {
        let mut found = vec![];
        for expr in predicate {
            expr.apply(|expr| {
                let name = match expr {
                    Expr::AggregateFunction(function) if !is_outer_aggregate(expr) => {
                        function.func.name()
                    }
                    Expr::ScalarFunction(function) if function.func.inner().is::<Explode>() => {
                        function.func.name()
                    }
                    _ => return Ok(TreeNodeRecursion::Continue),
                };
                found.push(name.to_string());
                Ok(TreeNodeRecursion::Jump)
            })?;
        }
        Ok(found)
    }
}

pub(super) fn contains_window_function(expr: &Expr) -> bool {
    expr.exists(|expr| Ok(matches!(expr, Expr::WindowFunction(_))))
        .unwrap_or(false)
}
