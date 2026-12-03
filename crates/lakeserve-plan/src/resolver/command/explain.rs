use async_recursion::async_recursion;
use datafusion_common::ScalarValue;
use datafusion_expr::{LogicalPlan, LogicalPlanBuilder, col, lit};
use lakeserve_common::spec;

use crate::error::PlanResult;
use crate::explain::{ExplainOptions, explain_string_from_logical_plan};
use crate::resolver::PlanResolver;
use crate::resolver::plan::NamedPlan;
use crate::resolver::state::PlanResolverState;

impl PlanResolver<'_> {
    #[async_recursion]
    pub(super) async fn resolve_command_explain(
        &self,
        input: spec::Plan,
        mode: spec::ExplainMode,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let NamedPlan { plan, fields } = self.resolve_plan_to_run(input, state).await?;
        let options = ExplainOptions::from_mode(mode);
        let explain = explain_string_from_logical_plan(self.ctx, plan, fields, options).await?;
        let plan =
            LogicalPlanBuilder::values(vec![vec![lit(ScalarValue::Utf8(Some(explain.output)))]])?
                .project(vec![col("column1").alias("plan")])?
                .build()?;
        Ok(plan)
    }
}

#[cfg(test)]
mod tests {
    use crate::error::{PlanError, PlanResult};
    use crate::testing::execute_sql;

    #[tokio::test]
    async fn explain_describes_the_plan_a_query_runs() -> PlanResult<()> {
        // A query over grouping sets drops the grand total of an empty input, as in Spark.
        let rows = execute_sql(
            "EXPLAIN SELECT a, max(a) FROM VALUES (1), (2) AS t(a) GROUP BY ROLLUP (a)",
            false,
        )
        .await?;
        let [row] = rows.as_slice() else {
            return Err(PlanError::internal(format!("EXPLAIN returned {rows:?}")));
        };
        let plan = row[0].to_string();
        assert!(plan.contains("__group_input_rows"), "{plan}");
        Ok(())
    }
}
