use async_recursion::async_recursion;
use datafusion_expr::LogicalPlan;
use lakeserve_common::spec;

use crate::error::PlanResult;
use crate::resolver::PlanResolver;
use crate::resolver::state::PlanResolverState;

impl PlanResolver<'_> {
    /// Resolves a command `WithRelations` node by storing references in state, then resolving
    /// the root command. This is the command analogue of `resolve_query_with_relations`.
    ///
    /// This is used when a command (e.g., `MERGE INTO`) references DataFrames passed as named
    /// arguments via `spark.sql("MERGE INTO t USING {df}", df=dataframe)`. PySpark wraps the
    /// DataFrame in a `SubqueryAlias` within a `WithRelations` node whose root is the command.
    #[async_recursion]
    pub(super) async fn resolve_command_with_relations(
        &self,
        root: spec::CommandPlan,
        references: Vec<spec::QueryPlan>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let mut scope = state.enter_with_relations_scope();
        let state = scope.state();
        // Enter a CTE scope so that DataFrame aliases registered below do not leak
        // into the outer command scope.
        let mut scope = state.enter_cte_scope();
        self.register_with_relations(references, scope.state())
            .await?;
        self.resolve_command_plan(root, scope.state()).await
    }
}
