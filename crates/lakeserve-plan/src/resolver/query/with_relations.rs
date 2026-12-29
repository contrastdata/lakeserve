use std::sync::Arc;

use datafusion_expr::{LogicalPlan, SubqueryAlias};
use lakeserve_common::spec;

use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::query::CteKind;
use crate::resolver::state::PlanResolverState;

impl PlanResolver<'_> {
    /// Resolves a WithRelations node by storing references in state, then resolving the root.
    pub(super) async fn resolve_query_with_relations(
        &self,
        root: spec::QueryPlan,
        references: Vec<spec::QueryPlan>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let mut scope = state.enter_with_relations_scope();
        let state = scope.state();
        // Enter a CTE scope so that DataFrame aliases registered below do not leak
        // into the outer query scope.
        let mut scope = state.enter_cte_scope();
        self.register_with_relations(references, scope.state())
            .await?;
        self.resolve_query_plan(root, scope.state()).await
    }

    /// Stores the references of a WithRelations node in `state` by plan ID. A reference that is
    /// a SubqueryAlias is also registered as a named table, so that SQL can reference the
    /// DataFrame by its alias name: this enables the `spark.sql("SELECT * FROM {df}",
    /// df=dataframe)` pattern, where PySpark replaces `{df}` with a generated temp view name and
    /// wraps the DataFrame in a SubqueryAlias within a WithRelations node.
    pub(in crate::resolver) async fn register_with_relations(
        &self,
        references: Vec<spec::QueryPlan>,
        state: &mut PlanResolverState,
    ) -> PlanResult<()> {
        for ref_plan in references {
            if let spec::QueryNode::SubqueryAlias {
                ref input,
                ref alias,
                ref qualifier,
            } = ref_plan.node
            {
                let resolved = self.resolve_query_plan((**input).clone(), state).await?;
                let table_ref = self.resolve_table_reference(
                    &spec::ObjectName::from(qualifier.clone()).child(alias.clone()),
                )?;
                let aliased = LogicalPlan::SubqueryAlias(SubqueryAlias::try_new(
                    Arc::new(resolved),
                    table_ref.clone(),
                )?);
                state.insert_cte(self.cte_name(&table_ref), aliased, CteKind::ParameterView)?;
            }
            let plan_id = ref_plan
                .plan_id
                .ok_or_else(|| PlanError::invalid("subquery reference missing plan_id"))?;
            if state.insert_subquery_reference(plan_id, ref_plan).is_some() {
                return Err(PlanError::invalid(format!(
                    "duplicate subquery reference for plan_id {}",
                    plan_id
                )));
            }
        }
        Ok(())
    }
}
