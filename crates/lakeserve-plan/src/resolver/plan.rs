use datafusion::logical_expr::LogicalPlan;
use lakeserve_common::spec;
use lakeserve_common::stack::Grown;
use lakeserve_execution::options::LakeserveOptions;

use crate::error::PlanResult;
use crate::resolver::PlanResolver;
use crate::resolver::expression::unresolved::with_column_names;
use crate::resolver::inputs::{PlanInputs, TableRead};
use crate::resolver::query::Mentions;
use crate::resolver::state::PlanResolverState;

#[derive(Debug)]
pub struct NamedPlan {
    pub plan: LogicalPlan,
    /// The user-facing fields for query plan,
    /// or `None` for a non-query plan (e.g. a DDL statement).
    pub fields: Option<Vec<String>>,
}

impl PlanResolver<'_> {
    /// The staleness that the session allows the tables its queries read, if any.
    pub(super) fn max_staleness(&self) -> PlanResult<Option<std::time::Duration>> {
        let state = self.ctx.state_ref();
        let state = state.read();
        let options = state
            .config()
            .options()
            .extensions
            .get::<LakeserveOptions>();
        Ok(options
            .and_then(|options| options.max_staleness_secs)
            .map(std::time::Duration::from_secs))
    }

    /// Resolves a plan into a named plan.
    pub async fn resolve_named_plan(&self, plan: spec::Plan) -> PlanResult<NamedPlan> {
        self.resolve_plan_to_run(plan, &mut PlanResolverState::new())
            .await
    }

    /// Resolves the query `query` into a named plan, with what it read to do so.
    pub(crate) async fn resolve_query_with_inputs(
        &self,
        query: spec::QueryPlan,
    ) -> PlanResult<(NamedPlan, PlanInputs)> {
        let mut state = PlanResolverState::new();
        state.inputs = Some(PlanInputs::default());
        let named = self
            .resolve_plan_to_run(spec::Plan::Query(query), &mut state)
            .await?;
        Ok((named, state.inputs.unwrap_or_default()))
    }

    /// Reads the table that `read` names as a query that names it does, and returns the read; none
    /// if the name is no longer that of a table.
    pub(crate) async fn resolve_table_again(
        &self,
        read: spec::ReadNamedTable,
    ) -> PlanResult<Option<TableRead>> {
        let mut state = PlanResolverState::new();
        state.inputs = Some(PlanInputs::default());
        state.read_only_query = true;
        state.set_max_staleness(self.max_staleness()?);
        self.resolve_query_read_named_table(read, &mut state)
            .await?;
        let mut inputs = state.inputs.unwrap_or_default();
        Ok(inputs.tables.pop().filter(|_| !inputs.others))
    }

    /// The named plan that `plan` runs, which `EXPLAIN` of it describes too.
    pub(super) async fn resolve_plan_to_run(
        &self,
        plan: spec::Plan,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedPlan> {
        // A view that it reads may nest far deeper than it does.
        Grown::new(self.resolve_plan_with_room(plan, state))
            .await
            .map_err(|error| with_column_names(error, state))
    }

    async fn resolve_plan_with_room(
        &self,
        plan: spec::Plan,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedPlan> {
        match plan {
            spec::Plan::Query(query) => {
                state.read_only_query = true;
                state.set_max_staleness(self.max_staleness()?);
                let mentions = Mentions::of(&query);
                state.mention_metadata_columns(mentions.metadata_columns());
                self.look_up_tables_ahead(mentions, state).await;
                let plan = self.resolve_query_plan(query, state).await?;
                let plan = Self::preserve_order_sensitive_aggregate_sorts(plan)?;
                let plan = Self::remove_empty_input_grand_totals(plan)?;
                let fields = Some(Self::get_field_names(plan.schema(), state)?);
                Ok(NamedPlan { plan, fields })
            }
            spec::Plan::Command(spec::CommandPlan {
                node:
                    spec::CommandNode::ExecuteImmediate {
                        statement,
                        variables,
                        arguments,
                    },
                ..
            }) => {
                let plan = self
                    .statement_to_execute(statement, variables, arguments, state)
                    .await?;
                Box::pin(self.resolve_plan_to_run(plan, state)).await
            }
            spec::Plan::Command(spec::CommandPlan {
                node:
                    spec::CommandNode::WithParameters {
                        input,
                        positional_arguments,
                        named_arguments,
                    },
                ..
            }) => {
                Self::check_command_with_parameters(&input.node)?;
                let parameters = self
                    .evaluate_parameters(positional_arguments, named_arguments, state)
                    .await?;
                let mut scope = state.enter_parameters_scope(parameters);
                let plan = spec::Plan::Command(*input);
                Box::pin(self.resolve_plan_to_run(plan, scope.state())).await
            }
            spec::Plan::Command(command) => {
                state.mention_metadata_columns(
                    Mentions::of_command(&command.node).metadata_columns(),
                );
                let plan = self.resolve_command_plan(command, state).await?;
                let plan = Self::preserve_order_sensitive_aggregate_sorts(plan)?;
                let plan = Self::remove_empty_input_grand_totals(plan)?;
                Ok(NamedPlan { plan, fields: None })
            }
        }
    }
}
