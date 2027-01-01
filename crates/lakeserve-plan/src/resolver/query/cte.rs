use std::collections::HashSet;
use std::sync::Arc;

use async_recursion::async_recursion;
use datafusion_common::TableReference;
use datafusion_expr::{
    LogicalPlan, MaterializedCteId, MaterializedCtePlan, MaterializedCteScan, SubqueryAlias,
};
use lakeserve_common::spec;
use lakeserve_common::stack::{AskForRoom, Deeper};
use lakeserve_common::utils::string::spark_case_folded_name;
use lakeserve_common_datafusion::nesting::KnownDepths;
use lakeserve_execution::options::LakeserveOptions;
use lakeserve_logical_optimizer::materialized_cte::{self, ReviseMaterializedCtes};

use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::query::recursion::Recursion;
use crate::resolver::state::PlanResolverState;

/// Whether a named relation is a CTE definition or a parameter view.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::resolver) enum CteKind {
    /// A CTE defined by a `WITH` clause.
    Definition,
    /// A DataFrame argument of `spark.sql`, referenced by its view name.
    ParameterView,
    /// A CTE of a `WITH RECURSIVE` clause while it is being defined, which nothing may read
    /// before its anchor has been resolved.
    Undefined,
}

/// The name under which a CTE or a parameter view is found: as written if names are
/// case-sensitive, and otherwise the same for all names that Spark takes for equal.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(in crate::resolver) struct CteName(TableReference);

/// A CTE definition or a parameter view, with the attribute identities of its output.
#[derive(Debug)]
pub(in crate::resolver) struct CteInfo {
    pub(super) plan: Arc<LogicalPlan>,
    /// Whether this is a CTE definition or a parameter view.
    kind: CteKind,
    /// The attribute identity of each output field.
    origins: Vec<usize>,
    /// The DataFrame plan IDs bound to the output attributes when the CTE is defined.
    bindings: datafusion_common::HashMap<usize, datafusion_common::HashSet<i64>>,
    /// The id that the references read the rows of the CTE by, if they read one computation of
    /// it (see [`materialized_cte`]) rather than a copy of its plan each.
    materialized: Option<MaterializedCteId>,
}

impl CteInfo {
    pub(in crate::resolver) fn try_new(
        plan: LogicalPlan,
        kind: CteKind,
        state: &PlanResolverState,
    ) -> PlanResult<Self> {
        let mut origins = Vec::with_capacity(plan.schema().fields().len());
        let mut bindings = datafusion_common::HashMap::new();
        for field in plan.schema().fields() {
            let info = state.get_field_info(field.name())?;
            origins.push(info.origin());
            let plan_ids = info.plan_ids().collect::<datafusion_common::HashSet<_>>();
            if !plan_ids.is_empty() {
                bindings.insert(info.origin(), plan_ids);
            }
        }
        Ok(Self {
            plan: Arc::new(plan),
            kind,
            origins,
            bindings,
            materialized: None,
        })
    }

    /// The CTE of a `WITH RECURSIVE` clause whose definition is about to be resolved.
    pub(super) fn undefined() -> Self {
        Self {
            plan: Arc::new(LogicalPlan::default()),
            kind: CteKind::Undefined,
            origins: vec![],
            bindings: Default::default(),
            materialized: None,
        }
    }

    pub(super) fn is_undefined(&self) -> bool {
        self.kind == CteKind::Undefined
    }

    /// The plan that a reference reads: a scan of the rows of the CTE if it is computed once for
    /// its references, or else its plan.
    pub(super) fn reference_plan(&self) -> LogicalPlan {
        match self.materialized {
            Some(id) => LogicalPlan::MaterializedCte(MaterializedCtePlan::Scan(
                MaterializedCteScan::new(id, self.name(), Arc::clone(self.plan.schema())),
            )),
            None => self.plan.as_ref().clone(),
        }
    }

    /// The name of the CTE, as its plan's alias has it.
    fn name(&self) -> String {
        match self.plan.as_ref() {
            LogicalPlan::SubqueryAlias(alias) => alias.alias.to_string(),
            _ => String::new(),
        }
    }

    /// Spark renews repeated CTERelationRef and parameter-view attributes
    /// separately. Identity projections preserve the original attribute IDs.
    pub(super) fn renew_reference(
        &self,
        state: &mut PlanResolverState,
    ) -> PlanResult<Option<Vec<String>>> {
        let origins = match self.kind {
            CteKind::Definition | CteKind::Undefined => state.cte_reference_origins_mut(),
            CteKind::ParameterView => state.parameter_view_origins_mut(),
        };
        if !self.origins.iter().any(|origin| origins.contains(origin)) {
            // SQL outputs may acquire a DataFrame plan ID only after this query
            // finishes. Their repeated CTE references already need fresh identities.
            origins.extend(self.origins.iter().copied());
            return Ok(None);
        }
        let mut renewed = datafusion_common::HashMap::with_capacity(self.origins.len());
        let mut names = Vec::with_capacity(self.origins.len());
        for (field, &original) in self.plan.schema().fields().iter().zip(&self.origins) {
            let info = state.get_field_info(field.name())?;
            let (name, visibility) = (info.name().to_string(), info.visibility());
            // Spark's CTERelationRef.newInstance preserves duplicate attributes
            // within one output while giving the reference fresh identities.
            let origin = *renewed
                .entry(original)
                .or_insert_with(|| state.next_origin());
            let plan_ids = match self.kind {
                CteKind::Definition | CteKind::Undefined => datafusion_common::HashSet::new(),
                CteKind::ParameterView => self.bindings.get(&original).cloned().unwrap_or_default(),
            };
            names.push(state.register_field_with_origin(name, visibility, origin, plan_ids));
            if self.kind == CteKind::ParameterView {
                state.parameter_view_origins_mut().insert(origin);
            }
        }
        Ok(Some(names))
    }
}

impl PlanResolver<'_> {
    /// The name under which the CTE or parameter view `reference` is found.
    pub(in crate::resolver) fn cte_name(&self, reference: &TableReference) -> CteName {
        if self.config.case_sensitive {
            return CteName(reference.clone());
        }
        let folded = |name: &str| Arc::from(spark_case_folded_name(name));
        CteName(match reference {
            TableReference::Bare { table } => TableReference::Bare {
                table: folded(table),
            },
            TableReference::Partial { schema, table } => TableReference::Partial {
                schema: folded(schema),
                table: folded(table),
            },
            TableReference::Full {
                catalog,
                schema,
                table,
            } => TableReference::Full {
                catalog: folded(catalog),
                schema: folded(schema),
                table: folded(table),
            },
        })
    }

    pub(super) async fn resolve_query_with_ctes(
        &self,
        input: spec::QueryPlan,
        recursive: bool,
        ctes: Vec<spec::CommonTableExpression>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        self.resolve_query_with_ctes_of(input, recursive, ctes, None, state)
            .await
    }

    /// Resolves a query with CTEs, which is the definition of `recursion` if there is one.
    #[async_recursion]
    pub(super) async fn resolve_query_with_ctes_of(
        &self,
        input: spec::QueryPlan,
        recursive: bool,
        ctes: Vec<spec::CommonTableExpression>,
        recursion: Option<&Recursion>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        // Deduplicate CTEs - keep the last occurrence of each name (shadowing behavior)
        // This matches Spark's behavior where later CTEs can shadow earlier ones
        let mut seen_names: HashSet<spec::Identifier> = HashSet::new();
        let ctes: Vec<_> = ctes
            .into_iter()
            .rev() // Reverse to keep last occurrence
            .filter(|cte| seen_names.insert(cte.name.clone()))
            .collect::<Vec<_>>()
            .into_iter()
            .rev() // Reverse back to original order
            .collect();
        let materialize = !recursive && self.materializes_ctes();
        let mut scope = state.enter_cte_scope();
        let state = scope.state();
        // The CTEs that the query's references read one computation of, in their order.
        let mut materialized = vec![];
        let mut depths = KnownDepths::default();
        for cte in ctes.into_iter() {
            let reference =
                self.resolve_table_reference(&spec::ObjectName::bare(cte.name.clone()))?;
            let plan = if recursive {
                self.resolve_recursive_cte(cte, reference.clone(), state)
                    .await?
            } else {
                self.resolve_query_plan(cte.query, state).await?
            };
            // Each may read the one before it, so that they nest though the statement does not.
            let plan = Arc::new(plan);
            AskForRoom::new(depths.add(&plan)?)
                .await
                .map_err(PlanError::from)?;
            let plan = LogicalPlan::SubqueryAlias(SubqueryAlias::try_new(plan, reference.clone())?);
            let mut cte = CteInfo::try_new(plan, CteKind::Definition, state)?;
            if materialize && materialized_cte::worth_materializing(&cte.plan) {
                let id = MaterializedCteId::next();
                cte.materialized = Some(id);
                materialized.push((id, cte.name(), Arc::clone(&cte.plan)));
            }
            state.insert_cte_info(self.cte_name(&reference), cte);
        }
        let mut plan = match recursion {
            Some(recursion) => {
                Deeper::new(self.resolve_recursive_definition(input, recursion, state)).await?
            }
            None => self.resolve_query_plan(input, state).await?,
        };
        // A later CTE may read an earlier one, so the earlier one declares around it.
        for (id, name, body) in materialized.into_iter().rev() {
            plan = materialized_cte::declare(plan, id, &name, body)?;
        }
        // Spark's `WithCTE` also has the CTE definitions as children, so
        // missing-reference recovery resolves only against the query output.
        Self::restore_cte_output_bindings(&plan, state)?;
        state.register_missing_input_boundary(&plan);
        Ok(plan)
    }

    /// Whether the session computes once a CTE that a query reads more than once
    /// (`lakeserve.optimizer.materialize_ctes`): only if its analyzer revises such CTEs by what
    /// their references read ([`ReviseMaterializedCtes`]), without which each would be computed
    /// whole, whatever its references read.
    fn materializes_ctes(&self) -> bool {
        let state = self.ctx.state_ref();
        let state = state.read();
        let revises = state
            .analyzer()
            .rules
            .iter()
            .any(|rule| rule.name() == ReviseMaterializedCtes::NAME);
        // A session without Lakeserve's options has their defaults.
        revises
            && LakeserveOptions::of(state.config().options()).map_or(
                LakeserveOptions::default().optimizer.materialize_ctes,
                |options| options.optimizer.materialize_ctes,
            )
    }

    /// A Union is a plan-ID lookup leaf, but WithCTE also exposes its definitions.
    /// Restore only bindings whose original attributes survive in the output.
    fn restore_cte_output_bindings(
        plan: &LogicalPlan,
        state: &mut PlanResolverState,
    ) -> PlanResult<()> {
        let definitions = state
            .ctes()
            .filter(|cte| cte.kind == CteKind::Definition && !cte.bindings.is_empty())
            .cloned()
            .collect::<Vec<_>>();
        if definitions.is_empty() {
            return Ok(());
        }
        for field in plan.schema().fields() {
            let origin = state.get_field_info(field.name())?.origin();
            for cte in &definitions {
                for &plan_id in cte.bindings.get(&origin).into_iter().flatten() {
                    state.register_plan_id_for_field(field.name(), plan_id)?;
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::util::display::array_value_to_string;
    use datafusion::execution::SessionStateBuilder;
    use datafusion::prelude::SessionContext;
    use datafusion_common::tree_node::TreeNode;
    use datafusion_expr::{LogicalPlan, MaterializedCtePlan};
    use lakeserve_logical_optimizer::default_analyzer_rules;
    use lakeserve_logical_optimizer::materialized_cte::ReviseMaterializedCtes;

    use crate::error::PlanResult;
    use crate::testing::{create_session, resolve_sql};

    const TOTALS: &str = "WITH totals AS (SELECT k, sum(v) AS total \
         FROM VALUES (1, 10), (1, 20), (2, 5), (3, 7) AS t(k, v) GROUP BY k) ";

    /// A session whose analyzer revises the CTEs that it computes once, as a server's does.
    fn revising_session() -> PlanResult<SessionContext> {
        let rules = default_analyzer_rules();
        let revise = Arc::new(ReviseMaterializedCtes::new(rules.clone()));
        let state = SessionStateBuilder::new_from_existing(create_session()?.state())
            .with_analyzer_rules(std::iter::once(revise as _).chain(rules).collect())
            .build();
        Ok(SessionContext::new_with_state(state))
    }

    /// Whether the plan of `sql` in `ctx` computes a CTE once, and the rows `sql` returns.
    async fn run(ctx: &SessionContext, sql: &str) -> PlanResult<(bool, Vec<Vec<String>>)> {
        let plan = resolve_sql(ctx, sql, false).await?;
        let materialized = plan.exists(|node| {
            Ok(matches!(
                node,
                LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(_))
            ))
        })?;
        let mut rows = vec![];
        for batch in ctx.execute_logical_plan(plan).await?.collect().await? {
            for row in 0..batch.num_rows() {
                rows.push(
                    batch
                        .columns()
                        .iter()
                        .map(|column| array_value_to_string(column, row))
                        .collect::<Result<Vec<_>, _>>()?,
                );
            }
        }
        rows.sort();
        Ok((materialized, rows))
    }

    #[tokio::test]
    async fn an_aggregating_cte_read_twice_is_computed_once() -> PlanResult<()> {
        let sql = format!(
            "{TOTALS} SELECT a.k, a.total, b.total FROM totals a JOIN totals b ON a.k + 1 = b.k"
        );
        let (materialized, rows) = run(&revising_session()?, &sql).await?;
        assert!(materialized);
        assert_eq!(rows, vec![vec!["1", "30", "5"], vec!["2", "5", "7"]]);
        // A session whose analyzer would not revise it by what its references read plans each
        // reference in place.
        let (materialized, same) = run(&create_session()?, &sql).await?;
        assert!(!materialized);
        assert_eq!(same, rows);
        Ok(())
    }

    #[tokio::test]
    async fn a_cte_read_once_or_without_an_aggregation_is_planned_in_place() -> PlanResult<()> {
        let ctx = revising_session()?;
        let (materialized, rows) =
            run(&ctx, &format!("{TOTALS} SELECT k, total FROM totals")).await?;
        assert!(!materialized);
        assert_eq!(rows.len(), 3);
        let (materialized, rows) = run(
            &ctx,
            "WITH t AS (SELECT * FROM VALUES (1), (2) AS t(n)) \
             SELECT a.n FROM t a JOIN t b ON a.n = b.n",
        )
        .await?;
        assert!(!materialized);
        assert_eq!(rows, vec![vec!["1"], vec!["2"]]);
        Ok(())
    }
}
