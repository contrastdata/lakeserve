use std::collections::HashSet;
use std::sync::Arc;

use datafusion_common::arrow::datatypes::{DataType, Field};
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_common::{DFSchema, JoinType, ScalarValue};
use datafusion_expr::utils::{expr_to_columns, find_aggregate_exprs, split_conjunction};
use datafusion_expr::{Expr, ExprSchemable, LogicalPlan, build_join_schema, lit};
use lakeserve_common::spec;
use lakeserve_common_datafusion::column_features::ColumnFeatures;
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
use lakeserve_common_datafusion::logical_expr::ExprWithSource;
use lakeserve_logical_plan::merge::{
    MergeAssignment, MergeIntoOptions, MergeMatchedAction, MergeMatchedClause,
    MergeNotMatchedBySourceAction, MergeNotMatchedBySourceClause, MergeNotMatchedByTargetAction,
    MergeNotMatchedByTargetClause,
};
use lakeserve_logical_plan::row_level::{
    StructFieldAlignment, align_row_level_value, evolve_row_level_field,
};
use lakeserve_source::datasource::{DataSourceRegistry, MergeInfo};
use lakeserve_source::lakesource::RowLevelOperation;

use super::store_assignment::store_assignment_compatible;
use super::write::parse_generation_expr;
use crate::config::StoreAssignmentPolicy;
use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::state::PlanResolverState;

// An unqualified attribute with `plan_id=None` resolves to the target if it exists only in the
// target or in both inputs, and to the source if it exists only in the source.
//
// FIXME: Only MERGE disambiguates `plan_id=None` attributes. Similar ambiguity can arise in
// other multi-input operations (e.g. joins) with unqualified column names from
// ExpressionString / col("..."), which a shared resolver utility could handle.
// The plan IDs below are fixed values that no other plan ID may take.

const MERGE_TARGET_DEFAULT_PLAN_ID: i64 = i64::MIN + 4242;
const MERGE_SOURCE_DEFAULT_PLAN_ID: i64 = i64::MIN + 4243;

impl PlanResolver<'_> {
    pub(super) async fn resolve_command_merge_into(
        &self,
        merge: spec::MergeInto,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let spec::MergeInto {
            target,
            target_alias,
            source,
            on_condition,
            clauses,
            with_schema_evolution,
        } = merge;

        validate_merge_clause_order(&clauses)?;
        if self.config.store_assignment_policy == StoreAssignmentPolicy::Legacy {
            return Err(PlanError::AnalysisError(
                "LEGACY store assignment policy is disallowed in Spark data source V2. Please set the configuration spark.sql.storeAssignmentPolicy to other values."
                    .to_string(),
            ));
        }

        let target_metadata = self.resolve_row_level_target(&target).await?;

        let target_alias_string = target_alias
            .as_ref()
            .map(|alias| alias.as_ref().to_string());
        let mut target_plan = self
            .resolve_row_level_table_plan(target.clone(), state)
            .await?;

        if let Some(alias) = target_alias_string.as_ref() {
            target_plan = self.apply_row_level_table_alias(target_plan, alias)?;
        }

        let (source_plan, source_alias_string) = self.resolve_merge_source(source, state).await?;

        let target_schema = target_plan.schema();
        let source_schema = source_plan.schema();
        if target_schema.fields().iter().any(|field| {
            ColumnFeatures::from_map(field.metadata())
                .identity()
                .is_some()
        }) {
            return Err(PlanError::unsupported(
                "MERGE INTO tables with identity columns is not yet supported",
            ));
        }

        // Capture the user-facing field names before further resolution pollutes the state.
        let resolved_target_field_names = Self::get_field_names(target_schema, state)?;
        let resolved_source_field_names = Self::get_field_names(source_schema, state)?;

        // Register synthetic plan ids for both sides. These are only used to disambiguate
        // unqualified attributes when the Connect proto omits `plan_id`.
        state.register_plan_schema(target_schema, MERGE_TARGET_DEFAULT_PLAN_ID)?;
        state.register_plan_schema(source_schema, MERGE_SOURCE_DEFAULT_PLAN_ID)?;

        let merge_schema = Arc::new(build_join_schema(
            target_schema,
            source_schema,
            &JoinType::Inner,
        )?);

        let on_condition_source = on_condition.source;
        let on_condition_expr = merge_disambiguate_unqualified_plan_ids(
            on_condition.expr,
            state,
            target_schema,
            source_schema,
            self.config.case_sensitive,
        );
        let on_condition = self
            .resolve_expression(on_condition_expr, &merge_schema, state)
            .await?;
        if Self::expr_contains_default_column_value(&on_condition)? {
            return Err(PlanError::invalid(
                "DEFAULT is not allowed in a MERGE search condition",
            ));
        }
        validate_merge_condition(&on_condition)?;
        let (join_key_pairs, residual_predicates, target_only_predicates) =
            analyze_merge_join(&on_condition, &merge_schema, target_schema.clone());

        let (mut matched_clauses, mut not_matched_by_source, mut not_matched_by_target) = self
            .resolve_merge_clauses(
                clauses,
                &merge_schema,
                target_schema.clone(),
                source_schema.clone(),
                state,
            )
            .await?;
        let generated_column_exprs = self
            .resolve_merge_generated_column_exprs(
                target_schema,
                source_schema,
                &merge_schema,
                state,
            )
            .await?;
        let default_column_exprs = self
            .resolve_merge_default_column_exprs(target_schema, &resolved_target_field_names, state)
            .await?;
        self.resolve_explicit_merge_defaults(
            &mut matched_clauses,
            &mut not_matched_by_source,
            &mut not_matched_by_target,
            target_schema,
            &resolved_target_field_names,
            &default_column_exprs,
        )?;
        self.validate_merge_star_columns(
            &matched_clauses,
            &not_matched_by_target,
            target_schema,
            source_schema,
            &resolved_target_field_names,
            &resolved_source_field_names,
            with_schema_evolution,
        )?;
        self.validate_and_align_explicit_merge_assignment_types(
            &mut matched_clauses,
            &mut not_matched_by_source,
            &mut not_matched_by_target,
            &merge_schema,
            target_schema,
            source_schema,
            &resolved_target_field_names,
        )?;
        let target_format = target_metadata.format.clone();
        let options = MergeIntoOptions {
            target_alias: target_alias_string,
            source_alias: source_alias_string,
            target: target_metadata,
            with_schema_evolution,
            case_sensitive: self.config.case_sensitive,
            session_timezone: Arc::clone(&self.config.session_timezone),
            resolved_target_schema: target_schema.clone(),
            resolved_source_schema: source_schema.clone(),
            resolved_target_field_names,
            resolved_source_field_names,
            source_column_aliases: vec![],
            on_condition: ExprWithSource::new(on_condition, on_condition_source),
            matched_clauses,
            not_matched_by_source_clauses: not_matched_by_source,
            not_matched_by_target_clauses: not_matched_by_target,
            join_key_pairs,
            residual_predicates,
            target_only_predicates,
            generated_column_exprs,
            default_column_exprs,
        };

        let registry = self.ctx.extension::<DataSourceRegistry>()?;
        let lake_source = registry.get_lake_source(&target_format)?;
        let session_state = self.ctx.state();
        Ok(lake_source
            .plan_row_level_operation(
                &session_state,
                RowLevelOperation::Merge(Box::new(MergeInfo {
                    target: Arc::new(target_plan),
                    source: Arc::new(source_plan),
                    options,
                    input_schema: merge_schema,
                })),
            )
            .await?)
    }

    async fn resolve_merge_source(
        &self,
        source: spec::MergeSource,
        state: &mut PlanResolverState,
    ) -> PlanResult<(LogicalPlan, Option<String>)> {
        match source {
            spec::MergeSource::Table { name, alias } => {
                let alias_string = alias.as_ref().map(|a| a.as_ref().to_string());
                let mut plan = self.resolve_row_level_table_plan(name, state).await?;
                if let Some(alias) = alias_string.as_ref() {
                    plan = self.apply_row_level_table_alias(plan, alias)?;
                }
                Ok((plan, alias_string))
            }
            spec::MergeSource::Query { input, alias } => {
                let mut plan = self.resolve_query_plan(*input, state).await?;
                let alias_string = alias.as_ref().map(|a| a.as_ref().to_string());
                if let Some(alias) = alias_string.as_ref() {
                    plan = self.apply_row_level_table_alias(plan, alias)?;
                }
                Ok((plan, alias_string))
            }
        }
    }

    async fn resolve_merge_clauses(
        &self,
        clauses: Vec<spec::MergeClause>,
        merge_schema: &datafusion_common::DFSchemaRef,
        target_schema: datafusion_common::DFSchemaRef,
        source_schema: datafusion_common::DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<(
        Vec<MergeMatchedClause>,
        Vec<MergeNotMatchedBySourceClause>,
        Vec<MergeNotMatchedByTargetClause>,
    )> {
        let mut matched = vec![];
        let mut not_matched_by_source = vec![];
        let mut not_matched_by_target = vec![];

        for clause in clauses {
            match clause {
                spec::MergeClause::Matched(inner) => {
                    matched.push(
                        self.resolve_merge_matched_clause(
                            inner,
                            merge_schema,
                            target_schema.clone(),
                            source_schema.clone(),
                            state,
                        )
                        .await?,
                    );
                }
                spec::MergeClause::NotMatchedBySource(inner) => {
                    not_matched_by_source.push(
                        self.resolve_merge_not_matched_by_source_clause(
                            inner,
                            merge_schema,
                            target_schema.clone(),
                            source_schema.clone(),
                            state,
                        )
                        .await?,
                    );
                }
                spec::MergeClause::NotMatchedByTarget(inner) => {
                    not_matched_by_target.push(
                        self.resolve_merge_not_matched_by_target_clause(
                            inner,
                            merge_schema,
                            target_schema.clone(),
                            source_schema.clone(),
                            state,
                        )
                        .await?,
                    );
                }
            }
        }

        Ok((matched, not_matched_by_source, not_matched_by_target))
    }

    async fn resolve_merge_matched_clause(
        &self,
        clause: spec::MergeMatchedClause,
        merge_schema: &datafusion_common::DFSchemaRef,
        target_schema: datafusion_common::DFSchemaRef,
        source_schema: datafusion_common::DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<MergeMatchedClause> {
        let condition = self
            .resolve_merge_optional_condition(
                clause.condition,
                merge_schema,
                &target_schema,
                &source_schema,
                state,
            )
            .await?;
        let action = match clause.action {
            spec::MergeMatchedAction::Delete => MergeMatchedAction::Delete,
            spec::MergeMatchedAction::UpdateAll => MergeMatchedAction::UpdateAll,
            spec::MergeMatchedAction::UpdateSet(assignments) => {
                let assignments = self
                    .resolve_merge_assignments(
                        assignments,
                        merge_schema,
                        target_schema,
                        &source_schema,
                        state,
                    )
                    .await?;
                MergeMatchedAction::UpdateSet(assignments)
            }
        };
        Ok(MergeMatchedClause { condition, action })
    }

    async fn resolve_merge_not_matched_by_source_clause(
        &self,
        clause: spec::MergeNotMatchedBySourceClause,
        _merge_schema: &datafusion_common::DFSchemaRef,
        target_schema: datafusion_common::DFSchemaRef,
        _source_schema: datafusion_common::DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<MergeNotMatchedBySourceClause> {
        let empty_source_schema = Arc::new(DFSchema::empty());
        let condition = self
            .resolve_merge_optional_condition(
                clause.condition,
                &target_schema,
                &target_schema,
                &empty_source_schema,
                state,
            )
            .await?;
        let action = match clause.action {
            spec::MergeNotMatchedBySourceAction::Delete => MergeNotMatchedBySourceAction::Delete,
            spec::MergeNotMatchedBySourceAction::UpdateSet(assignments) => {
                let assignments = self
                    .resolve_merge_assignments(
                        assignments,
                        &target_schema,
                        target_schema.clone(),
                        &empty_source_schema,
                        state,
                    )
                    .await?;
                MergeNotMatchedBySourceAction::UpdateSet(assignments)
            }
        };
        Ok(MergeNotMatchedBySourceClause { condition, action })
    }

    async fn resolve_merge_not_matched_by_target_clause(
        &self,
        clause: spec::MergeNotMatchedByTargetClause,
        _merge_schema: &datafusion_common::DFSchemaRef,
        target_schema: datafusion_common::DFSchemaRef,
        source_schema: datafusion_common::DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<MergeNotMatchedByTargetClause> {
        let empty_target_schema = Arc::new(DFSchema::empty());
        let condition = self
            .resolve_merge_optional_condition(
                clause.condition,
                &source_schema,
                &empty_target_schema,
                &source_schema,
                state,
            )
            .await?;
        let action = match clause.action {
            spec::MergeNotMatchedByTargetAction::InsertAll => {
                MergeNotMatchedByTargetAction::InsertAll
            }
            spec::MergeNotMatchedByTargetAction::InsertColumns { columns, values } => {
                let columns = self
                    .resolve_merge_columns(columns, target_schema.clone(), state)
                    .await?;
                let values = self
                    .resolve_merge_values(
                        values,
                        &source_schema,
                        &empty_target_schema,
                        &source_schema,
                        state,
                    )
                    .await?;
                if columns.len() != values.len() {
                    return Err(PlanError::invalid(
                        "MERGE INSERT column and value counts do not match",
                    ));
                }
                MergeNotMatchedByTargetAction::InsertColumns { columns, values }
            }
        };
        Ok(MergeNotMatchedByTargetClause { condition, action })
    }

    async fn resolve_merge_assignments(
        &self,
        assignments: Vec<(spec::ObjectName, spec::Expr)>,
        merge_schema: &datafusion_common::DFSchemaRef,
        target_schema: datafusion_common::DFSchemaRef,
        source_schema: &datafusion_common::DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<Vec<MergeAssignment>> {
        let mut out = Vec::with_capacity(assignments.len());
        let mut assigned_columns = HashSet::with_capacity(assignments.len());
        for (column, value) in assignments {
            let resolved_column = self
                .resolve_merge_column(column, target_schema.clone(), state)
                .await?;
            let assignment_key = self.merge_name_key(&resolved_column);
            if !assigned_columns.insert(assignment_key) {
                return Err(PlanError::invalid(format!(
                    "Multiple assignments for MERGE target column `{resolved_column}`"
                )));
            }
            let value = merge_disambiguate_unqualified_plan_ids(
                value,
                state,
                &target_schema,
                source_schema,
                self.config.case_sensitive,
            );
            let resolved_value = self.resolve_expression(value, merge_schema, state).await?;
            out.push(MergeAssignment {
                column: resolved_column,
                value: resolved_value,
            });
        }
        Ok(out)
    }

    async fn resolve_merge_columns(
        &self,
        columns: Vec<spec::ObjectName>,
        target_schema: datafusion_common::DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<Vec<String>> {
        let mut out = Vec::with_capacity(columns.len());
        let mut assigned_columns = HashSet::with_capacity(columns.len());
        for column in columns {
            let resolved_column = self
                .resolve_merge_column(column, target_schema.clone(), state)
                .await?;
            let assignment_key = self.merge_name_key(&resolved_column);
            if !assigned_columns.insert(assignment_key) {
                return Err(PlanError::invalid(format!(
                    "Multiple assignments for MERGE target column `{resolved_column}`"
                )));
            }
            out.push(resolved_column);
        }
        Ok(out)
    }

    async fn resolve_merge_values(
        &self,
        values: Vec<spec::Expr>,
        merge_schema: &datafusion_common::DFSchemaRef,
        target_schema: &datafusion_common::DFSchemaRef,
        source_schema: &datafusion_common::DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<Vec<Expr>> {
        let mut out = Vec::with_capacity(values.len());
        for value in values {
            let value = merge_disambiguate_unqualified_plan_ids(
                value,
                state,
                target_schema,
                source_schema,
                self.config.case_sensitive,
            );
            out.push(self.resolve_expression(value, merge_schema, state).await?);
        }
        Ok(out)
    }

    async fn resolve_merge_column(
        &self,
        column: spec::ObjectName,
        target_schema: datafusion_common::DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<String> {
        let expr = spec::Expr::UnresolvedAttribute {
            name: column,
            plan_id: None,
            is_metadata_column: false,
        };
        let resolved = self.resolve_expression(expr, &target_schema, state).await?;
        match resolved {
            Expr::Column(column) => Ok(column.name),
            _ => Err(PlanError::invalid(
                "MERGE assignments must reference columns only",
            )),
        }
    }

    async fn resolve_merge_optional_condition(
        &self,
        expression: Option<spec::ExprWithSource>,
        schema: &datafusion_common::DFSchemaRef,
        target_schema: &datafusion_common::DFSchemaRef,
        source_schema: &datafusion_common::DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<Option<ExprWithSource>> {
        match expression {
            Some(expr) => {
                let condition = self
                    .resolve_expression(
                        merge_disambiguate_unqualified_plan_ids(
                            expr.expr,
                            state,
                            target_schema,
                            source_schema,
                            self.config.case_sensitive,
                        ),
                        schema,
                        state,
                    )
                    .await?;
                if Self::expr_contains_default_column_value(&condition)? {
                    return Err(PlanError::invalid(
                        "DEFAULT is not allowed in a MERGE clause condition",
                    ));
                }
                validate_merge_condition(&condition)?;
                Ok(Some(ExprWithSource::new(condition, expr.source)))
            }
            None => Ok(None),
        }
    }

    pub(in crate::resolver) fn merge_name_key(&self, name: &str) -> String {
        if self.config.case_sensitive {
            name.to_string()
        } else {
            name.to_ascii_lowercase()
        }
    }

    fn merge_names_equal(&self, left: &str, right: &str) -> bool {
        if self.config.case_sensitive {
            left == right
        } else {
            left.eq_ignore_ascii_case(right)
        }
    }

    fn validate_merge_star_columns(
        &self,
        matched_clauses: &[MergeMatchedClause],
        not_matched_by_target_clauses: &[MergeNotMatchedByTargetClause],
        target_schema: &datafusion_common::DFSchemaRef,
        source_schema: &datafusion_common::DFSchemaRef,
        target_names: &[String],
        source_names: &[String],
        with_schema_evolution: bool,
    ) -> PlanResult<()> {
        let has_star_action = matched_clauses
            .iter()
            .any(|clause| matches!(clause.action, MergeMatchedAction::UpdateAll))
            || not_matched_by_target_clauses
                .iter()
                .any(|clause| matches!(clause.action, MergeNotMatchedByTargetAction::InsertAll));
        if !has_star_action {
            return Ok(());
        }

        for (target_field, target_name) in target_schema.fields().iter().zip(target_names) {
            let source_index = source_names
                .iter()
                .position(|source_name| self.merge_names_equal(source_name, target_name));
            let Some(source_index) = source_index else {
                if with_schema_evolution
                    || ColumnFeatures::from_field(target_field)
                        .generation_expression()
                        .is_some()
                {
                    continue;
                }
                return Err(PlanError::invalid(format!(
                    "Cannot resolve source column `{target_name}` for MERGE * action without schema evolution"
                )));
            };
            let source_field = source_schema.fields().get(source_index).ok_or_else(|| {
                PlanError::invalid(format!(
                    "MERGE source schema is missing field `{target_name}`"
                ))
            })?;
            let evolved_target = with_schema_evolution.then(|| {
                evolve_row_level_field(target_field, source_field, self.config.case_sensitive)
            });
            let target_type = evolved_target
                .as_ref()
                .map(Field::data_type)
                .unwrap_or_else(|| target_field.data_type());
            self.validate_store_assignment_type(
                source_field.data_type(),
                target_type,
                target_name,
            )?;
        }
        Ok(())
    }

    async fn resolve_merge_generated_column_exprs(
        &self,
        target_schema: &datafusion_common::DFSchemaRef,
        source_schema: &datafusion_common::DFSchemaRef,
        merge_schema: &datafusion_common::DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<Vec<(String, Expr)>> {
        let mut out = Vec::new();
        for field in target_schema.fields() {
            let Some(expr_str) = ColumnFeatures::from_field(field).generation_expression() else {
                continue;
            };
            let actual_name = state
                .get_field_info(field.name())
                .map(|info| info.name().to_string())
                .unwrap_or_else(|_| field.name().clone());
            let spec_expr = parse_generation_expr(&expr_str)?;
            let disambiguated = merge_disambiguate_unqualified_plan_ids(
                spec_expr,
                state,
                target_schema,
                source_schema,
                self.config.case_sensitive,
            );
            let resolved = self
                .resolve_expression(disambiguated, merge_schema, state)
                .await?;
            out.push((actual_name, resolved));
        }
        Ok(out)
    }

    async fn resolve_merge_default_column_exprs(
        &self,
        target_schema: &datafusion_common::DFSchemaRef,
        target_names: &[String],
        state: &mut PlanResolverState,
    ) -> PlanResult<Vec<(String, Expr)>> {
        let empty_schema = Arc::new(DFSchema::empty());
        let mut defaults = Vec::new();
        for (field, target_name) in target_schema.fields().iter().zip(target_names) {
            if let Some(default) = ColumnFeatures::from_field(field).current_default_value()? {
                defaults.push((target_name.clone(), lit(default)));
                continue;
            }
            let Some(default) = ColumnFeatures::from_field(field).current_default() else {
                continue;
            };
            let resolved = self
                .resolve_column_default_expression(&default, &empty_schema, state)
                .await?;
            defaults.push((target_name.clone(), resolved));
        }
        Ok(defaults)
    }

    fn resolve_explicit_merge_defaults(
        &self,
        matched_clauses: &mut [MergeMatchedClause],
        not_matched_by_source_clauses: &mut [MergeNotMatchedBySourceClause],
        not_matched_by_target_clauses: &mut [MergeNotMatchedByTargetClause],
        target_schema: &datafusion_common::DFSchemaRef,
        target_names: &[String],
        default_column_exprs: &[(String, Expr)],
    ) -> PlanResult<()> {
        for clause in matched_clauses {
            if let MergeMatchedAction::UpdateSet(assignments) = &mut clause.action {
                self.resolve_merge_assignment_defaults(
                    assignments,
                    target_schema,
                    target_names,
                    default_column_exprs,
                )?;
            }
        }
        for clause in not_matched_by_source_clauses {
            if let MergeNotMatchedBySourceAction::UpdateSet(assignments) = &mut clause.action {
                self.resolve_merge_assignment_defaults(
                    assignments,
                    target_schema,
                    target_names,
                    default_column_exprs,
                )?;
            }
        }
        for clause in not_matched_by_target_clauses {
            if let MergeNotMatchedByTargetAction::InsertColumns { columns, values } =
                &mut clause.action
            {
                for (column, value) in columns.iter().zip(values.iter_mut()) {
                    let target_index = Self::merge_target_field_index(target_schema, column)?;
                    if let Some(default) = self.resolve_merge_default_value(
                        value,
                        target_index,
                        target_schema,
                        target_names,
                        default_column_exprs,
                    )? {
                        *value = default;
                    }
                }
            }
        }
        Ok(())
    }

    fn resolve_merge_assignment_defaults(
        &self,
        assignments: &mut [MergeAssignment],
        target_schema: &datafusion_common::DFSchemaRef,
        target_names: &[String],
        default_column_exprs: &[(String, Expr)],
    ) -> PlanResult<()> {
        for assignment in assignments {
            let target_index = Self::merge_target_field_index(target_schema, &assignment.column)?;
            if let Some(default) = self.resolve_merge_default_value(
                &assignment.value,
                target_index,
                target_schema,
                target_names,
                default_column_exprs,
            )? {
                assignment.value = default;
            }
        }
        Ok(())
    }

    fn resolve_merge_default_value(
        &self,
        value: &Expr,
        target_index: usize,
        target_schema: &datafusion_common::DFSchemaRef,
        target_names: &[String],
        default_column_exprs: &[(String, Expr)],
    ) -> PlanResult<Option<Expr>> {
        if !Self::expr_contains_default_column_value(value)? {
            return Ok(None);
        }
        if !Self::is_default_column_value_expr(value) {
            return Err(PlanError::invalid(
                "DEFAULT must be a standalone MERGE assignment value",
            ));
        }
        let target_name = target_names.get(target_index).ok_or_else(|| {
            PlanError::invalid("MERGE target field name is missing during DEFAULT resolution")
        })?;
        if let Some((_, default)) = default_column_exprs
            .iter()
            .find(|(column, _)| self.merge_names_equal(column, target_name))
        {
            return Ok(Some(default.clone()));
        }
        let target_field = target_schema.fields().get(target_index).ok_or_else(|| {
            PlanError::invalid("MERGE target field is missing during DEFAULT resolution")
        })?;
        if !target_field.is_nullable() {
            return Err(PlanError::AnalysisError(format!(
                "[NO_DEFAULT_COLUMN_VALUE_AVAILABLE] Can't determine the default value for `{target_name}` since it is not nullable and it has no default value."
            )));
        }
        Ok(Some(lit(ScalarValue::try_from(target_field.data_type())?)))
    }

    fn validate_and_align_explicit_merge_assignment_types(
        &self,
        matched_clauses: &mut [MergeMatchedClause],
        not_matched_by_source_clauses: &mut [MergeNotMatchedBySourceClause],
        not_matched_by_target_clauses: &mut [MergeNotMatchedByTargetClause],
        merge_schema: &datafusion_common::DFSchemaRef,
        target_schema: &datafusion_common::DFSchemaRef,
        source_schema: &datafusion_common::DFSchemaRef,
        target_names: &[String],
    ) -> PlanResult<()> {
        for clause in matched_clauses {
            if let MergeMatchedAction::UpdateSet(assignments) = &mut clause.action {
                self.validate_and_align_merge_assignments(
                    assignments,
                    merge_schema,
                    target_schema,
                    target_names,
                )?;
            }
        }
        for clause in not_matched_by_source_clauses {
            if let MergeNotMatchedBySourceAction::UpdateSet(assignments) = &mut clause.action {
                self.validate_and_align_merge_assignments(
                    assignments,
                    target_schema,
                    target_schema,
                    target_names,
                )?;
            }
        }
        for clause in not_matched_by_target_clauses {
            if let MergeNotMatchedByTargetAction::InsertColumns { columns, values } =
                &mut clause.action
            {
                for (column, value) in columns.iter().zip(values.iter_mut()) {
                    let target_index = Self::merge_target_field_index(target_schema, column)?;
                    self.validate_and_align_merge_value(
                        value,
                        source_schema,
                        target_index,
                        target_schema,
                        target_names,
                    )?;
                }
            }
        }
        Ok(())
    }

    fn validate_and_align_merge_assignments(
        &self,
        assignments: &mut [MergeAssignment],
        value_schema: &datafusion_common::DFSchemaRef,
        target_schema: &datafusion_common::DFSchemaRef,
        target_names: &[String],
    ) -> PlanResult<()> {
        for assignment in assignments {
            let target_index = Self::merge_target_field_index(target_schema, &assignment.column)?;
            self.validate_and_align_merge_value(
                &mut assignment.value,
                value_schema,
                target_index,
                target_schema,
                target_names,
            )?;
        }
        Ok(())
    }

    fn validate_and_align_merge_value(
        &self,
        value: &mut Expr,
        value_schema: &datafusion_common::DFSchemaRef,
        target_index: usize,
        target_schema: &datafusion_common::DFSchemaRef,
        target_names: &[String],
    ) -> PlanResult<()> {
        let write_type = value.get_type(value_schema)?;
        let target_field = target_schema.fields().get(target_index).ok_or_else(|| {
            PlanError::invalid("MERGE target field is missing during assignment validation")
        })?;
        let target_name = target_names.get(target_index).ok_or_else(|| {
            PlanError::invalid("MERGE target field name is missing during assignment validation")
        })?;
        self.validate_store_assignment_type(&write_type, target_field.data_type(), target_name)?;
        *value = align_row_level_value(
            value.clone(),
            &write_type,
            target_field.data_type(),
            self.config.case_sensitive,
            StructFieldAlignment::Exact,
            &self.config.session_timezone_label(),
        )?;
        Ok(())
    }

    pub(super) fn validate_store_assignment_type(
        &self,
        write_type: &DataType,
        target_type: &DataType,
        target_name: &str,
    ) -> PlanResult<()> {
        if store_assignment_compatible(
            write_type,
            target_type,
            self.config.store_assignment_policy,
            self.config.case_sensitive,
        ) {
            Ok(())
        } else {
            Err(PlanError::AnalysisError(format!(
                "[INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST] Cannot write incompatible data for the table: Cannot safely cast `{target_name}` \"{write_type}\" to \"{target_type}\"."
            )))
        }
    }

    fn merge_target_field_index(
        target_schema: &datafusion_common::DFSchemaRef,
        column: &str,
    ) -> PlanResult<usize> {
        target_schema
            .index_of_column_by_name(None, column)
            .ok_or_else(|| {
                PlanError::invalid(format!("Cannot resolve MERGE target column `{column}`"))
            })
    }
}

fn validate_merge_clause_order(clauses: &[spec::MergeClause]) -> PlanResult<()> {
    let mut matched_unconditional = false;
    let mut not_matched_by_source_unconditional = false;
    let mut not_matched_by_target_unconditional = false;

    for clause in clauses {
        match clause {
            spec::MergeClause::Matched(clause) => {
                if matched_unconditional {
                    return Err(PlanError::invalid(
                        "[NON_LAST_MATCHED_CLAUSE_OMIT_CONDITION] When there are more than one MATCHED clauses in a MERGE statement, only the last MATCHED clause can omit the condition.",
                    ));
                }
                matched_unconditional = clause.condition.is_none();
            }
            spec::MergeClause::NotMatchedBySource(clause) => {
                if not_matched_by_source_unconditional {
                    return Err(PlanError::invalid(
                        "[NON_LAST_NOT_MATCHED_BY_SOURCE_CLAUSE_OMIT_CONDITION] When there are more than one NOT MATCHED BY SOURCE clauses in a MERGE statement, only the last NOT MATCHED BY SOURCE clause can omit the condition.",
                    ));
                }
                not_matched_by_source_unconditional = clause.condition.is_none();
            }
            spec::MergeClause::NotMatchedByTarget(clause) => {
                if not_matched_by_target_unconditional {
                    return Err(PlanError::invalid(
                        "[NON_LAST_NOT_MATCHED_BY_TARGET_CLAUSE_OMIT_CONDITION] When there are more than one NOT MATCHED [BY TARGET] clauses in a MERGE statement, only the last NOT MATCHED [BY TARGET] clause can omit the condition.",
                    ));
                }
                not_matched_by_target_unconditional = clause.condition.is_none();
            }
        }
    }
    Ok(())
}

fn validate_merge_condition(condition: &Expr) -> PlanResult<()> {
    if condition.is_volatile() {
        return Err(PlanError::AnalysisError(
            "Non-deterministic expressions are not allowed in MERGE conditions".to_string(),
        ));
    }

    let mut contains_subquery = false;
    condition.apply(|expr| {
        if matches!(
            expr,
            Expr::Exists(_)
                | Expr::InSubquery(_)
                | Expr::SetComparison(_)
                | Expr::ScalarSubquery(_)
        ) {
            contains_subquery = true;
            Ok(TreeNodeRecursion::Stop)
        } else {
            Ok(TreeNodeRecursion::Continue)
        }
    })?;
    if contains_subquery {
        return Err(PlanError::AnalysisError(
            "Subqueries are not allowed in MERGE conditions".to_string(),
        ));
    }

    if !find_aggregate_exprs([condition]).is_empty() {
        return Err(PlanError::AnalysisError(
            "Aggregate expressions are not allowed in MERGE conditions".to_string(),
        ));
    }

    Ok(())
}

fn merge_schema_has_column_name(
    schema: &datafusion_common::DFSchemaRef,
    state: &PlanResolverState,
    name: &str,
    case_sensitive: bool,
) -> bool {
    schema.iter().any(|(_qualifier, field)| {
        state.get_field_info(field.name()).is_ok_and(|info| {
            !info.is_hidden()
                && if case_sensitive {
                    info.name() == name
                } else {
                    info.name().eq_ignore_ascii_case(name)
                }
        })
    })
}

/// Disambiguate unqualified MERGE references against the target and source schemas.
fn merge_disambiguate_unqualified_plan_ids(
    expr: spec::Expr,
    state: &PlanResolverState,
    target_schema: &datafusion_common::DFSchemaRef,
    source_schema: &datafusion_common::DFSchemaRef,
    case_sensitive: bool,
) -> spec::Expr {
    use spec::Expr;

    match expr {
        Expr::UnresolvedAttribute {
            name,
            plan_id: None,
            is_metadata_column,
        } => {
            // Only disambiguate a bare identifier like `id`. Qualified identifiers
            // like `t.id` should be resolved using the qualifier.
            if let [part] = name.parts() {
                let col = part.as_ref();
                let in_target =
                    merge_schema_has_column_name(target_schema, state, col, case_sensitive);
                let in_source =
                    merge_schema_has_column_name(source_schema, state, col, case_sensitive);
                let plan_id = match (in_target, in_source) {
                    (true, false) => Some(MERGE_TARGET_DEFAULT_PLAN_ID),
                    (false, true) => Some(MERGE_SOURCE_DEFAULT_PLAN_ID),
                    (true, true) => Some(MERGE_TARGET_DEFAULT_PLAN_ID),
                    (false, false) => None,
                };
                Expr::UnresolvedAttribute {
                    name,
                    plan_id,
                    is_metadata_column,
                }
            } else {
                Expr::UnresolvedAttribute {
                    name,
                    plan_id: None,
                    is_metadata_column,
                }
            }
        }
        Expr::UnresolvedAttribute { .. } => expr,
        Expr::Literal(_) => expr,
        Expr::UnresolvedTime { .. } => expr,
        Expr::UnresolvedFunction(mut f) => {
            f.arguments = f
                .arguments
                .into_iter()
                .map(|e| {
                    merge_disambiguate_unqualified_plan_ids(
                        e,
                        state,
                        target_schema,
                        source_schema,
                        case_sensitive,
                    )
                })
                .collect();
            Expr::UnresolvedFunction(f)
        }
        Expr::UnresolvedStar {
            target,
            plan_id: None,
            wildcard_options,
        } => Expr::UnresolvedStar {
            target,
            plan_id: Some(MERGE_TARGET_DEFAULT_PLAN_ID),
            wildcard_options,
        },
        Expr::UnresolvedStar { .. } => expr,
        Expr::Alias {
            expr,
            name,
            metadata,
        } => Expr::Alias {
            expr: Box::new(merge_disambiguate_unqualified_plan_ids(
                *expr,
                state,
                target_schema,
                source_schema,
                case_sensitive,
            )),
            name,
            metadata,
        },
        Expr::Cast {
            expr,
            cast_to_type,
            rename,
            is_try,
        } => Expr::Cast {
            expr: Box::new(merge_disambiguate_unqualified_plan_ids(
                *expr,
                state,
                target_schema,
                source_schema,
                case_sensitive,
            )),
            cast_to_type,
            rename,
            is_try,
        },
        Expr::UnresolvedRegex {
            col_name,
            plan_id: None,
        } => Expr::UnresolvedRegex {
            col_name,
            plan_id: Some(MERGE_TARGET_DEFAULT_PLAN_ID),
        },
        Expr::UnresolvedRegex { .. } => expr,
        Expr::SortOrder(sort) => Expr::SortOrder(spec::SortOrder {
            child: Box::new(merge_disambiguate_unqualified_plan_ids(
                *sort.child,
                state,
                target_schema,
                source_schema,
                case_sensitive,
            )),
            ..sort
        }),
        Expr::LambdaFunction {
            function,
            arguments,
        } => Expr::LambdaFunction {
            function: Box::new(merge_disambiguate_unqualified_plan_ids(
                *function,
                state,
                target_schema,
                source_schema,
                case_sensitive,
            )),
            arguments,
        },
        Expr::Window {
            window_function,
            window,
        } => Expr::Window {
            window_function: Box::new(merge_disambiguate_unqualified_plan_ids(
                *window_function,
                state,
                target_schema,
                source_schema,
                case_sensitive,
            )),
            window,
        },
        Expr::UnresolvedExtractValue { child, extraction } => Expr::UnresolvedExtractValue {
            child: Box::new(merge_disambiguate_unqualified_plan_ids(
                *child,
                state,
                target_schema,
                source_schema,
                case_sensitive,
            )),
            extraction: Box::new(merge_disambiguate_unqualified_plan_ids(
                *extraction,
                state,
                target_schema,
                source_schema,
                case_sensitive,
            )),
        },
        Expr::UpdateFields {
            struct_expression,
            field_name,
            value_expression,
        } => Expr::UpdateFields {
            struct_expression: Box::new(merge_disambiguate_unqualified_plan_ids(
                *struct_expression,
                state,
                target_schema,
                source_schema,
                case_sensitive,
            )),
            field_name,
            value_expression: value_expression.map(|v| {
                Box::new(merge_disambiguate_unqualified_plan_ids(
                    *v,
                    state,
                    target_schema,
                    source_schema,
                    case_sensitive,
                ))
            }),
        },
        Expr::UnresolvedNamedLambdaVariable(_) => expr,
        Expr::CommonInlineUserDefinedFunction(_) => expr,
        Expr::CallFunction {
            function_name,
            arguments,
        } => Expr::CallFunction {
            function_name,
            arguments: arguments
                .into_iter()
                .map(|e| {
                    merge_disambiguate_unqualified_plan_ids(
                        e,
                        state,
                        target_schema,
                        source_schema,
                        case_sensitive,
                    )
                })
                .collect(),
        },
        Expr::DefaultColumnValue | Expr::Placeholder(_) | Expr::Parameter { .. } => expr,
        Expr::Rollup(exprs) => Expr::Rollup(
            exprs
                .into_iter()
                .map(|e| {
                    merge_disambiguate_unqualified_plan_ids(
                        e,
                        state,
                        target_schema,
                        source_schema,
                        case_sensitive,
                    )
                })
                .collect(),
        ),
        Expr::Cube(exprs) => Expr::Cube(
            exprs
                .into_iter()
                .map(|e| {
                    merge_disambiguate_unqualified_plan_ids(
                        e,
                        state,
                        target_schema,
                        source_schema,
                        case_sensitive,
                    )
                })
                .collect(),
        ),
        Expr::GroupingSets(sets) => Expr::GroupingSets(
            sets.into_iter()
                .map(|set| {
                    set.into_iter()
                        .map(|e| {
                            merge_disambiguate_unqualified_plan_ids(
                                e,
                                state,
                                target_schema,
                                source_schema,
                                case_sensitive,
                            )
                        })
                        .collect()
                })
                .collect(),
        ),
        Expr::InSubquery {
            expr,
            subquery,
            negated,
        } => Expr::InSubquery {
            expr: Box::new(merge_disambiguate_unqualified_plan_ids(
                *expr,
                state,
                target_schema,
                source_schema,
                case_sensitive,
            )),
            subquery,
            negated,
        },
        Expr::ScalarSubquery { .. } => expr,
        Expr::Exists { .. } => expr,
        Expr::InList {
            expr,
            list,
            negated,
        } => Expr::InList {
            expr: Box::new(merge_disambiguate_unqualified_plan_ids(
                *expr,
                state,
                target_schema,
                source_schema,
                case_sensitive,
            )),
            list: list
                .into_iter()
                .map(|e| {
                    merge_disambiguate_unqualified_plan_ids(
                        e,
                        state,
                        target_schema,
                        source_schema,
                        case_sensitive,
                    )
                })
                .collect(),
            negated,
        },
        Expr::IsFalse(e) => Expr::IsFalse(Box::new(merge_disambiguate_unqualified_plan_ids(
            *e,
            state,
            target_schema,
            source_schema,
            case_sensitive,
        ))),
        Expr::IsNotFalse(e) => Expr::IsNotFalse(Box::new(merge_disambiguate_unqualified_plan_ids(
            *e,
            state,
            target_schema,
            source_schema,
            case_sensitive,
        ))),
        Expr::IsTrue(e) => Expr::IsTrue(Box::new(merge_disambiguate_unqualified_plan_ids(
            *e,
            state,
            target_schema,
            source_schema,
            case_sensitive,
        ))),
        Expr::IsNotTrue(e) => Expr::IsNotTrue(Box::new(merge_disambiguate_unqualified_plan_ids(
            *e,
            state,
            target_schema,
            source_schema,
            case_sensitive,
        ))),
        Expr::IsNull(e) => Expr::IsNull(Box::new(merge_disambiguate_unqualified_plan_ids(
            *e,
            state,
            target_schema,
            source_schema,
            case_sensitive,
        ))),
        Expr::IsNotNull(e) => Expr::IsNotNull(Box::new(merge_disambiguate_unqualified_plan_ids(
            *e,
            state,
            target_schema,
            source_schema,
            case_sensitive,
        ))),
        Expr::IsUnknown(e) => Expr::IsUnknown(Box::new(merge_disambiguate_unqualified_plan_ids(
            *e,
            state,
            target_schema,
            source_schema,
            case_sensitive,
        ))),
        Expr::IsNotUnknown(e) => {
            Expr::IsNotUnknown(Box::new(merge_disambiguate_unqualified_plan_ids(
                *e,
                state,
                target_schema,
                source_schema,
                case_sensitive,
            )))
        }
        Expr::Between {
            expr,
            negated,
            low,
            high,
        } => Expr::Between {
            expr: Box::new(merge_disambiguate_unqualified_plan_ids(
                *expr,
                state,
                target_schema,
                source_schema,
                case_sensitive,
            )),
            negated,
            low: Box::new(merge_disambiguate_unqualified_plan_ids(
                *low,
                state,
                target_schema,
                source_schema,
                case_sensitive,
            )),
            high: Box::new(merge_disambiguate_unqualified_plan_ids(
                *high,
                state,
                target_schema,
                source_schema,
                case_sensitive,
            )),
        },
        Expr::IsDistinctFrom { left, right } => Expr::IsDistinctFrom {
            left: Box::new(merge_disambiguate_unqualified_plan_ids(
                *left,
                state,
                target_schema,
                source_schema,
                case_sensitive,
            )),
            right: Box::new(merge_disambiguate_unqualified_plan_ids(
                *right,
                state,
                target_schema,
                source_schema,
                case_sensitive,
            )),
        },
        Expr::IsNotDistinctFrom { left, right } => Expr::IsNotDistinctFrom {
            left: Box::new(merge_disambiguate_unqualified_plan_ids(
                *left,
                state,
                target_schema,
                source_schema,
                case_sensitive,
            )),
            right: Box::new(merge_disambiguate_unqualified_plan_ids(
                *right,
                state,
                target_schema,
                source_schema,
                case_sensitive,
            )),
        },
        Expr::SimilarTo {
            expr,
            pattern,
            negated,
            escape_char,
            case_insensitive,
        } => Expr::SimilarTo {
            expr: Box::new(merge_disambiguate_unqualified_plan_ids(
                *expr,
                state,
                target_schema,
                source_schema,
                case_sensitive,
            )),
            pattern: Box::new(merge_disambiguate_unqualified_plan_ids(
                *pattern,
                state,
                target_schema,
                source_schema,
                case_sensitive,
            )),
            negated,
            escape_char,
            case_insensitive,
        },
        Expr::Table { expr } => Expr::Table {
            expr: Box::new(merge_disambiguate_unqualified_plan_ids(
                *expr,
                state,
                target_schema,
                source_schema,
                case_sensitive,
            )),
        },
        Expr::UnresolvedDate { .. } => expr,
        Expr::UnresolvedTimestamp { .. } => expr,
        Expr::IdentifierClause { expr: inner } => Expr::IdentifierClause {
            expr: Box::new(merge_disambiguate_unqualified_plan_ids(
                *inner,
                state,
                target_schema,
                source_schema,
                case_sensitive,
            )),
        },
        Expr::Subquery {
            plan_id,
            subquery_type,
            in_subquery_values,
            negated,
        } => Expr::Subquery {
            plan_id,
            subquery_type,
            in_subquery_values: in_subquery_values
                .into_iter()
                .map(|value_expr| {
                    merge_disambiguate_unqualified_plan_ids(
                        value_expr,
                        state,
                        target_schema,
                        source_schema,
                        case_sensitive,
                    )
                })
                .collect(),
            negated,
        },
        // NamedArgument is not expected in MERGE statements; pass through unchanged
        Expr::NamedArgument { key, value } => Expr::NamedArgument {
            key,
            value: Box::new(merge_disambiguate_unqualified_plan_ids(
                *value,
                state,
                target_schema,
                source_schema,
                case_sensitive,
            )),
        },
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ExprColumnDomain {
    None,
    TargetOnly,
    SourceOnly,
    Mixed,
}

fn classify_expr_domain(
    expr: &Expr,
    merge_schema: &datafusion_common::DFSchemaRef,
    target_len: usize,
) -> ExprColumnDomain {
    use std::collections::HashSet;

    let mut seen_target = false;
    let mut seen_source = false;
    let mut cols: HashSet<datafusion_common::Column> = HashSet::new();
    if expr_to_columns(expr, &mut cols).is_err() {
        return ExprColumnDomain::Mixed;
    }
    for col in cols.into_iter() {
        match merge_schema.index_of_column(&col) {
            Ok(idx) => {
                if idx < target_len {
                    seen_target = true;
                } else {
                    seen_source = true;
                }
            }
            _ => {
                return ExprColumnDomain::Mixed;
            }
        }
    }
    match (seen_target, seen_source) {
        (false, false) => ExprColumnDomain::None,
        (true, false) => ExprColumnDomain::TargetOnly,
        (false, true) => ExprColumnDomain::SourceOnly,
        (true, true) => ExprColumnDomain::Mixed,
    }
}

/// Extract join key pairs and residual predicates from the ON condition.
/// target_len is the number of target columns in the merged schema.
fn analyze_merge_join(
    on_condition: &Expr,
    merge_schema: &datafusion_common::DFSchemaRef,
    target_schema: datafusion_common::DFSchemaRef,
) -> (Vec<(Expr, Expr)>, Vec<Expr>, Vec<Expr>) {
    let mut join_key_pairs = Vec::new();
    let mut residual_predicates = Vec::new();
    let mut target_only_predicates = Vec::new();

    let target_len = target_schema.fields().len();

    for predicate in split_conjunction(on_condition) {
        if let Expr::BinaryExpr(be) = predicate
            && be.op == datafusion_expr::Operator::Eq
        {
            let left_domain = classify_expr_domain(&be.left, merge_schema, target_len);
            let right_domain = classify_expr_domain(&be.right, merge_schema, target_len);
            match (left_domain, right_domain) {
                (ExprColumnDomain::TargetOnly, ExprColumnDomain::SourceOnly) => {
                    join_key_pairs.push(((*be.left).clone(), (*be.right).clone()));
                    continue;
                }
                (ExprColumnDomain::SourceOnly, ExprColumnDomain::TargetOnly) => {
                    join_key_pairs.push(((*be.right).clone(), (*be.left).clone()));
                    continue;
                }
                _ => {}
            }
        }

        if classify_expr_domain(predicate, merge_schema, target_len) == ExprColumnDomain::TargetOnly
        {
            target_only_predicates.push(predicate.clone());
        }
        residual_predicates.push(predicate.clone());
    }

    (join_key_pairs, residual_predicates, target_only_predicates)
}
