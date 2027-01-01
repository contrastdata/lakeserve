use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Fields};
use datafusion_common::{Column, DFSchema, DFSchemaRef, ScalarValue};
use datafusion_expr::expr::FieldMetadata;
use datafusion_expr::{
    Expr, ExprSchemable, LogicalPlan, Projection, UNNAMED_TABLE, cast, col, lit,
};
use indexmap::IndexMap;
use lakeserve_common::spec;
use lakeserve_common_datafusion::literal::LiteralEvaluator;
use lakeserve_common_datafusion::utils::items::ItemTaker;
use lakeserve_function::scalar::spark_cast::SparkCastMode;

use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::expression::NamedExpr;
use crate::resolver::state::PlanResolverState;
use crate::resolver::tree::explode::ExplodeRewriter;
use crate::resolver::tree::monotonic_id::MonotonicIdRewriter;
use crate::resolver::tree::spark_partition_id::SparkPartitionIdRewriter;

/// The metadata that a field of a schema gives its column.
fn column_metadata(field: &Field) -> Option<FieldMetadata> {
    (!field.metadata().is_empty()).then(|| FieldMetadata::from(field.metadata().clone()))
}

impl PlanResolver<'_> {
    pub(super) async fn resolve_query_to_df(
        &self,
        input: spec::QueryPlan,
        columns: Vec<spec::Identifier>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let input = self.resolve_query_plan(input, state).await?;
        Self::rename_query_output(input, columns, state)
    }

    pub(super) async fn resolve_query_to_schema(
        &self,
        input: spec::QueryPlan,
        schema: spec::Schema,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let input = self.resolve_query_plan(input, state).await?;
        let target = self.resolve_schema(schema, state)?;
        let input_schema = Arc::clone(input.schema());
        let names = Self::get_field_names(&input_schema, state)?;
        let source = input_schema.fields().iter().zip(names);
        let source = source
            .map(|(field, name)| field.as_ref().clone().with_name(name))
            .collect::<Fields>();
        let columns = self.match_schema(&source, target.fields())?;
        let expr = target.fields().iter().zip(columns).map(|(field, column)| {
            let Some(column) = column else {
                let null = lit(ScalarValue::try_new_null(field.data_type())?);
                let id = state.register_field_name(field.name());
                return Ok(null.alias_with_metadata(id, column_metadata(field)));
            };
            let column = Column::from(input_schema.qualified_field(column));
            let id = state.register_identity_field(field.name().clone(), column.name())?;
            let value = self.assign_to_schema(Expr::Column(column), field, &input_schema)?;
            Ok(value.alias_with_metadata(id, column_metadata(field)))
        });
        let expr = expr.collect::<PlanResult<Vec<_>>>()?;
        Self::projection_reusing_input_fields(expr, input)
    }

    pub(super) async fn resolve_query_with_columns_renamed(
        &self,
        input: spec::QueryPlan,
        rename_columns_map: Vec<(spec::Identifier, spec::Identifier)>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let input = self.resolve_query_plan(input, state).await?;

        let schema = input.schema();
        let expr = schema
            .columns()
            .into_iter()
            .map(|column| {
                let name = state.get_field_info(column.name())?.name().to_string();
                // Spark aliases each renamed column, even to its own name, so only
                // the columns that are not renamed remain the same attributes.
                let mut renamed = name.clone();
                let mut changed = false;
                for (from, to) in &rename_columns_map {
                    if self.merge_name_key(&renamed) == self.merge_name_key(from.as_ref()) {
                        renamed = to.as_ref().to_string();
                        changed = true;
                    }
                }
                let field_id = if changed {
                    state.register_field_name(renamed)
                } else {
                    state.register_identity_field(name, column.name())?
                };
                Ok(Expr::Column(column).alias(field_id))
            })
            .collect::<PlanResult<Vec<_>>>()?;
        Self::projection_reusing_input_fields(expr, input)
    }

    pub(super) async fn resolve_query_drop(
        &self,
        input: spec::QueryPlan,
        columns: Vec<spec::Expr>,
        column_names: Vec<spec::Identifier>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let input = self.resolve_query_plan(input, state).await?;
        let schema = input.schema();
        let excluded = columns
            .into_iter()
            .filter_map(|col| {
                let spec::Expr::UnresolvedAttribute {
                    name,
                    plan_id,
                    is_metadata_column: false,
                } = col
                else {
                    return Some(Err(PlanError::invalid("expecting column to drop")));
                };
                let name: Vec<String> = name.into();
                let Ok(name) = name.one() else {
                    // Ignore nested names since they cannot match a column name.
                    // This is not an error in Spark.
                    return None;
                };
                // An error is returned when there are ambiguous columns.
                self.resolve_optional_column(schema, &name, plan_id, state)
                    .transpose()
            })
            .collect::<PlanResult<Vec<_>>>()?;
        let excluded = excluded
            .into_iter()
            .chain(column_names.into_iter().flat_map(|name| {
                let name: String = name.into();
                // The excluded column names may refer to ambiguous columns, so only the
                // column name is checked here.
                self.resolve_column_candidates(schema, &name, None, state)
                    .into_iter()
            }))
            .collect::<Vec<_>>();
        let expr: Vec<Expr> = schema
            .columns()
            .into_iter()
            .filter(|column| !excluded.contains(column))
            .map(Expr::Column)
            .collect();
        Ok(LogicalPlan::Projection(Projection::try_new(
            expr,
            Arc::new(input),
        )?))
    }

    pub(super) async fn resolve_query_with_columns(
        &self,
        input: spec::QueryPlan,
        aliases: Vec<spec::Expr>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        // `AliasEntry` is `(resolved_expr, seen, explicit_metadata)` where `explicit_metadata` is
        // `Some(meta)` when the user explicitly provided metadata via `withMetadata` (even empty),
        // and `None` when no metadata was specified on the alias.
        type AliasEntry = (Expr, bool, Option<Vec<(String, String)>>);

        // The new columns may be made from the metadata columns of the input, which are not kept.
        let input = self.resolve_query_plan_with_metadata(input, state).await?;
        let schema = Arc::clone(input.schema());
        if aliases
            .iter()
            .any(|alias| !matches!(alias, spec::Expr::Alias { .. }))
        {
            return Err(PlanError::invalid("alias expression expected for column"));
        }
        let (input, resolved) = self
            .resolve_projection_list(input, aliases, None, state)
            .await?;
        let mut aliases: IndexMap<String, AliasEntry> = resolved
            .into_iter()
            .map(|named| {
                let name = named
                    .name
                    .one()
                    .map_err(|_| PlanError::invalid("multi-alias for column"))?;
                let expr = if matches!(named.expr, Expr::Column(_)) {
                    named.expr.alias(&name)
                } else {
                    named.expr
                };
                Ok((name, (expr, false, Some(named.metadata))))
            })
            .collect::<PlanResult<_>>()?;
        // Index replacements once instead of scanning them for every input column.
        let mut alias_indices = HashMap::with_capacity(aliases.len());
        for (index, name) in aliases.keys().enumerate() {
            alias_indices
                .entry(self.merge_name_key(name))
                .or_insert(index);
        }
        let mut expr = schema
            .columns()
            .into_iter()
            .filter(|column| {
                !state
                    .get_field_info(column.name())
                    .is_ok_and(|info| info.is_metadata())
            })
            .map(|column| {
                let name = state.get_field_info(column.name())?.name();
                // Spark replaces a column whose name matches a new column (case-insensitively
                // by default), and the replacement takes the name of the new column.
                match alias_indices
                    .get(&self.merge_name_key(name))
                    .and_then(|index| aliases.get_index_mut(*index))
                {
                    Some((name, (e, exists, metadata))) => {
                        *exists = true;
                        match metadata {
                            Some(m) if !m.is_empty() => {
                                Ok(NamedExpr::new(vec![name.to_string()], e.clone())
                                    .with_metadata(m.clone()))
                            }
                            _ => Ok(NamedExpr::new(vec![name.to_string()], e.clone())),
                        }
                    }
                    None => Ok(NamedExpr::new(vec![name.to_string()], Expr::Column(column))),
                }
            })
            .collect::<PlanResult<Vec<_>>>()?;
        for (name, (e, exists, metadata)) in &aliases {
            if !exists {
                match metadata {
                    Some(m) if !m.is_empty() => {
                        expr.push(
                            NamedExpr::new(vec![name.clone()], e.clone()).with_metadata(m.clone()),
                        );
                    }
                    _ => {
                        expr.push(NamedExpr::new(vec![name.clone()], e.clone()));
                    }
                }
            }
        }
        let (input, expr) = self.rewrite_projection::<MonotonicIdRewriter>(input, expr, state)?;
        let (input, expr) =
            self.rewrite_projection::<SparkPartitionIdRewriter>(input, expr, state)?;
        let (input, expr) = self.rewrite_projection::<ExplodeRewriter>(input, expr, state)?;
        let (input, expr) = self.rewrite_window_projection(input, expr, state)?;
        let expr = self.rewrite_multi_expr(expr)?;
        let mut expr = self.rewrite_named_expressions(expr, state)?;
        // Spark preserves qualifiers only on untouched columns. Keep them on the
        // projection expressions so missing-input recovery can cross this project.
        // DataFusion's placeholder for unnamed sources is not a Spark qualifier.
        for expr in &mut expr {
            if let Expr::Alias(alias) = expr
                && !aliases.contains_key(state.get_field_info(&alias.name)?.name())
                && let Expr::Column(column) = alias.expr.as_ref()
                && column
                    .relation
                    .as_ref()
                    .is_some_and(|relation| relation.table() != UNNAMED_TABLE)
            {
                alias.relation = column.relation.clone();
            }
        }
        Self::projection_reusing_input_fields(expr, input)
    }

    /// Whether `column` has the value `replaced`. Spark compares numbers of different types as
    /// doubles, so that 1.5 is not the 1 of a column of integers.
    fn equals_replaced(
        &self,
        column: Expr,
        replaced: &Expr,
        schema: &DFSchemaRef,
    ) -> PlanResult<Expr> {
        let column_type = column.get_type(schema)?;
        let common = match replaced.get_type(schema)? {
            replaced if replaced == column_type => column_type.clone(),
            replaced if replaced.is_integer() && column_type.is_integer() => DataType::Int64,
            replaced if replaced.is_numeric() => DataType::Float64,
            _ => column_type.clone(),
        };
        let column = match common == column_type {
            true => column,
            false => cast(column, common.clone()),
        };
        Ok(column.eq(self.cast_literal(replaced.clone(), &common)?))
    }

    /// The constant `value` as a value of `data_type`, which a cast in SQL gives.
    pub(super) fn cast_literal(&self, value: Expr, data_type: &DataType) -> PlanResult<Expr> {
        let schema: DFSchemaRef = Arc::new(DFSchema::empty());
        match value.get_type(&schema)? {
            given if given == *data_type => return Ok(value),
            DataType::Null => return Ok(lit(ScalarValue::try_from(data_type)?)),
            _ => {}
        }
        let to = Field::new("value", data_type.clone(), true);
        let mode = SparkCastMode::new(self.config.ansi_mode);
        let value = self.cast_explicitly(value, &to, mode, &schema)?;
        Ok(lit(LiteralEvaluator::new().evaluate(&value)?))
    }

    pub(super) async fn resolve_query_replace(
        &self,
        input: spec::QueryPlan,
        columns: Vec<spec::Identifier>,
        replacements: Vec<spec::Replacement>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let input = self.resolve_query_plan(input, state).await?;
        let schema = input.schema();
        let cols_to_change: Vec<String> = columns
            .into_iter()
            .map(|ident| ident.as_ref().to_ascii_lowercase())
            .collect();
        let replacements: Vec<(Expr, Expr)> = replacements
            .into_iter()
            .map(|r| {
                Ok((
                    lit(self.resolve_literal(r.old_value, state)?),
                    lit(self.resolve_literal(r.new_value, state)?),
                ))
            })
            .collect::<PlanResult<_>>()?;

        let existing_cols_info = schema
            .iter()
            .map(|(qualifier, field)| {
                let field_info = state.get_field_info(field.name())?;
                Ok::<_, PlanError>((
                    col((qualifier, field)),
                    field.data_type(),
                    field_info.name().to_ascii_lowercase(),
                ))
            })
            .collect::<Result<Vec<_>, _>>()?;

        let existing_cols_set: HashSet<_> =
            existing_cols_info.iter().map(|(_, _, name)| name).collect();

        if let Some(missing_colname) = cols_to_change
            .iter()
            .find(|col| !existing_cols_set.contains(*col))
        {
            let existing_cols = existing_cols_info
                .iter()
                .map(|(_, _, name)| name.as_str())
                .collect::<Vec<_>>()
                .join(", ");

            return Err(PlanError::AnalysisError(format!(
                "Cannot resolve column name \"{}\" among ({})",
                missing_colname, existing_cols
            )));
        }

        let cols_to_change_set: HashSet<_> = cols_to_change.iter().collect();

        let replace_exprs = existing_cols_info
            .into_iter()
            .map(|(column_expr, column_type, column_name)| {
                let expr = if cols_to_change.is_empty() || cols_to_change_set.contains(&column_name)
                {
                    let when_then_expr = replacements
                        .iter()
                        .filter(|(old, _new)| {
                            old.get_type(schema).is_ok_and(|old_type| {
                                old_type.is_null()
                                    || (old_type.is_numeric() && column_type.is_numeric())
                                    || (old_type.is_string() && column_type.is_string())
                                    || (old_type == *column_type)
                            })
                        })
                        .map(|(old, new)| {
                            let matches = self.equals_replaced(column_expr.clone(), old, schema)?;
                            let new = self.cast_literal(new.clone(), column_type)?;
                            Ok((Box::new(matches), Box::new(new)))
                        })
                        .collect::<PlanResult<Vec<_>>>()?;

                    if when_then_expr.is_empty() {
                        column_expr
                    } else {
                        Expr::Case(datafusion_expr::Case {
                            expr: None,
                            when_then_expr,
                            else_expr: Some(Box::new(column_expr)),
                        })
                    }
                } else {
                    column_expr
                };
                Ok(NamedExpr::new(vec![column_name], expr))
            })
            .collect::<PlanResult<Vec<_>>>()?;

        Ok(LogicalPlan::Projection(Projection::try_new(
            self.rewrite_named_expressions(replace_exprs, state)?,
            Arc::new(input),
        )?))
    }
}
