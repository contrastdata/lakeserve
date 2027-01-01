use std::collections::HashMap;

use arrow::datatypes::DataType;
use datafusion_common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion_common::{Column, DFSchemaRef, ScalarValue, plan_datafusion_err};
use datafusion_expr::expr::FieldMetadata;
use datafusion_expr::{ExprSchemable, ScalarUDF, expr, lit};
use datafusion_functions::core::expr_ext::FieldAccessor;
use datafusion_functions_nested::expr_fn::{array_element, map_extract};
use lakeserve_common::spec::{self, DEFAULT_COLUMN_VALUE_PLACEHOLDER_ID};
use lakeserve_common_datafusion::literal::LiteralEvaluator;
use lakeserve_common_datafusion::type_name::spark_sql_type;
use lakeserve_common_datafusion::utils::items::ItemTaker;
use lakeserve_common_datafusion::variant::is_variant_storage_type;
use lakeserve_function::scalar::array::array_item::ArrayIndexing;
use lakeserve_function::scalar::drop_struct_field::DropStructField;
use lakeserve_function::scalar::update_struct_field::UpdateStructField;

use crate::error::{PlanError, PlanResult};
use crate::function::{array_item, array_item_type};
use crate::resolver::PlanResolver;
use crate::resolver::expression::attribute::find_struct_field;
use crate::resolver::expression::{NamedExpr, with_units_of_value};
use crate::resolver::state::PlanResolverState;

impl PlanResolver<'_> {
    pub(super) async fn resolve_expression_alias(
        &self,
        expr: spec::Expr,
        name: Vec<spec::Identifier>,
        metadata: Option<Vec<(String, String)>>,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        let name = name.into_iter().map(|x| x.into()).collect::<Vec<String>>();
        let named_expr = self.resolve_named_expression(expr, schema, state).await?;
        let NamedExpr {
            name: inner_name,
            expr,
            metadata: inner_metadata,
        } = named_expr;
        if name.is_empty() {
            return Ok(
                NamedExpr::new(inner_name, expr).with_metadata(metadata.unwrap_or(inner_metadata))
            );
        }
        let metadata = metadata.unwrap_or(inner_metadata);
        let expr = if let [n] = name.as_slice() {
            if !metadata.is_empty() {
                let metadata_map: HashMap<String, String> = metadata.into_iter().collect();
                let field_metadata = Some(FieldMetadata::from(metadata_map));
                expr.alias_with_metadata(n, field_metadata)
            } else {
                expr.alias(n)
            }
        } else {
            expr
        };
        Ok(NamedExpr::new(name, expr))
    }

    /// The value of the parameter of a marker.
    pub(super) fn resolve_expression_placeholder(
        &self,
        marker: &str,
        state: &PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        if let Some(value) = state.get_parameter(marker) {
            return Ok(value.clone());
        }
        // Spark counts the positional ones from zero.
        let name = marker.get(1..).unwrap_or_default();
        let name = match name.parse::<usize>() {
            Ok(position) => format!("_{}", position.saturating_sub(1)),
            Err(_) => name.to_string(),
        };
        Err(PlanError::AnalysisError(format!(
            "[UNBOUND_SQL_PARAMETER] Found the unbound parameter: {name}. Please, fix `args` and provide a mapping of the parameter to either a SQL literal or collection constructor functions such as `map()`, `array()`, `struct()`."
        )))
    }

    pub(super) fn resolve_expression_default_column_value(&self) -> PlanResult<NamedExpr> {
        let expr = expr::Expr::Placeholder(expr::Placeholder::new_with_field(
            DEFAULT_COLUMN_VALUE_PLACEHOLDER_ID.to_string(),
            None,
        ));
        Ok(NamedExpr::new(vec!["DEFAULT".to_string()], expr))
    }

    pub(super) async fn resolve_expression_identifier_clause(
        &self,
        expr: spec::Expr,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        let resolved = self.resolve_expression(expr, schema, state).await?;
        let name = self.evaluate_identifier_expr(resolved)?;
        let object_name = lakeserve_sql_analyzer::expression::from_ast_object_name(
            lakeserve_sql_analyzer::parser::parse_object_name(&name)?,
        )?;
        self.resolve_expression_attribute(object_name, None, false, schema, state)
    }

    /// Evaluates a resolved DataFusion expression as an identifier string.
    pub(in super::super) fn evaluate_identifier_expr(
        &self,
        expr: expr::Expr,
    ) -> PlanResult<String> {
        let evaluator = LiteralEvaluator::new();
        let scalar = evaluator.evaluate(&expr).map_err(|e| {
            PlanError::invalid(format!("IDENTIFIER expression must be a constant: {e}"))
        })?;
        match scalar {
            ScalarValue::Utf8(Some(s))
            | ScalarValue::LargeUtf8(Some(s))
            | ScalarValue::Utf8View(Some(s)) => Ok(s),
            _ => Err(PlanError::invalid(
                "IDENTIFIER expression must evaluate to a string",
            )),
        }
    }

    pub(super) async fn resolve_expression_regex(
        &self,
        col_name: String,
        plan_id: Option<i64>,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        use lakeserve_function::scalar::multi_expr::MultiExpr;
        use regex::Regex;

        let schema = &Self::local_schema(schema, state);

        // Spark expands a quoted regex over the current output without the
        // originating DataFrame's plan ID (SparkConnectPlanner.transformUnresolvedRegex).
        let quoted_pattern = col_name
            .strip_circumfix('`', '`')
            .filter(|name| !name.is_empty());
        let pattern_str = quoted_pattern.unwrap_or_else(|| col_name.trim_matches('`'));
        let plan_id = if quoted_pattern.is_some() {
            None
        } else {
            plan_id
        };

        // Add anchors to match the entire column name (like Spark does)
        let anchored_pattern = format!("^{}$", pattern_str);

        let pattern = Regex::new(&anchored_pattern).map_err(|e| {
            PlanError::invalid(format!("invalid regex pattern '{}': {}", pattern_str, e))
        })?;

        let mut matching_columns = Vec::new();
        let mut matching_names = Vec::new();

        for (qualifier, field) in schema.iter() {
            let Ok(info) = state.get_field_info(field.name()) else {
                continue;
            };

            if info.is_hidden() {
                continue;
            }

            let field_name = info.name();
            if pattern.is_match(field_name) && info.matches(field_name, plan_id) {
                matching_columns.push(expr::Expr::Column(Column::new(
                    qualifier.cloned(),
                    field.name(),
                )));
                matching_names.push(field_name.to_string());
            }
        }

        // If no columns match, return empty MultiExpr (like Spark does)
        if matching_columns.is_empty() {
            let multi_expr = ScalarUDF::from(MultiExpr::new()).call(matching_columns);
            return Ok(NamedExpr::new(matching_names, multi_expr));
        }

        // If only one column matches, return it directly
        if matching_columns.len() == 1 {
            return Ok(NamedExpr::new(matching_names, matching_columns.one()?));
        }

        // If multiple columns match, wrap them in a MultiExpr
        let multi_expr = ScalarUDF::from(MultiExpr::new()).call(matching_columns);
        Ok(NamedExpr::new(matching_names, multi_expr))
    }

    pub(super) async fn resolve_expression_extract_value(
        &self,
        child: spec::Expr,
        extraction: spec::Expr,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        fn is_attribute_path(expr: &spec::Expr) -> bool {
            match expr {
                spec::Expr::UnresolvedAttribute { .. } => true,
                spec::Expr::UnresolvedExtractValue { child, .. } => is_attribute_path(child),
                spec::Expr::Alias { expr, .. } => is_attribute_path(expr),
                _ => false,
            }
        }

        fn discard_failed_missing_input(
            expr: &expr::Expr,
            child_is_attribute_path: bool,
            schema: &DFSchemaRef,
            state: &mut PlanResolverState,
        ) {
            let Some(input) = state.missing_input_mut(schema) else {
                return;
            };
            let Some(index) = expr
                .column_refs()
                .into_iter()
                .filter_map(|column| {
                    input
                        .schemas()
                        .iter()
                        .position(|schema| schema.has_column(column))
                })
                .max()
            else {
                return;
            };
            if child_is_attribute_path {
                // Spark discards tentative descendant bindings when extracting a
                // struct field fails, then retries deeper outputs and outer references.
                input.discard(index);
            } else {
                // Spark binds the arguments of a function before resolving the function, so it
                // keeps those bindings and fails. Retry only earlier outputs and outer references,
                // which cannot bind a deeper column in place of the failed one.
                // TODO: Keep the bindings as Spark does once name resolution is staged. Spark
                //   discards the bindings of SQL `CASE`, which Lakeserve cannot tell from `when`.
                // TODO: Preserve analyzer staging for native `UpdateFields`: unlike an
                //   unresolved function, it can fail and discard bindings in this pass.
                input.discard_from(index);
            }
        }

        fn missing_field(field: &str) -> PlanError {
            PlanError::analysis(format!(
                "[FIELD_NOT_FOUND] missing or ambiguous field: {field}"
            ))
        }

        let child_is_attribute_path = is_attribute_path(&child);
        let NamedExpr { name, expr, .. } =
            self.resolve_named_expression(child, schema, state).await?;
        let data_type = expr.get_type(schema)?;

        // For Maps, we support non-literal expressions as keys
        if let DataType::Map(entries, _) = &data_type {
            let NamedExpr {
                name: extraction_name,
                expr: extraction_expr,
                ..
            } = self
                .resolve_named_expression(extraction, schema, state)
                .await?;

            let result_name = format!("{}[{}]", name.one()?, extraction_name.one()?);
            // Use map_extract which supports dynamic keys, then extract first element
            let result_expr = array_element(map_extract(expr, extraction_expr), lit(1));
            let result_expr = with_units_of_value(result_expr, entries);
            return Ok(NamedExpr::new(vec![result_name], result_expr));
        }

        if let Some(item_type) = array_item_type(&data_type) {
            // Arrays of structs have the fields of their items too.
            if let spec::Expr::Literal(spec::Literal::Utf8 { value: Some(field) }) = &extraction
                && matches!(item_type, DataType::Struct(_))
            {
                let values = self
                    .resolve_potentially_nested_field(expr.clone(), &data_type, &[field])?
                    .ok_or_else(|| missing_field(field));
                if values.is_err() {
                    discard_failed_missing_input(&expr, child_is_attribute_path, schema, state);
                }
                let name = format!("{}.{field}", name.one()?);
                return Ok(NamedExpr::new(vec![name], values?));
            }
            let NamedExpr {
                name: index_name,
                expr: index,
                ..
            } = self
                .resolve_named_expression(extraction, schema, state)
                .await?;
            let name = format!("{}[{}]", name.one()?, index_name.one()?);
            let indexing = match self.config.ansi_mode {
                true => ArrayIndexing::Item,
                false => ArrayIndexing::Get,
            };
            let item = array_item(&name, indexing, expr, index, schema)?;
            return Ok(NamedExpr::new(vec![name], item));
        }

        // A field of a struct is known when the query is planned: a column cannot select it, even
        // if it is named like one.
        let is_variant = is_variant_storage_type(&data_type);
        let field = match (&data_type, &extraction) {
            (
                DataType::Struct(fields),
                spec::Expr::Literal(spec::Literal::Utf8 { value: Some(field) }),
            ) => match find_struct_field(fields, field, self.config.case_sensitive) {
                Ok(Some(found)) => Ok((field, found.name().to_string())),
                _ => Err(missing_field(field)),
            },
            (DataType::Struct(_), _) if !is_variant => Err(PlanError::analysis(
                "[INVALID_EXTRACT_FIELD_TYPE] Field name should be a non-null string literal.",
            )),
            _ => {
                let base = expr.to_field(schema.as_ref())?.1;
                Err(PlanError::analysis(format!(
                    "[INVALID_EXTRACT_BASE_FIELD_TYPE] Can't extract a value from \"{}\". Need a complex type [STRUCT, ARRAY, MAP] but got \"{}\".",
                    name.join("."),
                    spark_sql_type(&base)
                )))
            }
        };
        match field {
            Ok((field, found)) => {
                let name = format!("{}.{field}", name.one()?);
                Ok(NamedExpr::new(vec![name], expr.field(found)))
            }
            Err(error) => {
                discard_failed_missing_input(&expr, child_is_attribute_path, schema, state);
                Err(error)
            }
        }
    }

    pub(super) async fn resolve_expression_update_fields(
        &self,
        struct_expression: spec::Expr,
        field_name: spec::ObjectName,
        value_expression: Option<spec::Expr>,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        let field_name: Vec<String> = field_name.into();
        let NamedExpr { name, expr, .. } = self
            .resolve_named_expression(struct_expression, schema, state)
            .await?;
        let name = if name.len() == 1 {
            name.one()?
        } else {
            let names = format!("({})", name.join(", "));
            return Err(PlanError::invalid(format!(
                "one name expected for expression, got: {names}"
            )));
        };

        // Spark names the column after the `UpdateFields` expression tree, where
        // each operation is rendered as `WithField(<value name>)` (the value
        // expression's display name, not the target field name) or `dropfield()`.
        let (op, new_expr) = if let Some(value_expression) = value_expression {
            let NamedExpr {
                name: value_name,
                expr: value_expr,
                ..
            } = self
                .resolve_named_expression(value_expression, schema, state)
                .await?;
            (
                format!("WithField({})", value_name.one()?),
                ScalarUDF::from(UpdateStructField::new(field_name)).call(vec![expr, value_expr]),
            )
        } else {
            (
                "dropfield()".to_string(),
                ScalarUDF::from(DropStructField::new(field_name)).call(vec![expr]),
            )
        };
        // Spark collapses chained `withField`/`dropFields` into a single
        // `update_fields(x, op1, op2, ...)`, so splice the new operation into an
        // existing `update_fields(...)` name rather than nesting.
        let result_name = match name.strip_suffix(')') {
            Some(prefix) if prefix.starts_with("update_fields(") => format!("{prefix}, {op})"),
            _ => format!("update_fields({name}, {op})"),
        };
        Ok(NamedExpr::new(vec![result_name], new_expr))
    }

    /// Rewrites the resolved expression to refer to columns in an external schema.
    /// The external schema has user-facing field names instead of internal names
    /// derived from field IDs in the resolver state.
    pub(in super::super) fn rewrite_expression_for_external_schema(
        &self,
        expr: expr::Expr,
        state: &PlanResolverState,
    ) -> PlanResult<expr::Expr> {
        let rewrite = |e: expr::Expr| -> datafusion_common::Result<Transformed<expr::Expr>> {
            if let expr::Expr::Column(Column {
                name,
                relation,
                spans,
            }) = e
            {
                let info = state
                    .get_field_info(&name)
                    .map_err(|_| plan_datafusion_err!("column {name} not found"))?;
                Ok(Transformed::yes(expr::Expr::Column(Column {
                    name: info.name().to_string(),
                    relation,
                    spans,
                })))
            } else {
                Ok(Transformed::no(e))
            }
        };
        Ok(expr.transform(rewrite).data()?)
    }
}
