use std::sync::Arc;

use arrow::datatypes::{DataType, Field, FieldRef, Fields};
use datafusion_common::{Column, DFSchema, DFSchemaRef, TableReference};
use datafusion_expr::expr::{LambdaVariable, ScalarFunction};
use datafusion_expr::{ExprSchemable, ScalarUDF, col, expr, lit};
use datafusion_functions::core::get_field;
use datafusion_functions_nested::expr_fn::{array_element, map_extract};
use lakeserve_catalog::manager::CatalogManager;
use lakeserve_catalog::session_variable::SessionVariables;
use lakeserve_common::spec;
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
use lakeserve_function::scalar::array_struct_field::ArrayStructField;
use lakeserve_function::scalar::spark_cast::{SparkCast, SparkCastMode};

use crate::error::{PlanError, PlanResult};
use crate::function::common::{FunctionContextInput, ScalarFunctionInput};
use crate::function::get_built_in_function;
use crate::resolver::PlanResolver;
use crate::resolver::expression::NamedExpr;
use crate::resolver::expression::lambda::LAMBDA_VARIABLE;
use crate::resolver::expression::unresolved::{
    ambiguous_dataframe_column, ambiguous_reference, no_such_field, quoted_sql, unresolved_column,
    unresolved_dataframe_column,
};
use crate::resolver::state::{FieldInfo, PlanResolverState, SessionVariableUse};
use crate::session_variable::{ReadSessionVariable, session_variable_value};

/// Distinguish an absent root from a matching root whose extraction is not yet
/// supported. The latter must still shadow deeper attributes.
enum FieldResolution {
    Resolved(NamedExpr),
    Missing,
    Unsupported,
}

/// Which fields a name can have as its root.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Roots {
    /// Those of an output, and its hidden ones if the name is qualified.
    Output,
    /// The metadata columns of tables, which have the names that no field of the output has.
    Metadata,
}

impl PlanResolver<'_> {
    /// Resolves a name, which is that of a column of a DataFrame if it has a `plan_id`.
    pub(super) fn resolve_expression_attribute(
        &self,
        name: spec::ObjectName,
        plan_id: Option<i64>,
        is_metadata_column: bool,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        if is_metadata_column {
            let field = self.resolve_root_field(&name, plan_id, schema, Roots::Metadata, state)?;
            let FieldResolution::Resolved(field) = field else {
                return Err(unresolved_column(&name, schema, state));
            };
            return Ok(field);
        }
        if let Some(field) = self.find_attribute(&name, plan_id, schema, state)? {
            return Ok(field);
        }
        let Some(plan_id) = plan_id else {
            return Err(self.missing_column(&name, None, schema, state));
        };
        // The name alone stands for a column that the DataFrame has, but the input no more, in the
        // operators that find the columns of deeper inputs, such as sorts and filters.
        let has_name =
            state.missing_input(schema).is_some() || !self.config.strict_dataframe_columns;
        if state.get_plan_schema(plan_id).is_none() || !has_name {
            return Err(unresolved_dataframe_column(&quoted_sql(&name)));
        }
        self.find_attribute(&name, None, schema, state)?
            .ok_or_else(|| self.missing_column(&name, None, schema, state))
    }

    /// Returns `None` if nothing in reach has the name.
    fn find_attribute(
        &self,
        name: &spec::ObjectName,
        plan_id: Option<i64>,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<Option<NamedExpr>> {
        // Lambda parameters shadow columns inside a lambda function body. SQL lambda
        // bodies reference parameters as plain attributes, so the lambda scope stack
        // is consulted first. A `plan_id` indicates an explicit DataFrame column
        // reference, which never refers to a lambda parameter.
        if plan_id.is_none()
            && let [first, rest @ ..] = name.parts()
            && let Some((declared, field)) = state
                .resolve_lambda_parameter(first.as_ref())
                .map(|(param, field)| (param.to_string(), field.cloned()))
        {
            let display = rest
                .last()
                .map(|x| x.as_ref())
                .unwrap_or(declared.as_str())
                .to_string();
            let data_type = field.as_ref().map(|field| field.data_type().clone());
            let mut expr = expr::Expr::LambdaVariable(LambdaVariable::new(declared, field));
            let written = field_path(LAMBDA_VARIABLE, data_type.as_ref(), rest);
            if let Some(data_type) = data_type
                && let Some(expr) =
                    self.resolve_potentially_nested_field(expr.clone(), &data_type, rest)?
            {
                return Ok(Some(
                    NamedExpr::new(vec![display], expr).with_written(written),
                ));
            }
            for part in rest {
                expr = expr::Expr::ScalarFunction(ScalarFunction::new_udf(
                    get_field(),
                    vec![expr, lit(part.as_ref().to_string())],
                ));
            }
            return Ok(Some(
                NamedExpr::new(vec![display], expr).with_written(written),
            ));
        }
        if let Some((name, expr)) = self.resolve_aggregate_field(
            name,
            &state
                .get_grouping_for_having()
                .iter()
                .filter(|e| !matches!(e.expr, expr::Expr::GroupingSet(_)))
                .cloned()
                .collect::<Vec<_>>(),
        )? {
            return Ok(Some(NamedExpr::new(vec![name], expr)));
        }
        if let Some((name, expr)) =
            self.resolve_aggregate_field(name, state.get_projections_for_having())?
        {
            return Ok(Some(NamedExpr::new(vec![name], expr)));
        }
        if let Some(Some(field)) =
            self.resolve_field_of_alias(name, state.get_projections_for_having(), schema)?
        {
            return Ok(Some(field));
        }
        if let Some(plan_id) = plan_id
            && state.missing_input(schema).is_some()
        {
            self.verify_plan_attribute_root(name, plan_id, state)?;
        }
        // Sort resolution can discard even the operator's own output when a
        // nested field or root is invalid. Filters and repartitions reject that
        // error. Keep wildcard/ordinal expansion on the original local schema.
        let local_schema = &state.missing_input(schema).map_or_else(
            || Arc::clone(schema),
            |input| {
                input
                    .schemas()
                    .first()
                    .cloned()
                    .unwrap_or_else(|| Arc::new(DFSchema::empty()))
            },
        );
        let local = self
            .resolve_field_or_nested_field(name, plan_id, local_schema, state)
            .map_err(|error| Self::discard_failed_output(name, schema, 0, error, state))?;
        if let FieldResolution::Resolved(field) = local {
            return Ok(Some(field));
        }
        if plan_id.is_none()
            && matches!(local, FieldResolution::Missing)
            && let Some(field) =
                self.resolve_field_of_alias(name, state.get_lateral_projections(), schema)?
        {
            return match field {
                Some(field) => Ok(Some(field)),
                None => Err(PlanError::analysis(format!(
                    "cannot resolve lateral alias: {name:?}"
                ))),
            };
        }
        if self.config.group_by_aliases
            && let Some((name, expr)) =
                self.resolve_aggregate_field(name, state.get_projections_for_grouping())?
        {
            return Ok(Some(NamedExpr::new(vec![name], expr)));
        }
        if let Some(field) = self
            .resolve_hidden_field(name, plan_id, local_schema, state)
            .map_err(|error| Self::discard_failed_output(name, schema, 0, error, state))?
        {
            return Ok(Some(field));
        }
        // Spark resolves literal function names (e.g. `current_date`) that the output does
        // not have to the functions, before missing attributes and outer references.
        if plan_id.is_none() && Self::is_literal_function_name(name) {
            let function_name = name.parts()[0].as_ref().to_ascii_lowercase();
            if function_name == "grouping__id" {
                // TODO: Resolve the Hive grouping ID name to Spark's grouping aggregate.
                return Err(unresolved_column(name, schema, state));
            }
            let function_name = match function_name.as_str() {
                "user" | "session_user" => "current_user",
                name => name,
            };
            let expr = get_built_in_function(function_name)?(ScalarFunctionInput {
                arguments: vec![],
                function_context: FunctionContextInput {
                    argument_display_names: &[],
                    plan_config: &self.config,
                    session_context: self.ctx,
                    schema,
                },
            })?;
            let name = match function_name {
                "current_time" => "current_time(6)".to_string(),
                name => format!("{name}()"),
            };
            return Ok(Some(NamedExpr::new(vec![name], expr)));
        }
        let missing_input_schemas = state
            .missing_input(schema)
            .map(|input| input.schemas().to_vec())
            .unwrap_or_default();
        // A projected struct with an invalid nested path shadows any older struct
        // of the same name. Only an absent root can be recovered from a descendant.
        if !missing_input_schemas.is_empty() && matches!(local, FieldResolution::Unsupported) {
            return Err(self.missing_column(name, plan_id, schema, state));
        }
        // Spark discards all tentative bindings to a descendant output where resolution
        // fails and continues with deeper outputs, then outer references.
        // TODO: Spark resolves again in later analyzer iterations, so a name bound only by
        // a discarded output can still bind there once the failing name resolves deeper.
        // DataFrame column references (plan IDs) are never discarded in Spark either.
        for (index, input_schema) in missing_input_schemas.iter().enumerate().skip(1) {
            match self.resolve_field_or_nested_field(name, plan_id, input_schema, state) {
                Ok(FieldResolution::Resolved(field)) => return Ok(Some(field)),
                Ok(FieldResolution::Missing) => {}
                Ok(FieldResolution::Unsupported) => {
                    // An array item that Spark can extract keeps this
                    // output's bindings. Do not fall back to an older attribute.
                    return Err(self.missing_column(name, plan_id, schema, state));
                }
                Err(error) => {
                    return Err(Self::discard_failed_output(
                        name, schema, index, error, state,
                    ));
                }
            }
            match self.resolve_hidden_field(name, plan_id, input_schema, state) {
                Ok(Some(field)) => return Ok(Some(field)),
                Ok(None) => {}
                Err(error) => {
                    return Err(Self::discard_failed_output(
                        name, schema, index, error, state,
                    ));
                }
            }
        }
        let Some(outer_schema) = state.get_outer_query_schema().cloned() else {
            if plan_id.is_none()
                && let Some(variable) = self.resolve_session_variable(name, state)?
            {
                return Ok(Some(variable));
            }
            return Ok(None);
        };
        // An outer attribute may also belong to a query that encloses the outer query.
        let enclosing = state
            .get_enclosing_query_schemas()
            .cloned()
            .collect::<Vec<_>>();
        for schema in std::iter::once(&outer_schema).chain(&enclosing) {
            if let Some(field) = self.resolve_outer_field(name, schema, state)? {
                return Ok(Some(field));
            }
        }
        if plan_id.is_none()
            && let Some(variable) = self.resolve_session_variable(name, state)?
        {
            return Ok(Some(variable));
        }
        Ok(None)
    }

    /// Resolves a name that no column has to a variable of the session or a field of its value.
    fn resolve_session_variable(
        &self,
        name: &spec::ObjectName,
        state: &mut PlanResolverState,
    ) -> PlanResult<Option<NamedExpr>> {
        let manager = self.ctx.extension::<CatalogManager>()?;
        let variables = manager.session_variables();
        let parts = name.parts();
        // The name can have the namespace of variables in front and fields of the value behind.
        for end in (1..=parts.len().min(3)).rev() {
            let Some(variable) = SessionVariables::unqualified(&parts[..end]) else {
                continue;
            };
            let Some(variable) = variables.find(variable)? else {
                continue;
            };
            let value = match state.session_variables {
                SessionVariableUse::Values => session_variable_value(&variable),
                SessionVariableUse::References => {
                    ScalarUDF::from(ReadSessionVariable::new(variables.clone(), &variable))
                        .call(vec![])
                }
                SessionVariableUse::Refused => {
                    return Err(PlanError::analysis(format!(
                        "a persistent view cannot read the session variable {}",
                        variable.name()
                    )));
                }
            };
            if let Some(inputs) = &mut state.inputs {
                inputs.others = true;
            }
            let data_type = variable.field().data_type();
            let value = self.resolve_potentially_nested_field(value, data_type, &parts[end..])?;
            return Ok(
                value.map(|value| named_field(&parts[end - 1], data_type, &parts[end..], value))
            );
        }
        Ok(None)
    }

    /// Spark ignores a failed resolution against an output that the operator can discard,
    /// and reports the attribute as unresolved if no other output binds it.
    fn discard_failed_output(
        name: &spec::ObjectName,
        schema: &DFSchemaRef,
        index: usize,
        error: PlanError,
        state: &mut PlanResolverState,
    ) -> PlanError {
        if state
            .missing_input_mut(schema)
            .is_some_and(|input| input.discard(index))
        {
            unresolved_column(name, schema, state)
        } else {
            error
        }
    }

    /// Returns whether Spark fails to extract the nested field from a value of the data type.
    /// Map values and array items resolve before coercion, but extracting a later
    /// field can still fail for the resulting type.
    // TODO: Spark 4.2 propagates NullType through extraction via `applyOrNull`.
    // Support that behavior without changing Spark 3.5–4.1 missing-input recovery.
    fn nested_field_extraction_fails<T: AsRef<str>>(
        &self,
        data_type: &DataType,
        inner: &[T],
    ) -> bool {
        let [name, remaining @ ..] = inner else {
            return false;
        };
        match data_type {
            DataType::Struct(fields) => {
                match find_struct_field(fields, name.as_ref(), self.config.case_sensitive) {
                    Ok(Some(field)) => {
                        self.nested_field_extraction_fails(field.data_type(), remaining)
                    }
                    _ => true,
                }
            }
            DataType::List(field)
            | DataType::LargeList(field)
            | DataType::FixedSizeList(field, _) => match field.data_type() {
                DataType::Struct(fields) => {
                    match find_struct_field(fields, name.as_ref(), self.config.case_sensitive) {
                        Ok(Some(child)) => {
                            let item = Field::new_list_field(child.data_type().clone(), true);
                            self.nested_field_extraction_fails(
                                &DataType::List(Arc::new(item)),
                                remaining,
                            )
                        }
                        _ => true,
                    }
                }
                _ => self.nested_field_extraction_fails(field.data_type(), remaining),
            },
            DataType::Map(field, _) => {
                if let DataType::Struct(fields) = field.data_type()
                    && let Some(value) = fields.get(1)
                {
                    self.nested_field_extraction_fails(value.data_type(), remaining)
                } else {
                    false
                }
            }
            _ => true,
        }
    }

    fn is_literal_function_name(name: &spec::ObjectName) -> bool {
        // The names in Spark's `LiteralFunctionResolution`.
        const LITERAL_FUNCTION_NAMES: [&str; 7] = [
            "current_date",
            "current_timestamp",
            "current_time",
            "current_user",
            "user",
            "session_user",
            "grouping__id",
        ];
        matches!(name.parts(), [part] if LITERAL_FUNCTION_NAMES
            .iter()
            .any(|x| part.as_ref().eq_ignore_ascii_case(x)))
    }

    /// Spark checks a bound reference against the original DataFrame output
    /// before filtering it to surviving attributes. A later projection cannot
    /// make an originally ambiguous unqualified root unambiguous.
    fn verify_plan_attribute_root(
        &self,
        name: &spec::ObjectName,
        plan_id: i64,
        state: &PlanResolverState,
    ) -> PlanResult<()> {
        let Some(schema) = state.get_plan_schema(plan_id) else {
            return Ok(());
        };
        for (qualifier, root, _) in
            Self::generate_qualified_nested_field_candidates(name.parts()).rev()
        {
            let mut origins = self
                .matching_root_fields(
                    schema,
                    qualifier.as_ref(),
                    root.as_ref(),
                    None,
                    Roots::Output,
                    state,
                )
                .map(|(_, _, info)| info.origin());
            let Some(first) = origins.next() else {
                continue;
            };
            if origins.any(|origin| origin != first) {
                let fields = self.matching_root_fields(
                    schema,
                    qualifier.as_ref(),
                    root.as_ref(),
                    None,
                    Roots::Output,
                    state,
                );
                let candidates = fields.map(|(qualifier, _, info)| (qualifier, info.name()));
                return Err(ambiguous_reference(name, candidates));
            }
            break;
        }
        Ok(())
    }

    /// Returns the visible fields of the schema that match the qualifier and root name,
    /// along with their field information.
    fn matching_root_fields<'a>(
        &'a self,
        schema: &'a DFSchema,
        qualifier: Option<&'a Vec<String>>,
        root: &'a str,
        plan_id: Option<i64>,
        roots: Roots,
        state: &'a PlanResolverState,
    ) -> impl Iterator<Item = (Option<&'a TableReference>, &'a FieldRef, &'a FieldInfo)> {
        // Only the fields of the root's name can match, if the state has them by name.
        let (named, all) = match state.root_positions(schema, root) {
            Some(positions) => (positions, 0..0),
            None => (&[][..], 0..schema.fields().len()),
        };
        named
            .iter()
            .copied()
            .chain(all)
            .filter_map(move |position| {
                let (field_qualifier, field) = schema.qualified_field(position);
                if !qualifier_matches(
                    qualifier,
                    field_qualifier,
                    self.config.case_sensitive,
                    state,
                ) {
                    return None;
                }
                let info = state.get_field_info(field.name()).ok()?;
                if plan_id.is_some_and(|id| state.is_of_other_join_input(schema, position, id)) {
                    return None;
                }
                let is_root = match roots {
                    Roots::Output => {
                        !info.is_metadata() && (!info.is_hidden() || qualifier.is_some())
                    }
                    Roots::Metadata => info.is_metadata(),
                };
                (is_root
                    && info.matches(root, plan_id)
                    && (!self.config.case_sensitive || info.name() == root))
                    .then_some((field_qualifier, field, info))
            })
    }

    fn resolve_field_or_nested_field(
        &self,
        name: &spec::ObjectName,
        plan_id: Option<i64>,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<FieldResolution> {
        self.resolve_root_field(name, plan_id, schema, Roots::Output, state)
    }

    fn resolve_root_field(
        &self,
        name: &spec::ObjectName,
        plan_id: Option<i64>,
        schema: &DFSchemaRef,
        roots: Roots,
        state: &mut PlanResolverState,
    ) -> PlanResult<FieldResolution> {
        state.index_root_names(schema);
        let candidates = Self::generate_qualified_nested_field_candidates(name.parts());
        // Spark chooses the most-qualified matching root before extracting nested
        // fields, using its configured resolver for both the qualifier and root name.
        // A missing field in that root cannot select a less-qualified root.
        for (q, root, inner) in candidates.rev() {
            // Reuse the matching fields for extraction rather than scanning the
            // schema again after choosing a qualifier. Stop even if extraction is
            // unsupported: a matching root still shadows less-qualified roots.
            let mut fields =
                self.matching_root_fields(schema, q.as_ref(), root.as_ref(), plan_id, roots, state);
            let Some((qualifier, field, info)) = fields.next() else {
                continue;
            };
            // Spark checks root ambiguity before extracting fields. An unsupported
            // extraction must not hide a second root and bind the first one instead.
            // Spark deduplicates matches of the same attribute (e.g. `SELECT a, a`).
            if fields.any(|(other_qualifier, _, other)| {
                other_qualifier != qualifier || other.origin() != info.origin()
            }) {
                if let Some(plan_id) = plan_id {
                    // The DataFrame itself can have the name twice, or else the input has the
                    // DataFrame twice.
                    self.verify_plan_attribute_root(name, plan_id, state)?;
                    return Err(ambiguous_dataframe_column(&quoted_sql(name)));
                }
                let fields = self.matching_root_fields(
                    schema,
                    q.as_ref(),
                    root.as_ref(),
                    plan_id,
                    roots,
                    state,
                );
                let candidates = fields.map(|(qualifier, _, info)| (qualifier, info.name()));
                return Err(ambiguous_reference(name, candidates));
            }
            return match self.resolve_potentially_nested_field(
                col((qualifier, field)),
                field.data_type(),
                inner,
            )? {
                Some(expr) => Ok(FieldResolution::Resolved(named_field(
                    root,
                    field.data_type(),
                    inner,
                    expr,
                ))),
                None if self.nested_field_extraction_fails(field.data_type(), inner) => {
                    Err(self.missing_column(name, plan_id, schema, state))
                }
                None => Ok(FieldResolution::Unsupported),
            };
        }
        Ok(FieldResolution::Missing)
    }

    /// The error of a `name` that nothing in `schema` has: a field that the column of the name does
    /// not have, or else a column.
    fn missing_column(
        &self,
        name: &spec::ObjectName,
        plan_id: Option<i64>,
        schema: &DFSchemaRef,
        state: &PlanResolverState,
    ) -> PlanError {
        let found = Self::generate_qualified_nested_field_candidates(name.parts())
            .rev()
            .find_map(|(qualifier, root, inner)| {
                let (_, field, _) = self
                    .matching_root_fields(
                        schema,
                        qualifier.as_ref(),
                        root.as_ref(),
                        plan_id,
                        Roots::Output,
                        state,
                    )
                    .next()?;
                Some((Arc::clone(field), root.as_ref().to_string(), inner))
            });
        let unresolved = || unresolved_column(name, &Self::local_schema(schema, state), state);
        let Some((field, mut base, inner)) = found else {
            return unresolved();
        };
        let mut data_type = field.data_type();
        for part in inner {
            let part = part.as_ref();
            if let DataType::List(element) | DataType::LargeList(element) = data_type
                && element.data_type().is_nested()
            {
                data_type = element.data_type();
            }
            match data_type {
                DataType::Struct(fields) => {
                    let wanted = self.merge_name_key(part);
                    let next = fields
                        .iter()
                        .find(|field| self.merge_name_key(field.name()) == wanted);
                    let Some(next) = next else {
                        return no_such_field(part, fields);
                    };
                    data_type = next.data_type();
                    base = format!("{base}.{part}");
                }
                DataType::List(_) | DataType::LargeList(_) | DataType::Map(_, _) => break,
                other => {
                    let Ok(other) = self.sql_type(other) else {
                        break;
                    };
                    return PlanError::condition(
                        "INVALID_EXTRACT_BASE_FIELD_TYPE",
                        &[("base", &format!("\"{base}\"")), ("other", &other)],
                    );
                }
            }
        }
        unresolved()
    }

    fn resolve_aggregate_field(
        &self,
        name: &spec::ObjectName,
        expressions: &[NamedExpr],
    ) -> PlanResult<Option<(String, expr::Expr)>> {
        let [part] = name.parts() else {
            return Ok(None);
        };
        let mut candidates = expressions
            .iter()
            .filter_map(|expr| {
                let NamedExpr {
                    name: agg, expr, ..
                } = expr;
                match agg.as_slice() {
                    [agg] if self.merge_name_key(agg) == self.merge_name_key(part.as_ref()) => {
                        Some((part.as_ref().to_string(), expr.clone()))
                    }
                    _ => None,
                }
            })
            .collect::<Vec<_>>();
        if candidates.len() > 1 {
            let candidates = candidates.iter().map(|(name, _)| (None, name.as_str()));
            return Err(ambiguous_reference(name, candidates));
        }
        Ok(candidates.pop())
    }

    /// Resolves a name whose first part is one of the aliases of `expressions`, and the others are
    /// fields of its value. `schema` is that of the input of the expressions. Returns `None` if no
    /// alias matches, and `Some(None)` if the value does not have the field.
    fn resolve_field_of_alias(
        &self,
        name: &spec::ObjectName,
        expressions: &[NamedExpr],
        schema: &DFSchemaRef,
    ) -> PlanResult<Option<Option<NamedExpr>>> {
        let [root, inner @ ..] = name.parts() else {
            return Ok(None);
        };
        let name = spec::ObjectName::from(vec![root.clone()]);
        let Some((_, expr)) = self.resolve_aggregate_field(&name, expressions)? else {
            return Ok(None);
        };
        let data_type = expr.get_type(schema)?;
        let field = self.resolve_potentially_nested_field(expr, &data_type, inner)?;
        Ok(Some(
            field.map(|expr| named_field(root, &data_type, inner, expr)),
        ))
    }

    fn resolve_hidden_field(
        &self,
        name: &spec::ObjectName,
        plan_id: Option<i64>,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<Option<NamedExpr>> {
        if !state.metadata_columns().is_empty()
            && let FieldResolution::Resolved(field) =
                self.resolve_root_field(name, plan_id, schema, Roots::Metadata, state)?
        {
            return Ok(Some(field));
        }
        let [part] = name.parts() else {
            return Ok(None);
        };
        let mut candidates = schema
            .iter()
            .filter_map(|(qualifier, field)| {
                if qualifier.is_some() && plan_id.is_none() {
                    return None;
                }
                let Ok(info) = state.get_field_info(field.name()) else {
                    return None;
                };
                if !info.is_hidden() {
                    return None;
                }
                if info.matches(part.as_ref(), plan_id)
                    && (!self.config.case_sensitive || info.name() == part.as_ref())
                {
                    Some(NamedExpr::new(
                        vec![part.as_ref().to_string()],
                        expr::Expr::Column(Column::new(qualifier.cloned(), field.name())),
                    ))
                } else {
                    None
                }
            })
            .collect::<Vec<_>>();
        if candidates.len() > 1 {
            let candidates = candidates.iter().flat_map(|field| &field.name);
            let candidates = candidates.map(|name| (None, name.as_str()));
            return Err(ambiguous_reference(name, candidates));
        }
        Ok(candidates.pop())
    }

    fn resolve_outer_field(
        &self,
        name: &spec::ObjectName,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<Option<NamedExpr>> {
        let candidates = |roots| {
            (Self::generate_qualified_nested_field_candidates(name.parts()).rev())
                .map(move |candidate| (roots, candidate))
        };
        for (roots, (q, root, inner)) in
            candidates(Roots::Output).chain(candidates(Roots::Metadata))
        {
            let mut fields =
                self.matching_root_fields(schema, q.as_ref(), root.as_ref(), None, roots, state);
            let Some((qualifier, field, info)) = fields.next() else {
                continue;
            };
            if fields.any(|(other_qualifier, _, other)| {
                other_qualifier != qualifier || other.origin() != info.origin()
            }) {
                return Err(PlanError::analysis(format!(
                    "ambiguous outer attribute: {name:?}"
                )));
            }
            let outer = expr::Expr::OuterReferenceColumn(
                field.clone(),
                Column::new(qualifier.cloned(), field.name()),
            );
            return self
                .resolve_potentially_nested_field(outer, field.data_type(), inner)
                .map(|expr| expr.map(|expr| named_field(root, field.data_type(), inner, expr)));
        }
        Ok(None)
    }

    pub(super) fn resolve_potentially_nested_field<T: AsRef<str>>(
        &self,
        expr: expr::Expr,
        data_type: &DataType,
        inner: &[T],
    ) -> PlanResult<Option<expr::Expr>> {
        match inner {
            [] => Ok(Some(expr)),
            [name, remaining @ ..] => match data_type {
                DataType::Struct(fields) => {
                    let Some(field) =
                        find_struct_field(fields, name.as_ref(), self.config.case_sensitive)?
                    else {
                        return Ok(None);
                    };
                    let args = vec![expr, lit(field.name().to_string())];
                    let expr =
                        expr::Expr::ScalarFunction(ScalarFunction::new_udf(get_field(), args));
                    self.resolve_potentially_nested_field(expr, field.data_type(), remaining)
                }
                DataType::List(field)
                | DataType::LargeList(field)
                | DataType::FixedSizeList(field, _) => {
                    let DataType::Struct(fields) = field.data_type() else {
                        return Ok(None);
                    };
                    let Some(child) =
                        find_struct_field(fields, name.as_ref(), self.config.case_sensitive)?
                    else {
                        return Ok(None);
                    };
                    let expr = ScalarUDF::from(ArrayStructField::new())
                        .call(vec![expr, lit(child.name().to_string())]);
                    let item = Arc::new(Field::new_list_field(
                        child.data_type().clone(),
                        field.is_nullable() || child.is_nullable(),
                    ));
                    let data_type = match data_type {
                        DataType::List(_) => DataType::List(item),
                        DataType::LargeList(_) => DataType::LargeList(item),
                        DataType::FixedSizeList(_, size) => DataType::FixedSizeList(item, *size),
                        _ => unreachable!("list data type matched above"),
                    };
                    self.resolve_potentially_nested_field(expr, &data_type, remaining)
                }
                // The name is the key, which Spark casts from a string.
                DataType::Map(entries, _) => {
                    let DataType::Struct(entry) = entries.data_type() else {
                        return Ok(None);
                    };
                    let [key, value] = entry.as_ref() else {
                        return Ok(None);
                    };
                    let key = SparkCast::cast(
                        lit(name.as_ref().to_string()),
                        &DataType::Utf8,
                        key.data_type(),
                        SparkCastMode::new(self.config.ansi_mode),
                    )?;
                    let expr = array_element(map_extract(expr, key), lit(1));
                    self.resolve_potentially_nested_field(expr, value.data_type(), remaining)
                }
                _ => Ok(None),
            },
        }
    }

    fn generate_qualified_nested_field_candidates<T: AsRef<str>>(
        name: &[T],
    ) -> impl DoubleEndedIterator<Item = (Option<Vec<String>>, &T, &[T])> {
        (0..name.len()).map(|index| {
            let qualifier = (index > 0).then(|| {
                name[..index]
                    .iter()
                    .map(|part| part.as_ref().to_string())
                    .collect()
            });
            (qualifier, &name[index], &name[index + 1..])
        })
    }
}

/// `expr` as the column `root` of a type or, with names in `inner`, as the field of it that these
/// lead to. The column of a field is named by the field alone.
fn named_field<T: AsRef<str>>(
    root: &T,
    data_type: &DataType,
    inner: &[T],
    expr: expr::Expr,
) -> NamedExpr {
    let name = inner.last().unwrap_or(root).as_ref().to_string();
    let named = NamedExpr::new(vec![name], expr);
    match inner {
        [] => named,
        inner => named.with_written(field_path(root.as_ref(), Some(data_type), inner)),
    }
}

/// How the names of expressions write the field of `root` that the names in `inner` lead to. A
/// name can also be a key of a map.
fn field_path<T: AsRef<str>>(root: &str, mut data_type: Option<&DataType>, inner: &[T]) -> String {
    let mut path = root.to_string();
    for name in inner {
        let name = name.as_ref();
        let (fields, is_map) = match data_type {
            Some(DataType::Map(entries, _)) => (Some(entries.data_type()), true),
            Some(
                DataType::List(item) | DataType::LargeList(item) | DataType::FixedSizeList(item, _),
            ) => (Some(item.data_type()), false),
            data_type => (data_type, false),
        };
        path.push_str(&match is_map {
            true => format!("[{name}]"),
            false => format!(".{name}"),
        });
        data_type = match fields {
            Some(DataType::Struct(entry)) if is_map => entry.get(1),
            Some(DataType::Struct(fields)) => {
                fields.iter().find(|x| x.name().eq_ignore_ascii_case(name))
            }
            _ => None,
        }
        .map(|field| field.data_type());
    }
    path
}

/// A qualifier matches a suffix of the relation name, including multipart namespaces.
pub(in crate::resolver) fn qualifier_matches(
    qualifier: Option<&Vec<String>>,
    target: Option<&TableReference>,
    case_sensitive: bool,
    state: &PlanResolverState,
) -> bool {
    let Some(qualifier) = qualifier else {
        return true;
    };
    let Some(target) = target else {
        return false;
    };
    let target = state.relation_name(target);
    qualifier.len() <= target.len()
        && qualifier
            .iter()
            .rev()
            .zip(target.iter().rev())
            .all(|(left, right)| {
                if case_sensitive {
                    left == right
                } else {
                    left.eq_ignore_ascii_case(right)
                }
            })
}

/// Returns the struct field selected by Spark's configured name resolver.
/// More than one match is an ambiguous reference.
pub(super) fn find_struct_field<'a>(
    fields: &'a Fields,
    name: &str,
    case_sensitive: bool,
) -> PlanResult<Option<&'a FieldRef>> {
    let mut matches = fields.iter().filter(|x| {
        if case_sensitive {
            x.name() == name
        } else {
            x.name().eq_ignore_ascii_case(name)
        }
    });
    let field = matches.next();
    if matches.next().is_some() {
        return Err(PlanError::AnalysisError(format!(
            "ambiguous reference to the field: {name}"
        )));
    }
    Ok(field)
}
