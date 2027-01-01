use std::sync::Arc;

use arrow::datatypes::{DataType, Field};
use datafusion_common::DFSchemaRef;
use datafusion_expr::expr::ScalarFunction;
use datafusion_expr::registry::FunctionRegistry;
use datafusion_expr::{Expr, ExprSchemable, and, cast, expr, or};
use datafusion_functions::core::getfield::GetFieldFunc;
use lakeserve_catalog::manager::CatalogManager;
use lakeserve_common::error_condition::quoted_name;
use lakeserve_common::spec;
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
use lakeserve_common_datafusion::session::plan::PlanService;
use lakeserve_common_datafusion::utils::items::ItemTaker;
use lakeserve_function::scalar::explode::{Explode, ExplodeKind};
use lakeserve_function::scalar::multi_expr::MultiExpr;
use lakeserve_function::scalar::spark_cast::SparkCastMode;
use lakeserve_function::scalar::vector::norm::VectorNorm;

use crate::error::{PlanError, PlanResult};
use crate::function::argument_count::check_argument_count;
use crate::function::common::{
    AggFunction, AggFunctionBuilder, AggFunctionInput, FunctionContextInput, ScalarFunctionInput,
};
use crate::function::signature::arrange_named_arguments;
use crate::function::{
    cast_function_type, get_built_in_aggregate_function, get_built_in_function,
    is_higher_order_function, is_window_only_function, unknown_function_error,
};
use crate::resolver::PlanResolver;
use crate::resolver::expression::NamedExpr;
use crate::resolver::expression::cast::keeps_name_in_cast;
use crate::resolver::expression::lambda::is_spec_lambda_argument;
use crate::resolver::expression::naming::AggregateClauses;
use crate::resolver::expression::predicate::{
    coerce_ansi_float_widening, coerce_comparison_predicate,
};
use crate::resolver::expression::wildcard::is_star;
use crate::resolver::state::PlanResolverState;

/// The most terms of a chain of `AND` or `OR` that nest from the left. What evaluates them may
/// evaluate a term for only the rows that the terms before it left open, if those are few, as
/// `b <> 0 AND a / b > 1` relies on where division by zero is an error. No engine promises that,
/// and with one level of nesting for each term, a longer chain did not fit the stack: it is a
/// balanced tree, in which that holds within each half.
const MAX_LEFT_DEEP_CHAIN: usize = 512;

impl PlanResolver<'_> {
    pub(super) async fn resolve_expression_function(
        &self,
        function: spec::UnresolvedFunction,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        if let Some(operator) = function.as_logical_chain() {
            return self
                .resolve_logical_chain(operator, function.arguments, schema, state)
                .await;
        }
        let mut scope = state.enter_config_scope();
        let state = scope.state();
        let spec::UnresolvedFunction {
            function_name,
            arguments,
            named_arguments,
            is_distinct,
            is_user_defined_function: _,
            is_internal: _,
            ignore_nulls,
            filter,
            order_by,
        } = function;

        let Ok(function_name) = <Vec<String>>::from(function_name).one() else {
            return Err(PlanError::unsupported("qualified function name"));
        };
        // The DataFrame API has named arguments among the others, and SQL and PySpark's registered
        // functions have them apart.
        let (arguments, names) = Self::extract_kwargs(arguments);
        let mut positional = Vec::with_capacity(arguments.len());
        let mut named: Vec<(String, spec::Expr)> = vec![];
        for (argument, name) in arguments.into_iter().zip(names) {
            match name {
                Some(name) => named.push((name, argument)),
                None => positional.push(argument),
            }
        }
        named.extend(
            named_arguments
                .into_iter()
                .map(|(name, argument)| (name.into(), argument)),
        );

        // A name assigned twice is Spark's DUPLICATE_ROUTINE_PARAMETER_ASSIGNMENT analysis error.
        {
            let mut seen_kwarg_names = std::collections::HashSet::new();
            for (name, _) in &named {
                if !seen_kwarg_names.insert(name.as_str()) {
                    return Err(PlanError::AnalysisError(format!(
                        "[DUPLICATE_ROUTINE_PARAMETER_ASSIGNMENT.DOUBLE_NAMED_ARGUMENT_REFERENCE] \
                         Duplicate named argument: '{name}' is assigned more than once."
                    )));
                }
            }
        }

        let catalog_manager = self.ctx.extension::<CatalogManager>()?;
        if let Some(function) = catalog_manager.sql_function(&function_name)? {
            let unsupported = [
                (is_distinct, "DISTINCT"),
                (filter.is_some(), "FILTER CLAUSE"),
                (ignore_nulls.is_some(), "IGNORE NULLS"),
                (order_by.is_some(), "WITHIN GROUP (ORDER BY ...)"),
            ];
            if let Some((_, clause)) = unsupported.iter().find(|(given, _)| *given) {
                return Err(PlanError::analysis(format!(
                    "[INVALID_SQL_SYNTAX.FUNCTION_WITH_UNSUPPORTED_SYNTAX] Invalid SQL syntax: The function `{}` does not support {clause}.",
                    function.name
                )));
            }
            return self
                .resolve_sql_function_call(&function, positional, named, schema, state)
                .await;
        }

        let canonical_function_name = function_name.to_ascii_lowercase();
        let arguments = arrange_named_arguments(&canonical_function_name, positional, named)?;
        // A function registered with the catalog manager takes precedence over a built-in
        // function of the same name. Registering functions belongs to Python UDF support, which
        // is a work in progress and not reachable from any public API (see
        // `lakeserve_common::unsupported`), so only internal callers register them.
        let registered = catalog_manager.get_function(&canonical_function_name)?;
        // A star stands for any number of arguments.
        let has_star = arguments
            .iter()
            .any(|argument| matches!(argument, spec::Expr::UnresolvedStar { .. }));
        if registered.is_none() && !has_star {
            check_argument_count(&canonical_function_name, arguments.len())?;
        }
        let plain = !is_distinct && filter.is_none() && order_by.is_none();
        if registered.is_none() && !has_star && plain && canonical_function_name == "between" {
            let [value, low, high] = arguments.try_into().map_err(|_| {
                PlanError::internal("between has three arguments once they are counted")
            })?;
            return self
                .resolve_expression_between(value, false, low, high, schema, state)
                .await;
        }
        // For functions that accept a date-part keyword as the first argument
        // (e.g., DATEDIFF(DAY, start, end)), convert the unresolved attribute
        // to a string literal before resolution.
        let arguments = Self::convert_date_part_argument(&canonical_function_name, arguments);

        // For `mode() WITHIN GROUP (ORDER BY col)`, move the sort expression and a
        // tie-break sentinel into the argument list before resolution, so that the
        // aggregate function receives the column and the output column name can be
        // derived from the argument display names.
        let (arguments, order_by) =
            Self::convert_mode_within_group(&canonical_function_name, arguments, order_by)?;

        let has_spec_lambda_argument = arguments.iter().any(is_spec_lambda_argument);

        let (mut argument_display_names, arguments) = if canonical_function_name == "struct" {
            self.resolve_struct_expressions_and_names(arguments, schema, state)
                .await?
        } else if has_spec_lambda_argument && is_higher_order_function(&canonical_function_name) {
            self.resolve_higher_order_function_arguments(
                &canonical_function_name,
                arguments,
                schema,
                state,
            )
            .await?
        } else {
            self.resolve_function_arguments(
                &canonical_function_name,
                is_distinct,
                arguments,
                schema,
                state,
            )
            .await?
        };

        if registered.is_none() && has_star && canonical_function_name != "count" {
            check_argument_count(&canonical_function_name, arguments.len())?;
        }
        let has_lambda_argument = arguments.iter().any(|x| matches!(x, expr::Expr::Lambda(_)));

        // As in Spark, a column has the name that a built-in function is known by, however the
        // query writes it.
        let shown_name = match registered {
            Some(_) => function_name.as_str(),
            None => canonical_function_name.as_str(),
        };
        if registered.is_none()
            && let Some(cast_to_type) = cast_function_type(&canonical_function_name)
        {
            if is_distinct || ignore_nulls.is_some() || filter.is_some() || order_by.is_some() {
                return Err(PlanError::invalid("invalid scalar function clause"));
            }
            let cast_to_type = self.resolve_data_type(&cast_to_type, state)?;
            let expr = self.cast_explicitly(
                arguments.one()?,
                &Field::new("value", cast_to_type, true),
                SparkCastMode::new(self.config.ansi_mode),
                schema,
            )?;
            // Spark names the column after the argument.
            return Ok(NamedExpr::new(argument_display_names, expr));
        }
        let mut clauses = AggregateClauses::default();
        let func = match registered {
            Some(udf) => {
                if ignore_nulls.is_some() || filter.is_some() || order_by.is_some() {
                    return Err(PlanError::invalid("invalid scalar function clause"));
                }
                expr::Expr::ScalarFunction(ScalarFunction {
                    func: std::sync::Arc::new(udf),
                    args: arguments,
                })
            }
            _ => {
                match get_built_in_function(&canonical_function_name) {
                    Ok(func) => {
                        let clauses = [
                            ("DISTINCT", is_distinct),
                            ("FILTER CLAUSE", filter.is_some()),
                            ("IGNORE NULLS", ignore_nulls.is_some()),
                            ("WITHIN GROUP (ORDER BY ...)", order_by.is_some()),
                        ];
                        if let Some((clause, _)) = clauses.iter().find(|(_, used)| *used) {
                            return Err(PlanError::condition(
                                "INVALID_SQL_SYNTAX.FUNCTION_WITH_UNSUPPORTED_SYNTAX",
                                &[
                                    ("prettyName", &quoted_name(&[&canonical_function_name])),
                                    ("syntax", clause),
                                ],
                            ));
                        }
                        // A TIMESTAMP is an instant that Spark's functions read in the session
                        // time zone, wherever it comes from: a table column labelled UTC takes
                        // the session time zone's label, which changes no value.
                        let session_timezone = self.config.session_timezone_label();
                        let arguments = arguments
                            .into_iter()
                            .map(|argument| match argument.get_type(schema) {
                                Ok(DataType::Timestamp(unit, Some(timezone)))
                                    if timezone != session_timezone =>
                                {
                                    cast(
                                        argument,
                                        DataType::Timestamp(
                                            unit,
                                            Some(Arc::clone(&session_timezone)),
                                        ),
                                    )
                                }
                                _ => argument,
                            })
                            .collect();
                        let arguments = self.cast_arguments(
                            &canonical_function_name,
                            arguments,
                            &argument_display_names,
                            None,
                            schema,
                        )?;
                        let input = ScalarFunctionInput {
                            arguments,
                            function_context: FunctionContextInput {
                                argument_display_names: &argument_display_names,
                                plan_config: &self.config,
                                session_context: self.ctx,
                                schema,
                            },
                        };
                        func(input)?
                    }
                    _ => match self.aggregate_function(&canonical_function_name) {
                        Ok(func) => {
                            let (condition, filter) = match filter {
                                Some(x) => {
                                    let (condition, filter) =
                                        self.resolve_aggregate_filter(*x, schema, state).await?;
                                    (Some(condition), Some(Box::new(filter)))
                                }
                                None => (None, None),
                            };
                            let order_by = match order_by {
                                Some(x) => Some(
                                    self.resolve_written_sort_orders(x, false, schema, state)
                                        .await?,
                                ),
                                None => None,
                            };
                            clauses = AggregateClauses::new(
                                &canonical_function_name,
                                ignore_nulls,
                                order_by.as_deref(),
                                condition,
                            );
                            let order_by = order_by.into_iter().flatten();
                            let order_by = order_by.map(|(_, sort)| sort).collect();
                            let arguments = self.cast_arguments(
                                &canonical_function_name,
                                arguments,
                                &argument_display_names,
                                filter.as_deref(),
                                schema,
                            )?;
                            let input = AggFunctionInput {
                                arguments,
                                distinct: is_distinct,
                                ignore_nulls,
                                filter,
                                order_by,
                                preserve_count_argument_columns: state
                                    .config()
                                    .preserve_count_argument_columns,
                                function_context: FunctionContextInput {
                                    argument_display_names: &argument_display_names,
                                    plan_config: &self.config,
                                    session_context: self.ctx,
                                    schema,
                                },
                            };
                            func(input)?
                        }
                        _ => {
                            return Err(
                                self.unknown_function(&function_name, &argument_display_names)?
                            );
                        }
                    },
                }
            }
        };
        // Seen here too, as resolving evaluates some arguments, such as a limit, to constants.
        if let Some(inputs) = &mut state.inputs {
            inputs.others |= !crate::kept::is_repeatable(&func)?;
        }
        let func = coerce_comparison_predicate(func, schema, &self.config)?;
        let func = coerce_ansi_float_widening(func, schema, &self.config)?;

        // DataFusion lambda variables carry no type until resolved against the schema.
        // Lakeserve bypasses the DataFusion SQL planner, so resolution happens here — but
        // only when not inside an enclosing lambda scope: a higher-order function
        // nested in another lambda body has free variables that only the outermost
        // resolution, which sees the whole expression tree, can bind.
        let func = if has_lambda_argument && !state.in_lambda_scope() {
            func.resolve_lambda_variables(schema)?.data
        } else {
            func
        };

        // Only the built-in norm displays its default degree, not same-named UDFs.
        if let Expr::ScalarFunction(function) = &func
            && function.func.inner().is::<VectorNorm>()
            && function.args.len() == 1
        {
            argument_display_names.push("2.0".to_string());
        }
        let service = self.ctx.extension::<PlanService>()?;
        // A single-field inline (also `json_tuple` and `stack`, which lower to one) uses the
        // scalar rewrite path, so preserve its field name here. Explicit aliases are applied by
        // the caller.
        let name = if let Expr::ScalarFunction(function) = &func
            && let Some(explode) = function.func.inner().downcast_ref::<Explode>()
            && matches!(
                explode.kind(),
                ExplodeKind::Inline | ExplodeKind::InlineOuter
            )
            && let DataType::Struct(fields) = func.get_type(schema)?
            && let [field] = fields.as_ref()
        {
            field.name().to_string()
        } else {
            let call = service.plan_formatter().function_to_string(
                clauses.function(shown_name),
                argument_display_names.iter().map(|x| x.as_str()).collect(),
                is_distinct,
            )?;
            clauses.add_to(call)
        };

        // Extract metadata from UDF if it implements return_field_from_args
        let metadata = if let expr::Expr::ScalarFunction(ScalarFunction {
            func: udf, args, ..
        }) = &func
        {
            extract_metadata_from_udf(udf, args)?
        } else {
            vec![]
        };
        // PostgreSQL's text of a column stands for a cast, whose column keeps that name too.
        let column = match (&func, argument_display_names.as_slice()) {
            (Expr::ScalarFunction(function), [column, _])
                if canonical_function_name == "pg_text"
                    && function.args.first().is_some_and(keeps_name_in_cast) =>
            {
                Some(column.clone())
            }
            _ => None,
        };
        let call = match column {
            Some(column) => NamedExpr::new(vec![column], func).with_written(name),
            None => NamedExpr::new(vec![name], func),
        };
        call.with_metadata(metadata).with_interval_units(schema)
    }

    /// The error of the call of a function `name` that neither takes its rows one by one nor
    /// aggregates them.
    fn unknown_function(&self, name: &str, arguments: &[String]) -> PlanResult<PlanError> {
        if is_window_only_function(&name.to_ascii_lowercase()) {
            let call = format!("\"{name}({})\"", arguments.join(", "));
            return Ok(PlanError::condition(
                "WINDOW_FUNCTION_WITHOUT_OVER_CLAUSE",
                &[("funcName", &call)],
            ));
        }
        let manager = self.ctx.extension::<CatalogManager>()?;
        let mut schema = vec![manager.default_catalog()?.to_string()];
        schema.extend(Vec::<String>::from(manager.default_database()?));
        Ok(unknown_function_error(name, Some(&quoted_name(&schema))))
    }

    /// A built-in aggregate function, or else one that the server registered in the session.
    fn aggregate_function(&self, name: &str) -> PlanResult<AggFunction> {
        get_built_in_aggregate_function(name).or_else(|error| {
            let function = self.ctx.udaf(name).map_err(|_| error)?;
            Ok(AggFunctionBuilder::default(move || Arc::clone(&function)))
        })
    }

    /// Resolves a long chain of `AND` or `OR` to what its nested calls resolve to, but for how a
    /// chain of more than [`MAX_LEFT_DEEP_CHAIN`] terms nests.
    async fn resolve_logical_chain(
        &self,
        operator: spec::LogicalOperator,
        terms: Vec<spec::Expr>,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        let (names, terms) = self.resolve_expression_list(terms, schema, state).await?;
        let service = self.ctx.extension::<PlanService>()?;
        let name = service.plan_formatter().function_to_string(
            operator.function_name(),
            names.iter().map(|x| x.as_str()).collect(),
            false,
        )?;
        // As of any built-in function, arguments that are timestamps take the session's time zone.
        let session_timezone = self.config.session_timezone_label();
        let mut terms = terms
            .into_iter()
            .map(|term| match term.get_type(schema) {
                Ok(DataType::Timestamp(unit, Some(timezone))) if timezone != session_timezone => {
                    cast(
                        term,
                        DataType::Timestamp(unit, Some(Arc::clone(&session_timezone))),
                    )
                }
                _ => term,
            })
            .collect::<Vec<_>>();
        let join = |left, right| match operator {
            spec::LogicalOperator::And => and(left, right),
            spec::LogicalOperator::Or => or(left, right),
        };
        let expr = if terms.len() <= MAX_LEFT_DEEP_CHAIN {
            terms.into_iter().reduce(join)
        } else {
            while terms.len() > 1 {
                let mut rest = terms.into_iter();
                terms = std::iter::from_fn(|| {
                    let left = rest.next()?;
                    Some(match rest.next() {
                        Some(right) => join(left, right),
                        None => left,
                    })
                })
                .collect();
            }
            terms.pop()
        };
        let expr = expr.ok_or_else(|| PlanError::internal("a chain without terms"))?;
        if let Some(inputs) = &mut state.inputs {
            inputs.others |= !crate::kept::is_repeatable(&expr)?;
        }
        Ok(NamedExpr::new(vec![name], expr))
    }

    pub(super) async fn resolve_expression_call_function(
        &self,
        function_name: spec::ObjectName,
        arguments: Vec<spec::Expr>,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        let function = spec::UnresolvedFunction {
            function_name,
            arguments,
            named_arguments: vec![],
            is_distinct: false,
            is_user_defined_function: false,
            is_internal: None,
            ignore_nulls: None,
            filter: None,
            order_by: None,
        };
        self.resolve_expression_function(function, schema, state)
            .await
    }

    /// The arguments of a function with their display names. The star of `count(*)` stays one, and
    /// as in Spark, `count` does not take the star of one relation, which would count only the
    /// rows without a NULL.
    pub(super) async fn resolve_function_arguments(
        &self,
        function_name: &str,
        is_distinct: bool,
        arguments: Vec<spec::Expr>,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<(Vec<String>, Vec<Expr>)> {
        if function_name == "count"
            && let [spec::Expr::UnresolvedStar { target, .. }] = arguments.as_slice()
        {
            if target.is_none() && !is_distinct {
                return self
                    .resolve_expressions_and_names(arguments, schema, state)
                    .await;
            }
            let target = target.clone();
            let star = self
                .resolve_named_expression(arguments.one()?, schema, state)
                .await?;
            if let Some(target) = target
                && is_star(&star.expr)
            {
                let target = <Vec<String>>::from(target).join(".");
                return Err(PlanError::analysis(format!(
                    "count({target}.*) is not allowed. Please use count(*) or expand the columns \
                     manually, e.g. count(col1, col2)."
                )));
            }
            let columns = self.expand_star(star, schema, state)?;
            return Ok(columns
                .into_iter()
                .map(NamedExpr::into_written)
                .collect::<PlanResult<Vec<_>>>()?
                .into_iter()
                .unzip());
        }
        self.resolve_expression_list(arguments, schema, state).await
    }

    async fn resolve_struct_expressions_and_names(
        &self,
        expressions: Vec<spec::Expr>,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<(Vec<String>, Vec<expr::Expr>)> {
        let mut names: Vec<String> = vec![];
        let mut exprs: Vec<expr::Expr> = vec![];

        for expression in expressions {
            let is_named_reference = matches!(
                &expression,
                spec::Expr::UnresolvedAttribute { .. }
                    | spec::Expr::UnresolvedNamedLambdaVariable(_)
            );
            // Preserve named references before resolution lowers field access to functions.
            let field_name = match &expression {
                spec::Expr::UnresolvedAttribute { name, .. }
                | spec::Expr::UnresolvedNamedLambdaVariable(
                    spec::UnresolvedNamedLambdaVariable { name },
                ) => name.parts().last().map(|x| x.as_ref().to_string()),
                spec::Expr::UnresolvedExtractValue { extraction, .. } => {
                    match extraction.as_ref() {
                        spec::Expr::Literal(spec::Literal::Utf8 { value }) => value.clone(),
                        spec::Expr::UnresolvedAttribute { name, .. } => match name.parts() {
                            [field] => Some(field.as_ref().to_string()),
                            _ => None,
                        },
                        _ => None,
                    }
                }
                _ => None,
            };
            let NamedExpr {
                name,
                expr,
                written,
                ..
            } = self
                .resolve_named_expression(expression, schema, state)
                .await?;
            // A string map key is not a struct field name in the Column API.
            let field_name = if is_named_reference
                || matches!(&expr, Expr::ScalarFunction(f) if f.func.inner().is::<GetFieldFunc>())
            {
                field_name
            } else {
                None
            };

            let is_multi_expr = matches!(
                &expr,
                Expr::ScalarFunction(f) if f.func.inner().is::<MultiExpr>()
            );
            match expr {
                expr if is_star(&expr) || is_multi_expr => {
                    for field in self.expand_star(NamedExpr::new(name, expr), schema, state)? {
                        let name = field.name.one()?;
                        exprs.push(match field.expr {
                            expr @ Expr::Column(_) => expr,
                            expr => expr.alias(&name),
                        });
                        names.push(name);
                    }
                }
                other => {
                    names.push(match written {
                        Some(written) => written,
                        None => name.one()?,
                    });
                    // A reference may resolve to an alias with different casing.
                    let other = match field_name {
                        Some(field_name) if !matches!(other, Expr::Column(_)) => {
                            other.alias(field_name)
                        }
                        _ => other,
                    };
                    exprs.push(other);
                }
            }
        }

        Ok((names, exprs))
    }

    /// For `mode() WITHIN GROUP (ORDER BY col)`, move the sort expression into the
    /// argument list along with a tie-break sentinel literal derived from the sort
    /// direction. Spark returns the lowest value among equally frequent values for
    /// ascending order and the highest for descending order, so this canonicalizes
    /// the WITHIN GROUP syntax to the same argument form as `mode(col, deterministic)`
    /// for both the aggregate function and the output column name formatter.
    pub(super) fn convert_mode_within_group(
        function_name: &str,
        arguments: Vec<spec::Expr>,
        order_by: Option<Vec<spec::SortOrder>>,
    ) -> PlanResult<(Vec<spec::Expr>, Option<Vec<spec::SortOrder>>)> {
        if function_name.trim().to_lowercase() != "mode" {
            return Ok((arguments, order_by));
        }
        let Some(sorts) = order_by else {
            // order_by on UnresolvedFunction is populated exclusively from the within_group clause.
            return Ok((arguments, None));
        };
        if !arguments.is_empty() {
            return Err(PlanError::invalid(
                "mode() with WITHIN GROUP does not take arguments",
            ));
        }
        let spec::SortOrder {
            child,
            direction,
            null_ordering: _,
        } = sorts.one()?;
        let tie_break = match direction {
            spec::SortDirection::Descending => "highest",
            spec::SortDirection::Ascending | spec::SortDirection::Unspecified => "lowest",
        };
        Ok((
            vec![
                *child,
                spec::Expr::Literal(spec::Literal::Utf8 {
                    value: Some(tie_break.to_string()),
                }),
            ],
            None,
        ))
    }

    /// For functions that accept a date-part keyword as their first argument
    /// (e.g., `DATEDIFF(DAY, start, end)`, `TIMESTAMPDIFF(HOUR, start, end)`),
    /// convert the first argument from an unresolved attribute to a string literal.
    fn convert_date_part_argument(
        function_name: &str,
        mut arguments: Vec<spec::Expr>,
    ) -> Vec<spec::Expr> {
        const DATE_PART_FUNCTIONS: &[&str] = &[
            "date_add",
            "dateadd",
            "datediff",
            "date_diff",
            "timestampadd",
            "timestamp_add",
            "timediff",
            "timestampdiff",
            "timestamp_diff",
        ];
        if arguments.len() >= 3
            && DATE_PART_FUNCTIONS.contains(&function_name.trim().to_lowercase().as_str())
            && let spec::Expr::UnresolvedAttribute { ref name, .. } = arguments[0]
        {
            let parts: Vec<String> = name.clone().into();
            if parts.len() == 1 {
                arguments[0] = spec::Expr::Literal(spec::Literal::Utf8 {
                    value: Some(parts.into_iter().next().unwrap_or_default()),
                });
            }
        }
        arguments
    }
}

/// Extract metadata from a UDF by calling return_field_from_args with real argument information
fn extract_metadata_from_udf(
    udf: &std::sync::Arc<datafusion_expr::ScalarUDF>,
    args: &[expr::Expr],
) -> PlanResult<Vec<(String, String)>> {
    use std::sync::Arc;

    use datafusion::arrow::datatypes::{DataType, Field};
    use datafusion_common::ScalarValue;
    use datafusion_expr::{ExprSchemable, ReturnFieldArgs};

    // Extract real field types from the resolved expressions
    let empty_schema = datafusion_common::DFSchema::empty();
    let arg_fields: Vec<Arc<Field>> = args
        .iter()
        .enumerate()
        .map(|(i, arg)| {
            let data_type = arg.get_type(&empty_schema).unwrap_or(DataType::Null);
            Arc::new(Field::new(format!("arg_{}", i), data_type, true))
        })
        .collect();

    // Extract literal scalar values from expressions
    let mut scalar_values = Vec::new();

    for arg in args {
        if let expr::Expr::Literal(scalar_value, _) = arg {
            scalar_values.push(scalar_value.clone());
        } else {
            scalar_values.push(ScalarValue::Null);
        }
    }

    let scalar_refs: Vec<Option<&ScalarValue>> = scalar_values
        .iter()
        .map(|v| if v.is_null() { None } else { Some(v) })
        .collect();

    let return_field_args = ReturnFieldArgs {
        arg_fields: &arg_fields,
        scalar_arguments: &scalar_refs,
    };

    // Try to extract metadata, but don't fail if it doesn't work
    match udf.return_field_from_args(return_field_args) {
        Ok(field) => Ok(field
            .metadata()
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect()),
        _ => Ok(vec![]),
    }
}
