use std::fmt::Debug;

use async_recursion::async_recursion;
use datafusion::arrow::datatypes::DataType;
use datafusion_common::DFSchemaRef;
use datafusion_common::tree_node::TreeNode;
use datafusion_expr::{ExprSchemable, WindowFunctionDefinition, expr};
use futures::future::BoxFuture;
use lakeserve_common::spec;
use lakeserve_common::stack::Deeper;
use lakeserve_common_datafusion::utils::items::ItemTaker;

use crate::error::{PlanError, PlanResult};
use crate::function::datetime_utils::{interval_units, with_interval_units};
use crate::resolver::PlanResolver;
use crate::resolver::state::PlanResolverState;

mod argument_casts;
pub(super) mod attribute;
mod cast;
pub(super) mod coercion;
mod function;
mod grouping;
mod lambda;
mod literal;
mod misc;
mod naming;
mod ordering;
mod predicate;
mod sort;
mod subquery;
mod udf;
pub(super) mod unresolved;
mod wildcard;
mod window;

pub(super) use coercion::{Compared, ComparedBy, Comparison};
pub(crate) use coercion::{
    Unified, Widening, cast_implicitly, common_type, unify, with_units_of, with_units_of_value,
};
pub(crate) use ordering::{
    check_distinct_columns, check_distribution_key, check_grouping_key, check_order, type_name,
};
pub(crate) use predicate::coerce_comparison_predicate;
pub(super) use unresolved::unresolved_field;

#[derive(Debug, Clone, PartialEq)]
pub(super) struct NamedExpr {
    /// The name of the expression to be used in projection.
    /// The name can be empty if the expression is not supposed to exist in the resolved
    /// projection (a wildcard expression, a sort expression, etc.).
    /// A list of names may be present for multi-expression (a temporary expression
    /// to be expanded into multiple ones in the projection).
    pub name: Vec<String>,
    pub expr: expr::Expr,
    pub metadata: Vec<(String, String)>,
    /// How the name of an expression around this one writes it, if not by its name: the column of
    /// `st.f` is named `f`, and that of `st.f + 1` is named `(st.f + 1)`.
    pub written: Option<String>,
}

impl NamedExpr {
    pub fn new(name: Vec<String>, expr: expr::Expr) -> Self {
        let metadata = match &expr {
            expr::Expr::Alias(alias) => alias
                .metadata
                .as_ref()
                .map(|x| {
                    x.inner()
                        .iter()
                        .map(|(k, v)| (k.to_string(), v.to_string()))
                        .collect()
                })
                .unwrap_or(vec![]),
            expr::Expr::Literal(_literal, field_metadata) => field_metadata
                .as_ref()
                .map(|x| {
                    x.inner()
                        .iter()
                        .map(|(k, v)| (k.to_string(), v.to_string()))
                        .collect()
                })
                .unwrap_or(vec![]),
            _ => vec![],
        };
        Self {
            name,
            expr,
            metadata,
            written: None,
        }
    }

    pub fn try_from_alias_expr(expr: expr::Expr) -> PlanResult<Self> {
        match expr {
            expr::Expr::Alias(alias) => Ok(Self {
                name: vec![alias.name],
                expr: *alias.expr,
                metadata: alias
                    .metadata
                    .map(|x| x.to_hashmap().into_iter().collect())
                    .unwrap_or(vec![]),
                written: None,
            }),
            _ => Err(PlanError::invalid(
                "alias expected to create named expression",
            )),
        }
    }

    pub fn with_metadata(mut self, metadata: Vec<(String, String)>) -> Self {
        self.metadata = metadata;
        self
    }

    pub fn with_written(mut self, written: String) -> Self {
        self.written = Some(written);
        self
    }

    /// The expression with the text that stands for it in the name of one around it.
    pub fn into_written(self) -> PlanResult<(String, expr::Expr)> {
        let written = match self.written {
            Some(written) => written,
            None => self.name.one()?,
        };
        Ok((written, self.expr))
    }

    /// Gives an interval its units, such as `INTERVAL DAY`, where the expressions around it and the
    /// projection find them.
    pub fn with_interval_units(mut self, schema: &DFSchemaRef) -> PlanResult<Self> {
        if let Some(units) = interval_units(&self.expr, schema.as_ref())? {
            let key = spec::SPARK_INTERVAL_METADATA_KEY;
            self.metadata.retain(|(name, _)| name != key);
            self.metadata.push((key.to_string(), units.to_json()?));
            self.expr = with_interval_units(self.expr, units, schema.as_ref())?;
        }
        Ok(self)
    }
}

impl PlanResolver<'_> {
    /// Resolves a Lakeserve spec expression into a named expression.
    ///
    /// Dispatches to type-specific resolvers based on the expression variant (e.g., Cast, Literal,
    /// Function). Returns a `NamedExpr` containing the resolved expression and display name(s)
    /// for projection/aliasing.
    pub(super) fn resolve_named_expression<'a>(
        &'a self,
        expr: spec::Expr,
        schema: &'a DFSchemaRef,
        state: &'a mut PlanResolverState,
    ) -> Deeper<BoxFuture<'a, PlanResult<NamedExpr>>> {
        Deeper::new(self.resolve_nested_expression(expr, schema, state))
    }

    #[async_recursion]
    async fn resolve_nested_expression(
        &self,
        expr: spec::Expr,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        use spec::Expr;

        match expr {
            Expr::Literal(literal) => self.resolve_expression_literal(literal, state),
            Expr::UnresolvedAttribute {
                name,
                plan_id,
                is_metadata_column,
            } => {
                self.resolve_expression_attribute(name, plan_id, is_metadata_column, schema, state)
            }
            Expr::UnresolvedFunction(function) => {
                self.resolve_expression_function(function, schema, state)
                    .await
            }
            Expr::UnresolvedStar {
                target,
                plan_id,
                wildcard_options,
            } => {
                self.resolve_expression_wildcard(target, plan_id, wildcard_options, schema, state)
                    .await
            }
            Expr::Alias {
                expr,
                name,
                metadata,
            } => {
                self.resolve_expression_alias(*expr, name, metadata, schema, state)
                    .await
            }
            Expr::Cast {
                expr,
                cast_to_type,
                is_try,
                ..
            } => {
                self.resolve_expression_cast(*expr, cast_to_type, is_try, schema, state)
                    .await
            }
            Expr::UnresolvedRegex { col_name, plan_id } => {
                self.resolve_expression_regex(col_name, plan_id, schema, state)
                    .await
            }
            Expr::SortOrder(sort) => {
                self.resolve_expression_sort_order(sort, schema, state)
                    .await
            }
            Expr::LambdaFunction {
                function,
                arguments,
            } => {
                self.resolve_expression_lambda_function(*function, arguments, None, schema, state)
                    .await
            }
            Expr::Window {
                window_function,
                window,
            } => {
                self.resolve_expression_window(*window_function, window, schema, state)
                    .await
            }
            Expr::UnresolvedExtractValue { child, extraction } => {
                self.resolve_expression_extract_value(*child, *extraction, schema, state)
                    .await
            }
            Expr::UpdateFields {
                struct_expression,
                field_name,
                value_expression,
            } => {
                self.resolve_expression_update_fields(
                    *struct_expression,
                    field_name,
                    value_expression.map(|x| *x),
                    schema,
                    state,
                )
                .await
            }
            Expr::UnresolvedNamedLambdaVariable(variable) => {
                self.resolve_expression_named_lambda_variable(variable, schema, state)
                    .await
            }
            Expr::CommonInlineUserDefinedFunction(function) => {
                self.resolve_expression_common_inline_udf(function, schema, state)
                    .await
            }
            Expr::CallFunction {
                function_name,
                arguments,
            } => {
                self.resolve_expression_call_function(function_name, arguments, schema, state)
                    .await
            }
            Expr::DefaultColumnValue => self.resolve_expression_default_column_value(),
            Expr::Placeholder(placeholder) => {
                self.resolve_expression_placeholder(&placeholder, state)
            }
            Expr::Rollup(rollup) => self.resolve_expression_rollup(rollup, schema, state).await,
            Expr::Cube(cube) => self.resolve_expression_cube(cube, schema, state).await,
            Expr::GroupingSets(grouping_sets) => {
                self.resolve_expression_grouping_sets(grouping_sets, schema, state)
                    .await
            }
            Expr::InSubquery {
                expr,
                subquery,
                negated,
            } => {
                // Detect multi-column IN subquery: (a, b) IN (SELECT x, y FROM ...)
                // The SQL parser produces a Tuple which the analyzer converts to
                // UnresolvedFunction("struct", [a, b]).
                if let Expr::UnresolvedFunction(ref f) = *expr
                    && f.function_name.parts() == [spec::Identifier::from("struct")]
                    && f.arguments.len() > 1
                {
                    let arguments = match *expr {
                        Expr::UnresolvedFunction(f) => f.arguments,
                        _ => unreachable!(),
                    };
                    return self
                        .resolve_multi_column_in_subquery(
                            arguments, *subquery, negated, schema, state,
                        )
                        .await;
                }
                self.resolve_expression_in_subquery(*expr, *subquery, negated, schema, state)
                    .await
            }
            Expr::ScalarSubquery { subquery } => {
                self.resolve_expression_scalar_subquery(*subquery, schema, state)
                    .await
            }
            Expr::Exists { subquery, negated } => {
                self.resolve_expression_exists(*subquery, negated, schema, state)
                    .await
            }
            Expr::Subquery {
                plan_id,
                subquery_type,
                in_subquery_values,
                negated,
            } => {
                self.resolve_expression_subquery(
                    plan_id,
                    subquery_type,
                    in_subquery_values,
                    negated,
                    schema,
                    state,
                )
                .await
            }
            Expr::InList {
                expr,
                list,
                negated,
            } => {
                self.resolve_expression_in_list(*expr, list, negated, schema, state)
                    .await
            }
            Expr::IsFalse(expr) => self.resolve_expression_is_false(*expr, schema, state).await,
            Expr::IsNotFalse(expr) => {
                self.resolve_expression_is_not_false(*expr, schema, state)
                    .await
            }
            Expr::IsTrue(expr) => self.resolve_expression_is_true(*expr, schema, state).await,
            Expr::IsNotTrue(expr) => {
                self.resolve_expression_is_not_true(*expr, schema, state)
                    .await
            }
            Expr::IsNull(expr) => self.resolve_expression_is_null(*expr, schema, state).await,
            Expr::IsNotNull(expr) => {
                self.resolve_expression_is_not_null(*expr, schema, state)
                    .await
            }
            Expr::IsUnknown(expr) => {
                self.resolve_expression_is_unknown(*expr, schema, state)
                    .await
            }
            Expr::IsNotUnknown(expr) => {
                self.resolve_expression_is_not_unknown(*expr, schema, state)
                    .await
            }
            Expr::Between {
                expr,
                negated,
                low,
                high,
            } => {
                self.resolve_expression_between(*expr, negated, *low, *high, schema, state)
                    .await
            }
            Expr::IsDistinctFrom { left, right } => {
                self.resolve_expression_is_distinct_from(*left, *right, schema, state)
                    .await
            }
            Expr::IsNotDistinctFrom { left, right } => {
                self.resolve_expression_is_not_distinct_from(*left, *right, schema, state)
                    .await
            }
            Expr::SimilarTo {
                negated,
                expr,
                pattern,
                escape_char,
                case_insensitive,
            } => {
                self.resolve_expression_similar_to(
                    *expr,
                    *pattern,
                    negated,
                    escape_char,
                    case_insensitive,
                    schema,
                    state,
                )
                .await
            }
            // No built-in function takes a `TABLE (...)` argument; only Python user-defined
            // table functions do, and those are not available.
            Expr::Table { .. } => Err(PlanError::unsupported(
                "TABLE (...) arguments are only accepted by Python user-defined table functions, which are not available in this release",
            )),
            Expr::UnresolvedDate { value } => self.resolve_expression_date(value, state),
            Expr::UnresolvedTimestamp {
                value,
                timestamp_type,
            } => self.resolve_expression_timestamp(value, timestamp_type, state),
            Expr::UnresolvedTime { value } => self.resolve_expression_time(value, state),
            Expr::IdentifierClause { expr } => {
                self.resolve_expression_identifier_clause(*expr, schema, state)
                    .await
            }
            // NamedArgument should only appear inside UDF argument lists, not standalone
            Expr::NamedArgument { .. } => Err(PlanError::invalid(
                "named argument expression can only be used in UDF arguments",
            )),
        }
    }

    pub(super) async fn resolve_named_expressions(
        &self,
        expressions: Vec<spec::Expr>,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<Vec<NamedExpr>> {
        let mut results: Vec<NamedExpr> = Vec::with_capacity(expressions.len());
        for expression in expressions {
            let named_expr = self
                .resolve_named_expression(expression, schema, state)
                .await?;
            results.push(named_expr);
        }
        Ok(results)
    }

    pub(super) async fn resolve_expression(
        &self,
        expressions: spec::Expr,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<expr::Expr> {
        let NamedExpr { expr, .. } = self
            .resolve_named_expression(expressions, schema, state)
            .await?;
        Ok(expr)
    }

    /// The condition of an aggregate function's `FILTER` clause and its text, with the checks of
    /// Spark.
    pub(super) async fn resolve_aggregate_filter(
        &self,
        filter: spec::Expr,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<(String, expr::Expr)> {
        let (written, expr) = self
            .resolve_written_expression(filter, schema, state)
            .await?;
        let invalid = |class: &str, expected: &str| {
            PlanError::analysis(format!(
                "[INVALID_AGGREGATE_FILTER.{class}] The FILTER expression \"{written}\" in an aggregate \
                 function is invalid. Expected a FILTER expression {expected}."
            ))
        };
        let is_aggregate = |x: &expr::Expr| match x {
            expr::Expr::AggregateFunction(_) => true,
            expr::Expr::WindowFunction(window) => {
                matches!(window.fun, WindowFunctionDefinition::AggregateUDF(_))
            }
            _ => false,
        };
        if expr.exists(|x| Ok(is_aggregate(x)))? {
            return Err(invalid("CONTAINS_AGGREGATE", "without an aggregation"));
        }
        if expr.exists(|x| Ok(matches!(x, expr::Expr::WindowFunction(_))))? {
            return Err(invalid(
                "CONTAINS_WINDOW_FUNCTION",
                "without a window function",
            ));
        }
        if expr.get_type(schema)? != DataType::Boolean {
            return Err(invalid("NOT_BOOLEAN", "of the BOOLEAN type"));
        }
        Ok((written, expr))
    }

    pub(super) async fn resolve_expressions(
        &self,
        expressions: Vec<spec::Expr>,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<Vec<expr::Expr>> {
        let mut results: Vec<expr::Expr> = Vec::with_capacity(expressions.len());
        for expression in expressions {
            let expr = self.resolve_expression(expression, schema, state).await?;
            results.push(expr);
        }
        Ok(results)
    }

    /// An expression with the text that stands for it in the name of one around it.
    pub(super) async fn resolve_written_expression(
        &self,
        expression: spec::Expr,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<(String, expr::Expr)> {
        self.resolve_named_expression(expression, schema, state)
            .await?
            .into_written()
    }

    /// The values of a list, such as the arguments of a function, each with the text that stands
    /// for it in the name of the expression around them. A star in the list stands for its columns, as if each of them had been written there.
    pub(super) async fn resolve_expression_list(
        &self,
        expressions: Vec<spec::Expr>,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<(Vec<String>, Vec<expr::Expr>)> {
        let mut names: Vec<String> = Vec::with_capacity(expressions.len());
        let mut exprs: Vec<expr::Expr> = Vec::with_capacity(expressions.len());
        for expression in expressions {
            let named = self
                .resolve_named_expression(expression, schema, state)
                .await?;
            for named in self.expand_star(named, schema, state)? {
                let (name, expr) = named.into_written()?;
                names.push(name);
                exprs.push(expr);
            }
        }
        Ok((names, exprs))
    }

    pub(super) async fn resolve_expressions_and_names(
        &self,
        expressions: Vec<spec::Expr>,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<(Vec<String>, Vec<expr::Expr>)> {
        let mut names: Vec<String> = Vec::with_capacity(expressions.len());
        let mut exprs: Vec<expr::Expr> = Vec::with_capacity(expressions.len());
        for expression in expressions {
            let NamedExpr { name, expr, .. } = self
                .resolve_named_expression(expression, schema, state)
                .await?;
            names.push(name.one()?);
            exprs.push(expr);
        }
        Ok((names, exprs))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use datafusion_common::{DFSchema, ScalarValue};
    use datafusion_expr::expr::{Alias, Expr};
    use datafusion_expr::{Operator, ScalarUDF};
    use lakeserve_common::geoarrow::extension::GeoArrowWkbType;
    use lakeserve_common::spec;
    use lakeserve_function::scalar::math::spark_checked_arithmetic::SparkCheckedArithmetic;

    use crate::config::PlanConfig;
    use crate::error::{PlanError, PlanResult};
    use crate::resolver::PlanResolver;
    use crate::resolver::expression::NamedExpr;
    use crate::resolver::state::PlanResolverState;
    use crate::testing::{create_session, execute_sql_error};

    #[tokio::test]
    async fn test_resolve_expression_with_name() -> PlanResult<()> {
        let ctx = create_session()?;
        let resolver = PlanResolver::new(&ctx, Arc::new(PlanConfig::new()?));
        let checked_add = SparkCheckedArithmetic::new(Operator::Plus)
            .map(ScalarUDF::from)
            .ok_or_else(|| PlanError::internal("expected checked addition"))?;

        async fn resolve(resolver: &PlanResolver<'_>, expr: spec::Expr) -> PlanResult<NamedExpr> {
            resolver
                .resolve_named_expression(
                    expr,
                    &Arc::new(DFSchema::empty()),
                    &mut PlanResolverState::new(),
                )
                .await
        }

        assert_eq!(
            resolve(
                &resolver,
                spec::Expr::UnresolvedFunction(spec::UnresolvedFunction {
                    function_name: spec::ObjectName::bare("not"),
                    arguments: vec![spec::Expr::Literal(spec::Literal::Boolean {
                        value: Some(true)
                    })],
                    named_arguments: vec![],
                    is_distinct: false,
                    is_user_defined_function: false,
                    is_internal: None,
                    ignore_nulls: None,
                    filter: None,
                    order_by: None,
                })
            )
            .await?,
            NamedExpr {
                name: vec!["(NOT true)".to_string()],
                expr: Expr::Not(Box::new(Expr::Literal(
                    ScalarValue::Boolean(Some(true)),
                    None
                ))),
                metadata: Default::default(),
                written: None,
            }
        );

        assert_eq!(
            resolve(
                &resolver,
                spec::Expr::Alias {
                    // This name "b" is overridden by the outer name "c".
                    expr: Box::new(spec::Expr::Alias {
                        // The resolver assigns a name (a human-readable string) for the function,
                        // and is then overridden by the explicitly specified outer name.
                        expr: Box::new(spec::Expr::UnresolvedFunction(spec::UnresolvedFunction {
                            function_name: spec::ObjectName::bare("+"),
                            arguments: vec![
                                spec::Expr::Alias {
                                    // The resolver assigns a name "1" for the literal,
                                    // and is then overridden by the explicitly specified name.
                                    expr: Box::new(spec::Expr::Literal(spec::Literal::Int32 {
                                        value: Some(1)
                                    })),
                                    name: vec!["a".to_string().into()],
                                    metadata: None,
                                },
                                // The resolver assigns a name "2" for the literal.
                                spec::Expr::Literal(spec::Literal::Int32 { value: Some(2) }),
                            ],
                            named_arguments: vec![],
                            is_distinct: false,
                            is_user_defined_function: false,
                            is_internal: None,
                            ignore_nulls: None,
                            filter: None,
                            order_by: None
                        })),
                        name: vec!["b".to_string().into()],
                        metadata: None,
                    }),
                    name: vec!["c".to_string().into()],
                    metadata: None,
                }
            )
            .await?,
            NamedExpr {
                name: vec!["c".to_string()],
                expr: Expr::Alias(Alias {
                    expr: Box::new(Expr::Alias(Alias {
                        expr: Box::new(checked_add.call(vec![
                            Expr::Alias(Alias {
                                expr: Box::new(Expr::Literal(ScalarValue::Int32(Some(1)), None)),
                                name: "a".to_string(),
                                relation: None,
                                metadata: None,
                            }),
                            Expr::Literal(ScalarValue::Int32(Some(2)), None),
                        ])),
                        relation: None,
                        name: "b".to_string(),
                        metadata: None,
                    })),
                    relation: None,
                    name: "c".to_string(),
                    metadata: None,
                }),
                metadata: Default::default(),
                written: Some("(1 AS a + 2) AS b AS c".to_string()),
            },
        );

        Ok(())
    }

    fn assert_metadata_value(
        metadata_map: &HashMap<String, String>,
        key: &str,
        expected_value: &str,
    ) {
        assert_eq!(
            metadata_map.get(key),
            Some(&expected_value.to_string()),
            "Expected {} in metadata, got: {:?}",
            key,
            metadata_map
        );
    }

    #[tokio::test]
    async fn test_st_geomfromwkb_returns_geometry_metadata() -> PlanResult<()> {
        let ctx = create_session()?;
        let resolver = PlanResolver::new(&ctx, Arc::new(PlanConfig::new()?));

        let result = resolver
            .resolve_named_expression(
                spec::Expr::UnresolvedFunction(spec::UnresolvedFunction {
                    function_name: spec::ObjectName::bare("st_geomfromwkb"),
                    arguments: vec![spec::Expr::Literal(spec::Literal::Binary {
                        value: Some(vec![
                            1, 1, 0, 0, 0, 0, 0, 0, 0, 0, 240, 255, 63, 0, 0, 0, 0, 0, 0, 64,
                        ]),
                    })],
                    named_arguments: vec![],
                    is_distinct: false,
                    is_user_defined_function: false,
                    is_internal: None,
                    ignore_nulls: None,
                    filter: None,
                    order_by: None,
                }),
                &Arc::new(DFSchema::empty()),
                &mut PlanResolverState::new(),
            )
            .await?;

        let metadata: Vec<(String, String)> = result.metadata.iter().as_slice().to_vec();
        let metadata_map: HashMap<_, _> = metadata.clone().into_iter().collect();

        assert_metadata_value(
            &metadata_map,
            arrow_schema::extension::EXTENSION_TYPE_NAME_KEY,
            GeoArrowWkbType::NAME,
        );
        assert_metadata_value(
            &metadata_map,
            arrow_schema::extension::EXTENSION_TYPE_METADATA_KEY,
            r#"{"crs":"SRID:0"}"#,
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_st_geogfromwkb_returns_geography_metadata() -> PlanResult<()> {
        let ctx = create_session()?;
        let resolver = PlanResolver::new(&ctx, Arc::new(PlanConfig::new()?));

        let result = resolver
            .resolve_named_expression(
                spec::Expr::UnresolvedFunction(spec::UnresolvedFunction {
                    function_name: spec::ObjectName::bare("st_geogfromwkb"),
                    arguments: vec![spec::Expr::Literal(spec::Literal::Binary {
                        value: Some(vec![
                            1, 1, 0, 0, 0, 0, 0, 0, 0, 0, 240, 255, 63, 0, 0, 0, 0, 0, 0, 64,
                        ]),
                    })],
                    named_arguments: vec![],
                    is_distinct: false,
                    is_user_defined_function: false,
                    is_internal: None,
                    ignore_nulls: None,
                    filter: None,
                    order_by: None,
                }),
                &Arc::new(DFSchema::empty()),
                &mut PlanResolverState::new(),
            )
            .await?;

        let metadata: Vec<(String, String)> = result.metadata.iter().as_slice().to_vec();
        let metadata_map: HashMap<_, _> = metadata.clone().into_iter().collect();

        assert_metadata_value(
            &metadata_map,
            arrow_schema::extension::EXTENSION_TYPE_NAME_KEY,
            GeoArrowWkbType::NAME,
        );
        assert_metadata_value(
            &metadata_map,
            arrow_schema::extension::EXTENSION_TYPE_METADATA_KEY,
            r#"{"crs":"OGC:CRS84","edges":"spherical"}"#,
        );

        Ok(())
    }

    #[tokio::test]
    async fn table_argument_of_a_built_in_function_is_not_supported() -> PlanResult<()> {
        let error = execute_sql_error("SELECT abs(TABLE(SELECT 1 AS x))", true).await?;
        assert!(
            error.contains(
                "TABLE (...) arguments are only accepted by Python user-defined table functions"
            ),
            "{error}"
        );
        Ok(())
    }
}
