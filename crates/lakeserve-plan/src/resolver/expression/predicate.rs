use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, IntervalUnit, TimeUnit};
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_common::{DFSchema, DFSchemaRef, Result as DataFusionResult, ScalarValue};
use datafusion_expr::expr::{BinaryExpr, InList};
use datafusion_expr::{ExprSchemable, cast, expr, lit};
use datafusion_expr_common::operator::Operator;
use lakeserve_common::spec;
use lakeserve_function::scalar::spark_cast::{SparkCast, SparkCastMode};
use lakeserve_function::scalar::spark_to_string::SparkToUtf8;

use crate::config::PlanConfig;
use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::expression::NamedExpr;
use crate::resolver::expression::coercion::{Compared, ComparedBy, Comparison};
use crate::resolver::state::PlanResolverState;

/// Casts the operands of a comparison or an `IN` list to the types in which Spark compares them.
pub(crate) fn coerce_comparison_predicate(
    expression: expr::Expr,
    schema: &DFSchemaRef,
    config: &PlanConfig,
) -> PlanResult<expr::Expr> {
    match expression {
        expr::Expr::BinaryExpr(BinaryExpr { left, op, right }) if is_comparison(op) => {
            let mut operands = [
                Compared::new(*left, schema)?,
                Compared::new(*right, schema)?,
            ];
            let comparison = Comparison::new(ComparedBy::Operator(op), config);
            comparison.coerce(&mut operands, &[schema])?;
            let [left, right] = operands.map(|operand| Box::new(operand.value));
            Ok(expr::Expr::BinaryExpr(BinaryExpr::new(left, op, right)))
        }
        expr::Expr::InList(InList {
            expr,
            list,
            negated,
        }) => coerce_in_list(*expr, list, negated, schema, config),
        expression => Ok(expression),
    }
}

fn coerce_in_list(
    value: expr::Expr,
    list: Vec<expr::Expr>,
    negated: bool,
    schema: &DFSchemaRef,
    config: &PlanConfig,
) -> PlanResult<expr::Expr> {
    let is_column = matches!(value, expr::Expr::Column(_));
    let mut values = std::iter::once(value)
        .chain(list)
        .map(|value| Compared::new(value, schema))
        .collect::<DataFusionResult<Vec<_>>>()?;
    if !config.ansi_mode {
        read_integers_in_strings(&mut values);
    }
    let changed = Comparison::new(ComparedBy::List, config).coerce(&mut values, &[schema])?;
    let is_list = values[0].data_type.is_list();
    let is_float = values[0].data_type == DataType::Float64;
    let mut values = values.into_iter().map(|value| value.value);
    let Some(value) = values.next() else {
        return Err(PlanError::internal("an IN list without its value"));
    };
    let list = values.collect::<Vec<_>>();
    let has_null = list.iter().any(is_null_literal_expression);
    // DataFusion rewrites a short IN list on a column into equalities, which merge -0.0 and 0.0; its
    // IN set does not. Keep that rewrite for a column that is cast. A set of lists with a NULL can
    // miss an equal value: Spark defines IN as a disjunction of equalities.
    let as_equalities = is_float && is_column && list.len() <= 3 && !has_null
        || is_list && has_null && !value.is_volatile();
    Ok(if changed && as_equalities {
        recursive_list_in_as_comparisons(value, list, negated)
    } else {
        expr::Expr::InList(InList::new(Box::new(value), list, negated))
    })
}

fn is_null_literal_expression(expression: &expr::Expr) -> bool {
    match expression {
        expr::Expr::Literal(value, _) => value.is_null(),
        expr::Expr::Alias(alias) => is_null_literal_expression(&alias.expr),
        expr::Expr::Cast(datafusion_expr::expr::Cast { expr, .. })
        | expr::Expr::TryCast(datafusion_expr::expr::TryCast { expr, .. }) => {
            is_null_literal_expression(expr)
        }
        _ => false,
    }
}

fn recursive_list_in_as_comparisons(
    expression: expr::Expr,
    list: Vec<expr::Expr>,
    negated: bool,
) -> expr::Expr {
    let mut comparisons = list.into_iter().map(|value| {
        expr::Expr::BinaryExpr(BinaryExpr::new(
            Box::new(expression.clone()),
            Operator::Eq,
            Box::new(value),
        ))
    });
    let Some(first) = comparisons.next() else {
        return expr::Expr::InList(InList::new(Box::new(expression), vec![], negated));
    };
    let combined = comparisons.fold(first, |left, right| {
        expr::Expr::BinaryExpr(BinaryExpr::new(
            Box::new(left),
            Operator::Or,
            Box::new(right),
        ))
    });
    if negated {
        expr::Expr::Not(Box::new(combined))
    } else {
        combined
    }
}

/// Spark ANSI computes arithmetic and conditionals over integral and FLOAT values as DOUBLE,
/// where native coercion keeps FLOAT.
// TODO: Spark also widens map(), map_concat(), concat() of arrays, set operations, nested
//  array and struct leaves, and FLOAT with DECIMAL to DOUBLE.
pub(super) fn coerce_ansi_float_widening(
    expression: expr::Expr,
    schema: &DFSchemaRef,
    config: &PlanConfig,
) -> DataFusionResult<expr::Expr> {
    if !config.ansi_mode {
        return Ok(expression);
    }
    let widen = |values: Vec<expr::Expr>| -> DataFusionResult<Vec<expr::Expr>> {
        // Leave operands that are not typed yet, such as `grouping_id()`, to native coercion.
        let Ok(types) = values
            .iter()
            .map(|value| value.get_type(schema.as_ref()))
            .collect::<DataFusionResult<Vec<_>>>()
        else {
            return Ok(values);
        };
        let integral = |t: &DataType| {
            matches!(
                t,
                DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
            )
        };
        let widened = types.iter().any(|t| matches!(t, DataType::Float32))
            && types.iter().any(integral)
            && types.iter().all(|t| {
                t.is_null() || integral(t) || matches!(t, DataType::Float32 | DataType::Float64)
            });
        Ok(if widened {
            values
                .into_iter()
                .zip(&types)
                .map(|(value, from)| {
                    SparkCast::cast(value, from, &DataType::Float64, SparkCastMode::Fail)
                })
                .collect::<DataFusionResult<_>>()?
        } else {
            values
        })
    };
    Ok(match expression {
        expr::Expr::BinaryExpr(BinaryExpr { left, op, right })
            if matches!(
                op,
                Operator::Plus | Operator::Minus | Operator::Multiply | Operator::Modulo
            ) =>
        {
            let mut operands = widen(vec![*left, *right])?.into_iter();
            match (operands.next(), operands.next()) {
                (Some(left), Some(right)) => {
                    expr::Expr::BinaryExpr(BinaryExpr::new(Box::new(left), op, Box::new(right)))
                }
                _ => unreachable!("two operands"),
            }
        }
        expr::Expr::ScalarFunction(mut function)
            if matches!(
                function.name(),
                "coalesce" | "greatest" | "least" | "pmod" | "spark_array"
            ) =>
        {
            function.args = widen(function.args)?;
            expr::Expr::ScalarFunction(function)
        }
        expr::Expr::Case(mut case) => {
            let mut values = case
                .when_then_expr
                .iter()
                .map(|(_, then)| then.as_ref().clone())
                .chain(case.else_expr.as_deref().cloned())
                .collect::<Vec<_>>();
            values = widen(values)?;
            let mut values = values.into_iter();
            for (_, then) in &mut case.when_then_expr {
                if let Some(value) = values.next() {
                    **then = value;
                }
            }
            if let (Some(else_expr), Some(value)) = (case.else_expr.as_mut(), values.next()) {
                **else_expr = value;
            }
            expr::Expr::Case(case)
        }
        expression => expression,
    })
}

/// Reads the constant strings of an `IN` list for an integer, its first value, as integers if Spark
/// would write the same integers as these strings. Without ANSI mode it compares strings, with the
/// same result, but only a comparison of integers can use the statistics of a column.
fn read_integers_in_strings(values: &mut [Compared]) {
    let Some((value, list)) = values.split_first_mut() else {
        return;
    };
    let to = &value.data_type;
    let read = |value: &Compared| match &value.value {
        expr::Expr::Literal(string, _) if value.data_type.is_string() => {
            let string = string.try_as_str().flatten()?;
            let number = string.parse::<i64>().ok()?;
            let is_written = number.to_string() == string;
            is_written.then_some(ScalarValue::Int64(Some(number)).cast_to(to).ok()?)
        }
        _ => None,
    };
    let numbers = list.iter().map(read).collect::<Vec<_>>();
    let all_read = list.iter().zip(&numbers).all(|(value, number)| {
        number.is_some() || value.data_type.is_integer() || value.data_type.is_null()
    });
    if to.is_integer() && all_read {
        for (value, number) in list.iter_mut().zip(numbers) {
            if let Some(number) = number {
                value.value = lit(number);
                value.data_type = to.clone();
            }
        }
    }
}

pub(super) fn stringify_non_ansi_expression(
    expression: expr::Expr,
    data_type: &DataType,
    schema: &DFSchema,
    session_timezone: &Arc<str>,
) -> DataFusionResult<expr::Expr> {
    if data_type.is_string() || data_type == &DataType::Null {
        return Ok(expression);
    }
    if let Some(interval) = spark_interval_metadata_for_expression(&expression, schema)? {
        let metadata = interval
            .to_json()
            .map_err(|error| datafusion_common::DataFusionError::Plan(error.to_string()))?;
        return Ok(SparkToUtf8::udf(None).call(vec![expression, lit(metadata)]));
    }
    let expression = localize_timestamp_for_string(expression, data_type, session_timezone);
    Ok(SparkToUtf8::udf(None).call(vec![expression]))
}

pub(in crate::resolver) fn spark_interval_metadata_for_expression(
    expression: &expr::Expr,
    schema: &DFSchema,
) -> DataFusionResult<Option<spec::SparkIntervalMetadata>> {
    let field = expression.to_field(schema)?.1;
    if !matches!(
        field.data_type(),
        DataType::Duration(TimeUnit::Microsecond) | DataType::Interval(IntervalUnit::YearMonth)
    ) {
        return Ok(None);
    }

    let interval_type = field.data_type().clone();
    let mut combined = None::<spec::SparkIntervalMetadata>;
    expression.apply(|candidate| {
        let field = candidate.to_field(schema)?.1;
        if field.data_type() != &interval_type {
            return Ok(TreeNodeRecursion::Jump);
        }
        let Some(value) = field.metadata().get(spec::SPARK_INTERVAL_METADATA_KEY) else {
            return Ok(TreeNodeRecursion::Continue);
        };
        let candidate = spec::SparkIntervalMetadata::from_json(value)
            .map_err(|error| datafusion_common::DataFusionError::Plan(error.to_string()))?;
        combined = Some(match combined {
            None => candidate,
            Some(current) => current.wider(candidate).ok_or_else(|| {
                datafusion_common::DataFusionError::Plan(
                    "incompatible Spark interval metadata in expression".to_string(),
                )
            })?,
        });
        Ok(TreeNodeRecursion::Jump)
    })?;
    Ok(combined)
}

fn localize_timestamp_for_string(
    expression: expr::Expr,
    data_type: &DataType,
    session_timezone: &Arc<str>,
) -> expr::Expr {
    match data_type {
        DataType::Timestamp(unit, Some(_)) => cast(
            expression,
            DataType::Timestamp(*unit, Some(Arc::clone(session_timezone))),
        ),
        _ => expression,
    }
}

fn is_comparison(operator: Operator) -> bool {
    matches!(
        operator,
        Operator::Eq
            | Operator::NotEq
            | Operator::Lt
            | Operator::LtEq
            | Operator::Gt
            | Operator::GtEq
            | Operator::IsDistinctFrom
            | Operator::IsNotDistinctFrom
    )
}

impl PlanResolver<'_> {
    // TODO: Construct better names for the expression (e.g. a IN (b, c)) for all functions below.

    pub(super) async fn resolve_expression_in_list(
        &self,
        expr: spec::Expr,
        list: Vec<spec::Expr>,
        negated: bool,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        let expr = Box::new(self.resolve_expression(expr, schema, state).await?);
        let (_, list) = self.resolve_expression_list(list, schema, state).await?;
        let expression = coerce_comparison_predicate(
            expr::Expr::InList(expr::InList::new(expr, list, negated)),
            schema,
            &self.config,
        )?;
        Ok(NamedExpr::new(vec!["in_list".to_string()], expression))
    }

    pub(super) async fn resolve_expression_is_false(
        &self,
        expr: spec::Expr,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        let expr = self.resolve_expression(expr, schema, state).await?;
        Ok(NamedExpr::new(
            vec!["is_false".to_string()],
            expr::Expr::IsFalse(Box::new(expr)),
        ))
    }

    pub(super) async fn resolve_expression_is_not_false(
        &self,
        expr: spec::Expr,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        let expr = self.resolve_expression(expr, schema, state).await?;
        Ok(NamedExpr::new(
            vec!["is_not_false".to_string()],
            expr::Expr::IsNotFalse(Box::new(expr)),
        ))
    }

    pub(super) async fn resolve_expression_is_true(
        &self,
        expr: spec::Expr,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        let expr = self.resolve_expression(expr, schema, state).await?;
        Ok(NamedExpr::new(
            vec!["is_true".to_string()],
            expr::Expr::IsTrue(Box::new(expr)),
        ))
    }

    pub(super) async fn resolve_expression_is_not_true(
        &self,
        expr: spec::Expr,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        let expr = self.resolve_expression(expr, schema, state).await?;
        Ok(NamedExpr::new(
            vec!["is_not_true".to_string()],
            expr::Expr::IsNotTrue(Box::new(expr)),
        ))
    }

    pub(super) async fn resolve_expression_is_null(
        &self,
        expr: spec::Expr,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        let expr = self.resolve_expression(expr, schema, state).await?;
        Ok(NamedExpr::new(
            vec!["is_null".to_string()],
            expr::Expr::IsNull(Box::new(expr)),
        ))
    }

    pub(super) async fn resolve_expression_is_not_null(
        &self,
        expr: spec::Expr,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        let expr = self.resolve_expression(expr, schema, state).await?;
        Ok(NamedExpr::new(
            vec!["is_not_null".to_string()],
            expr::Expr::IsNotNull(Box::new(expr)),
        ))
    }

    pub(super) async fn resolve_expression_is_unknown(
        &self,
        expr: spec::Expr,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        let expr = self.resolve_expression(expr, schema, state).await?;
        Ok(NamedExpr::new(
            vec!["is_unknown".to_string()],
            expr::Expr::IsUnknown(Box::new(expr)),
        ))
    }

    pub(super) async fn resolve_expression_is_not_unknown(
        &self,
        expr: spec::Expr,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        let expr = self.resolve_expression(expr, schema, state).await?;
        Ok(NamedExpr::new(
            vec!["is_not_unknown".to_string()],
            expr::Expr::IsNotUnknown(Box::new(expr)),
        ))
    }

    pub(super) async fn resolve_expression_between(
        &self,
        expr: spec::Expr,
        negated: bool,
        low: spec::Expr,
        high: spec::Expr,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        let expr = self.resolve_expression(expr, schema, state).await?;
        let low = self.resolve_expression(low, schema, state).await?;
        let high = self.resolve_expression(high, schema, state).await?;

        // DataFusion's BETWEEN operator has a bug, so we construct the expression manually.
        let greater_eq = coerce_comparison_predicate(
            expr::Expr::BinaryExpr(BinaryExpr::new(
                Box::new(expr.clone()),
                Operator::GtEq,
                Box::new(low),
            )),
            schema,
            &self.config,
        )?;
        let less_eq = coerce_comparison_predicate(
            expr::Expr::BinaryExpr(BinaryExpr::new(
                Box::new(expr),
                Operator::LtEq,
                Box::new(high),
            )),
            schema,
            &self.config,
        )?;
        let between_expr = expr::Expr::BinaryExpr(BinaryExpr::new(
            Box::new(greater_eq),
            Operator::And,
            Box::new(less_eq),
        ));
        let between_expr = if negated {
            expr::Expr::Not(Box::new(between_expr))
        } else {
            between_expr
        };
        Ok(NamedExpr::new(vec!["between".to_string()], between_expr))
    }

    pub(super) async fn resolve_expression_is_distinct_from(
        &self,
        left: spec::Expr,
        right: spec::Expr,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        let left = self.resolve_expression(left, schema, state).await?;
        let right = self.resolve_expression(right, schema, state).await?;
        let expression = coerce_comparison_predicate(
            expr::Expr::BinaryExpr(BinaryExpr {
                left: Box::new(left),
                op: Operator::IsDistinctFrom,
                right: Box::new(right),
            }),
            schema,
            &self.config,
        )?;
        let expression = expr::Expr::IsTrue(Box::new(expression));
        Ok(NamedExpr::new(
            vec!["is_distinct_from".to_string()],
            expression,
        ))
    }

    pub(super) async fn resolve_expression_is_not_distinct_from(
        &self,
        left: spec::Expr,
        right: spec::Expr,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        let left = self.resolve_expression(left, schema, state).await?;
        let right = self.resolve_expression(right, schema, state).await?;
        let expression = coerce_comparison_predicate(
            expr::Expr::BinaryExpr(BinaryExpr {
                left: Box::new(left),
                op: Operator::IsNotDistinctFrom,
                right: Box::new(right),
            }),
            schema,
            &self.config,
        )?;
        let expression = expr::Expr::IsTrue(Box::new(expression));
        Ok(NamedExpr::new(
            vec!["is_not_distinct_from".to_string()],
            expression,
        ))
    }

    pub(super) async fn resolve_expression_similar_to(
        &self,
        expr: spec::Expr,
        pattern: spec::Expr,
        negated: bool,
        escape_char: Option<char>,
        case_insensitive: bool,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        let expr = self.resolve_expression(expr, schema, state).await?;
        let pattern = self.resolve_expression(pattern, schema, state).await?;
        Ok(NamedExpr::new(
            vec!["similar_to".to_string()],
            expr::Expr::SimilarTo(expr::Like::new(
                negated,
                Box::new(expr),
                Box::new(pattern),
                escape_char,
                case_insensitive,
            )),
        ))
    }
}
