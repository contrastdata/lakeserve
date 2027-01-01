use std::collections::HashMap;
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, IntervalUnit, TimeUnit};
use datafusion::functions::expr_fn::{coalesce, isnan, round};
use datafusion::functions_aggregate::{
    approx_distinct, array_agg, bit_and_or_xor, bool_and_or, correlation, count, covariance,
    first_last, grouping, min_max, percentile_cont, stddev, sum, variance,
};
use datafusion::functions_nested::string::array_to_string;
use datafusion_common::tree_node::{TreeNode, TreeNodeRewriter};
use datafusion_common::utils::expr::COUNT_STAR_EXPANSION;
use datafusion_common::{DFSchema, ScalarValue};
use datafusion_expr::expr::{
    AggregateFunction, AggregateFunctionParams, HigherOrderFunction, Lambda, LambdaVariable,
    ScalarFunction,
};
use datafusion_expr::{
    AggregateUDF, BinaryExpr, ExprSchemable, HigherOrderUDF, Operator, ScalarUDF, cast, expr, lit,
    when,
};
use datafusion_spark::function::aggregate::try_sum::SparkTrySum;
use lakeserve_common::spec::ARROW_LIST_FIELD_NAME;
use lakeserve_common_datafusion::literal::LiteralEvaluator;
use lakeserve_common_datafusion::utils::items::ItemTaker;
use lakeserve_function::aggregate::approx_percentile::{
    PercentileAlgorithm, PercentileSpec, approx_percentile_udaf,
};
use lakeserve_function::aggregate::approx_top_k::{
    SparkApproxTopK, SparkApproxTopKAccumulate, SparkApproxTopKCombine,
};
use lakeserve_function::aggregate::avg::spark_avg_udaf;
use lakeserve_function::aggregate::bitmap_and_agg::BitmapAndAggFunction;
use lakeserve_function::aggregate::bitmap_construct_agg::BitmapConstructAggFunction;
use lakeserve_function::aggregate::bitmap_or_agg::BitmapOrAggFunction;
use lakeserve_function::aggregate::collect_set::SparkCollectSet;
use lakeserve_function::aggregate::count_min_sketch::CountMinSketchFunction;
use lakeserve_function::aggregate::grouping_id::GroupingIdFunction;
use lakeserve_function::aggregate::histogram_numeric::HistogramNumericFunction;
use lakeserve_function::aggregate::hll_sketch::{HllSketchAggFunction, HllUnionAggFunction};
use lakeserve_function::aggregate::kll_sketch::{KllType, SparkKllAggregate};
use lakeserve_function::aggregate::kurtosis::KurtosisFunction;
use lakeserve_function::aggregate::max_min_by::{MaxByFunction, MinByFunction};
use lakeserve_function::aggregate::mode::ModeFunction;
use lakeserve_function::aggregate::percentile::PercentileFunction;
use lakeserve_function::aggregate::percentile_disc::percentile_disc_udaf;
use lakeserve_function::aggregate::product::ProductFunction;
use lakeserve_function::aggregate::regr::{Regr, RegrType};
use lakeserve_function::aggregate::schema_of_variant_agg::SchemaOfVariantAggFunction;
use lakeserve_function::aggregate::skewness::SkewnessFunc;
use lakeserve_function::aggregate::theta_sketch::{
    ThetaIntersectionAggFunction, ThetaSketchAggFunction, ThetaUnionAggFunction,
};
use lakeserve_function::aggregate::try_avg::TryAvgFunction;
use lakeserve_function::aggregate::vector::avg::VectorAvg;
use lakeserve_function::aggregate::vector_sum::VectorSum;
use lakeserve_function::scalar::array::spark_array_transform::SparkArrayTransform;
use lakeserve_function::scalar::math::spark_checked_arithmetic::SparkCheckedArithmetic;
use lakeserve_function::scalar::struct_function::StructFunction;
use lakeserve_logical_optimizer::type_coercion::TypeCoercionRewriter;
use lazy_static::lazy_static;

use crate::error::{PlanError, PlanResult};
use crate::function::common::{
    AggFunction, AggFunctionInput, count_min_sketch_args, get_arguments_and_null_treatment,
    get_null_treatment, hll_args_with_default_lg, hll_union_args_with_default_allow_different_lg,
    theta_args_with_default_lg,
};
use crate::function::datetime_utils::{interval_units, with_interval_units};
use crate::function::scalar::math::string_to_double;
use crate::function::transform_count_star_wildcard_expr;
use crate::function::tuple_sketch::{is_sketch_key_type, key_type_error};

lazy_static! {
    static ref BUILT_IN_AGGREGATE_FUNCTIONS: HashMap<&'static str, AggFunction> =
        HashMap::from_iter(
            list_built_in_aggregate_functions()
                .into_iter()
                .chain(crate::function::tuple_sketch::list_tuple_aggregate_functions())
                .chain(crate::function::pandas::list_aggregate_functions())
        );
}

fn avg(input: AggFunctionInput) -> PlanResult<expr::Expr> {
    // DataFusion's average takes no year-month intervals.
    if let [argument] = input.arguments.as_slice()
        && argument.get_type(input.function_context.schema)?
            == DataType::Interval(IntervalUnit::YearMonth)
    {
        return try_avg(input);
    }
    let (args, null_treatment) =
        get_arguments_and_null_treatment(input.arguments, input.ignore_nulls)?;
    let args = nulls_as_doubles(args, input.function_context.schema)?;
    Ok(expr::Expr::AggregateFunction(AggregateFunction {
        func: spark_avg_udaf(),
        params: AggregateFunctionParams {
            args,
            distinct: input.distinct,
            filter: input.filter,
            order_by: input.order_by,
            null_treatment,
        },
    }))
}

/// Spark averages NULLs as DOUBLE.
pub(crate) fn nulls_as_doubles(
    args: Vec<expr::Expr>,
    schema: &DFSchema,
) -> PlanResult<Vec<expr::Expr>> {
    args.into_iter()
        .map(|arg| match arg.get_type(schema)? {
            DataType::Null => Ok(cast(arg, DataType::Float64)),
            _ => Ok(arg),
        })
        .collect()
}

fn vector_aggregate(input: AggFunctionInput, func: AggregateUDF) -> PlanResult<expr::Expr> {
    let mut args = input.arguments;
    if input.distinct && args.len() == 1 {
        args = args
            .into_iter()
            .map(|arg| normalize_vector_aggregate_argument(arg, input.function_context.schema))
            .collect::<PlanResult<_>>()?;
    }
    Ok(expr::Expr::AggregateFunction(AggregateFunction {
        func: Arc::new(func),
        params: AggregateFunctionParams {
            args,
            distinct: input.distinct,
            filter: input.filter,
            order_by: input.order_by,
            null_treatment: get_null_treatment(input.ignore_nulls),
        },
    }))
}

fn normalize_vector_aggregate_argument(
    arg: expr::Expr,
    schema: &DFSchema,
) -> PlanResult<expr::Expr> {
    let field = match arg.get_type(schema)? {
        DataType::List(field) | DataType::LargeList(field)
            if field.data_type() == &DataType::Float32 =>
        {
            field
        }
        _ => return Ok(arg),
    };
    // DISTINCT can become GROUP BY before reaching the normalization-aware accumulator.
    let parameter = "__lakeserve_vector_aggregate_element".to_string();
    let variable = expr::Expr::LambdaVariable(LambdaVariable::new(parameter.clone(), Some(field)));
    let body = when(isnan(variable.clone()), lit(f32::NAN))
        .when(variable.clone().eq(lit(0.0f32)), lit(0.0f32))
        .otherwise(variable)?;
    Ok(expr::Expr::HigherOrderFunction(HigherOrderFunction::new(
        Arc::new(HigherOrderUDF::new_from_impl(SparkArrayTransform::new())),
        vec![arg, expr::Expr::Lambda(Lambda::new(vec![parameter], body))],
    )))
}

fn spark_sum(input: AggFunctionInput) -> PlanResult<expr::Expr> {
    let AggFunctionInput {
        arguments,
        distinct,
        ignore_nulls,
        filter,
        order_by,
        preserve_count_argument_columns: _,
        function_context,
    } = input;
    let supports_linear_rewrite =
        !distinct && ignore_nulls.is_none() && filter.is_none() && order_by.is_empty();
    let arguments = coerce_string_sum_arguments(
        arguments,
        filter.as_deref(),
        function_context.schema.as_ref(),
        function_context.plan_config.ansi_mode,
    )?;
    let sum_udaf = sum_for_input(&arguments, &function_context)?;

    let mut overflow_checks = vec![];
    let arguments = if supports_linear_rewrite {
        arguments
            .into_iter()
            .map(|argument| {
                let (argument, check) =
                    widen_linear_sum_argument(argument, function_context.schema.as_ref());
                overflow_checks.extend(check);
                argument
            })
            .collect()
    } else {
        arguments
    };

    let sum = expr::Expr::AggregateFunction(AggregateFunction {
        func: sum_udaf,
        params: AggregateFunctionParams {
            args: arguments,
            distinct,
            filter,
            order_by,
            null_treatment: get_null_treatment(ignore_nulls),
        },
    });
    overflow_checks.into_iter().try_fold(sum, |sum, check| {
        Ok(when(check.overflows, check.error).otherwise(sum)?)
    })
}

pub(super) fn sum_for_input(
    arguments: &[expr::Expr],
    context: &crate::function::common::FunctionContextInput,
) -> PlanResult<Arc<AggregateUDF>> {
    if context.plan_config.ansi_mode
        && let [arg] = arguments
        && arg.get_type(context.schema.as_ref())? == DataType::Int64
    {
        Ok(lakeserve_function::aggregate::checked_sum::CheckedSum::udaf())
    } else {
        Ok(sum::sum_udaf())
    }
}

pub(super) fn coerce_string_sum_arguments(
    arguments: Vec<expr::Expr>,
    filter: Option<&expr::Expr>,
    schema: &DFSchema,
    ansi_mode: bool,
) -> PlanResult<Vec<expr::Expr>> {
    arguments
        .into_iter()
        .map(|argument| {
            let argument_type = argument.get_type(schema)?;
            match argument_type {
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
                    let argument = match filter {
                        // Grouped aggregates evaluate arguments before FILTER, so mask
                        // excluded rows before applying the fallible ANSI cast.
                        Some(filter) if ansi_mode => {
                            let null_value = ScalarValue::try_from(&argument_type)?;
                            when(filter.clone(), argument).otherwise(lit(null_value))?
                        }
                        _ => argument,
                    };
                    string_to_double(argument, ansi_mode)
                }
                // Spark sums NULLs as DOUBLE.
                DataType::Null => Ok(cast(argument, DataType::Float64)),
                _ => Ok(argument),
            }
        })
        .collect()
}

/// The check that a widened addition `value + literal` overflows 32 bits for no row, which holds
/// exactly when it holds for the largest value (smallest for a negative literal).
struct AdditionOverflowCheck {
    /// Whether the extreme value's addition overflows.
    overflows: expr::Expr,
    /// The extreme value's addition, which raises the overflow error of the row.
    error: expr::Expr,
}

/// `argument` with its 32-bit addition of a literal widened to 64 bits, so that sums of one value
/// plus different literals share the value's sum and count. A wrapping addition is widened only
/// when the value's type rules an overflow out; a checked addition that may overflow comes with
/// the check that raises its error.
fn widen_linear_sum_argument(
    argument: expr::Expr,
    schema: &DFSchema,
) -> (expr::Expr, Option<AdditionOverflowCheck>) {
    if argument.get_type(schema).ok() != Some(DataType::Int32) {
        return (argument, None);
    }
    let (left, right, checked) = match &argument {
        expr::Expr::BinaryExpr(BinaryExpr {
            left,
            op: Operator::Plus,
            right,
        }) => (left.as_ref(), right.as_ref(), None),
        expr::Expr::ScalarFunction(function)
            if function
                .func
                .inner()
                .downcast_ref::<SparkCheckedArithmetic>()
                .is_some_and(|checked| checked.operator() == Operator::Plus) =>
        {
            let [left, right] = function.args.as_slice() else {
                return (argument, None);
            };
            (left, right, Some(&function.func))
        }
        _ => return (argument, None),
    };

    let (literal, widened_literal, literal_expression, value_expression, literal_is_left) =
        match (widen_int32_literal(left), widen_int32_literal(right)) {
            (Some((literal, widened)), None) => (literal, widened, left, right, true),
            (None, Some((literal, widened))) => (literal, widened, right, left, false),
            _ => return (argument, None),
        };
    let Ok(value_type) = value_expression.get_type(schema) else {
        return (argument, None);
    };
    let Some((minimum, maximum)) = signed_integer_bounds(&value_type) else {
        return (argument, None);
    };
    let value = i64::from(literal);
    let check = if minimum + value < i64::from(i32::MIN) || maximum + value > i64::from(i32::MAX) {
        let Some(function) = checked else {
            return (argument, None);
        };
        let (extreme, overflows) = if literal > 0 {
            let extreme = min_max::max(value_expression.clone());
            (extreme.clone(), extreme.gt(lit(i32::MAX - literal)))
        } else {
            let extreme = min_max::min(value_expression.clone());
            (extreme.clone(), extreme.lt(lit(i32::MIN - literal)))
        };
        let args = if literal_is_left {
            vec![literal_expression.clone(), extreme]
        } else {
            vec![extreme, literal_expression.clone()]
        };
        let error = expr::Expr::ScalarFunction(ScalarFunction::new_udf(Arc::clone(function), args));
        Some(AdditionOverflowCheck {
            overflows,
            error: cast(error, DataType::Int64),
        })
    } else {
        None
    };

    let widened_value = cast(value_expression.clone(), DataType::Int64);
    let argument = if literal_is_left {
        widened_literal + widened_value
    } else {
        widened_value + widened_literal
    };
    (argument, check)
}

fn widen_int32_literal(argument: &expr::Expr) -> Option<(i32, expr::Expr)> {
    let expr::Expr::Literal(ScalarValue::Int32(Some(value)), metadata) = argument else {
        return None;
    };
    Some((
        *value,
        expr::Expr::Literal(
            ScalarValue::Int64(Some(i64::from(*value))),
            metadata.clone(),
        ),
    ))
}

fn signed_integer_bounds(data_type: &DataType) -> Option<(i64, i64)> {
    match data_type {
        DataType::Int8 => Some((i64::from(i8::MIN), i64::from(i8::MAX))),
        DataType::Int16 => Some((i64::from(i16::MIN), i64::from(i16::MAX))),
        DataType::Int32 => Some((i64::from(i32::MIN), i64::from(i32::MAX))),
        _ => None,
    }
}

fn grouping_id(input: AggFunctionInput) -> PlanResult<expr::Expr> {
    let AggFunctionInput {
        arguments,
        distinct,
        ignore_nulls,
        filter,
        order_by,
        preserve_count_argument_columns: _,
        function_context: _,
    } = input;
    if distinct || ignore_nulls.is_some() || filter.is_some() || !order_by.is_empty() {
        return Err(PlanError::invalid("invalid grouping_id function clause"));
    }
    Ok(expr::Expr::AggregateFunction(AggregateFunction {
        func: Arc::new(AggregateUDF::from(GroupingIdFunction::new())),
        params: AggregateFunctionParams {
            args: arguments,
            distinct: false,
            filter: None,
            order_by: vec![],
            null_treatment: None,
        },
    }))
}

fn first_value(input: AggFunctionInput) -> PlanResult<expr::Expr> {
    let (args, null_treatment) =
        get_arguments_and_null_treatment(input.arguments, input.ignore_nulls)?;
    Ok(expr::Expr::AggregateFunction(AggregateFunction {
        func: first_last::first_value_udaf(),
        params: AggregateFunctionParams {
            args,
            // Spark's `EliminateDistinct` strips DISTINCT from `First` as duplicate-agnostic.
            distinct: false,
            filter: input.filter,
            order_by: input.order_by,
            null_treatment,
        },
    }))
}

fn last_value(input: AggFunctionInput) -> PlanResult<expr::Expr> {
    let (args, null_treatment) =
        get_arguments_and_null_treatment(input.arguments, input.ignore_nulls)?;
    Ok(expr::Expr::AggregateFunction(AggregateFunction {
        func: first_last::last_value_udaf(),
        params: AggregateFunctionParams {
            args,
            // Spark's `EliminateDistinct` strips DISTINCT from `Last` as duplicate-agnostic.
            distinct: false,
            filter: input.filter,
            order_by: input.order_by,
            null_treatment,
        },
    }))
}

fn kurtosis(input: AggFunctionInput) -> PlanResult<expr::Expr> {
    let args = input
        .arguments
        .into_iter()
        .map(|arg| expr::Expr::Cast(expr::Cast::new(Box::new(arg), DataType::Float64)))
        .collect();
    Ok(expr::Expr::AggregateFunction(AggregateFunction {
        func: Arc::new(AggregateUDF::from(KurtosisFunction::new())),
        params: AggregateFunctionParams {
            args,
            distinct: input.distinct,
            filter: input.filter,
            order_by: input.order_by,
            null_treatment: get_null_treatment(input.ignore_nulls),
        },
    }))
}

fn product(input: AggFunctionInput) -> PlanResult<expr::Expr> {
    let args = input
        .arguments
        .into_iter()
        .map(|arg| expr::Expr::Cast(expr::Cast::new(Box::new(arg), DataType::Float64)))
        .collect();
    Ok(expr::Expr::AggregateFunction(AggregateFunction {
        func: Arc::new(AggregateUDF::from(ProductFunction::new())),
        params: AggregateFunctionParams {
            args,
            distinct: input.distinct,
            filter: input.filter,
            order_by: input.order_by,
            null_treatment: get_null_treatment(input.ignore_nulls),
        },
    }))
}

/// Spark's `max_by` and `min_by` take an optional `k`, a constant INT from 1 to 100000 (a NULL
/// `k` counts as 0).
pub(crate) fn max_min_by_arguments(arguments: Vec<expr::Expr>) -> PlanResult<Vec<expr::Expr>> {
    let [x, y, k] = match <[expr::Expr; 3]>::try_from(arguments) {
        Ok(arguments) => arguments,
        Err(arguments) => return Ok(arguments),
    };
    let value = LiteralEvaluator::new()
        .evaluate(&cast(k.clone(), DataType::Int32))
        .map_err(|_| {
            PlanError::AnalysisError(format!(
                "[DATATYPE_MISMATCH.NON_FOLDABLE_INPUT] the input k should be a foldable int expression; however, got {k}."
            ))
        })?;
    let k = match value {
        ScalarValue::Int32(k) => k.unwrap_or(0),
        other => {
            return Err(PlanError::AnalysisError(format!(
                "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] the input k should be an int, got {other}."
            )));
        }
    };
    if !(1..=100_000).contains(&k) {
        return Err(PlanError::AnalysisError(format!(
            "[DATATYPE_MISMATCH.VALUE_OUT_OF_RANGE] The `k` must be between [1, 100000] (current value = {k})."
        )));
    }
    Ok(vec![x, y, lit(k)])
}

fn max_by(input: AggFunctionInput) -> PlanResult<expr::Expr> {
    Ok(expr::Expr::AggregateFunction(AggregateFunction {
        func: Arc::new(AggregateUDF::from(MaxByFunction::new())),
        params: AggregateFunctionParams {
            args: max_min_by_arguments(input.arguments)?,
            distinct: input.distinct,
            filter: input.filter,
            order_by: input.order_by,
            null_treatment: get_null_treatment(input.ignore_nulls),
        },
    }))
}

fn min_by(input: AggFunctionInput) -> PlanResult<expr::Expr> {
    Ok(expr::Expr::AggregateFunction(AggregateFunction {
        func: Arc::new(AggregateUDF::from(MinByFunction::new())),
        params: AggregateFunctionParams {
            args: max_min_by_arguments(input.arguments)?,
            distinct: input.distinct,
            filter: input.filter,
            order_by: input.order_by,
            null_treatment: get_null_treatment(input.ignore_nulls),
        },
    }))
}

fn mode(input: AggFunctionInput) -> PlanResult<expr::Expr> {
    if input.distinct {
        return Err(PlanError::analysis(
            "[INVALID_WITHIN_GROUP_EXPRESSION.DISTINCT_UNSUPPORTED] Invalid function `mode` with WITHIN GROUP. The function does not support DISTINCT with WITHIN GROUP.",
        ));
    }
    Ok(expr::Expr::AggregateFunction(AggregateFunction {
        func: Arc::new(AggregateUDF::from(ModeFunction::new())),
        params: AggregateFunctionParams {
            args: input.arguments,
            distinct: input.distinct,
            filter: input.filter,
            order_by: input.order_by,
            null_treatment: get_null_treatment(input.ignore_nulls),
        },
    }))
}

fn schema_of_variant_agg(input: AggFunctionInput) -> PlanResult<expr::Expr> {
    Ok(expr::Expr::AggregateFunction(AggregateFunction {
        func: Arc::new(AggregateUDF::from(SchemaOfVariantAggFunction::new())),
        params: AggregateFunctionParams {
            args: input.arguments,
            distinct: input.distinct,
            filter: input.filter,
            order_by: input.order_by,
            null_treatment: get_null_treatment(input.ignore_nulls),
        },
    }))
}

/// Builds a percentile_cont aggregate expression from WITHIN GROUP syntax.
///
/// DataFusion's percentile_cont expects args = [column, percentile], but Spark's
/// SQL syntax `percentile_cont(0.5) WITHIN GROUP (ORDER BY col)` puts the column
/// in order_by and the percentile in arguments. This function combines them.
fn percentile_cont(input: AggFunctionInput) -> PlanResult<expr::Expr> {
    // Extract the single column expression from ORDER BY (error if multiple)
    let sort = input.order_by.clone().one()?;
    let column = sort.expr;

    // Get the percentile value from arguments
    let percentile = input.arguments.one()?;

    // Combine: [column, percentile] as DataFusion expects
    let args = vec![column, percentile];

    Ok(expr::Expr::AggregateFunction(AggregateFunction {
        func: percentile_cont::percentile_cont_udaf(),
        params: AggregateFunctionParams {
            args,
            distinct: input.distinct,
            filter: input.filter,
            order_by: input.order_by,
            null_treatment: get_null_treatment(input.ignore_nulls),
        },
    }))
}

/// Builds a percentile_disc aggregate expression from WITHIN GROUP syntax.
fn percentile_disc(input: AggFunctionInput) -> PlanResult<expr::Expr> {
    let sort = input.order_by.clone().one()?;
    let column = sort.expr;
    let percentile = input.arguments.one()?;
    let args = vec![column, percentile];
    let ansi_mode = input.function_context.plan_config.ansi_mode;

    Ok(expr::Expr::AggregateFunction(AggregateFunction {
        func: percentile_disc_udaf(ansi_mode),
        params: AggregateFunctionParams {
            args,
            distinct: input.distinct,
            filter: input.filter,
            order_by: input.order_by,
            null_treatment: get_null_treatment(input.ignore_nulls),
        },
    }))
}

fn skewness(input: AggFunctionInput) -> PlanResult<expr::Expr> {
    let args = input
        .arguments
        .into_iter()
        .map(|arg| expr::Expr::Cast(expr::Cast::new(Box::new(arg), DataType::Float64)))
        .collect();
    Ok(expr::Expr::AggregateFunction(AggregateFunction {
        func: Arc::new(AggregateUDF::from(SkewnessFunc::new())),
        params: AggregateFunctionParams {
            args,
            distinct: input.distinct,
            filter: input.filter,
            order_by: input.order_by,
            null_treatment: get_null_treatment(input.ignore_nulls),
        },
    }))
}

fn try_sum(input: AggFunctionInput) -> PlanResult<expr::Expr> {
    aggregate_microseconds(input, Arc::new(AggregateUDF::from(SparkTrySum::new())))
}

fn try_avg(input: AggFunctionInput) -> PlanResult<expr::Expr> {
    aggregate_microseconds(input, Arc::new(AggregateUDF::from(TryAvgFunction::new())))
}

/// An aggregation of numbers by `func`, which aggregates the microseconds of day-time intervals.
fn aggregate_microseconds(
    input: AggFunctionInput,
    func: Arc<AggregateUDF>,
) -> PlanResult<expr::Expr> {
    let interval = DataType::Duration(TimeUnit::Microsecond);
    let schema = input.function_context.schema;
    let is_interval = match input.arguments.as_slice() {
        [argument] => argument.get_type(schema)? == interval,
        _ => false,
    };
    // A sum has the units of the intervals, and an average has all.
    let units = match input.arguments.as_slice() {
        [argument] if is_interval => interval_units(argument, schema)?,
        _ => None,
    };
    let has_fraction = is_interval && func.return_type(&[DataType::Int64])?.is_floating();
    let args = if is_interval {
        let microseconds = |argument| cast(argument, DataType::Int64);
        input.arguments.into_iter().map(microseconds).collect()
    } else {
        input.arguments
    };
    let aggregate = expr::Expr::AggregateFunction(AggregateFunction {
        func,
        params: AggregateFunctionParams {
            args,
            distinct: input.distinct,
            filter: input.filter,
            order_by: input.order_by,
            null_treatment: get_null_treatment(input.ignore_nulls),
        },
    });
    let aggregate = if has_fraction {
        round(vec![aggregate])
    } else {
        aggregate
    };
    Ok(match units {
        Some(units) if !has_fraction => {
            with_interval_units(cast(aggregate, interval), units, schema)?
        }
        _ if is_interval => cast(aggregate, interval),
        _ => aggregate,
    })
}

fn count(input: AggFunctionInput) -> PlanResult<expr::Expr> {
    let AggFunctionInput {
        arguments,
        mut distinct,
        ignore_nulls,
        filter,
        order_by,
        preserve_count_argument_columns,
        function_context,
    } = input;
    let null_treatment = get_null_treatment(ignore_nulls);
    // For COUNT(DISTINCT *), the resolver already expanded the wildcard to column references
    // (with hidden-column filtering). For COUNT(*), convert to COUNT(1).
    let mut args = transform_count_star_wildcard_expr(arguments);
    if args.is_empty() {
        if function_context
            .plan_config
            .legacy_allow_parameterless_count
        {
            args.push(lit(ScalarValue::Null));
        } else {
            return Err(PlanError::invalid(
                "The `count` function requires at least one parameter; set \
                 `spark.sql.legacy.allowParameterlessCount` to true to restore the legacy \
                 COUNT() result of zero",
            ));
        }
    }

    // Implicit SQL PIVOT grouping collects columns from the resolved aggregate, so its
    // preservation scope must retain the original arguments through constant-filter folding.
    let filter = match filter {
        Some(filter)
            if matches!(
                filter.as_ref(),
                expr::Expr::Literal(ScalarValue::Boolean(Some(true)), _)
            ) =>
        {
            None
        }
        Some(filter)
            if !preserve_count_argument_columns
                && matches!(
                    filter.as_ref(),
                    expr::Expr::Literal(ScalarValue::Boolean(Some(false) | None), _)
                        | expr::Expr::Literal(ScalarValue::Null, _)
                ) =>
        {
            args = vec![lit(ScalarValue::Null)];
            None
        }
        filter => filter,
    };

    if args.iter().all(is_typed_null_literal) {
        // Keep an aggregate in the plan so global COUNT still emits one row on empty input.
        args = vec![lit(ScalarValue::Null)];
        distinct = false;
    }

    if distinct && order_by.is_empty() && args.iter().all(is_non_null_literal) {
        // A distinct tuple of constants contributes exactly one value when the filtered input is
        // non-empty. Express that through row COUNT so exact table cardinality can answer it.
        let rows = expr::Expr::AggregateFunction(AggregateFunction {
            func: count::count_udaf(),
            params: AggregateFunctionParams {
                args: vec![expr::Expr::Literal(COUNT_STAR_EXPANSION, None)],
                distinct: false,
                filter,
                order_by,
                null_treatment,
            },
        });
        return Ok(when(rows.gt(lit(0_i64)), lit(1_i64)).otherwise(lit(0_i64))?);
    }

    if !distinct && !preserve_count_argument_columns {
        let mut nullable_args = Vec::with_capacity(args.len());
        for argument in args {
            if argument.nullable(function_context.schema)?
                && !matches!(&argument, expr::Expr::Column(column) if nullable_args.iter().any(
                    |existing| matches!(existing, expr::Expr::Column(other) if other == column)
                ))
            {
                nullable_args.push(argument);
            }
        }
        // COUNT only tests whether every argument is non-null. Arguments proven non-null can be
        // removed; an empty remainder is DataFusion's canonical COUNT(*) expansion.
        args = if nullable_args.is_empty() {
            vec![expr::Expr::Literal(COUNT_STAR_EXPANSION, None)]
        } else {
            nullable_args
        };
    }
    // TODO: remove StructFunction call when count distinct from multiple arguments is implemented
    // https://github.com/apache/datafusion/blob/58ddf0d4390c770bc571f3ac2727c7de77aa25ab/datafusion/functions-aggregate/src/count.rs#L333
    let args = if distinct && (args.len() > 1) {
        // In Spark, COUNT(DISTINCT col1, col2, ...) skips rows where ANY column is NULL.
        // Since we wrap multiple columns into a struct for DataFusion, a struct with NULL
        // fields is still a non-NULL value and would be counted. To match Spark semantics,
        // return NULL (instead of a struct with NULL fields) when any argument is NULL.
        // Compute any_null first (borrowing args), then move args into .call() to avoid cloning.
        let any_null = args
            .iter()
            .map(|arg| arg.clone().is_null())
            .reduce(|a, b| a.or(b));
        let struct_expr = ScalarUDF::from(StructFunction::new(
            (0..args.len()).map(|i| format!("col{i}")).collect(),
        ))
        .call(args);
        // `any_null` is always `Some` here since `args.len() > 1` guarantees `reduce` succeeds.
        match any_null {
            Some(any_null) => vec![expr::Expr::Case(expr::Case {
                expr: None,
                when_then_expr: vec![(Box::new(any_null), Box::new(lit(ScalarValue::Null)))],
                else_expr: Some(Box::new(struct_expr)),
            })],
            None => vec![struct_expr],
        }
    } else {
        args
    };
    Ok(expr::Expr::AggregateFunction(AggregateFunction {
        func: count::count_udaf(),
        params: AggregateFunctionParams {
            args,
            distinct,
            filter,
            order_by,
            null_treatment,
        },
    }))
}

fn is_typed_null_literal(expression: &expr::Expr) -> bool {
    match expression {
        expr::Expr::Alias(alias) => is_typed_null_literal(alias.expr.as_ref()),
        expr::Expr::Literal(value, _) => value.is_null(),
        expr::Expr::Cast(cast) => is_typed_null_literal(cast.expr.as_ref()),
        expr::Expr::TryCast(cast) => is_typed_null_literal(cast.expr.as_ref()),
        _ => false,
    }
}

fn is_non_null_literal(expression: &expr::Expr) -> bool {
    match expression {
        expr::Expr::Alias(alias) => is_non_null_literal(alias.expr.as_ref()),
        expr::Expr::Literal(value, _) => !value.is_null(),
        _ => false,
    }
}

fn min_value(input: AggFunctionInput) -> PlanResult<expr::Expr> {
    duplicate_agnostic_extreme(input, min_max::min_udaf)
}

fn max_value(input: AggFunctionInput) -> PlanResult<expr::Expr> {
    duplicate_agnostic_extreme(input, min_max::max_udaf)
}

fn duplicate_agnostic_extreme(
    input: AggFunctionInput,
    function: fn() -> Arc<AggregateUDF>,
) -> PlanResult<expr::Expr> {
    Ok(expr::Expr::AggregateFunction(AggregateFunction {
        func: function(),
        params: AggregateFunctionParams {
            args: input.arguments,
            // Duplicate elimination cannot change an extremum, and retaining DISTINCT creates
            // an avoidable grouped aggregate that prevents exact-statistics substitution.
            distinct: false,
            filter: input.filter,
            order_by: input.order_by,
            null_treatment: get_null_treatment(input.ignore_nulls),
        },
    }))
}

fn count_if(input: AggFunctionInput) -> PlanResult<expr::Expr> {
    match input.arguments.len() {
        1 => {
            let condition = input
                .arguments
                .first()
                .ok_or_else(|| PlanError::invalid("`count_if` requires 1 argument"))?
                .clone();
            let filter = match input.filter {
                Some(filter) => (*filter).and(condition),
                None => condition,
            };
            Ok(expr::Expr::AggregateFunction(AggregateFunction {
                func: count::count_udaf(),
                params: AggregateFunctionParams {
                    args: vec![lit(0)],
                    distinct: input.distinct,
                    order_by: input.order_by,
                    filter: Some(Box::new(filter)),
                    null_treatment: get_null_treatment(input.ignore_nulls),
                },
            }))
        }
        _ => Err(PlanError::invalid("`count_if` requires 1 argument")),
    }
}

/// Spark refuses `collect_set` of maps, and of values holding them.
pub(crate) fn check_collect_set_type(data_type: &DataType) -> PlanResult<()> {
    fn has_map(data_type: &DataType) -> bool {
        match data_type {
            DataType::Map(..) => true,
            DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => {
                has_map(f.data_type())
            }
            DataType::Struct(fields) => fields.iter().any(|f| has_map(f.data_type())),
            _ => false,
        }
    }
    if has_map(data_type) {
        return Err(PlanError::AnalysisError(
            "[DATATYPE_MISMATCH.UNSUPPORTED_INPUT_TYPE] Cannot resolve \"collect_set\" due to data type mismatch: The input of `collect_set` can't be \"MAP\" or \"COLLATED STRING\" type data.".to_string(),
        ));
    }
    Ok(())
}

/// Spark's `collect_set`: the distinct non-NULL values, an empty array for none.
fn collect_set(input: AggFunctionInput) -> PlanResult<expr::Expr> {
    let arg = input.arguments.one()?;
    check_collect_set_type(&arg.get_type(input.function_context.schema)?)?;
    Ok(expr::Expr::AggregateFunction(AggregateFunction {
        func: Arc::new(AggregateUDF::from(SparkCollectSet::new())),
        params: AggregateFunctionParams {
            args: vec![arg],
            distinct: false,
            order_by: input.order_by,
            filter: input.filter,
            null_treatment: None,
        },
    }))
}

fn array_agg_compacted(input: AggFunctionInput) -> PlanResult<expr::Expr> {
    let schema = input.function_context.schema;
    // Spark's collect_list ignores NULLs by default
    let ignore_nulls = input.ignore_nulls.or(Some(true));
    let arg = input.arguments.one()?;
    let element_type = arg.get_type(schema)?;

    // WORKAROUND: DataFusion's array_agg doesn't properly handle null_treatment when distinct=true
    // So we need to add an explicit filter for NULLs when both distinct and ignore_nulls are true
    let (filter, null_treatment) = if input.distinct && ignore_nulls == Some(true) {
        let null_filter = arg.clone().is_not_null();
        let combined_filter = match input.filter {
            Some(existing) => existing.as_ref().clone().and(null_filter),
            None => null_filter,
        };
        // Don't use null_treatment when we have explicit filter
        (Some(Box::new(combined_filter)), None)
    } else {
        (input.filter, get_null_treatment(ignore_nulls))
    };

    let agg = expr::Expr::AggregateFunction(AggregateFunction {
        func: array_agg::array_agg_udaf(),
        params: AggregateFunctionParams {
            args: vec![arg],
            distinct: input.distinct,
            order_by: input.order_by,
            filter,
            null_treatment,
        },
    });
    Ok(coalesce_to_empty_array(agg, &element_type))
}

/// Spark's `collect_list`/`collect_set` return an empty array for a group with no (non-NULL)
/// values to collect, but DataFusion's `array_agg` returns NULL over zero rows. Coalesce the
/// aggregate to a typed empty array so the empty case matches Spark instead of yielding NULL.
pub(crate) fn coalesce_to_empty_array(agg: expr::Expr, element_type: &DataType) -> expr::Expr {
    let empty = ScalarValue::List(ScalarValue::new_list_nullable(&[], element_type));
    coalesce(vec![agg, lit(empty)])
}

/// `approx_percentile` with the t-digest, or Spark's algorithm under exact Spark compatibility.
fn approx_percentile(mut input: AggFunctionInput) -> PlanResult<expr::Expr> {
    let (algorithm, spec) = approx_percentile_spec(
        &mut input.arguments,
        input.function_context.schema,
        input.function_context.plan_config.exact_spark_compatibility,
    )?;
    crate::function::common::AggFunctionBuilder::default(move || {
        approx_percentile_udaf(algorithm, spec.clone())
    })(input)
}

/// The algorithm and constant arguments of `approx_percentile`, which leaves the values as its
/// only argument.
pub(crate) fn approx_percentile_spec(
    arguments: &mut Vec<expr::Expr>,
    schema: &DFSchema,
    exact_spark_compatibility: bool,
) -> PlanResult<(PercentileAlgorithm, PercentileSpec)> {
    if !(2..=3).contains(&arguments.len()) {
        return Err(PlanError::invalid(format!(
            "approx_percentile takes 2 or 3 arguments, not {}",
            arguments.len()
        )));
    }
    let evaluator = LiteralEvaluator::new();
    let constant = |e: &expr::Expr, name: &str| {
        // Coerce first: the elements of `array(0.25, 0.5)` are decimals of different types.
        let mut rewriter = TypeCoercionRewriter::new(schema);
        let e = e
            .clone()
            .transform_up(|e| rewriter.f_up(e))
            .map(|t| t.data)?;
        evaluator.evaluate(&e).map_err(|_| {
            PlanError::AnalysisError(format!(
                "[DATATYPE_MISMATCH.NON_FOLDABLE_INPUT] approx_percentile: the {name} must be a constant"
            ))
        })
    };
    let percentage = constant(&arguments[1], "percentage")?;
    let accuracy = arguments
        .get(2)
        .map(|a| constant(a, "accuracy"))
        .transpose()?;
    let spec = PercentileSpec::try_new(&percentage, accuracy.as_ref())?;
    arguments.truncate(1);
    let algorithm = if exact_spark_compatibility {
        PercentileAlgorithm::Spark
    } else {
        PercentileAlgorithm::TDigest
    };
    Ok((algorithm, spec))
}

fn listagg(input: AggFunctionInput) -> PlanResult<expr::Expr> {
    let schema = input.function_context.schema;
    let (agg_col, other_args) = input.arguments.at_least_one()?;
    // Spark's `listagg` of NULLs is one NULL string per group.
    let agg_col = if agg_col.get_type(schema)? == DataType::Null {
        cast(agg_col, DataType::Utf8)
    } else {
        agg_col
    };
    let delim = other_args.first().cloned().unwrap_or_else(|| lit(""));

    let agg = expr::Expr::AggregateFunction(AggregateFunction {
        func: array_agg::array_agg_udaf(),
        params: AggregateFunctionParams {
            args: vec![agg_col.clone()],
            distinct: input.distinct,
            order_by: if input.distinct {
                vec![agg_col.clone().sort(true, true)]
            } else {
                input.order_by
            },
            filter: input.filter,
            null_treatment: get_null_treatment(Some(true)),
        },
    });

    let string_agg = array_to_string(
        agg.cast_to(
            &DataType::List(Arc::new(Field::new(
                ARROW_LIST_FIELD_NAME,
                DataType::Utf8,
                true,
            ))),
            schema,
        )?,
        delim.cast_to(&DataType::Utf8, schema)?,
    );

    let casted_agg = match agg_col.get_type(schema)? {
        DataType::Binary | DataType::BinaryView => string_agg.cast_to(&DataType::Binary, schema)?,
        DataType::LargeBinary => string_agg.cast_to(&DataType::LargeBinary, schema)?,
        _ => string_agg,
    };

    Ok(when(casted_agg.clone().is_not_null(), casted_agg)
        .when(lit(true), lit(ScalarValue::Null))
        .end()?)
}

fn histogram_numeric(input: AggFunctionInput) -> PlanResult<expr::Expr> {
    Ok(expr::Expr::AggregateFunction(AggregateFunction {
        func: Arc::new(AggregateUDF::from(HistogramNumericFunction::new())),
        params: AggregateFunctionParams {
            args: input.arguments,
            distinct: input.distinct,
            filter: input.filter,
            order_by: input.order_by,
            null_treatment: get_null_treatment(input.ignore_nulls),
        },
    }))
}

fn median(input: AggFunctionInput) -> PlanResult<expr::Expr> {
    let mut args = input.arguments.clone();
    args.push(lit(0.5_f64));
    Ok(expr::Expr::AggregateFunction(AggregateFunction {
        func: Arc::new(AggregateUDF::from(PercentileFunction::new())),
        params: AggregateFunctionParams {
            args,
            distinct: input.distinct,
            filter: input.filter,
            order_by: input.order_by,
            null_treatment: get_null_treatment(input.ignore_nulls),
        },
    }))
}

/// The arguments of `percentile`: the values, the percentage, and the frequency of each value
/// unless that is one.
pub(crate) fn percentile_arguments(
    mut arguments: Vec<expr::Expr>,
    schema: &DFSchema,
) -> PlanResult<Vec<expr::Expr>> {
    if !(2..=3).contains(&arguments.len()) {
        return Err(PlanError::invalid(format!(
            "percentile takes 2 or 3 arguments, not {}",
            arguments.len()
        )));
    }
    if arguments.len() == 3
        && let Some(frequency) = arguments.pop()
    {
        let data_type = frequency.get_type(schema)?;
        if !data_type.is_integer() && !data_type.is_null() {
            return Err(PlanError::AnalysisError(format!(
                "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] The third parameter of percentile requires the \"INTEGRAL\" type, not {data_type}"
            )));
        }
        let is_one = matches!(
            &frequency,
            expr::Expr::Literal(ScalarValue::Int32(Some(1)) | ScalarValue::Int64(Some(1)), _)
        );
        if !is_one {
            arguments.push(cast(frequency, DataType::Int64));
        }
    }
    Ok(arguments)
}

fn percentile_exact(input: AggFunctionInput) -> PlanResult<expr::Expr> {
    let arguments = percentile_arguments(input.arguments, input.function_context.schema)?;
    Ok(expr::Expr::AggregateFunction(AggregateFunction {
        func: Arc::new(AggregateUDF::from(PercentileFunction::new())),
        params: AggregateFunctionParams {
            args: arguments,
            distinct: input.distinct,
            filter: input.filter,
            order_by: input.order_by,
            null_treatment: get_null_treatment(input.ignore_nulls),
        },
    }))
}

/// The function that estimates a distinct count within the relative error that the second argument
/// allows, with its arguments and whether it takes distinct values.
///
/// The estimate always has the same error, as the sketch has 2^14 registers. A count that is to be
/// closer is exact, where Spark uses a sketch that grows with the square of the accuracy.
pub(crate) fn approx_count_distinct_function(
    mut arguments: Vec<expr::Expr>,
) -> PlanResult<(Arc<AggregateUDF>, Vec<expr::Expr>, bool)> {
    const ERROR_OF_SKETCH: f64 = 1.04 / 128.0;
    /// Spark's sketches have 16 registers or more.
    const GREATEST_ERROR: f64 = 0.39;

    let error = match arguments.len() {
        1 => None,
        2 => arguments.pop(),
        actual => {
            return Err(PlanError::analysis(format!(
                "[WRONG_NUM_ARGS.WITHOUT_SUGGESTION] The `approx_count_distinct` requires [1, 2] parameters but the actual number is {actual}."
            )));
        }
    };
    let error = match error {
        None => return Ok((approx_distinct::approx_distinct_udaf(), arguments, false)),
        Some(expr::Expr::Literal(value, _))
            if value.data_type().is_floating() || value.data_type().is_decimal() =>
        {
            value.cast_to(&DataType::Float64)?
        }
        Some(_) => ScalarValue::Null,
    };
    match error {
        ScalarValue::Float64(Some(error)) if error > 0.0 && error <= GREATEST_ERROR => {
            if error < ERROR_OF_SKETCH {
                Ok((count::count_udaf(), arguments, true))
            } else {
                Ok((approx_distinct::approx_distinct_udaf(), arguments, false))
            }
        }
        ScalarValue::Float64(Some(error)) => Err(PlanError::analysis(format!(
            "[DATATYPE_MISMATCH.VALUE_OUT_OF_RANGE] The relative error of approx_count_distinct must be above 0 and at most {GREATEST_ERROR}, not {error}."
        ))),
        _ => Err(PlanError::analysis(
            "The second argument of approx_count_distinct should be a double literal.",
        )),
    }
}

fn approx_count_distinct(input: AggFunctionInput) -> PlanResult<expr::Expr> {
    let (func, args, distinct) = approx_count_distinct_function(input.arguments)?;
    Ok(cast(
        expr::Expr::AggregateFunction(AggregateFunction {
            func,
            params: AggregateFunctionParams {
                args,
                distinct: distinct || input.distinct,
                order_by: input.order_by,
                filter: input.filter,
                null_treatment: get_null_treatment(input.ignore_nulls),
            },
        }),
        DataType::Int64,
    ))
}

fn hll_sketch_agg(input: AggFunctionInput) -> PlanResult<expr::Expr> {
    let args = hll_args_with_default_lg(input.arguments, "hll_sketch_agg")?;
    Ok(expr::Expr::AggregateFunction(AggregateFunction {
        func: Arc::new(AggregateUDF::from(HllSketchAggFunction::new())),
        params: AggregateFunctionParams {
            args,
            distinct: input.distinct,
            filter: input.filter,
            order_by: input.order_by,
            null_treatment: get_null_treatment(input.ignore_nulls),
        },
    }))
}

fn hll_union_agg(input: AggFunctionInput) -> PlanResult<expr::Expr> {
    let args = hll_union_args_with_default_allow_different_lg(input.arguments)?;
    Ok(expr::Expr::AggregateFunction(AggregateFunction {
        func: Arc::new(AggregateUDF::from(HllUnionAggFunction::new())),
        params: AggregateFunctionParams {
            args,
            distinct: input.distinct,
            filter: input.filter,
            order_by: input.order_by,
            null_treatment: get_null_treatment(input.ignore_nulls),
        },
    }))
}

fn count_min_sketch(input: AggFunctionInput) -> PlanResult<expr::Expr> {
    let args = count_min_sketch_args(input.arguments)?;
    Ok(expr::Expr::AggregateFunction(AggregateFunction {
        func: Arc::new(AggregateUDF::from(CountMinSketchFunction::new())),
        params: AggregateFunctionParams {
            args,
            distinct: input.distinct,
            filter: input.filter,
            order_by: input.order_by,
            null_treatment: get_null_treatment(input.ignore_nulls),
        },
    }))
}

fn theta_sketch_agg(input: AggFunctionInput) -> PlanResult<expr::Expr> {
    // Spark casts no key: other types are refused while analyzing.
    if let Some(key) = input.arguments.first() {
        let data_type = key.get_type(input.function_context.schema)?;
        if !is_sketch_key_type(&data_type) {
            return Err(key_type_error("theta_sketch_agg", &data_type));
        }
    }
    let args = theta_args_with_default_lg(input.arguments, "theta_sketch_agg")?;
    Ok(expr::Expr::AggregateFunction(AggregateFunction {
        func: Arc::new(AggregateUDF::from(ThetaSketchAggFunction::new())),
        params: AggregateFunctionParams {
            args,
            distinct: input.distinct,
            filter: input.filter,
            order_by: input.order_by,
            null_treatment: get_null_treatment(input.ignore_nulls),
        },
    }))
}

fn theta_union_agg(input: AggFunctionInput) -> PlanResult<expr::Expr> {
    let args = theta_args_with_default_lg(input.arguments, "theta_union_agg")?;
    Ok(expr::Expr::AggregateFunction(AggregateFunction {
        func: Arc::new(AggregateUDF::from(ThetaUnionAggFunction::new())),
        params: AggregateFunctionParams {
            args,
            distinct: input.distinct,
            filter: input.filter,
            order_by: input.order_by,
            null_treatment: get_null_treatment(input.ignore_nulls),
        },
    }))
}

/// Creates a list of built-in aggregate functions.
/// This is used to create a hashmap that the resolver uses to look up
/// aggregate functions by name.
fn list_built_in_aggregate_functions() -> Vec<(&'static str, AggFunction)> {
    use crate::function::common::AggFunctionBuilder as F;

    vec![
        ("any", F::default(bool_and_or::bool_or_udaf)),
        ("any_value", F::custom(first_value)),
        ("approx_count_distinct", F::custom(approx_count_distinct)),
        (
            "approx_top_k",
            F::default(|| Arc::new(AggregateUDF::from(SparkApproxTopK::new()))),
        ),
        (
            "approx_top_k_accumulate",
            F::default(|| Arc::new(AggregateUDF::from(SparkApproxTopKAccumulate::new()))),
        ),
        (
            "approx_top_k_combine",
            F::default(|| Arc::new(AggregateUDF::from(SparkApproxTopKCombine::new()))),
        ),
        ("approx_percentile", F::custom(approx_percentile)),
        ("array_agg", F::custom(array_agg_compacted)),
        ("avg", F::custom(avg)),
        ("bit_and", F::default(bit_and_or_xor::bit_and_udaf)),
        ("bit_or", F::default(bit_and_or_xor::bit_or_udaf)),
        ("bit_xor", F::default(bit_and_or_xor::bit_xor_udaf)),
        (
            "bitmap_and_agg",
            F::default(|| Arc::new(AggregateUDF::from(BitmapAndAggFunction::new()))),
        ),
        (
            "bitmap_construct_agg",
            F::default(|| Arc::new(AggregateUDF::from(BitmapConstructAggFunction::new()))),
        ),
        (
            "bitmap_or_agg",
            F::default(|| Arc::new(AggregateUDF::from(BitmapOrAggFunction::new()))),
        ),
        ("bool_and", F::default(bool_and_or::bool_and_udaf)),
        ("bool_or", F::default(bool_and_or::bool_or_udaf)),
        ("collect_list", F::custom(array_agg_compacted)),
        ("collect_set", F::custom(collect_set)),
        ("corr", F::default(correlation::corr_udaf)),
        ("count", F::custom(count)),
        ("count_if", F::custom(count_if)),
        ("count_min_sketch", F::custom(count_min_sketch)),
        ("covar_pop", F::default(covariance::covar_pop_udaf)),
        ("covar_samp", F::default(covariance::covar_samp_udaf)),
        ("every", F::default(bool_and_or::bool_and_udaf)),
        ("first", F::custom(first_value)),
        ("first_value", F::custom(first_value)),
        ("grouping", F::default(grouping::grouping_udaf)),
        ("grouping_id", F::custom(grouping_id)),
        ("histogram_numeric", F::custom(histogram_numeric)),
        ("hll_sketch_agg", F::custom(hll_sketch_agg)),
        ("hll_union_agg", F::custom(hll_union_agg)),
        (
            "kll_merge_agg_bigint",
            F::default(|| {
                Arc::new(AggregateUDF::from(SparkKllAggregate::merge(
                    KllType::Bigint,
                )))
            }),
        ),
        (
            "kll_merge_agg_double",
            F::default(|| {
                Arc::new(AggregateUDF::from(SparkKllAggregate::merge(
                    KllType::Double,
                )))
            }),
        ),
        (
            "kll_merge_agg_float",
            F::default(|| Arc::new(AggregateUDF::from(SparkKllAggregate::merge(KllType::Float)))),
        ),
        (
            "kll_sketch_agg_bigint",
            F::default(|| {
                Arc::new(AggregateUDF::from(SparkKllAggregate::sketch(
                    KllType::Bigint,
                )))
            }),
        ),
        (
            "kll_sketch_agg_double",
            F::default(|| {
                Arc::new(AggregateUDF::from(SparkKllAggregate::sketch(
                    KllType::Double,
                )))
            }),
        ),
        (
            "kll_sketch_agg_float",
            F::default(|| {
                Arc::new(AggregateUDF::from(SparkKllAggregate::sketch(
                    KllType::Float,
                )))
            }),
        ),
        (
            "theta_intersection_agg",
            F::default(|| Arc::new(AggregateUDF::from(ThetaIntersectionAggFunction::new()))),
        ),
        ("theta_sketch_agg", F::custom(theta_sketch_agg)),
        ("theta_union_agg", F::custom(theta_union_agg)),
        ("kurtosis", F::custom(kurtosis)),
        ("last", F::custom(last_value)),
        ("last_value", F::custom(last_value)),
        ("listagg", F::custom(listagg)),
        ("max", F::custom(max_value)),
        ("max_by", F::custom(max_by)),
        ("mean", F::default(spark_avg_udaf)),
        ("median", F::custom(median)),
        ("min", F::custom(min_value)),
        ("min_by", F::custom(min_by)),
        ("mode", F::custom(mode)),
        ("percentile", F::custom(percentile_exact)),
        ("percentile_approx", F::custom(approx_percentile)),
        ("percentile_cont", F::custom(percentile_cont)),
        ("percentile_disc", F::custom(percentile_disc)),
        ("product", F::custom(product)),
        (
            "regr_avgx",
            F::default(|| Arc::new(AggregateUDF::from(Regr::new(RegrType::AvgX, "regr_avgx")))),
        ),
        (
            "regr_avgy",
            F::default(|| Arc::new(AggregateUDF::from(Regr::new(RegrType::AvgY, "regr_avgy")))),
        ),
        (
            "regr_count",
            F::default(|| Arc::new(AggregateUDF::from(Regr::new(RegrType::Count, "regr_count")))),
        ),
        (
            "regr_intercept",
            F::default(|| {
                Arc::new(AggregateUDF::from(Regr::new(
                    RegrType::Intercept,
                    "regr_intercept",
                )))
            }),
        ),
        (
            "regr_r2",
            F::default(|| Arc::new(AggregateUDF::from(Regr::new(RegrType::R2, "regr_r2")))),
        ),
        (
            "regr_slope",
            F::default(|| Arc::new(AggregateUDF::from(Regr::new(RegrType::Slope, "regr_slope")))),
        ),
        (
            "regr_sxx",
            F::default(|| Arc::new(AggregateUDF::from(Regr::new(RegrType::Sxx, "regr_sxx")))),
        ),
        (
            "regr_sxy",
            F::default(|| Arc::new(AggregateUDF::from(Regr::new(RegrType::Sxy, "regr_sxy")))),
        ),
        (
            "regr_syy",
            F::default(|| Arc::new(AggregateUDF::from(Regr::new(RegrType::Syy, "regr_syy")))),
        ),
        ("schema_of_variant_agg", F::custom(schema_of_variant_agg)),
        ("skewness", F::custom(skewness)),
        ("some", F::default(bool_and_or::bool_or_udaf)),
        ("std", F::default(stddev::stddev_udaf)),
        ("stddev", F::default(stddev::stddev_udaf)),
        ("stddev_pop", F::default(stddev::stddev_pop_udaf)),
        ("stddev_samp", F::default(stddev::stddev_udaf)),
        ("string_agg", F::custom(listagg)),
        ("sum", F::custom(spark_sum)),
        ("try_avg", F::custom(try_avg)),
        ("try_sum", F::custom(try_sum)),
        ("var_pop", F::default(variance::var_pop_udaf)),
        ("var_samp", F::default(variance::var_samp_udaf)),
        ("variance", F::default(variance::var_samp_udaf)),
        (
            "vector_avg",
            F::custom(|input| vector_aggregate(input, VectorAvg::new().into())),
        ),
        (
            "vector_sum",
            F::custom(|input| vector_aggregate(input, VectorSum::new().into())),
        ),
    ]
}

pub(crate) fn get_built_in_aggregate_function(name: &str) -> PlanResult<AggFunction> {
    Ok(BUILT_IN_AGGREGATE_FUNCTIONS
        .get(name)
        .ok_or_else(|| PlanError::unsupported(format!("unknown aggregate function: {name}")))?
        .clone())
}

pub(crate) fn list_built_in_aggregate_function_names() -> impl Iterator<Item = &'static str> {
    BUILT_IN_AGGREGATE_FUNCTIONS.keys().copied()
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::datatypes::Schema;
    use datafusion::optimizer::single_distinct_to_groupby::SingleDistinctToGroupBy;
    use datafusion::optimizer::{OptimizerContext, OptimizerRule};
    use datafusion::prelude::SessionContext;
    use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
    use datafusion_expr::{EmptyRelation, ExprSchemable, LogicalPlan, LogicalPlanBuilder, col};
    use lakeserve_function::scalar::spark_cast::{SparkCast, SparkCastMode};

    use super::*;
    use crate::config::PlanConfig;
    use crate::function::common::FunctionContextInput;
    use crate::testing::{create_session, execute_sql, execute_sql_error, resolve_sql};

    fn sum_test_schema(data_type: DataType) -> PlanResult<Arc<DFSchema>> {
        Ok(Arc::new(DFSchema::try_from(Schema::new(vec![
            Field::new("value", data_type, true),
            Field::new("included", DataType::Boolean, true),
        ]))?))
    }

    fn vector_aggregate_test_expression(
        name: &str,
        schema: &Arc<DFSchema>,
        arguments: Vec<expr::Expr>,
        distinct: bool,
        ignore_nulls: Option<bool>,
        clauses: bool,
    ) -> PlanResult<expr::Expr> {
        let plan_config = Arc::new(PlanConfig::default());
        let session_context = SessionContext::new();
        let function = get_built_in_aggregate_function(name)?;
        function(AggFunctionInput {
            arguments,
            distinct,
            ignore_nulls,
            filter: clauses.then(|| Box::new(col("included"))),
            order_by: if clauses {
                vec![col("value").sort(true, false)]
            } else {
                vec![]
            },
            preserve_count_argument_columns: false,
            function_context: FunctionContextInput {
                argument_display_names: &[],
                plan_config: &plan_config,
                session_context: &session_context,
                schema,
            },
        })
    }

    #[test]
    fn vector_aggregates_normalize_only_distinct_arguments_and_preserve_clauses() -> PlanResult<()>
    {
        for nullable in [false, true] {
            let field = Arc::new(Field::new_list_field(DataType::Float32, nullable));
            for data_type in [
                DataType::List(Arc::clone(&field)),
                DataType::LargeList(Arc::clone(&field)),
            ] {
                let schema = sum_test_schema(data_type.clone())?;
                let normalized = normalize_vector_aggregate_argument(col("value"), &schema)?;
                let variable = expr::Expr::LambdaVariable(LambdaVariable::new(
                    "__lakeserve_vector_aggregate_element".to_string(),
                    Some(Arc::clone(&field)),
                ));
                let expected_body = when(isnan(variable.clone()), lit(f32::NAN))
                    .when(variable.clone().eq(lit(0.0f32)), lit(0.0f32))
                    .otherwise(variable)?;
                let expr::Expr::HigherOrderFunction(transform) = &normalized else {
                    return Err(PlanError::internal("expected array transform"));
                };
                assert_eq!(
                    transform.func.as_ref(),
                    &HigherOrderUDF::new_from_impl(SparkArrayTransform::new())
                );
                assert_eq!(
                    transform.args,
                    vec![
                        col("value"),
                        expr::Expr::Lambda(Lambda::new(
                            vec!["__lakeserve_vector_aggregate_element".to_string()],
                            expected_body,
                        ))
                    ]
                );
                assert_eq!(normalized.get_type(&schema)?, data_type);
                assert!(normalized.nullable(&schema)?);
                for name in ["vector_avg", "vector_sum"] {
                    for distinct in [false, true] {
                        for ignore_nulls in [None, Some(false), Some(true)] {
                            let expr::Expr::AggregateFunction(aggregate) =
                                vector_aggregate_test_expression(
                                    name,
                                    &schema,
                                    vec![col("value")],
                                    distinct,
                                    ignore_nulls,
                                    true,
                                )?
                            else {
                                return Err(PlanError::internal("expected vector aggregate"));
                            };
                            assert_eq!(aggregate.func.name(), name);
                            assert_eq!(
                                aggregate.params.args,
                                vec![if distinct {
                                    normalized.clone()
                                } else {
                                    col("value")
                                }]
                            );
                            assert_eq!(aggregate.params.distinct, distinct);
                            assert_eq!(aggregate.params.filter, Some(Box::new(col("included"))));
                            assert_eq!(
                                aggregate.params.order_by,
                                vec![col("value").sort(true, false)]
                            );
                            assert_eq!(
                                aggregate.params.null_treatment,
                                get_null_treatment(ignore_nulls)
                            );
                        }
                    }
                }
            }
        }
        Ok(())
    }

    #[test]
    fn vector_aggregates_preserve_invalid_arguments_for_type_checking() -> PlanResult<()> {
        let float_field = Arc::new(Field::new_list_field(DataType::Float32, true));
        let double_field = Arc::new(Field::new_list_field(DataType::Float64, true));
        for (data_type, arguments) in [
            (DataType::List(Arc::clone(&float_field)), vec![]),
            (
                DataType::List(Arc::clone(&float_field)),
                vec![col("value"), col("value")],
            ),
            (DataType::Null, vec![col("value")]),
            (DataType::Float32, vec![col("value")]),
            (
                DataType::List(Arc::clone(&double_field)),
                vec![col("value")],
            ),
            (DataType::LargeList(double_field), vec![col("value")]),
            (DataType::FixedSizeList(float_field, 2), vec![col("value")]),
        ] {
            let schema = sum_test_schema(data_type)?;
            for name in ["vector_avg", "vector_sum"] {
                for distinct in [false, true] {
                    let expression = vector_aggregate_test_expression(
                        name,
                        &schema,
                        arguments.clone(),
                        distinct,
                        None,
                        false,
                    )?;
                    assert!(expression.get_type(&schema).is_err());
                    let expr::Expr::AggregateFunction(aggregate) = expression else {
                        return Err(PlanError::internal("expected vector aggregate"));
                    };
                    assert_eq!(aggregate.func.name(), name);
                    assert_eq!(aggregate.params.args, arguments);
                    assert_eq!(aggregate.params.distinct, distinct);
                    assert_eq!(aggregate.params.filter, None);
                    assert!(aggregate.params.order_by.is_empty());
                    assert_eq!(aggregate.params.null_treatment, None);
                }
            }
        }
        Ok(())
    }

    #[test]
    fn vector_aggregates_distinct_rewrite_groups_normalized_values() -> PlanResult<()> {
        for data_type in [
            DataType::List(Arc::new(Field::new_list_field(DataType::Float32, true))),
            DataType::LargeList(Arc::new(Field::new_list_field(DataType::Float32, true))),
        ] {
            let schema = sum_test_schema(data_type)?;
            for name in ["vector_avg", "vector_sum"] {
                let aggregate = vector_aggregate_test_expression(
                    name,
                    &schema,
                    vec![col("value")],
                    true,
                    None,
                    false,
                )?;
                let input = LogicalPlan::EmptyRelation(EmptyRelation {
                    produce_one_row: false,
                    schema: Arc::clone(&schema),
                });
                let plan = LogicalPlanBuilder::from(input)
                    .aggregate(Vec::<expr::Expr>::new(), vec![aggregate])?
                    .build()?;
                let rewritten = SingleDistinctToGroupBy::new()
                    .rewrite(plan, &OptimizerContext::new())?
                    .data;
                let LogicalPlan::Projection(projection) = rewritten else {
                    return Err(PlanError::internal("expected distinct rewrite projection"));
                };
                let LogicalPlan::Aggregate(outer) = projection.input.as_ref() else {
                    return Err(PlanError::internal("expected outer aggregate"));
                };
                let expr::Expr::AggregateFunction(aggregate) = &outer.aggr_expr[0] else {
                    return Err(PlanError::internal("expected rewritten vector aggregate"));
                };
                assert_eq!(aggregate.func.name(), name);
                assert!(!aggregate.params.distinct);
                assert_eq!(aggregate.params.args, vec![col("alias1")]);
                let LogicalPlan::Aggregate(inner) = outer.input.as_ref() else {
                    return Err(PlanError::internal("expected distinct grouping"));
                };
                assert!(inner.aggr_expr.is_empty());
                assert_eq!(
                    inner.group_expr,
                    vec![
                        normalize_vector_aggregate_argument(col("value"), &schema)?.alias("alias1")
                    ]
                );
            }
        }
        Ok(())
    }

    fn sum_expression(argument: expr::Expr, data_type: DataType) -> PlanResult<expr::Expr> {
        let schema = sum_test_schema(data_type)?;
        let plan_config = Arc::new(PlanConfig::default());
        let session_context = SessionContext::new();
        spark_sum(AggFunctionInput {
            arguments: vec![argument],
            distinct: false,
            ignore_nulls: None,
            filter: None,
            order_by: vec![],
            preserve_count_argument_columns: false,
            function_context: FunctionContextInput {
                argument_display_names: &[],
                plan_config: &plan_config,
                session_context: &session_context,
                schema: &schema,
            },
        })
    }

    fn sum_of(argument: expr::Expr) -> expr::Expr {
        sum::sum_udaf().call(vec![argument])
    }

    fn checked_add(left: expr::Expr, right: expr::Expr) -> PlanResult<expr::Expr> {
        let function = SparkCheckedArithmetic::new(Operator::Plus)
            .ok_or_else(|| PlanError::internal("expected checked addition"))?;
        Ok(ScalarUDF::from(function).call(vec![left, right]))
    }

    #[test]
    fn sum_widens_an_addition_that_cannot_overflow() -> PlanResult<()> {
        let widened = sum_of(cast(col("value"), DataType::Int64) + lit(7_i64));
        assert_eq!(
            sum_expression(col("value") + lit(7_i32), DataType::Int16)?,
            widened
        );
        assert_eq!(
            sum_expression(checked_add(col("value"), lit(7_i32))?, DataType::Int16)?,
            widened
        );
        assert_eq!(
            sum_expression(lit(7_i32) + col("value"), DataType::Int8)?,
            sum_of(lit(7_i64) + cast(col("value"), DataType::Int64))
        );
        Ok(())
    }

    #[test]
    fn sum_keeps_a_wrapping_addition_that_may_overflow() -> PlanResult<()> {
        let addition = col("value") + lit(7_i32);
        assert_eq!(
            sum_expression(addition.clone(), DataType::Int32)?,
            sum_of(addition)
        );
        Ok(())
    }

    #[test]
    fn sum_widens_a_checked_addition_that_may_overflow_with_a_check() -> PlanResult<()> {
        let maximum = min_max::max(col("value"));
        assert_eq!(
            sum_expression(checked_add(col("value"), lit(7_i32))?, DataType::Int32)?,
            when(
                maximum.clone().gt(lit(i32::MAX - 7)),
                cast(checked_add(maximum, lit(7_i32))?, DataType::Int64),
            )
            .otherwise(sum_of(cast(col("value"), DataType::Int64) + lit(7_i64)))?
        );
        let minimum = min_max::min(col("value"));
        assert_eq!(
            sum_expression(checked_add(lit(-7_i32), col("value"))?, DataType::Int32)?,
            when(
                minimum.clone().lt(lit(i32::MIN + 7)),
                cast(checked_add(lit(-7_i32), minimum)?, DataType::Int64),
            )
            .otherwise(sum_of(lit(-7_i64) + cast(col("value"), DataType::Int64)))?
        );
        Ok(())
    }

    #[tokio::test]
    async fn approx_top_k_estimate_reads_only_valid_states() -> PlanResult<()> {
        let estimate = |sketch: &str| {
            format!(
                "SELECT approx_top_k_estimate(named_struct('sketch', unhex('{sketch}'), \
                 'maxItemsTracked', 10000, 'itemDataType', CAST(NULL AS INT), \
                 'itemDataTypeDDL', 'item INT NOT NULL'))"
            )
        };
        // `approx_top_k_accumulate` of 0, 0, 1 in Spark 4.1.4.
        let valid = "04010a0e030000000200000000000000030000000000000000000000000000000200000000000000\
                     0100000000000000090000000009010000000000000000000000";
        assert_eq!(
            execute_sql(&estimate(valid), false).await?,
            execute_sql(
                "SELECT approx_top_k(x) FROM VALUES (0), (0), (1) AS t(x)",
                false
            )
            .await?
        );
        // 32 bytes that claim a map of 2^40 slots.
        let forged = "04010a0e28000000010000000000000001000000000000000000000000000000";
        let error = execute_sql_error(&estimate(forged), false).await?;
        assert!(
            error.contains("Invalid call to `approx_top_k_estimate`; only valid states"),
            "{error}"
        );
        let error = execute_sql_error(
            "SELECT approx_top_k_estimate(named_struct('sketch', 1, 'maxItemsTracked', 10000, \
             'itemDataType', 1, 'itemDataTypeDDL', 'item INT NOT NULL'))",
            false,
        )
        .await?;
        assert!(
            error.contains("the state must be the struct of approx_top_k_accumulate"),
            "{error}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn sum_of_a_checked_addition_raises_when_a_row_overflows() -> PlanResult<()> {
        for sql in [
            "SELECT SUM(x + 1) FROM VALUES (2147483647), (1) AS t(x)",
            "SELECT SUM(x + 1), SUM(x + 2) FROM VALUES (2147483647), (1) AS t(x)",
            "SELECT SUM(x + -1), SUM(-2 + x) FROM VALUES (-2147483647), (1) AS t(x)",
        ] {
            assert!(
                execute_sql_error(sql, true)
                    .await?
                    .contains("[ARITHMETIC_OVERFLOW] integer overflow. Use 'try_add'"),
                "{sql}"
            );
        }
        let wrapped = |sum: i64| ScalarValue::Int64(Some(sum));
        assert_eq!(
            execute_sql(
                "SELECT SUM(x + 1), SUM(x + 2) FROM VALUES (2147483647), (1) AS t(x)",
                false
            )
            .await?,
            vec![vec![wrapped(-2147483646), wrapped(-2147483644)]]
        );
        for ansi_mode in [true, false] {
            assert_eq!(
                execute_sql(
                    "SELECT SUM(x + 1), SUM(x + 2) FROM VALUES (2147483645), (1) AS t(x)",
                    ansi_mode
                )
                .await?,
                vec![vec![wrapped(2147483648), wrapped(2147483650)]]
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn sums_of_a_value_plus_literals_share_one_sum_and_count() -> PlanResult<()> {
        let sums = (1..90)
            .map(|k| format!("SUM(x + {k})"))
            .collect::<Vec<_>>()
            .join(", ");
        let sql = format!("SELECT SUM(x), {sums} FROM VALUES (1), (2) AS t(x)");
        let ctx = create_session()?;
        let plan = ctx
            .state()
            .optimize(&resolve_sql(&ctx, &sql, true).await?)?;
        let mut aggregates = vec![];
        plan.apply(|node| {
            if let LogicalPlan::Aggregate(aggregate) = node {
                for expression in &aggregate.aggr_expr {
                    expression.apply(|expression| {
                        if let expr::Expr::AggregateFunction(function) = expression {
                            aggregates.push(function.func.name().to_string());
                        }
                        Ok(TreeNodeRecursion::Continue)
                    })?;
                }
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        aggregates.sort();
        assert_eq!(aggregates, ["count", "max", "sum"]);

        let rows = execute_sql(&sql, true).await?;
        let expected = (0..90)
            .map(|k| ScalarValue::Int64(Some(3 + 2 * k)))
            .collect::<Vec<_>>();
        assert_eq!(rows, vec![expected]);
        Ok(())
    }

    #[test]
    fn string_sum_uses_mode_specific_cast_for_all_string_types() -> PlanResult<()> {
        for data_type in [DataType::Utf8, DataType::LargeUtf8, DataType::Utf8View] {
            let schema = sum_test_schema(data_type)?;
            let ansi_arguments =
                coerce_string_sum_arguments(vec![col("value")], None, schema.as_ref(), true)?;
            assert_eq!(ansi_arguments, vec![string_to_double(col("value"), true)?]);

            let legacy_arguments =
                coerce_string_sum_arguments(vec![col("value")], None, schema.as_ref(), false)?;
            assert_eq!(
                legacy_arguments,
                vec![string_to_double(col("value"), false)?]
            );
        }
        Ok(())
    }

    #[test]
    fn ansi_string_sum_masks_filter_before_cast_and_preserves_clauses() -> PlanResult<()> {
        let schema = sum_test_schema(DataType::Utf8)?;
        let argument_display_names = ["value".to_string()];
        let plan_config = Arc::new(PlanConfig::default());
        let session_context = SessionContext::new();
        let filter = col("included");
        let expression = spark_sum(AggFunctionInput {
            arguments: vec![col("value")],
            distinct: true,
            ignore_nulls: None,
            filter: Some(Box::new(filter.clone())),
            order_by: vec![],
            preserve_count_argument_columns: false,
            function_context: FunctionContextInput {
                argument_display_names: &argument_display_names,
                plan_config: &plan_config,
                session_context: &session_context,
                schema: &schema,
            },
        })?;

        assert_eq!(expression.get_type(schema.as_ref())?, DataType::Float64);
        assert!(expression.nullable(schema.as_ref())?);
        let expr::Expr::AggregateFunction(sum) = expression else {
            return Err(PlanError::internal("expected aggregate SUM expression"));
        };
        let masked_argument =
            when(filter.clone(), col("value")).otherwise(lit(ScalarValue::Utf8(None)))?;
        assert_eq!(
            sum.params.args,
            vec![SparkCast::cast(
                masked_argument,
                &DataType::Utf8,
                &DataType::Float64,
                SparkCastMode::Fail,
            )?]
        );
        assert_eq!(sum.params.filter, Some(Box::new(filter)));
        assert!(sum.params.distinct);
        Ok(())
    }
}
