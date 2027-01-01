use std::collections::HashMap;
use std::sync::Arc;

use arrow::datatypes::{DataType, Field};
use datafusion::functions_aggregate::{
    array_agg, bit_and_or_xor, bool_and_or, correlation, count, covariance, min_max, stddev,
    variance,
};
use datafusion::functions_nested::string::array_to_string;
use datafusion::functions_window::cume_dist::cume_dist_udwf;
use datafusion::functions_window::lead_lag::{lag_udwf, lead_udwf};
use datafusion::functions_window::nth_value::{first_value_udwf, last_value_udwf, nth_value_udwf};
use datafusion::functions_window::rank::{dense_rank_udwf, percent_rank_udwf, rank_udwf};
use datafusion::functions_window::row_number::row_number_udwf;
use datafusion_common::tree_node::{Transformed, TreeNode};
use datafusion_common::{ScalarValue, plan_err};
use datafusion_expr::expr::{NullTreatment, WindowFunctionParams};
use datafusion_expr::{
    AggregateUDF, ExprSchemable, WindowFrame, WindowFunctionDefinition, WindowUDF, cast, expr, lit,
    when,
};
use datafusion_spark::function::aggregate::try_sum::SparkTrySum;
use lakeserve_common::spec::ARROW_LIST_FIELD_NAME;
use lakeserve_common_datafusion::utils::items::ItemTaker;
use lakeserve_function::aggregate::approx_percentile::approx_percentile_udaf;
use lakeserve_function::aggregate::avg::spark_avg_udaf;
use lakeserve_function::aggregate::bitmap_and_agg::BitmapAndAggFunction;
use lakeserve_function::aggregate::bitmap_construct_agg::BitmapConstructAggFunction;
use lakeserve_function::aggregate::bitmap_or_agg::BitmapOrAggFunction;
use lakeserve_function::aggregate::collect_set::SparkCollectSet;
use lakeserve_function::aggregate::count_min_sketch::CountMinSketchFunction;
use lakeserve_function::aggregate::histogram_numeric::HistogramNumericFunction;
use lakeserve_function::aggregate::hll_sketch::{HllSketchAggFunction, HllUnionAggFunction};
use lakeserve_function::aggregate::kurtosis::KurtosisFunction;
use lakeserve_function::aggregate::max_min_by::{MaxByFunction, MinByFunction};
use lakeserve_function::aggregate::mode::ModeFunction;
use lakeserve_function::aggregate::percentile::PercentileFunction;
use lakeserve_function::aggregate::percentile_disc::percentile_disc_udaf;
use lakeserve_function::aggregate::product::ProductFunction;
use lakeserve_function::aggregate::regr::{Regr, RegrType};
use lakeserve_function::aggregate::skewness::SkewnessFunc;
use lakeserve_function::aggregate::theta_sketch::{
    ThetaIntersectionAggFunction, ThetaSketchAggFunction, ThetaUnionAggFunction,
};
use lakeserve_function::aggregate::try_avg::TryAvgFunction;
use lakeserve_function::aggregate::vector::avg::VectorAvg;
use lakeserve_function::aggregate::vector_sum::VectorSum;
use lakeserve_function::window::{spark_first_value_udwf, spark_last_value_udwf, spark_ntile_udwf};
use lazy_static::lazy_static;

use crate::error::{PlanError, PlanResult};
use crate::function::aggregate::{
    approx_count_distinct_function, check_collect_set_type, coalesce_to_empty_array,
    coerce_string_sum_arguments, get_built_in_aggregate_function, max_min_by_arguments,
    nulls_as_doubles, sum_for_input,
};
use crate::function::common::{
    WinFunction, WinFunctionBuilder, WinFunctionInput, count_min_sketch_args,
    get_arguments_and_null_treatment, get_null_treatment, hll_args_with_default_lg,
    hll_union_args_with_default_allow_different_lg, theta_args_with_default_lg,
};
use crate::function::{
    BUILT_IN_TABLE_FUNCTIONS, UNSUPPORTED_SPARK_FUNCTION_NAMES, get_built_in_function,
    transform_count_star_wildcard_expr, unknown_function_error,
};

lazy_static! {
    static ref BUILT_IN_WINDOW_FUNCTIONS: HashMap<&'static str, WinFunction> = HashMap::from_iter(
        list_built_in_window_functions()
            .into_iter()
            .chain(crate::function::pandas::list_window_functions())
    );
}

fn nth_value(input: WinFunctionInput) -> PlanResult<expr::Expr> {
    let WinFunctionInput {
        arguments,
        partition_by,
        order_by,
        window_frame,
        ignore_nulls,
        function_context: _,
    } = input;
    let mut args = arguments;
    let null_treatment = get_null_treatment(if args.len() == 3 {
        args.pop()
            .map(|e| match e {
                expr::Expr::Literal(ScalarValue::Boolean(value), _) => Ok(value),
                _ => Err(PlanError::InvalidArgument(
                    "nth_value third argument should be boolean scalar".to_string(),
                )),
            })
            .transpose()?
            .flatten()
    } else {
        ignore_nulls
    });
    Ok(expr::Expr::WindowFunction(Box::new(expr::WindowFunction {
        fun: WindowFunctionDefinition::WindowUDF(nth_value_udwf()),
        params: WindowFunctionParams {
            args,
            partition_by,
            order_by,
            window_frame,
            filter: None,
            null_treatment,
            distinct: false,
        },
    })))
}

/// `approx_percentile` over a window, with the algorithm the session chooses.
fn approx_percentile(mut input: WinFunctionInput) -> PlanResult<expr::Expr> {
    let (algorithm, spec) = crate::function::aggregate::approx_percentile_spec(
        &mut input.arguments,
        input.function_context.schema,
        input.function_context.plan_config.exact_spark_compatibility,
    )?;
    crate::function::common::WinFunctionBuilder::aggregate(move || {
        approx_percentile_udaf(algorithm, spec.clone())
    })(input)
}

fn avg(input: WinFunctionInput) -> PlanResult<expr::Expr> {
    let WinFunctionInput {
        arguments,
        partition_by,
        order_by,
        window_frame,
        ignore_nulls,
        function_context,
    } = input;
    let (args, null_treatment) = get_arguments_and_null_treatment(arguments, ignore_nulls)?;
    let args = nulls_as_doubles(args, function_context.schema)?;
    Ok(expr::Expr::WindowFunction(Box::new(expr::WindowFunction {
        fun: WindowFunctionDefinition::AggregateUDF(spark_avg_udaf()),
        params: WindowFunctionParams {
            args,
            partition_by,
            order_by,
            window_frame,
            filter: None,
            null_treatment,
            distinct: false,
        },
    })))
}

fn spark_sum(input: WinFunctionInput) -> PlanResult<expr::Expr> {
    let WinFunctionInput {
        arguments,
        partition_by,
        order_by,
        window_frame,
        ignore_nulls,
        function_context,
    } = input;
    let arguments = coerce_string_sum_arguments(
        arguments,
        None,
        function_context.schema.as_ref(),
        function_context.plan_config.ansi_mode,
    )?;
    let sum_udaf = sum_for_input(&arguments, &function_context)?;

    Ok(expr::Expr::WindowFunction(Box::new(expr::WindowFunction {
        fun: WindowFunctionDefinition::AggregateUDF(sum_udaf),
        params: WindowFunctionParams {
            args: arguments,
            partition_by,
            order_by,
            window_frame,
            filter: None,
            null_treatment: get_null_treatment(ignore_nulls),
            distinct: false,
        },
    })))
}

fn vector_sum(input: WinFunctionInput) -> PlanResult<expr::Expr> {
    Ok(aggregate_udf_window_expr(
        Arc::new(AggregateUDF::from(VectorSum::new())),
        input.arguments,
        input.partition_by,
        input.order_by,
        input.window_frame,
        input.ignore_nulls,
    ))
}

/// `max_by` or `min_by` over a window, with the checks of `k` the aggregate applies.
fn max_min_by(func: AggregateUDF, input: WinFunctionInput) -> PlanResult<expr::Expr> {
    Ok(aggregate_udf_window_expr(
        Arc::new(func),
        max_min_by_arguments(input.arguments)?,
        input.partition_by,
        input.order_by,
        input.window_frame,
        input.ignore_nulls,
    ))
}

fn max_by(input: WinFunctionInput) -> PlanResult<expr::Expr> {
    max_min_by(AggregateUDF::from(MaxByFunction::new()), input)
}

fn min_by(input: WinFunctionInput) -> PlanResult<expr::Expr> {
    max_min_by(AggregateUDF::from(MinByFunction::new()), input)
}

fn first_value(input: WinFunctionInput) -> PlanResult<expr::Expr> {
    let WinFunctionInput {
        arguments,
        partition_by,
        order_by,
        window_frame,
        ignore_nulls,
        function_context: _,
    } = input;
    let (args, null_treatment) = get_arguments_and_null_treatment(arguments, ignore_nulls)?;
    // DataFusion physical proto drops IGNORE NULLS for WindowUDFExpr, so use a
    // Lakeserve UDWF with the null treatment encoded in the function state.
    let fun = if matches!(null_treatment, Some(NullTreatment::IgnoreNulls)) {
        WindowFunctionDefinition::WindowUDF(spark_first_value_udwf(true))
    } else {
        WindowFunctionDefinition::WindowUDF(first_value_udwf())
    };
    Ok(expr::Expr::WindowFunction(Box::new(expr::WindowFunction {
        fun,
        params: WindowFunctionParams {
            args,
            partition_by,
            order_by,
            window_frame,
            filter: None,
            null_treatment,
            distinct: false,
        },
    })))
}

fn last_value(input: WinFunctionInput) -> PlanResult<expr::Expr> {
    let WinFunctionInput {
        arguments,
        partition_by,
        order_by,
        window_frame,
        ignore_nulls,
        function_context: _,
    } = input;
    let (args, null_treatment) = get_arguments_and_null_treatment(arguments, ignore_nulls)?;
    let fun = if matches!(null_treatment, Some(NullTreatment::IgnoreNulls)) {
        WindowFunctionDefinition::WindowUDF(spark_last_value_udwf(true))
    } else {
        WindowFunctionDefinition::WindowUDF(last_value_udwf())
    };
    Ok(expr::Expr::WindowFunction(Box::new(expr::WindowFunction {
        fun,
        params: WindowFunctionParams {
            args,
            partition_by,
            order_by,
            window_frame,
            filter: None,
            null_treatment,
            distinct: false,
        },
    })))
}

fn kurtosis(input: WinFunctionInput) -> PlanResult<expr::Expr> {
    let WinFunctionInput {
        arguments,
        partition_by,
        order_by,
        window_frame,
        ignore_nulls,
        function_context: _,
    } = input;
    let args = arguments
        .into_iter()
        .map(|arg| expr::Expr::Cast(expr::Cast::new(Box::new(arg), DataType::Float64)))
        .collect();
    Ok(expr::Expr::WindowFunction(Box::new(expr::WindowFunction {
        fun: WindowFunctionDefinition::AggregateUDF(Arc::new(AggregateUDF::from(
            KurtosisFunction::new(),
        ))),
        params: WindowFunctionParams {
            args,
            partition_by,
            order_by,
            window_frame,
            filter: None,
            null_treatment: get_null_treatment(ignore_nulls),
            distinct: false,
        },
    })))
}

pub(super) fn aggregate_udf_window_expr(
    func: Arc<AggregateUDF>,
    args: Vec<expr::Expr>,
    partition_by: Vec<expr::Expr>,
    order_by: Vec<expr::Sort>,
    window_frame: WindowFrame,
    ignore_nulls: Option<bool>,
) -> expr::Expr {
    expr::Expr::WindowFunction(Box::new(expr::WindowFunction {
        fun: WindowFunctionDefinition::AggregateUDF(func),
        params: WindowFunctionParams {
            args,
            partition_by,
            order_by,
            window_frame,
            filter: None,
            null_treatment: get_null_treatment(ignore_nulls),
            distinct: false,
        },
    }))
}

fn product(input: WinFunctionInput) -> PlanResult<expr::Expr> {
    let WinFunctionInput {
        arguments,
        partition_by,
        order_by,
        window_frame,
        ignore_nulls,
        function_context: _,
    } = input;
    let args = arguments
        .into_iter()
        .map(|arg| expr::Expr::Cast(expr::Cast::new(Box::new(arg), DataType::Float64)))
        .collect();
    Ok(aggregate_udf_window_expr(
        Arc::new(AggregateUDF::from(ProductFunction::new())),
        args,
        partition_by,
        order_by,
        window_frame,
        ignore_nulls,
    ))
}

fn skewness(input: WinFunctionInput) -> PlanResult<expr::Expr> {
    let WinFunctionInput {
        arguments,
        partition_by,
        order_by,
        window_frame,
        ignore_nulls,
        function_context: _,
    } = input;
    let args = arguments
        .into_iter()
        .map(|arg| expr::Expr::Cast(expr::Cast::new(Box::new(arg), DataType::Float64)))
        .collect();
    Ok(expr::Expr::WindowFunction(Box::new(expr::WindowFunction {
        fun: WindowFunctionDefinition::AggregateUDF(Arc::new(AggregateUDF::from(
            SkewnessFunc::new(),
        ))),
        params: WindowFunctionParams {
            args,
            partition_by,
            order_by,
            window_frame,
            filter: None,
            null_treatment: get_null_treatment(ignore_nulls),
            distinct: false,
        },
    })))
}

fn hll_sketch_agg(input: WinFunctionInput) -> PlanResult<expr::Expr> {
    let WinFunctionInput {
        arguments,
        partition_by,
        order_by,
        window_frame,
        ignore_nulls,
        function_context: _,
    } = input;
    let args = hll_args_with_default_lg(arguments, "hll_sketch_agg")?;
    Ok(aggregate_udf_window_expr(
        Arc::new(AggregateUDF::from(HllSketchAggFunction::new())),
        args,
        partition_by,
        order_by,
        window_frame,
        ignore_nulls,
    ))
}

fn hll_union_agg(input: WinFunctionInput) -> PlanResult<expr::Expr> {
    let WinFunctionInput {
        arguments,
        partition_by,
        order_by,
        window_frame,
        ignore_nulls,
        function_context: _,
    } = input;
    let args = hll_union_args_with_default_allow_different_lg(arguments)?;
    Ok(aggregate_udf_window_expr(
        Arc::new(AggregateUDF::from(HllUnionAggFunction::new())),
        args,
        partition_by,
        order_by,
        window_frame,
        ignore_nulls,
    ))
}

fn count_min_sketch(input: WinFunctionInput) -> PlanResult<expr::Expr> {
    let WinFunctionInput {
        arguments,
        partition_by,
        order_by,
        window_frame,
        ignore_nulls,
        function_context: _,
    } = input;
    let args = count_min_sketch_args(arguments)?;
    Ok(aggregate_udf_window_expr(
        Arc::new(AggregateUDF::from(CountMinSketchFunction::new())),
        args,
        partition_by,
        order_by,
        window_frame,
        ignore_nulls,
    ))
}

fn theta_sketch_agg(input: WinFunctionInput) -> PlanResult<expr::Expr> {
    let WinFunctionInput {
        arguments,
        partition_by,
        order_by,
        window_frame,
        ignore_nulls,
        function_context: _,
    } = input;
    let args = theta_args_with_default_lg(arguments, "theta_sketch_agg")?;
    Ok(aggregate_udf_window_expr(
        Arc::new(AggregateUDF::from(ThetaSketchAggFunction::new())),
        args,
        partition_by,
        order_by,
        window_frame,
        ignore_nulls,
    ))
}

fn theta_union_agg(input: WinFunctionInput) -> PlanResult<expr::Expr> {
    let WinFunctionInput {
        arguments,
        partition_by,
        order_by,
        window_frame,
        ignore_nulls,
        function_context: _,
    } = input;
    let args = theta_args_with_default_lg(arguments, "theta_union_agg")?;
    Ok(aggregate_udf_window_expr(
        Arc::new(AggregateUDF::from(ThetaUnionAggFunction::new())),
        args,
        partition_by,
        order_by,
        window_frame,
        ignore_nulls,
    ))
}

fn count(input: WinFunctionInput) -> PlanResult<expr::Expr> {
    let WinFunctionInput {
        arguments,
        partition_by,
        order_by,
        window_frame,
        ignore_nulls,
        function_context: _,
    } = input;
    let args = transform_count_star_wildcard_expr(arguments);
    Ok(expr::Expr::WindowFunction(Box::new(expr::WindowFunction {
        fun: WindowFunctionDefinition::AggregateUDF(count::count_udaf()),
        params: WindowFunctionParams {
            args,
            partition_by,
            order_by,
            window_frame,
            filter: None,
            null_treatment: get_null_treatment(ignore_nulls),
            distinct: false,
        },
    })))
}

/// `lag` or `lead`. DataFusion takes only a literal as the default, where Spark evaluates any
/// expression for the row that has no other row at the offset.
fn lag_or_lead(name: &'static str, function: fn() -> Arc<WindowUDF>) -> WinFunction {
    let shift = WinFunctionBuilder::window(function);
    WinFunctionBuilder::custom(move |mut input| {
        let schema = input.function_context.schema;
        let [value, _, default] = input.arguments.as_slice() else {
            return shift(input);
        };
        let (value, from) = (value.to_field(schema)?.1, default.to_field(schema)?.1);
        let data_type = value.data_type().clone();
        let default = input.arguments.pop().unwrap_or_default();
        let default = input
            .function_context
            .cast_default(name, default, &from, &value)?;
        if let expr::Expr::Literal(constant, _) = &default
            && !constant.data_type().is_nested()
        {
            input.arguments.push(default);
            return shift(input);
        }
        let shifted = shift(input.clone())?;
        // The value at the offset can be NULL too, unless NULLs are ignored.
        let found = if input.ignore_nulls == Some(true) {
            shifted.clone()
        } else {
            input.arguments[0] = lit(true);
            shift(input)?
        };
        Ok(when(found.is_not_null(), shifted).otherwise(cast(default, data_type))?)
    })
}

fn count_if(input: WinFunctionInput) -> PlanResult<expr::Expr> {
    let WinFunctionInput {
        arguments,
        partition_by,
        order_by,
        window_frame,
        ignore_nulls,
        function_context: _,
    } = input;
    match arguments.len() {
        1 => {
            let predicate = arguments
                .first()
                .ok_or_else(|| PlanError::invalid("`count_if` requires 1 argument"))?
                .clone();
            let arg = when(predicate, lit(0)).otherwise(lit(ScalarValue::Int32(None)))?;
            Ok(expr::Expr::WindowFunction(Box::new(expr::WindowFunction {
                fun: WindowFunctionDefinition::AggregateUDF(count::count_udaf()),
                params: WindowFunctionParams {
                    args: vec![arg],
                    partition_by,
                    order_by,
                    window_frame,
                    filter: None,
                    null_treatment: get_null_treatment(ignore_nulls),
                    distinct: false,
                },
            })))
        }
        _ => Err(PlanError::invalid("`count_if` requires 1 argument")),
    }
}

fn collect_set(input: WinFunctionInput) -> PlanResult<expr::Expr> {
    let WinFunctionInput {
        arguments,
        partition_by,
        order_by,
        window_frame,
        ignore_nulls: _,
        function_context,
    } = input;
    let arg = arguments.one()?;
    check_collect_set_type(&arg.get_type(function_context.schema)?)?;
    Ok(expr::Expr::WindowFunction(Box::new(expr::WindowFunction {
        fun: WindowFunctionDefinition::AggregateUDF(Arc::new(AggregateUDF::from(
            SparkCollectSet::new(),
        ))),
        params: WindowFunctionParams {
            args: vec![arg],
            partition_by,
            order_by,
            window_frame,
            filter: None,
            null_treatment: None,
            distinct: false,
        },
    })))
}

/// Spark's `collect_list` and `array_agg` over a window: the non-NULL values of the frame, an
/// empty array for none.
fn array_agg_compacted(input: WinFunctionInput) -> PlanResult<expr::Expr> {
    let WinFunctionInput {
        arguments,
        partition_by,
        order_by,
        window_frame,
        ignore_nulls: _,
        function_context,
    } = input;
    let arg = arguments.one()?;
    let element_type = arg.get_type(function_context.schema)?;
    let agg = expr::Expr::WindowFunction(Box::new(expr::WindowFunction {
        fun: WindowFunctionDefinition::AggregateUDF(array_agg::array_agg_udaf()),
        params: WindowFunctionParams {
            args: vec![arg],
            partition_by,
            order_by,
            window_frame,
            filter: None,
            null_treatment: get_null_treatment(Some(true)),
            distinct: false,
        },
    }));
    Ok(coalesce_to_empty_array(agg, &element_type))
}

fn listagg(input: WinFunctionInput) -> PlanResult<expr::Expr> {
    let WinFunctionInput {
        arguments,
        partition_by,
        order_by,
        window_frame,
        ignore_nulls: _,
        function_context,
    } = input;
    let schema = function_context.schema;
    let (agg_col, other_args) = arguments.at_least_one()?;
    if agg_col.get_type(schema)? == DataType::Null {
        return Ok(lit(ScalarValue::Null));
    }
    let delim = other_args.first().cloned().unwrap_or_else(|| lit(""));

    let agg = expr::Expr::WindowFunction(Box::new(expr::WindowFunction {
        fun: WindowFunctionDefinition::AggregateUDF(array_agg::array_agg_udaf()),
        params: WindowFunctionParams {
            args: vec![agg_col.clone()],
            partition_by,
            order_by,
            window_frame,
            filter: None,
            null_treatment: get_null_treatment(Some(true)),
            distinct: false,
        },
    }));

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

/// Spark's `median`, `percentile(x, 0.5)`, as the aggregate computes it.
fn median(mut input: WinFunctionInput) -> PlanResult<expr::Expr> {
    input.arguments.push(lit(0.5_f64));
    percentile_exact_agg(input)
}

fn percentile_exact_agg(input: WinFunctionInput) -> PlanResult<expr::Expr> {
    let WinFunctionInput {
        arguments,
        partition_by,
        order_by,
        window_frame,
        ignore_nulls,
        function_context,
    } = input;
    let arguments =
        crate::function::aggregate::percentile_arguments(arguments, function_context.schema)?;
    Ok(expr::Expr::WindowFunction(Box::new(expr::WindowFunction {
        fun: WindowFunctionDefinition::AggregateUDF(Arc::new(AggregateUDF::from(
            PercentileFunction::new(),
        ))),
        params: WindowFunctionParams {
            args: arguments,
            partition_by,
            order_by,
            window_frame,
            filter: None,
            null_treatment: get_null_treatment(ignore_nulls),
            distinct: false,
        },
    })))
}

/// `percentile_cont(p) WITHIN GROUP (ORDER BY x)`, which is `percentile(x, p)`, or
/// `percentile(x, 1 - p)` for a descending order.
fn percentile_cont(mut input: WinFunctionInput) -> PlanResult<expr::Expr> {
    let percentile = input.arguments.one()?;
    let sort = std::mem::take(&mut input.order_by).one()?;
    let percentile = if sort.asc {
        percentile
    } else {
        lit(1.0_f64) - cast(percentile, DataType::Float64)
    };
    input.arguments = vec![sort.expr, percentile];
    percentile_exact_agg(input)
}

fn percentile_disc(input: WinFunctionInput) -> PlanResult<expr::Expr> {
    let percentile = input.arguments.one()?;
    let sort = input.order_by.one()?;
    Ok(aggregate_udf_window_expr(
        percentile_disc_udaf(input.function_context.plan_config.ansi_mode),
        vec![sort.expr, percentile, lit(!sort.asc)],
        input.partition_by,
        vec![],
        input.window_frame,
        input.ignore_nulls,
    ))
}

fn approx_count_distinct(input: WinFunctionInput) -> PlanResult<expr::Expr> {
    let WinFunctionInput {
        arguments,
        partition_by,
        order_by,
        window_frame,
        ignore_nulls,
        function_context: _,
    } = input;
    let (function, args, distinct) = approx_count_distinct_function(arguments)?;
    Ok(cast(
        expr::Expr::WindowFunction(Box::new(expr::WindowFunction {
            fun: WindowFunctionDefinition::AggregateUDF(function),
            params: WindowFunctionParams {
                args,
                partition_by,
                order_by,
                window_frame,
                filter: None,
                null_treatment: get_null_treatment(ignore_nulls),
                distinct,
            },
        })),
        DataType::Int64,
    ))
}

fn list_built_in_window_functions() -> Vec<(&'static str, WinFunction)> {
    use crate::function::common::WinFunctionBuilder as F;
    vec![
        // Window
        ("cume_dist", F::ranking(cume_dist_udwf)),
        ("dense_rank", F::ranking(dense_rank_udwf)),
        ("lag", lag_or_lead("lag", lag_udwf)),
        ("lead", lag_or_lead("lead", lead_udwf)),
        ("nth_value", F::custom(nth_value)),
        ("ntile", F::window(spark_ntile_udwf)),
        ("rank", F::ranking(rank_udwf)),
        ("row_number", F::window(row_number_udwf)),
        ("percent_rank", F::ranking(percent_rank_udwf)),
        // Aggregate: each entry computes the aggregate of the same name over the frame.
        ("any", F::aggregate(bool_and_or::bool_or_udaf)),
        ("any_value", F::custom(first_value)),
        ("approx_count_distinct", F::custom(approx_count_distinct)),
        ("approx_percentile", F::custom(approx_percentile)),
        ("array_agg", F::custom(array_agg_compacted)),
        ("avg", F::custom(avg)),
        ("bit_and", F::aggregate(bit_and_or_xor::bit_and_udaf)),
        ("bit_or", F::aggregate(bit_and_or_xor::bit_or_udaf)),
        ("bit_xor", F::aggregate(bit_and_or_xor::bit_xor_udaf)),
        (
            "bitmap_and_agg",
            F::aggregate(|| Arc::new(AggregateUDF::from(BitmapAndAggFunction::new()))),
        ),
        (
            "bitmap_construct_agg",
            F::aggregate(|| Arc::new(AggregateUDF::from(BitmapConstructAggFunction::new()))),
        ),
        (
            "bitmap_or_agg",
            F::aggregate(|| Arc::new(AggregateUDF::from(BitmapOrAggFunction::new()))),
        ),
        ("bool_and", F::aggregate(bool_and_or::bool_and_udaf)),
        ("bool_or", F::aggregate(bool_and_or::bool_or_udaf)),
        ("collect_list", F::custom(array_agg_compacted)),
        ("collect_set", F::custom(collect_set)),
        ("corr", F::aggregate(correlation::corr_udaf)),
        ("count", F::custom(count)),
        ("count_if", F::custom(count_if)),
        ("count_min_sketch", F::custom(count_min_sketch)),
        ("covar_pop", F::aggregate(covariance::covar_pop_udaf)),
        ("covar_samp", F::aggregate(covariance::covar_samp_udaf)),
        ("every", F::aggregate(bool_and_or::bool_and_udaf)),
        ("first", F::custom(first_value)),
        ("first_value", F::custom(first_value)),
        (
            "histogram_numeric",
            F::aggregate(|| Arc::new(AggregateUDF::from(HistogramNumericFunction::new()))),
        ),
        ("hll_sketch_agg", F::custom(hll_sketch_agg)),
        ("hll_union_agg", F::custom(hll_union_agg)),
        (
            "theta_intersection_agg",
            F::aggregate(|| Arc::new(AggregateUDF::from(ThetaIntersectionAggFunction::new()))),
        ),
        ("theta_sketch_agg", F::custom(theta_sketch_agg)),
        ("theta_union_agg", F::custom(theta_union_agg)),
        ("kurtosis", F::custom(kurtosis)),
        ("last", F::custom(last_value)),
        ("last_value", F::custom(last_value)),
        ("listagg", F::custom(listagg)),
        ("max", F::aggregate(min_max::max_udaf)),
        ("max_by", F::custom(max_by)),
        ("mean", F::aggregate(spark_avg_udaf)),
        ("median", F::custom(median)),
        ("min", F::aggregate(min_max::min_udaf)),
        ("min_by", F::custom(min_by)),
        (
            "mode",
            F::aggregate(|| Arc::new(AggregateUDF::from(ModeFunction::new()))),
        ),
        ("percentile", F::custom(percentile_exact_agg)),
        ("percentile_approx", F::custom(approx_percentile)),
        ("percentile_cont", F::custom(percentile_cont)),
        ("percentile_disc", F::custom(percentile_disc)),
        ("product", F::custom(product)),
        (
            "regr_avgx",
            F::aggregate(|| Arc::new(AggregateUDF::from(Regr::new(RegrType::AvgX, "regr_avgx")))),
        ),
        (
            "regr_avgy",
            F::aggregate(|| Arc::new(AggregateUDF::from(Regr::new(RegrType::AvgY, "regr_avgy")))),
        ),
        (
            "regr_count",
            F::aggregate(|| Arc::new(AggregateUDF::from(Regr::new(RegrType::Count, "regr_count")))),
        ),
        (
            "regr_intercept",
            F::aggregate(|| {
                Arc::new(AggregateUDF::from(Regr::new(
                    RegrType::Intercept,
                    "regr_intercept",
                )))
            }),
        ),
        (
            "regr_r2",
            F::aggregate(|| Arc::new(AggregateUDF::from(Regr::new(RegrType::R2, "regr_r2")))),
        ),
        (
            "regr_slope",
            F::aggregate(|| Arc::new(AggregateUDF::from(Regr::new(RegrType::Slope, "regr_slope")))),
        ),
        (
            "regr_sxx",
            F::aggregate(|| Arc::new(AggregateUDF::from(Regr::new(RegrType::Sxx, "regr_sxx")))),
        ),
        (
            "regr_sxy",
            F::aggregate(|| Arc::new(AggregateUDF::from(Regr::new(RegrType::Sxy, "regr_sxy")))),
        ),
        (
            "regr_syy",
            F::aggregate(|| Arc::new(AggregateUDF::from(Regr::new(RegrType::Syy, "regr_syy")))),
        ),
        ("skewness", F::custom(skewness)),
        ("some", F::aggregate(bool_and_or::bool_or_udaf)),
        ("std", F::aggregate(stddev::stddev_udaf)),
        ("stddev", F::aggregate(stddev::stddev_udaf)),
        ("stddev_pop", F::aggregate(stddev::stddev_pop_udaf)),
        ("stddev_samp", F::aggregate(stddev::stddev_udaf)),
        ("string_agg", F::custom(listagg)),
        ("sum", F::custom(spark_sum)),
        (
            "try_avg",
            F::aggregate(|| Arc::new(AggregateUDF::from(TryAvgFunction::new()))),
        ),
        (
            "try_sum",
            F::aggregate(|| Arc::new(AggregateUDF::from(SparkTrySum::new()))),
        ),
        ("var_pop", F::aggregate(variance::var_pop_udaf)),
        ("var_samp", F::aggregate(variance::var_samp_udaf)),
        ("variance", F::aggregate(variance::var_samp_udaf)),
        (
            "vector_avg",
            F::aggregate(|| Arc::new(AggregateUDF::from(VectorAvg::new()))),
        ),
        ("vector_sum", F::custom(vector_sum)),
    ]
}

/// Aggregate functions that Spark does not allow with `OVER`: they read the grouping sets of a
/// `GROUP BY`, which a window does not have.
const NON_WINDOW_AGGREGATE_FUNCTIONS: &[&str] = &["grouping", "grouping_id"];

/// The window function `name`. An aggregate function without a window implementation is not
/// implemented with `OVER`; any other built-in function cannot be used with `OVER`, as in Spark.
pub(crate) fn get_built_in_window_function(name: &str) -> PlanResult<WinFunction> {
    if let Some(function) = BUILT_IN_WINDOW_FUNCTIONS.get(name) {
        return Ok(function.clone());
    }
    let is_aggregate = get_built_in_aggregate_function(name).is_ok();
    if is_aggregate && !NON_WINDOW_AGGREGATE_FUNCTIONS.contains(&name) {
        Err(PlanError::todo(format!("{name} with OVER")))
    } else if is_aggregate
        || get_built_in_function(name).is_ok()
        || BUILT_IN_TABLE_FUNCTIONS.contains_key(name)
    {
        Err(PlanError::AnalysisError(format!(
            "[UNSUPPORTED_EXPR_FOR_WINDOW] Expression \"{name}\" not supported within a window function."
        )))
    } else if UNSUPPORTED_SPARK_FUNCTION_NAMES.contains(&name) {
        Err(unknown_function_error(name, None))
    } else {
        Err(PlanError::unsupported(format!(
            "unknown window function: {name}"
        )))
    }
}

/// `window`, an aggregate function over a window, over the rows of each frame that match `filter`.
///
/// Neither the window functions of DataFusion nor the plan sent to workers have a filter, so that
/// the arguments become NULL in the rows that do not match. Aggregate functions skip those, and
/// evaluate nothing in them that could fail.
pub(crate) fn filter_window_aggregate(
    window: expr::Expr,
    filter: &expr::Expr,
) -> PlanResult<expr::Expr> {
    let matching = |value: expr::Expr| when(filter.clone(), value).end();
    let filtered = window.transform_up(|window| {
        let expr::Expr::WindowFunction(mut function) = window else {
            return Ok(Transformed::no(window));
        };
        let skips_nulls = match &function.fun {
            WindowFunctionDefinition::AggregateUDF(_) => true,
            WindowFunctionDefinition::WindowUDF(_) => matches!(
                function.params.null_treatment,
                Some(NullTreatment::IgnoreNulls)
            ),
        };
        if skips_nulls {
            // The argument whose NULLs the function skips. The other ones may have to be constant.
            let skipped = match function.fun.name() {
                "max_by" | "min_by" => 1,
                _ => 0,
            };
            for (i, arg) in function.params.args.iter_mut().enumerate() {
                if i == skipped || arg.any_column_refs() {
                    *arg = matching(std::mem::take(arg))?;
                }
            }
            return Ok(Transformed::yes(expr::Expr::WindowFunction(function)));
        }
        // `first_value` and `last_value` return the NULLs of matching rows, and so need to know
        // which those are.
        function.fun = WindowFunctionDefinition::WindowUDF(match function.fun.name() {
            "first_value" => spark_first_value_udwf(false),
            "last_value" => spark_last_value_udwf(false),
            name => return plan_err!("{name} does not support FILTER"),
        });
        function.params.args.push(filter.clone().is_true());
        Ok(Transformed::yes(expr::Expr::WindowFunction(function)))
    })?;
    Ok(filtered.data)
}

/// Whether `name` is a function that needs `OVER`.
pub(crate) fn is_window_only_function(name: &str) -> bool {
    BUILT_IN_WINDOW_FUNCTIONS.contains_key(name) && get_built_in_aggregate_function(name).is_err()
}

pub(crate) fn list_built_in_window_function_names() -> impl Iterator<Item = &'static str> {
    BUILT_IN_WINDOW_FUNCTIONS.keys().copied()
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::datatypes::Schema;
    use datafusion::prelude::SessionContext;
    use datafusion_common::DFSchema;
    use datafusion_expr::{ExprSchemable, col};

    use super::*;
    use crate::config::PlanConfig;
    use crate::function::BUILT_IN_SCALAR_FUNCTIONS;
    use crate::function::common::FunctionContextInput;
    use crate::function::scalar::math::string_to_double;
    use crate::testing::{execute_sql, execute_sql_error};

    /// Spark's window functions that are not aggregate functions.
    const RANKING_AND_OFFSET_FUNCTIONS: &[&str] = &[
        "cume_dist",
        "dense_rank",
        "lag",
        "lead",
        "nth_value",
        "ntile",
        "percent_rank",
        "rank",
        "row_number",
    ];

    #[test]
    fn every_window_function_is_a_ranking_offset_or_aggregate_function() {
        let names = list_built_in_window_functions()
            .into_iter()
            .map(|(name, _)| name)
            .collect::<Vec<_>>();
        let mut unique = names.clone();
        unique.sort_unstable();
        unique.dedup();
        assert_eq!(unique.len(), names.len(), "duplicate window function names");
        for name in names {
            assert!(!BUILT_IN_SCALAR_FUNCTIONS.contains_key(name), "{name}");
            assert!(
                RANKING_AND_OFFSET_FUNCTIONS.contains(&name)
                    || (get_built_in_aggregate_function(name).is_ok()
                        && !NON_WINDOW_AGGREGATE_FUNCTIONS.contains(&name)),
                "{name}"
            );
        }
    }

    #[tokio::test]
    async fn functions_that_are_not_window_functions_are_rejected_with_over() -> PlanResult<()> {
        for sql in [
            "SELECT array_join(array('a', 'b'), ',') OVER () FROM VALUES (1) AS t(x)",
            "SELECT upper('a') OVER (ORDER BY x) FROM VALUES (1) AS t(x)",
            "SELECT grouping(x) OVER () FROM VALUES (1) AS t(x)",
            "SELECT grouping_id(x) OVER () FROM VALUES (1) AS t(x)",
        ] {
            let error = execute_sql_error(sql, true).await?;
            assert!(
                error.contains("[UNSUPPORTED_EXPR_FOR_WINDOW]"),
                "{sql}: {error}"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn inverse_distribution_functions_need_within_group_with_over() -> PlanResult<()> {
        let rows = execute_sql(
            "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY x) OVER (), \
             percentile_disc(0.5) WITHIN GROUP (ORDER BY x) OVER () FROM VALUES (1), (2) AS t(x)",
            true,
        )
        .await?;
        let double = |value: f64| ScalarValue::Float64(Some(value));
        assert_eq!(rows, vec![vec![double(1.5), double(1.0)]; 2]);
        let sql = "SELECT percentile_cont(0.5) OVER () FROM VALUES (1) AS t(x)";
        let error = execute_sql_error(sql, true).await?;
        assert!(error.contains("one value expected"), "{sql}: {error}");
        Ok(())
    }

    #[tokio::test]
    async fn collect_list_window_skips_nulls_and_returns_an_empty_array() -> PlanResult<()> {
        let rows = execute_sql(
            "SELECT i, size(l) FROM (SELECT i, collect_list(x) OVER (ORDER BY i ROWS BETWEEN \
             UNBOUNDED PRECEDING AND CURRENT ROW) AS l FROM VALUES (1, CAST(NULL AS INT)), \
             (2, 5), (3, CAST(NULL AS INT)) AS t(i, x)) ORDER BY i",
            true,
        )
        .await?;
        let int = |value: i32| ScalarValue::Int32(Some(value));
        assert_eq!(
            rows,
            vec![
                vec![int(1), int(0)],
                vec![int(2), int(1)],
                vec![int(3), int(1)],
            ]
        );
        Ok(())
    }

    #[tokio::test]
    async fn median_window_interpolates_integers() -> PlanResult<()> {
        let rows = execute_sql(
            "SELECT median(x) OVER () FROM VALUES (1), (2) AS t(x)",
            true,
        )
        .await?;
        let median = vec![ScalarValue::Float64(Some(1.5))];
        assert_eq!(rows, vec![median.clone(), median]);
        Ok(())
    }

    #[tokio::test]
    async fn distinct_window_functions_are_rejected() -> PlanResult<()> {
        for function in [
            "count(DISTINCT x)",
            "sum(DISTINCT x)",
            "avg(DISTINCT x)",
            "median(DISTINCT x)",
            "percentile(DISTINCT x, 0.5)",
            "product(DISTINCT x)",
            "mode(DISTINCT x)",
            "max_by(DISTINCT x, x)",
            "collect_set(DISTINCT x)",
        ] {
            let sql = format!("SELECT {function} OVER () FROM VALUES (1), (2) AS t(x)");
            let error = execute_sql_error(&sql, true).await?;
            assert!(
                error.contains(
                    "[DISTINCT_WINDOW_FUNCTION_UNSUPPORTED] Distinct window functions are not \
                     supported: "
                ),
                "{sql}: {error}"
            );
        }
        let error = execute_sql_error(
            "SELECT count(DISTINCT x) OVER (ORDER BY x) FROM VALUES (1), (2) AS t(x)",
            true,
        )
        .await?;
        assert!(
            error.contains("not supported: \"count(DISTINCT x)\"."),
            "{error}"
        );
        for (function, name) in [("RANK(DISTINCT x)", "rank"), ("lag(DISTINCT x)", "lag")] {
            let sql = format!("SELECT {function} OVER (ORDER BY x) FROM VALUES (1), (2) AS t(x)");
            let error = execute_sql_error(&sql, true).await?;
            assert!(
                error.contains(&format!(
                    "[INVALID_SQL_SYNTAX.FUNCTION_WITH_UNSUPPORTED_SYNTAX] Invalid SQL syntax: \
                     The function `{name}` does not support DISTINCT."
                )),
                "{sql}: {error}"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn max_by_and_min_by_check_k_with_over() -> PlanResult<()> {
        for function in ["max_by", "min_by"] {
            let sql = format!("SELECT {function}(x, x, 0) OVER () FROM VALUES (1), (2) AS t(x)");
            let error = execute_sql_error(&sql, true).await?;
            assert!(
                error.contains("[DATATYPE_MISMATCH.VALUE_OUT_OF_RANGE]"),
                "{sql}: {error}"
            );
            let sql = format!("SELECT {function}(x, x, x) OVER () FROM VALUES (1), (2) AS t(x)");
            let error = execute_sql_error(&sql, true).await?;
            assert!(
                error.contains("[DATATYPE_MISMATCH.NON_FOLDABLE_INPUT]"),
                "{sql}: {error}"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn invalid_filters_are_rejected_with_and_without_over() -> PlanResult<()> {
        for (function, class) in [
            ("sum(x) FILTER (WHERE x)", "NOT_BOOLEAN"),
            ("sum(x) FILTER (WHERE NULL)", "NOT_BOOLEAN"),
            ("sum(x) FILTER (WHERE max(x) > 1)", "CONTAINS_AGGREGATE"),
            (
                "sum(x) FILTER (WHERE max(x) OVER () > 1)",
                "CONTAINS_AGGREGATE",
            ),
            (
                "sum(x) FILTER (WHERE row_number() OVER (ORDER BY x) > 1)",
                "CONTAINS_WINDOW_FUNCTION",
            ),
        ] {
            for over in ["", " OVER ()"] {
                let sql = format!("SELECT {function}{over} FROM VALUES (1), (2) AS t(x)");
                let error = execute_sql_error(&sql, true).await?;
                assert!(
                    error.contains(&format!("[INVALID_AGGREGATE_FILTER.{class}]")),
                    "{sql}: {error}"
                );
            }
        }
        for function in ["row_number()", "rank()", "lag(x)", "nth_value(x, 1)"] {
            let sql = format!(
                "SELECT {function} FILTER (WHERE x > 1) OVER (ORDER BY x) FROM VALUES (1) AS t(x)"
            );
            let error = execute_sql_error(&sql, true).await?;
            assert!(
                error.contains("[INVALID_SQL_SYNTAX.FUNCTION_WITH_UNSUPPORTED_SYNTAX]")
                    && error.contains("does not support FILTER clause"),
                "{sql}: {error}"
            );
        }
        Ok(())
    }

    #[test]
    fn string_sum_window_reuses_mode_specific_coercion_and_window_spec() -> PlanResult<()> {
        let schema = Arc::new(DFSchema::try_from(Schema::new(vec![
            Field::new("group_name", DataType::Utf8, false),
            Field::new("id", DataType::Int32, false),
            Field::new("value", DataType::Utf8, false),
        ]))?);
        let session_context = SessionContext::new();
        let argument_display_names = ["value".to_string()];

        for ansi_mode in [false, true] {
            let plan_config = Arc::new(PlanConfig {
                ansi_mode,
                ..PlanConfig::default()
            });
            let partition_by = vec![col("group_name")];
            let order_by = vec![col("id").sort(true, true)];
            let window_frame = WindowFrame::new(Some(true));
            let function = get_built_in_window_function("sum")?;
            let expression = function(WinFunctionInput {
                arguments: vec![col("value")],
                partition_by: partition_by.clone(),
                order_by: order_by.clone(),
                window_frame: window_frame.clone(),
                ignore_nulls: None,
                function_context: FunctionContextInput {
                    argument_display_names: &argument_display_names,
                    plan_config: &plan_config,
                    session_context: &session_context,
                    schema: &schema,
                },
            })?;

            assert_eq!(expression.get_type(schema.as_ref())?, DataType::Float64);
            assert!(expression.nullable(schema.as_ref())?);
            let expr::Expr::WindowFunction(sum) = expression else {
                return Err(PlanError::internal("expected window SUM expression"));
            };
            let expected_argument = string_to_double(col("value"), ansi_mode)?;
            assert_eq!(sum.params.args, vec![expected_argument]);
            assert_eq!(sum.params.partition_by, partition_by);
            assert_eq!(sum.params.order_by, order_by);
            assert_eq!(sum.params.window_frame, window_frame);
            assert_eq!(sum.params.filter, None);
            assert!(!sum.params.distinct);
        }
        Ok(())
    }
}
