//! The functions that Spark has for pandas on Spark alone, and lists nowhere.
//! <https://github.com/apache/spark/blob/v4.1.1/python/pyspark/sql/internal.py>

use std::sync::Arc;

use arrow::datatypes::{DataType, TimeUnit};
use datafusion::functions::expr_fn::{abs, coalesce, sqrt};
use datafusion::functions_aggregate::{array_agg, count, covariance, variance};
use datafusion::functions_nested::expr_fn::array_slice;
use datafusion_common::{DFSchema, ScalarValue};
use datafusion_expr::expr::{AggregateFunction, AggregateFunctionParams};
use datafusion_expr::{AggregateUDF, Expr, ExprSchemable, WindowUDF, cast, lit, when};
use lakeserve_common_datafusion::utils::items::ItemTaker;
use lakeserve_function::aggregate::kurtosis::KurtosisFunction;
use lakeserve_function::aggregate::most_frequent::MostFrequentValues;
use lakeserve_function::aggregate::product::ProductFunction;
use lakeserve_function::aggregate::skewness::SkewnessFunc;
use lakeserve_function::scalar::array::array_binary_search::ArrayBinarySearch;
use lakeserve_function::scalar::misc::distributed_sequence_id::DistributedSequenceId;
use lakeserve_function::scalar::misc::monotonically_increasing_id::SparkMonotonicallyIncreasingId;
use lakeserve_function::window::{ExponentialMean, NullsInARow};

use crate::error::{PlanError, PlanResult};
use crate::function::aggregate::coalesce_to_empty_array;
use crate::function::common::{
    AggFunction, AggFunctionBuilder, AggFunctionInput, ScalarFunction, ScalarFunctionBuilder,
    WinFunction, WinFunctionBuilder, WinFunctionInput,
};
use crate::function::window::aggregate_udf_window_expr;

/// Calls an aggregate function of a group or over a window.
type Call<'a> = dyn Fn(Arc<AggregateUDF>, Vec<Expr>) -> Expr + 'a;

/// A function put together of the calls of aggregate functions.
type Formula = fn(Vec<Expr>, &DFSchema, &Call) -> PlanResult<Expr>;

const FORMULAS: [(&str, Formula); 6] = [
    ("pandas_covar", covariance),
    ("pandas_kurt", kurtosis),
    ("pandas_product", product),
    ("pandas_skew", skewness),
    ("pandas_stddev", |arguments, schema, call| {
        Ok(sqrt(variance(arguments, schema, call)?))
    }),
    ("pandas_var", variance),
];

pub(super) fn list_aggregate_functions() -> Vec<(&'static str, AggFunction)> {
    let formulas = FORMULAS.into_iter().map(|(name, formula)| {
        let function = AggFunctionBuilder::custom(move |input: AggFunctionInput| {
            let call = |func, args| {
                Expr::AggregateFunction(AggregateFunction {
                    func,
                    params: AggregateFunctionParams {
                        args,
                        distinct: input.distinct,
                        filter: input.filter.clone(),
                        order_by: vec![],
                        null_treatment: None,
                    },
                })
            };
            formula(input.arguments, input.function_context.schema, &call)
        });
        (name, function)
    });
    let most_frequent =
        AggFunctionBuilder::default(|| Arc::new(AggregateUDF::from(MostFrequentValues::new())));
    formulas
        .chain([
            (MostFrequentValues::NAME, most_frequent),
            ("collect_top_k", AggFunctionBuilder::custom(collect_top_k)),
        ])
        .collect()
}

pub(super) fn list_window_functions() -> Vec<(&'static str, WinFunction)> {
    let formulas = FORMULAS.into_iter().map(|(name, formula)| {
        let function = WinFunctionBuilder::custom(move |input: WinFunctionInput| {
            let call = |func, args| {
                aggregate_udf_window_expr(
                    func,
                    args,
                    input.partition_by.clone(),
                    input.order_by.clone(),
                    input.window_frame.clone(),
                    None,
                )
            };
            formula(input.arguments, input.function_context.schema, &call)
        });
        (name, function)
    });
    let exponential_mean =
        WinFunctionBuilder::window(|| Arc::new(WindowUDF::from(ExponentialMean::new())));
    let nulls = WinFunctionBuilder::window(|| Arc::new(WindowUDF::from(NullsInARow::new())));
    formulas
        .chain([
            (ExponentialMean::NAME, exponential_mean),
            (NullsInARow::NAME, nulls),
        ])
        .collect()
}

pub(super) fn list_scalar_functions() -> Vec<(&'static str, ScalarFunction)> {
    use ScalarFunctionBuilder as F;

    vec![
        (ArrayBinarySearch::NAME, F::udf(ArrayBinarySearch::new())),
        (
            "distributed_id",
            F::udf(SparkMonotonicallyIncreasingId::new()),
        ),
        (
            "distributed_sequence_id",
            F::udf(DistributedSequenceId::new()),
        ),
        ("timestamp_ntz_to_long", F::unary(timestamp_ntz_to_long)),
    ]
}

fn double(value: Expr) -> Expr {
    cast(value, DataType::Float64)
}

fn null_double() -> Expr {
    lit(ScalarValue::Float64(None))
}

/// The value of an argument that pandas on Spark gives as a constant.
fn constant<T>(
    value: &Expr,
    data_type: &DataType,
    get: fn(ScalarValue) -> Option<T>,
) -> PlanResult<T> {
    let constant = match value {
        Expr::Literal(value, _) => value.cast_to(data_type).ok().and_then(get),
        _ => None,
    };
    constant.ok_or_else(|| PlanError::invalid(format!("expected a constant, not {value}")))
}

fn integer(value: &Expr) -> PlanResult<i64> {
    constant(value, &DataType::Int64, |value| match value {
        ScalarValue::Int64(value) => value,
        _ => None,
    })
}

fn boolean(value: &Expr) -> PlanResult<bool> {
    constant(value, &DataType::Boolean, |value| match value {
        ScalarValue::Boolean(value) => value,
        _ => None,
    })
}

/// The mean of `count` products of deviations, as if there were `lost` fewer of them: NULL
/// without any left.
fn with_degrees_lost(mean: Expr, count: Expr, lost: i64) -> PlanResult<Expr> {
    let count = double(count);
    let left = count.clone() - lit(lost as f64);
    let value = mean * count / left.clone();
    Ok(when(left.eq(lit(0.0)), null_double()).otherwise(value)?)
}

/// `pandas_var(value, ddof)`.
fn variance(arguments: Vec<Expr>, _: &DFSchema, call: &Call) -> PlanResult<Expr> {
    let (value, lost) = arguments.two()?;
    let value = vec![double(value)];
    match integer(&lost)? {
        0 => Ok(call(variance::var_pop_udaf(), value)),
        1 => Ok(call(variance::var_samp_udaf(), value)),
        lost => {
            let mean = call(variance::var_pop_udaf(), value.clone());
            with_degrees_lost(mean, call(count::count_udaf(), value), lost)
        }
    }
}

/// `pandas_covar(x, y, ddof)`.
fn covariance(arguments: Vec<Expr>, _: &DFSchema, call: &Call) -> PlanResult<Expr> {
    let (x, y, lost) = arguments.three()?;
    let (x, y) = (double(x), double(y));
    let pair = vec![x.clone(), y.clone()];
    match integer(&lost)? {
        0 => Ok(call(covariance::covar_pop_udaf(), pair)),
        1 => Ok(call(covariance::covar_samp_udaf(), pair)),
        lost => {
            let mean = call(covariance::covar_pop_udaf(), pair);
            // The sum is NULL where one of the two is.
            with_degrees_lost(mean, call(count::count_udaf(), vec![x + y]), lost)
        }
    }
}

/// A statistic of the shape of a distribution, which needs more than `least` values. It is 0 for
/// values that are all the same, as in pandas, which takes differences below 1e-14 for errors of
/// rounding.
fn shape(value: Expr, least: f64, call: &Call, statistic: Expr) -> PlanResult<Expr> {
    let count = double(call(count::count_udaf(), vec![value.clone()]));
    let squares = call(variance::var_pop_udaf(), vec![value]) * count.clone();
    Ok(when(count.lt_eq(lit(least)), null_double())
        .when(abs(squares).lt(lit(1e-14)), lit(0.0))
        .otherwise(statistic)?)
}

/// `pandas_skew(value)`, without the bias of Spark's `skewness`.
fn skewness(arguments: Vec<Expr>, _: &DFSchema, call: &Call) -> PlanResult<Expr> {
    let value = double(arguments.one()?);
    let n = double(call(count::count_udaf(), vec![value.clone()]));
    let biased = call(
        Arc::new(AggregateUDF::from(SkewnessFunc::new())),
        vec![value.clone()],
    );
    let statistic = biased * sqrt(n.clone() * (n.clone() - lit(1.0))) / (n - lit(2.0));
    shape(value, 2.0, call, statistic)
}

/// `pandas_kurt(value)`, without the bias of Spark's `kurtosis`.
fn kurtosis(arguments: Vec<Expr>, _: &DFSchema, call: &Call) -> PlanResult<Expr> {
    let value = double(arguments.one()?);
    let n = double(call(count::count_udaf(), vec![value.clone()]));
    let biased = call(
        Arc::new(AggregateUDF::from(KurtosisFunction::new())),
        vec![value.clone()],
    );
    let less = |lost: f64| n.clone() - lit(lost);
    let scale = less(1.0) / (less(2.0) * less(3.0));
    let statistic = scale * ((biased + lit(3.0)) * (n.clone() + lit(1.0)) - lit(3.0) * less(1.0));
    shape(value, 3.0, call, statistic)
}

/// `pandas_product(value, dropna)`, which is 1 without values, and a BIGINT for integers. Without
/// `dropna` it is NULL if a value is.
fn product(arguments: Vec<Expr>, schema: &DFSchema, call: &Call) -> PlanResult<Expr> {
    let (value, drop_nulls) = arguments.two()?;
    let drop_nulls = boolean(&drop_nulls)?;
    let is_integer = value.get_type(schema)?.is_integer();
    let product = call(
        Arc::new(AggregateUDF::from(ProductFunction::new())),
        vec![double(value.clone())],
    );
    let mut product = coalesce(vec![product, lit(1.0)]);
    if is_integer {
        product = cast(product, DataType::Int64);
    }
    if drop_nulls {
        return Ok(product);
    }
    let values = call(count::count_udaf(), vec![value]);
    let rows = call(count::count_udaf(), vec![lit(1)]);
    Ok(when(values.eq(rows), product).end()?)
}

/// `collect_top_k(value, k, reverse)`: the greatest `k` values in descending order, or the least
/// in ascending order if `reverse`.
fn collect_top_k(input: AggFunctionInput) -> PlanResult<Expr> {
    let (value, k, reverse) = input.arguments.three()?;
    let (k, reverse) = (integer(&k)?, boolean(&reverse)?);
    let value_type = value.get_type(input.function_context.schema)?;
    let is_value = value.clone().is_not_null();
    let filter = match input.filter {
        Some(filter) => filter.and(is_value),
        None => is_value,
    };
    let values = Expr::AggregateFunction(AggregateFunction {
        func: array_agg::array_agg_udaf(),
        params: AggregateFunctionParams {
            args: vec![value.clone()],
            distinct: input.distinct,
            filter: Some(Box::new(filter)),
            order_by: vec![value.sort(reverse, false)],
            null_treatment: None,
        },
    });
    let top = array_slice(values, lit(1_i64), lit(k), None);
    Ok(coalesce_to_empty_array(top, &value_type))
}

/// The seconds of a TIMESTAMP_NTZ since 1970.
fn timestamp_ntz_to_long(value: Expr) -> Expr {
    const SECOND: i64 = 1_000_000;
    let value = cast(value, DataType::Timestamp(TimeUnit::Microsecond, None));
    let microseconds = cast(value, DataType::Int64);
    let rest = (microseconds.clone() % lit(SECOND) + lit(SECOND)) % lit(SECOND);
    (microseconds - rest) / lit(SECOND)
}
