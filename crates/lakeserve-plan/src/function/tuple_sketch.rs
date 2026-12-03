//! Spark's tuple sketch functions: their optional arguments, Spark's checks of the constant
//! `lgNomEntries` and `mode`, and its implicit casts of keys and summaries.

use std::sync::Arc;

use arrow::datatypes::DataType;
use datafusion_common::{DFSchemaRef, ScalarValue};
use datafusion_expr::expr::{AggregateFunction, AggregateFunctionParams};
use datafusion_expr::{AggregateUDF, ExprSchemable, ScalarUDF, cast, expr, lit};
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
use lakeserve_common_datafusion::literal::LiteralEvaluator;
use lakeserve_common_datafusion::session::plan::PlanService;
use lakeserve_function::aggregate::tuple_sketch::{TupleAggregate, TupleSketchAggregate};
use lakeserve_function::scalar::misc::tuple_sketch::{TupleOperation, TupleSketchFunction};
use lakeserve_function::scalar::spark_numeric_cast::{NumericCastMode, SparkNumericCast};
use lakeserve_function::scalar::spark_to_string::SparkToUtf8;
use lakeserve_function::sketch::{
    DEFAULT_THETA_LG_NOM_ENTRIES, TupleSummaryKind as Kind, TupleSummaryMode,
};

use crate::error::{PlanError, PlanResult};
use crate::function::common::{
    AggFunction, AggFunctionInput, FunctionContextInput, ScalarFunction, ScalarFunctionInput,
    get_null_treatment,
};

const SCALAR_FUNCTIONS: [(&str, TupleOperation, Kind); 18] = [
    (
        "tuple_difference_double",
        TupleOperation::Difference,
        Kind::Double,
    ),
    (
        "tuple_difference_integer",
        TupleOperation::Difference,
        Kind::Integer,
    ),
    (
        "tuple_difference_theta_double",
        TupleOperation::DifferenceTheta,
        Kind::Double,
    ),
    (
        "tuple_difference_theta_integer",
        TupleOperation::DifferenceTheta,
        Kind::Integer,
    ),
    (
        "tuple_intersection_double",
        TupleOperation::Intersection,
        Kind::Double,
    ),
    (
        "tuple_intersection_integer",
        TupleOperation::Intersection,
        Kind::Integer,
    ),
    (
        "tuple_intersection_theta_double",
        TupleOperation::IntersectionTheta,
        Kind::Double,
    ),
    (
        "tuple_intersection_theta_integer",
        TupleOperation::IntersectionTheta,
        Kind::Integer,
    ),
    (
        "tuple_sketch_estimate_double",
        TupleOperation::Estimate,
        Kind::Double,
    ),
    (
        "tuple_sketch_estimate_integer",
        TupleOperation::Estimate,
        Kind::Integer,
    ),
    (
        "tuple_sketch_summary_double",
        TupleOperation::Summary,
        Kind::Double,
    ),
    (
        "tuple_sketch_summary_integer",
        TupleOperation::Summary,
        Kind::Integer,
    ),
    (
        "tuple_sketch_theta_double",
        TupleOperation::Theta,
        Kind::Double,
    ),
    (
        "tuple_sketch_theta_integer",
        TupleOperation::Theta,
        Kind::Integer,
    ),
    ("tuple_union_double", TupleOperation::Union, Kind::Double),
    ("tuple_union_integer", TupleOperation::Union, Kind::Integer),
    (
        "tuple_union_theta_double",
        TupleOperation::UnionTheta,
        Kind::Double,
    ),
    (
        "tuple_union_theta_integer",
        TupleOperation::UnionTheta,
        Kind::Integer,
    ),
];

const AGGREGATE_FUNCTIONS: [(&str, TupleAggregate, Kind); 6] = [
    (
        "tuple_intersection_agg_double",
        TupleAggregate::Intersection,
        Kind::Double,
    ),
    (
        "tuple_intersection_agg_integer",
        TupleAggregate::Intersection,
        Kind::Integer,
    ),
    (
        "tuple_sketch_agg_double",
        TupleAggregate::Sketch,
        Kind::Double,
    ),
    (
        "tuple_sketch_agg_integer",
        TupleAggregate::Sketch,
        Kind::Integer,
    ),
    (
        "tuple_union_agg_double",
        TupleAggregate::Union,
        Kind::Double,
    ),
    (
        "tuple_union_agg_integer",
        TupleAggregate::Union,
        Kind::Integer,
    ),
];

pub(super) fn list_tuple_scalar_functions() -> Vec<(&'static str, ScalarFunction)> {
    SCALAR_FUNCTIONS
        .into_iter()
        .map(|(name, operation, kind)| {
            let f: ScalarFunction = Arc::new(move |input| scalar(input, name, operation, kind));
            (name, f)
        })
        .collect()
}

pub(super) fn list_tuple_aggregate_functions() -> Vec<(&'static str, AggFunction)> {
    AGGREGATE_FUNCTIONS
        .into_iter()
        .map(|(name, aggregate, kind)| {
            let f: AggFunction =
                Arc::new(move |input| aggregate_function(input, name, aggregate, kind));
            (name, f)
        })
        .collect()
}

/// `arguments`, which must number from `min` to `max`.
fn arity(arguments: &[expr::Expr], name: &str, min: usize, max: usize) -> PlanResult<()> {
    if (min..=max).contains(&arguments.len()) {
        return Ok(());
    }
    let expected = if min == max {
        min.to_string()
    } else {
        format!("{min} to {max}")
    };
    Err(PlanError::AnalysisError(format!(
        "[WRONG_NUM_ARGS.WITHOUT_SUGGESTION] The `{name}` requires {expected} parameters but the actual number is {}.",
        arguments.len()
    )))
}

/// The value of a constant argument, after a cast to `data_type`.
fn constant(
    argument: Option<&expr::Expr>,
    default: ScalarValue,
    data_type: DataType,
    input: &str,
    input_type: &str,
) -> PlanResult<ScalarValue> {
    let Some(argument) = argument else {
        return Ok(default);
    };
    let value = LiteralEvaluator::new()
        .evaluate(&cast(argument.clone(), data_type))
        .map_err(|_| {
            PlanError::AnalysisError(format!(
                "[DATATYPE_MISMATCH.NON_FOLDABLE_INPUT] the input {input} should be a foldable {input_type} expression; however, got {argument}."
            ))
        })?;
    if value.is_null() {
        return Err(PlanError::AnalysisError(format!(
            "[DATATYPE_MISMATCH.UNEXPECTED_NULL] The {input} must not be null."
        )));
    }
    Ok(value)
}

/// The `lgNomEntries` argument: a constant INT from 4 to 26, 12 when absent.
fn lg_nom_entries(argument: Option<&expr::Expr>, name: &str) -> PlanResult<expr::Expr> {
    let value = constant(
        argument,
        ScalarValue::Int32(Some(DEFAULT_THETA_LG_NOM_ENTRIES)),
        DataType::Int32,
        "lgNomEntries",
        "int",
    )?;
    match value {
        ScalarValue::Int32(Some(v)) if (4..=26).contains(&v) => Ok(lit(v)),
        value => Err(PlanError::AnalysisError(format!(
            "[DATATYPE_MISMATCH.TYPE_CHECK_FAILURE_WITH_HINT] Cannot resolve `{name}` due to data type mismatch: [SKETCH_INVALID_LG_NOM_ENTRIES] Invalid call to `{name}`; the `lgNomEntries` value must be between 4 and 26, inclusive: {value}."
        ))),
    }
}

/// The `mode` argument: a constant naming a mode in any case, `sum` when absent.
fn mode(argument: Option<&expr::Expr>, name: &str) -> PlanResult<expr::Expr> {
    let value = constant(
        argument,
        ScalarValue::Utf8(Some(TupleSummaryMode::Sum.name().to_string())),
        DataType::Utf8,
        "mode",
        "string",
    )?;
    let value = match value {
        ScalarValue::Utf8(Some(v)) => v,
        other => other.to_string(),
    };
    match TupleSummaryMode::try_from_name(&value) {
        Some(mode) => Ok(lit(mode.name())),
        None => Err(PlanError::AnalysisError(format!(
            "[DATATYPE_MISMATCH.TYPE_CHECK_FAILURE_WITH_HINT] Cannot resolve `{name}` due to data type mismatch: [TUPLE_INVALID_SKETCH_MODE] Invalid call to `{name}`: mode '{value}' is not supported. Valid modes are: {}.",
            TupleSummaryMode::NAMES.join(", ")
        ))),
    }
}

/// A sketch argument, BINARY as Spark casts it.
fn sketch(argument: expr::Expr) -> expr::Expr {
    cast(argument, DataType::Binary)
}

fn scalar(
    input: ScalarFunctionInput,
    name: &str,
    operation: TupleOperation,
    kind: Kind,
) -> PlanResult<expr::Expr> {
    let arguments = input.arguments;
    let (sketches, optional) = match operation {
        TupleOperation::Estimate | TupleOperation::Theta => (1, 0),
        TupleOperation::Summary => (1, 1),
        TupleOperation::Union | TupleOperation::UnionTheta => (2, 2),
        TupleOperation::Intersection | TupleOperation::IntersectionTheta => (2, 1),
        TupleOperation::Difference | TupleOperation::DifferenceTheta => (2, 0),
    };
    arity(&arguments, name, sketches, sketches + optional)?;
    let rest = &arguments[sketches..];
    let mut call: Vec<expr::Expr> = arguments[..sketches].iter().cloned().map(sketch).collect();
    match operation {
        TupleOperation::Summary
        | TupleOperation::Intersection
        | TupleOperation::IntersectionTheta => {
            call.push(mode(rest.first(), name)?);
        }
        TupleOperation::Union | TupleOperation::UnionTheta => {
            call.push(lg_nom_entries(rest.first(), name)?);
            call.push(mode(rest.get(1), name)?);
        }
        _ => {}
    }
    Ok(ScalarUDF::from(TupleSketchFunction::new(operation, kind)).call(call))
}

/// A key as Spark casts it to the first type of ARRAY<INT>, ARRAY<BIGINT>, BINARY, DOUBLE,
/// FLOAT, INT, BIGINT and STRING it can take.
fn key(
    key: expr::Expr,
    schema: &DFSchemaRef,
    timezone: &Arc<str>,
    name: &str,
) -> PlanResult<expr::Expr> {
    let data_type = key.get_type(schema)?;
    Ok(match &data_type {
        data_type if is_sketch_key_type(data_type) => key,
        DataType::Int8 | DataType::Int16 | DataType::Decimal128(..) | DataType::Decimal256(..) => {
            cast(key, DataType::Float64)
        }
        DataType::List(item) | DataType::LargeList(item) | DataType::FixedSizeList(item, _) => {
            let element = match item.data_type() {
                DataType::Int8 | DataType::Int16 | DataType::Int32 => DataType::Int32,
                DataType::Int64 => DataType::Int64,
                _ => return Err(key_type_error(name, &data_type)),
            };
            cast(key, DataType::new_list(element, true))
        }
        DataType::Struct(_) | DataType::Map(..) => return Err(key_type_error(name, &data_type)),
        _ => ScalarUDF::from(SparkToUtf8::new().with_timezone(Some(Arc::clone(timezone))))
            .call(vec![key]),
    })
}

/// Whether a sketch takes keys of `data_type` as they are, as Spark's theta and tuple sketches do.
pub(super) fn is_sketch_key_type(data_type: &DataType) -> bool {
    match data_type {
        DataType::Null
        | DataType::Int32
        | DataType::Int64
        | DataType::Float32
        | DataType::Float64
        | DataType::Utf8
        | DataType::LargeUtf8
        | DataType::Utf8View
        | DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView => true,
        DataType::List(item) | DataType::LargeList(item) => {
            matches!(item.data_type(), DataType::Int32 | DataType::Int64)
        }
        _ => false,
    }
}

pub(super) fn key_type_error(name: &str, data_type: &DataType) -> PlanError {
    PlanError::AnalysisError(format!(
        "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] {name}: the first parameter requires the (\"ARRAY<INT>\" or \"ARRAY<BIGINT>\" or \"BINARY\" or \"DOUBLE\" or \"FLOAT\" or \"INT\" or \"BIGINT\" or \"STRING\") type, not {data_type}."
    ))
}

/// An INT summary as Spark casts it implicitly: a number as Spark's cast in the session's mode.
fn integer_summary(summary: expr::Expr, context: &FunctionContextInput) -> PlanResult<expr::Expr> {
    let from = summary.get_type(context.schema)?;
    let spark_number = matches!(
        from,
        DataType::Int64
            | DataType::Float32
            | DataType::Float64
            | DataType::Decimal128(..)
            | DataType::Decimal256(..)
    );
    if !spark_number {
        return Ok(cast(summary, DataType::Int32));
    }
    let service = context.session_context.extension::<PlanService>()?;
    let name = |t: &DataType| -> PlanResult<String> {
        let name = service.plan_formatter().data_type_to_simple_string(t)?;
        Ok(format!("\"{}\"", name.to_ascii_uppercase()))
    };
    let mode = if context.plan_config.ansi_mode {
        NumericCastMode::Fail
    } else {
        NumericCastMode::Legacy
    };
    Ok(ScalarUDF::from(SparkNumericCast::new()).call(vec![
        summary,
        lit(ScalarValue::Int32(None)),
        lit(name(&from)?),
        lit(name(&DataType::Int32)?),
        lit(mode.name()),
    ]))
}

fn aggregate_function(
    input: AggFunctionInput,
    name: &str,
    aggregate: TupleAggregate,
    kind: Kind,
) -> PlanResult<expr::Expr> {
    let schema = input.function_context.schema;
    let timezone = &input.function_context.plan_config.session_timezone;
    let arguments = input.arguments;
    let args = match aggregate {
        TupleAggregate::Sketch => {
            arity(&arguments, name, 2, 4)?;
            let summary = match kind {
                Kind::Double => cast(arguments[1].clone(), DataType::Float64),
                Kind::Integer => integer_summary(arguments[1].clone(), &input.function_context)?,
            };
            vec![
                key(arguments[0].clone(), schema, timezone, name)?,
                summary,
                lg_nom_entries(arguments.get(2), name)?,
                mode(arguments.get(3), name)?,
            ]
        }
        TupleAggregate::Union => {
            arity(&arguments, name, 1, 3)?;
            vec![
                sketch(arguments[0].clone()),
                lg_nom_entries(arguments.get(1), name)?,
                mode(arguments.get(2), name)?,
            ]
        }
        TupleAggregate::Intersection => {
            arity(&arguments, name, 1, 2)?;
            vec![sketch(arguments[0].clone()), mode(arguments.get(1), name)?]
        }
    };
    Ok(expr::Expr::AggregateFunction(AggregateFunction {
        func: Arc::new(AggregateUDF::from(TupleSketchAggregate::new(
            aggregate, kind,
        ))),
        params: AggregateFunctionParams {
            args,
            distinct: input.distinct,
            filter: input.filter,
            order_by: input.order_by,
            null_treatment: get_null_treatment(input.ignore_nulls),
        },
    }))
}
