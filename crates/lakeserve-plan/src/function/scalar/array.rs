use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, Fields, TimeUnit};
use datafusion::functions::expr_fn::{btrim, nvl};
use datafusion::functions_nested::expr_fn;
use datafusion_common::{DFSchema, ScalarValue};
use datafusion_expr::expr::{HigherOrderFunction, Lambda, LambdaVariable};
use datafusion_expr::{
    ExprSchemable, HigherOrderUDF, Operator, ScalarUDF, ScalarUDFImpl, binary_expr, cast, expr,
    is_null, lit, not, or, when,
};
use datafusion_functions_nested::make_array::make_array;
use datafusion_functions_nested::string::ArrayToString;
use datafusion_spark::function::array::expr_fn as array_fn;
use lakeserve_common::utils::string::SPARK_WHITESPACE_OR_ISO_CONTROL_CHARACTERS;
use lakeserve_common_datafusion::utils::items::ItemTaker;
use lakeserve_function::scalar::array::array_intersect::ArrayIntersect;
use lakeserve_function::scalar::array::array_position::SparkArrayPosition;
use lakeserve_function::scalar::array::arrays_zip::ArraysZip;
use lakeserve_function::scalar::array::spark_array::SparkArray;
use lakeserve_function::scalar::array::spark_array_compact::SparkArrayCompact;
use lakeserve_function::scalar::array::spark_array_filter::SparkArrayFilter;
use lakeserve_function::scalar::array::spark_array_min_max::{ArrayMax, ArrayMin};
use lakeserve_function::scalar::array::spark_sequence::{SparkSequence, SparkSequenceLazy};
use lakeserve_function::scalar::datetime::convert_tz::ConvertTz;
use lakeserve_function::scalar::datetime::spark_date::SparkDate;
use lakeserve_function::scalar::datetime::spark_timestamp::SparkTimestamp;
use lakeserve_function::scalar::misc::raise_error::RaiseError;
use lakeserve_logical_optimizer::type_coercion::{cast_by_name, with_names_of_first};

use super::lambda::lambda_with_fresh_parameter;
use crate::error::{PlanError, PlanResult};
use crate::function::common::{FunctionContextInput, ScalarFunction, ScalarFunctionInput};
use crate::function::datetime_utils::{
    coerce_timestamp_ntz_array_element, coerce_timestamp_ntz_arrays, with_timestamp_ntz_coercion,
};
use crate::function::is_spark_compatible_arrow_fixed_offset;

fn array_repeat(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let schema = input.function_context.schema;
    let (element, count) = input.arguments.two()?;
    let count = cast(count, DataType::Int64);
    let output_type = make_nullable_array_type(
        &expr_fn::array_repeat(element.clone(), count.clone()).get_type(schema.as_ref())?,
    );
    array_repeat_with_nullable_element(element, count, output_type, schema)
}

fn array_repeat_with_nullable_element(
    element: expr::Expr,
    count: expr::Expr,
    output_type: DataType,
    schema: &datafusion_common::DFSchemaRef,
) -> PlanResult<expr::Expr> {
    let element_type = make_nullable_array_type(&element.get_type(schema.as_ref())?);
    // A CASE without ELSE keeps the value but makes DataFusion plan it as nullable.
    let nullable_element = when(lit(true), cast(element, element_type)).end()?;
    Ok(cast(
        expr_fn::array_repeat(nullable_element, count),
        output_type,
    ))
}

fn array_compact(array: expr::Expr) -> expr::Expr {
    ScalarUDF::from(SparkArrayCompact::new()).call(vec![array])
}

fn arrays_zip(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let field_names: Vec<String> = input
        .arguments
        .iter()
        .zip(input.function_context.argument_display_names)
        .enumerate()
        .map(|(i, (expr, name))| match expr {
            expr::Expr::Column(_) | expr::Expr::Alias(_) => name.clone(),
            _ => format!("{i}"),
        })
        .collect();
    Ok(expr::Expr::ScalarFunction(expr::ScalarFunction {
        func: Arc::new(ScalarUDF::from(ArraysZip::new(field_names))),
        args: input.arguments,
    }))
}

fn slice(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let schema = input.function_context.schema;
    let (array, start, length) = input.arguments.three()?;
    slice_expr(array, start, length, schema)
}

fn slice_expr(
    array: expr::Expr,
    start: expr::Expr,
    length: expr::Expr,
    schema: &datafusion_common::DFSchemaRef,
) -> PlanResult<expr::Expr> {
    let output_type = array.get_type(schema.as_ref())?;
    let array = cast_list_value_nullability(array, schema, true)?;
    let start = cast(start, DataType::Int64);
    let length = cast(length, DataType::Int64);
    let end = start.clone() + length - lit(1_i64);
    Ok(cast(
        expr_fn::array_slice(array, start, end, None),
        output_type,
    ))
}

fn sort_array(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let (array, asc) = match input.arguments.len() {
        1 => (
            input.arguments.one()?,
            lit(ScalarValue::Boolean(Some(true))),
        ),
        2 => input.arguments.two()?,
        n => {
            return Err(PlanError::invalid(format!(
                "sort_array requires 1 or 2 arguments, got {n}"
            )));
        }
    };
    let (sort, nulls) = match asc {
        expr::Expr::Literal(ScalarValue::Boolean(Some(true)), _metadata) => (
            lit(ScalarValue::Utf8(Some("ASC".to_string()))),
            lit(ScalarValue::Utf8(Some("NULLS FIRST".to_string()))),
        ),
        expr::Expr::Literal(ScalarValue::Boolean(Some(false)), _metadata) => (
            lit(ScalarValue::Utf8(Some("DESC".to_string()))),
            lit(ScalarValue::Utf8(Some("NULLS LAST".to_string()))),
        ),
        _ => {
            return Err(PlanError::invalid(format!(
                "Invalid asc value for sort_array: {asc}"
            )));
        }
    };
    Ok(expr_fn::array_sort(array, sort, nulls))
}

fn array_append(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let schema = input.function_context.schema;
    let (array, element) = input.arguments.two()?;
    let (array, element) = coerce_array_element(array, element, &input.function_context)?;
    let array_input = cast_list_value_nullability(array.clone(), schema, true)?;
    let appended = expr_fn::array_append(array_input, element);
    let output_type = with_list_value_nullability(&appended.get_type(schema.as_ref())?, true);
    let appended = cast(appended, output_type);
    Ok(when(array.clone().is_not_null(), appended).end()?)
}

fn array_prepend(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let schema = input.function_context.schema;
    let (array, element) = input.arguments.two()?;
    let (array, element) = coerce_array_element(array, element, &input.function_context)?;
    let array = cast_list_value_nullability(array, schema, true)?;
    Ok(when(
        array.clone().is_not_null(),
        expr_fn::array_prepend(element, array),
    )
    .end()?)
}

fn array_element(array: expr::Expr, element: expr::Expr) -> expr::Expr {
    expr_fn::array_element(array, element + lit(1_i64))
}

fn array_contains(array: expr::Expr, element: expr::Expr) -> PlanResult<expr::Expr> {
    Ok(SparkArrayPosition::contains().call(vec![array, element]))
}

fn array_remove(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let schema = input.function_context.schema;
    let (array, element) = input.arguments.two()?;
    let (array, element) = coerce_array_element(array, element, &input.function_context)?;
    let field = match array.get_type(schema)? {
        DataType::List(field) if matches!(field.data_type(), DataType::Struct(_)) => field,
        _ => return Ok(expr_fn::array_remove_all(array, element)),
    };
    // The function of DataFusion does not compare structs.
    let parameter = "__lakeserve_array_remove_element".to_string();
    let variable = expr::Expr::LambdaVariable(LambdaVariable::new(parameter.clone(), Some(field)));
    let differs = binary_expr(variable, Operator::IsDistinctFrom, element.clone());
    let others = expr::Expr::HigherOrderFunction(HigherOrderFunction::new(
        Arc::new(HigherOrderUDF::new_from_impl(SparkArrayFilter::new())),
        vec![
            array,
            expr::Expr::Lambda(Lambda::new(vec![parameter], differs)),
        ],
    ));
    Ok(when(element.is_not_null(), others).end()?)
}

fn array_contains_all(array: expr::Expr, element: expr::Expr) -> expr::Expr {
    nvl(expr_fn::array_has_all(array, element), lit(false))
}

fn array_insert(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let schema = input.function_context.schema;
    let (array, position, value) = input.arguments.three()?;
    let (array, value) = coerce_array_element(array, value, &input.function_context)?;
    let array_input = cast_list_value_nullability(array.clone(), schema, true)?;
    let output_type = array_update_output_type(&array_input, &value, schema)?;
    let array_input = cast(array_input, output_type.clone());
    let array_len = cast(expr_fn::array_length(array.clone()), DataType::Int64);

    let position_is_null = position.clone().is_null();
    let pos_from_zero = when(position.clone().gt(lit(0)), position.clone() - lit(1))
        .when(
            position.clone().lt(lit(0)),
            array_len.clone() + position + lit(1),
        )
        .end()?;

    let zero_index_error = cast(ScalarUDF::from(RaiseError::new()).call(vec![lit(
        "array_insert: the index 0 is invalid. An index shall be either < 0 or > 0 (the first element has index 1)"
    )]), output_type.clone());

    Ok(when(
        array.clone().is_null(),
        cast(array.clone(), output_type.clone()),
    )
    .when(
        position_is_null,
        cast(lit(ScalarValue::Null), output_type.clone()),
    )
    .when(pos_from_zero.clone().is_null(), zero_index_error)
    .when(
        pos_from_zero.clone().lt(lit(0)),
        expr_fn::array_concat(vec![
            array_repeat_with_nullable_element(value.clone(), lit(1), output_type.clone(), schema)?,
            array_repeat_with_nullable_element(
                lit(ScalarValue::Null),
                -pos_from_zero.clone(),
                output_type.clone(),
                schema,
            )?,
            array_input.clone(),
        ]),
    )
    .when(
        pos_from_zero.clone().eq(lit(0)),
        expr_fn::array_prepend(value.clone(), array_input.clone()),
    )
    .when(
        pos_from_zero
            .clone()
            .between(lit(1), array_len.clone() - lit(1)),
        expr_fn::array_concat(vec![
            expr_fn::array_slice(array_input.clone(), lit(1), pos_from_zero.clone(), None),
            array_repeat_with_nullable_element(value.clone(), lit(1), output_type.clone(), schema)?,
            expr_fn::array_slice(
                array_input.clone(),
                pos_from_zero.clone() + lit(1),
                array_len.clone(),
                None,
            ),
        ]),
    )
    .when(
        pos_from_zero.clone().eq(array_len.clone()),
        expr_fn::array_append(array_input.clone(), value.clone()),
    )
    .when(
        pos_from_zero.clone().gt(array_len.clone()),
        expr_fn::array_concat(vec![
            array_input,
            array_repeat_with_nullable_element(
                lit(ScalarValue::Null),
                pos_from_zero - array_len,
                output_type.clone(),
                schema,
            )?,
            array_repeat_with_nullable_element(value, lit(1), output_type, schema)?,
        ]),
    )
    .end()?)
}

fn arrays_overlap(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;

    let (left, right) = arguments.two()?;
    let (left, right) = coerce_arrays(left, right, &function_context)?;

    let nullable_array_type =
        with_list_value_nullability(&left.get_type(function_context.schema.as_ref())?, true);
    let left = cast(left, nullable_array_type.clone());
    let right = cast(right, nullable_array_type.clone());
    let same_type_null_only_array = cast(
        make_array(vec![lit(ScalarValue::Null)]),
        nullable_array_type,
    );

    let left_has_null = expr_fn::array_has_any(left.clone(), same_type_null_only_array.clone());
    let right_has_null = expr_fn::array_has_any(right.clone(), same_type_null_only_array);

    Ok(when(
        or(is_null(left.clone()), is_null(right.clone())),
        lit(ScalarValue::Null),
    )
    .when(
        or(left_has_null, right_has_null),
        or(
            expr_fn::array_has_any(array_compact(left.clone()), array_compact(right.clone())),
            lit(ScalarValue::Null),
        ),
    )
    .when(lit(true), expr_fn::array_has_any(left, right))
    .end()?)
}

fn flatten(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;

    let array = arguments.one()?;
    let array_type = array.get_type(function_context.schema)?;

    // Convert array type to nullable version to avoid Arrow errors with non-nullable empty arrays
    let nullable_array_type = make_nullable_array_type(&array_type);
    let nullable_array = cast(array.clone(), nullable_array_type.clone());

    // Cast the null-only array to the nullable type to match
    let same_type_null_only_array = cast(
        make_array(vec![lit(ScalarValue::Null)]),
        nullable_array_type,
    );

    let array_has_null = expr_fn::array_has_any(nullable_array.clone(), same_type_null_only_array);

    Ok(expr::Expr::Case(expr::Case {
        expr: None,
        when_then_expr: vec![(
            Box::new(not(array_has_null)),
            Box::new(expr_fn::flatten(nullable_array)),
        )],
        else_expr: None,
    }))
}

fn sequence_timestamp_ltz_cast(argument: expr::Expr, timezone: &Arc<str>) -> expr::Expr {
    let timestamp_ntz = cast(argument, DataType::Timestamp(TimeUnit::Microsecond, None));
    let timestamp_ltz = DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::clone(timezone)));
    if is_spark_compatible_arrow_fixed_offset(timezone.as_ref()) {
        return cast(timestamp_ntz, timestamp_ltz);
    }
    let instant = ScalarUDF::from(ConvertTz::new(false)).call(vec![
        lit(timezone.to_string()),
        lit("UTC"),
        timestamp_ntz,
    ]);
    cast(cast(instant, DataType::Int64), timestamp_ltz)
}

fn sequence_trim_string(argument: expr::Expr) -> expr::Expr {
    btrim(vec![
        argument,
        lit(SPARK_WHITESPACE_OR_ISO_CONTROL_CHARACTERS),
    ])
}

fn sequence_cast(
    argument: expr::Expr,
    source_type: &DataType,
    target_type: &DataType,
    ansi_mode: bool,
) -> PlanResult<expr::Expr> {
    if source_type == target_type {
        return Ok(argument);
    }

    Ok(match (source_type, target_type) {
        (
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
            DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64,
        ) => cast(sequence_trim_string(argument), DataType::Int64),
        (DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View, DataType::Date32) => {
            ScalarUDF::from(SparkDate::new(false)).call(vec![sequence_trim_string(argument)])
        }
        (
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
            DataType::Timestamp(TimeUnit::Microsecond, timezone),
        ) => ScalarUDF::from(SparkTimestamp::try_new(timezone.clone(), ansi_mode, false)?)
            .call(vec![argument]),
        (
            DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, None),
            DataType::Timestamp(TimeUnit::Microsecond, Some(timezone)),
        ) => sequence_timestamp_ltz_cast(argument, timezone),
        _ => cast(argument, target_type.clone()),
    })
}

fn sequence(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;

    if !matches!(arguments.len(), 2 | 3) {
        return Err(PlanError::invalid(format!(
            "sequence requires 2 or 3 arguments, got {}",
            arguments.len()
        )));
    }

    let config = function_context.plan_config;
    let udf = SparkSequence::new(Arc::clone(&config.session_timezone), config.ansi_mode);

    let argument_types = arguments
        .iter()
        .map(|argument| argument.get_type(function_context.schema.as_ref()))
        .collect::<Result<Vec<_>, _>>()?;
    let target_types = udf.coerce_types(&argument_types)?;

    let arguments = arguments
        .into_iter()
        .zip(argument_types)
        .zip(target_types)
        .map(|((argument, source_type), target_type)| {
            sequence_cast(argument, &source_type, &target_type, config.ansi_mode)
        })
        .collect::<PlanResult<Vec<_>>>()?;

    // TODO: Fold all-foldable arguments in Spark's left-to-right order.
    //  Optimizing independent lambda bodies can change which NULL or error wins.
    let arguments = arguments
        .into_iter()
        .map(|argument| lambda_with_fresh_parameter(argument, "_sequence"))
        .collect::<PlanResult<Vec<_>>>()?;

    Ok(expr::Expr::HigherOrderFunction(
        expr::HigherOrderFunction::new(
            Arc::new(HigherOrderUDF::new_from_impl(SparkSequenceLazy::new(udf))),
            arguments,
        ),
    ))
}

fn array_update_output_type(
    array: &expr::Expr,
    element: &expr::Expr,
    schema: &datafusion_common::DFSchemaRef,
) -> PlanResult<DataType> {
    let updated = expr_fn::array_append(array.clone(), element.clone());
    Ok(with_list_value_nullability(
        &updated.get_type(schema.as_ref())?,
        true,
    ))
}

fn cast_list_value_nullability(
    expr: expr::Expr,
    schema: &datafusion_common::DFSchemaRef,
    nullable: bool,
) -> PlanResult<expr::Expr> {
    let data_type = expr.get_type(schema.as_ref())?;
    let target_type = with_list_value_nullability(&data_type, nullable);
    if target_type == data_type {
        Ok(expr)
    } else {
        Ok(cast(expr, target_type))
    }
}

fn with_list_value_nullability(data_type: &DataType, nullable: bool) -> DataType {
    match data_type {
        DataType::List(field) => {
            DataType::List(Arc::new(field.as_ref().clone().with_nullable(nullable)))
        }
        DataType::LargeList(field) => {
            DataType::LargeList(Arc::new(field.as_ref().clone().with_nullable(nullable)))
        }
        DataType::FixedSizeList(field, size) => DataType::FixedSizeList(
            Arc::new(field.as_ref().clone().with_nullable(nullable)),
            *size,
        ),
        _ => data_type.clone(),
    }
}

/// Convert an array type to its nullable equivalent (all nested fields become nullable)
fn make_nullable_array_type(data_type: &DataType) -> DataType {
    match data_type {
        DataType::List(field) => {
            let inner_type = make_nullable_array_type(field.data_type());
            DataType::List(Arc::new(Field::new(field.name(), inner_type, true)))
        }
        DataType::LargeList(field) => {
            let inner_type = make_nullable_array_type(field.data_type());
            DataType::LargeList(Arc::new(Field::new(field.name(), inner_type, true)))
        }
        DataType::FixedSizeList(field, size) => {
            let inner_type = make_nullable_array_type(field.data_type());
            DataType::FixedSizeList(Arc::new(Field::new(field.name(), inner_type, true)), *size)
        }
        other => other.clone(),
    }
}

/// A function of an array and an element, as [`coerce_array_element`] prepares them.
fn with_array_element_coercion<F>(
    f: F,
) -> impl Fn(ScalarFunctionInput) -> PlanResult<expr::Expr> + Send + Sync + 'static
where
    F: Fn(expr::Expr, expr::Expr) -> PlanResult<expr::Expr> + Send + Sync + 'static,
{
    move |input| {
        let (array, element) = input.arguments.two()?;
        let (array, element) = coerce_array_element(array, element, &input.function_context)?;
        f(array, element)
    }
}

/// Prepares an array and an element to be compared with those of the array or put among them: they
/// are cast to their common type when they mix TIMESTAMP_NTZ and TIMESTAMP values, and the element
/// takes the names of the array's structs.
fn coerce_array_element(
    array: expr::Expr,
    element: expr::Expr,
    context: &FunctionContextInput<'_>,
) -> PlanResult<(expr::Expr, expr::Expr)> {
    let (array, element) = coerce_nested_element(array, element, context.schema)?;
    coerce_timestamp_ntz_array_element(
        array,
        element,
        context.schema,
        &context.plan_config.session_timezone_label(),
    )
}

/// The element with the names of the array's structs, and both with a common type if they have
/// structs or arrays that differ in more than names.
fn coerce_nested_element(
    array: expr::Expr,
    element: expr::Expr,
    schema: &DFSchema,
) -> PlanResult<(expr::Expr, expr::Expr)> {
    let array_type = array.get_type(schema)?;
    let DataType::List(field) = &array_type else {
        return Ok((array, element));
    };
    let element = cast_by_name(element, field.data_type(), schema)?;
    let element_type = element.get_type(schema)?;
    if !element_type.is_nested() || element_type == *field.data_type() {
        return Ok((array, element));
    }
    let Some(common) = common_element_type(field.data_type(), &element_type) else {
        return Ok((array, element));
    };
    let field = field.as_ref().clone().with_data_type(common.clone());
    Ok((
        cast_unless_same(array, DataType::List(Arc::new(field)), schema)?,
        cast_unless_same(element, common, schema)?,
    ))
}

/// Prepares arrays to be joined into one: arrays of structs or arrays take the names of the first
/// and are cast to their common type, if they have one.
pub(super) fn coerce_arrays_of_nested(
    arrays: Vec<expr::Expr>,
    schema: &DFSchema,
) -> PlanResult<Vec<expr::Expr>> {
    let arrays = with_names_of_first(arrays, schema)?;
    let types = arrays
        .iter()
        .map(|array| array.get_type(schema))
        .collect::<Result<Vec<_>, _>>()?;
    let is_nested =
        |data_type: &DataType| matches!(data_type, DataType::List(x) if x.data_type().is_nested());
    let Some((first, others)) = types.split_first() else {
        return Ok(arrays);
    };
    if !is_nested(first) || others.iter().all(|other| other == first) {
        return Ok(arrays);
    }
    let common = others.iter().try_fold(first.clone(), |common, other| {
        common_array_type(&common, other)
    });
    let Some(common) = common else {
        return Ok(arrays);
    };
    arrays
        .into_iter()
        .map(|array| cast_unless_same(array, common.clone(), schema))
        .collect()
}

fn cast_unless_same(
    value: expr::Expr,
    data_type: DataType,
    schema: &DFSchema,
) -> PlanResult<expr::Expr> {
    if value.get_type(schema)? == data_type {
        Ok(value)
    } else {
        Ok(cast(value, data_type))
    }
}

/// Casts two arrays to one type when Spark considers their types the same or widens one to the
/// other. The types of a literal and of a scanned column differ in the names, nullability and
/// metadata of their fields, which the array functions compare.
fn coerce_arrays(
    left: expr::Expr,
    right: expr::Expr,
    context: &FunctionContextInput<'_>,
) -> PlanResult<(expr::Expr, expr::Expr)> {
    let schema = context.schema;
    let right = cast_by_name(right, &left.get_type(schema)?, schema)?;
    let (left, right) = coerce_timestamp_ntz_arrays(
        left,
        right,
        schema,
        &context.plan_config.session_timezone_label(),
    )?;
    let (left_type, right_type) = (left.get_type(schema)?, right.get_type(schema)?);
    let Some(common) = common_array_type(&left_type, &right_type) else {
        return Ok((left, right));
    };
    let cast_to_common = |array, data_type: DataType| {
        if data_type == common {
            array
        } else {
            cast(array, common.clone())
        }
    };
    Ok((
        cast_to_common(left, left_type),
        cast_to_common(right, right_type),
    ))
}

fn common_array_type(left: &DataType, right: &DataType) -> Option<DataType> {
    match (left, right) {
        (DataType::List(left), DataType::List(right)) => {
            Some(DataType::List(Arc::new(common_field(left, right)?)))
        }
        _ => None,
    }
}

fn common_field(left: &Field, right: &Field) -> Option<Field> {
    let data_type = common_element_type(left.data_type(), right.data_type())?;
    let nullable = left.is_nullable() || right.is_nullable();
    Some(Field::new(left.name(), data_type, nullable))
}

/// The type of the elements of two arrays, or `None` to leave the arrays as they are.
fn common_element_type(left: &DataType, right: &DataType) -> Option<DataType> {
    match (left, right) {
        (DataType::Null, other) | (other, DataType::Null) if !other.is_nested() => {
            Some(other.clone())
        }
        (DataType::List(_), DataType::List(_)) => common_array_type(left, right),
        (DataType::Struct(left), DataType::Struct(right)) if left.len() == right.len() => left
            .iter()
            .zip(right)
            .map(|(left, right)| {
                (left.name() == right.name())
                    .then(|| common_field(left, right))
                    .flatten()
            })
            .collect::<Option<Fields>>()
            .map(DataType::Struct),
        (left, right) if left == right => Some(left.clone()),
        (left, right) if left.is_signed_integer() && right.is_signed_integer() => {
            let wider = left.primitive_width() >= right.primitive_width();
            Some(if wider { left } else { right }.clone())
        }
        (left, right) if left.is_string() && right.is_string() => Some(left.clone()),
        (left, right) if left.is_binary() && right.is_binary() => Some(left.clone()),
        _ => None,
    }
}

/// A function of two arrays, which are cast to their common type.
fn with_array_coercion<F>(
    f: F,
) -> impl Fn(ScalarFunctionInput) -> PlanResult<expr::Expr> + Send + Sync + 'static
where
    F: Fn(expr::Expr, expr::Expr) -> PlanResult<expr::Expr> + Send + Sync + 'static,
{
    move |input| {
        let (left, right) = input.arguments.two()?;
        let (left, right) = coerce_arrays(left, right, &input.function_context)?;
        f(left, right)
    }
}

pub(super) fn list_built_in_array_functions() -> Vec<(&'static str, ScalarFunction)> {
    use crate::function::common::ScalarFunctionBuilder as F;

    vec![
        (
            "array",
            F::custom(with_timestamp_ntz_coercion(|arguments| {
                ScalarUDF::from(SparkArray::new()).call(arguments)
            })),
        ),
        ("array_append", F::custom(array_append)),
        ("array_compact", F::unary(array_compact)),
        (
            "array_contains",
            F::custom(with_array_element_coercion(array_contains)),
        ),
        ("array_contains_all", F::binary(array_contains_all)),
        ("array_distinct", F::unary(expr_fn::array_distinct)),
        (
            "array_except",
            F::custom(with_array_coercion(|left, right| {
                Ok(expr_fn::array_except(left, right))
            })),
        ),
        ("array_insert", F::custom(array_insert)),
        (
            "array_intersect",
            F::custom(with_array_coercion(|left, right| {
                Ok(ScalarUDF::from(ArrayIntersect::new()).call(vec![left, right]))
            })),
        ),
        ("array_join", F::udf(ArrayToString::new())),
        ("array_max", F::udf(ArrayMax::new())),
        ("array_min", F::udf(ArrayMin::new())),
        (
            "array_position",
            F::custom(with_array_element_coercion(|array, element| {
                Ok(ScalarUDF::from(SparkArrayPosition::new()).call(vec![array, element]))
            })),
        ),
        ("array_prepend", F::custom(array_prepend)),
        ("array_remove", F::custom(array_remove)),
        ("array_repeat", F::custom(array_repeat)),
        (
            "array_size",
            F::unary(|array| cast(expr_fn::array_length(array), DataType::Int32)),
        ),
        (
            "array_union",
            F::custom(with_array_coercion(|left, right| {
                Ok(expr_fn::array_union(left, right))
            })),
        ),
        ("arrays_overlap", F::custom(arrays_overlap)),
        ("arrays_zip", F::custom(arrays_zip)),
        ("flatten", F::custom(flatten)),
        ("get", F::binary(array_element)),
        ("sequence", F::custom(sequence)),
        ("shuffle", F::unary(array_fn::shuffle)),
        ("slice", F::custom(slice)),
        ("sort_array", F::custom(sort_array)),
    ]
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{ListArray, RecordBatch};
    use datafusion::arrow::datatypes::Int32Type;
    use datafusion::prelude::SessionContext;
    use datafusion_common::DFSchema;
    use datafusion_expr::{ColumnarValue, col};

    use super::*;

    #[expect(clippy::unwrap_used, clippy::panic)]
    #[test]
    fn test_slice() -> PlanResult<()> {
        let l1 = ListArray::from_iter_primitive::<Int32Type, _, _>(vec![Some(vec![
            Some(1),
            Some(2),
            Some(3),
            Some(4),
            Some(5),
        ])]);
        let batch = RecordBatch::try_from_iter([("l1", Arc::new(l1) as _)])?;

        let df_schema = Arc::new(DFSchema::try_from(batch.schema())?);
        let expr = slice_expr(col("l1"), lit(2), lit(3), &df_schema)?;
        let physical_expr = SessionContext::new().create_physical_expr(expr, df_schema.as_ref())?;

        let result = physical_expr.evaluate(&batch)?;
        let result_array = match result {
            ColumnarValue::Array(array) => {
                array.as_any().downcast_ref::<ListArray>().unwrap().clone()
            }
            _ => panic!("Expected an array result"),
        };

        let expected_array = ListArray::from_iter_primitive::<Int32Type, _, _>(vec![Some(vec![
            Some(2),
            Some(3),
            Some(4),
        ])]);

        assert_eq!(result_array, expected_array);

        Ok(())
    }
}
