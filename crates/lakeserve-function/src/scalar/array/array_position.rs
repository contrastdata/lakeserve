// [CREDIT]: https://raw.githubusercontent.com/apache/datafusion-comet/c41e4645a92dc3121d62004515f3fb03f1348631/native/spark-expr/src/array_funcs/array_position.rs

use std::sync::Arc;

use arrow::array::{
    Array, ArrayAccessor, ArrayRef, AsArray, BooleanArray, GenericListArray, Int64Array,
    OffsetSizeTrait,
};
use arrow::buffer::{NullBuffer, ScalarBuffer};
use arrow::datatypes::{
    ArrowPrimitiveType, DataType, Date32Type, Decimal128Type, Field, Float32Type, Float64Type,
    Int8Type, Int16Type, Int32Type, Int64Type, TimestampMicrosecondType,
};
use datafusion::common::{DataFusionError, Result as DataFusionResult, ScalarValue, exec_err};
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use lakeserve_common_datafusion::type_coercion::binary_type_coercion::comparison_coercion;
use num::Float;

#[derive(Debug, Hash, Eq, PartialEq)]
pub struct SparkArrayPosition {
    signature: Signature,
    contains: bool,
}

impl Default for SparkArrayPosition {
    fn default() -> Self {
        Self::new()
    }
}

impl SparkArrayPosition {
    pub fn contains() -> datafusion_expr::ScalarUDF {
        datafusion_expr::ScalarUDF::from(Self {
            contains: true,
            ..Self::new()
        })
        .with_reuse_registration("lakeserve.spark_array_contains")
    }

    pub fn new() -> Self {
        Self {
            contains: false,
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for SparkArrayPosition {
    fn name(&self) -> &str {
        if self.contains {
            "spark_array_contains"
        } else {
            "spark_array_position"
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DataFusionResult<DataType> {
        Ok(if self.contains {
            DataType::Boolean
        } else {
            DataType::Int64
        })
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DataFusionResult<ColumnarValue> {
        spark_array_position(&args.args, self.contains)
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> DataFusionResult<Vec<DataType>> {
        if arg_types.len() != 2 {
            return exec_err!("array_position function takes exactly two arguments");
        }

        let element_type = &arg_types[1];
        let (array_type, element_type) = match &arg_types[0] {
            DataType::List(field)
            | DataType::ListView(field)
            | DataType::FixedSizeList(field, _) => {
                let element_type = coerced_element_type(field.data_type(), element_type)?;
                (
                    DataType::List(Arc::new(Field::new_list_field(
                        element_type.clone(),
                        field.is_nullable(),
                    ))),
                    element_type,
                )
            }
            DataType::LargeList(field) | DataType::LargeListView(field) => {
                let element_type = coerced_element_type(field.data_type(), element_type)?;
                (
                    DataType::LargeList(Arc::new(Field::new_list_field(
                        element_type.clone(),
                        field.is_nullable(),
                    ))),
                    element_type,
                )
            }
            array_type => {
                return exec_err!("array_position does not support type '{array_type:?}'");
            }
        };

        Ok(vec![array_type, element_type])
    }
}

fn coerced_element_type(left: &DataType, right: &DataType) -> DataFusionResult<DataType> {
    if left == right {
        Ok(left.clone())
    } else if left.is_null() {
        Ok(right.clone())
    } else if right.is_null() {
        Ok(left.clone())
    } else {
        comparison_coercion(left, right).ok_or_else(|| {
            DataFusionError::Plan(format!(
                "array_position does not support element types '{left:?}' and '{right:?}'"
            ))
        })
    }
}

/// Spark array_position() function that returns the 1-based position of an element in an array.
/// Returns 0 if the element is not found (Spark behavior differs from DataFusion which returns null).
fn spark_array_position(
    args: &[ColumnarValue],
    contains: bool,
) -> Result<ColumnarValue, DataFusionError> {
    if args.len() != 2 {
        return exec_err!("array_position function takes exactly two arguments");
    }

    let len = args
        .iter()
        .fold(Option::<usize>::None, |acc, arg| match arg {
            ColumnarValue::Scalar(_) => acc,
            ColumnarValue::Array(a) => Some(a.len()),
        });

    let is_scalar = len.is_none();
    let scalar_needle = matches!(args, [ColumnarValue::Array(_), ColumnarValue::Scalar(_)]);
    let arrays = match args {
        [ColumnarValue::Array(lists), ColumnarValue::Scalar(needle)] => {
            vec![Arc::clone(lists), needle.to_array()?]
        }
        _ => ColumnarValue::values_to_arrays(args)?,
    };
    let result = if contains || scalar_needle {
        match arrays[0].data_type() {
            DataType::List(_) => list_search(arrays[0].as_list::<i32>(), &arrays[1], contains)?,
            DataType::LargeList(_) => {
                list_search(arrays[0].as_list::<i64>(), &arrays[1], contains)?
            }
            other => return exec_err!("unsupported array type {other}"),
        }
    } else {
        array_position_inner(&arrays)?
    };

    if is_scalar {
        let scalar = ScalarValue::try_from_array(&result, 0)?;
        Ok(ColumnarValue::Scalar(scalar))
    } else {
        Ok(ColumnarValue::Array(result))
    }
}

fn list_search<O: OffsetSizeTrait>(
    lists: &GenericListArray<O>,
    element: &ArrayRef,
    contains: bool,
) -> DataFusionResult<ArrayRef> {
    let values = lists.values();
    macro_rules! typed {
        ($method:ident $(::<$ty:ty>)?) => {
            typed!($method $(::<$ty>)?, |a,b| a == b)
        };
        ($method:ident $(::<$ty:ty>)?, $eq:expr) => {
            {
                let values = values.$method $(::<$ty>)?();
                let needles = element.$method $(::<$ty>)?();
                if contains { Ok(contains_typed(lists, values, needles, $eq)) }
                else { Ok(position_scalar(lists, values, needles, $eq)) }
            }
        };
    }
    match values.data_type() {
        DataType::Boolean => typed!(as_boolean),
        DataType::Int8 => typed!(as_primitive::<Int8Type>),
        DataType::Int16 => typed!(as_primitive::<Int16Type>),
        DataType::Int32 => typed!(as_primitive::<Int32Type>),
        DataType::Int64 => typed!(as_primitive::<Int64Type>),
        DataType::Float32 => typed!(as_primitive::<Float32Type>, |a, b| a == b
            || (a.is_nan() && b.is_nan())),
        DataType::Float64 => typed!(as_primitive::<Float64Type>, |a, b| a == b
            || (a.is_nan() && b.is_nan())),
        DataType::Decimal128(_, _) => typed!(as_primitive::<Decimal128Type>),
        DataType::Date32 => typed!(as_primitive::<Date32Type>),
        DataType::Timestamp(arrow::datatypes::TimeUnit::Microsecond, _) => {
            typed!(as_primitive::<TimestampMicrosecondType>)
        }
        DataType::Utf8 => typed!(as_string::<i32>),
        DataType::LargeUtf8 => typed!(as_string::<i64>),
        DataType::Utf8View => typed!(as_string_view),
        _ if !contains => {
            let needle = ScalarValue::try_from_array(element, 0)?.to_array_of_size(lists.len())?;
            position_fallback(lists, lists.offsets(), values, &needle)
        }
        _ => {
            let valid_values = values.logical_nulls();
            let valid_needles = element.logical_nulls();
            let contains = lists
                .value_offsets()
                .array_windows::<2>()
                .enumerate()
                .map(|(row, &[start, end])| {
                    let index = if element.len() == 1 { 0 } else { row };
                    if lists.is_null(row)
                        || valid_needles.as_ref().is_some_and(|n| n.is_null(index))
                    {
                        return Ok(None);
                    }
                    let needle = ScalarValue::try_from_array(element, index)?;
                    let mut missed = Some(false);
                    for i in start.as_usize()..end.as_usize() {
                        if valid_values.as_ref().is_some_and(|n| n.is_null(i)) {
                            missed = None;
                        } else if ScalarValue::try_from_array(values, i)? == needle {
                            return Ok(Some(true));
                        }
                    }
                    Ok(missed)
                })
                .collect::<DataFusionResult<BooleanArray>>()?;
            Ok(Arc::new(contains))
        }
    }
}

fn position_scalar<O: OffsetSizeTrait, A: ArrayAccessor>(
    lists: &GenericListArray<O>,
    values: A,
    needles: A,
    equal: impl Fn(A::Item, A::Item) -> bool,
) -> ArrayRef
where
    A::Item: Copy,
{
    if needles.is_null(0) {
        return Arc::new(Int64Array::new_null(lists.len()));
    }
    let needle = needles.value(0);
    let mut positions = vec![0; lists.len()];
    for (row, &[start, end]) in lists.value_offsets().array_windows::<2>().enumerate() {
        let start = start.as_usize();
        for i in start..end.as_usize() {
            if values.is_valid(i) && equal(needle, values.value(i)) {
                positions[row] = (i - start + 1) as i64;
                break;
            }
        }
    }
    Arc::new(Int64Array::new(positions.into(), lists.nulls().cloned()))
}

fn contains_typed<O: OffsetSizeTrait, A: ArrayAccessor>(
    lists: &GenericListArray<O>,
    values: A,
    needles: A,
    equal: impl Fn(A::Item, A::Item) -> bool,
) -> ArrayRef
where
    A::Item: Copy,
{
    let offsets = lists.value_offsets();
    let scalar = needles.len() == 1;
    Arc::new(BooleanArray::from_iter(
        offsets
            .array_windows::<2>()
            .enumerate()
            .map(|(row, &[start, end])| {
                let needle_row = if scalar { 0 } else { row };
                if lists.is_null(row) || needles.is_null(needle_row) {
                    return None;
                }
                let needle = needles.value(needle_row);
                let mut missing = false;
                for i in start.as_usize()..end.as_usize() {
                    if values.is_null(i) {
                        missing = true;
                    } else if equal(needle, values.value(i)) {
                        return Some(true);
                    }
                }
                (!missing).then_some(false)
            }),
    ))
}

fn array_position_inner(args: &[ArrayRef]) -> Result<ArrayRef, DataFusionError> {
    let array = &args[0];
    let element = &args[1];

    match array.data_type() {
        DataType::List(_) => generic_array_position::<i32>(array, element),
        DataType::LargeList(_) => generic_array_position::<i64>(array, element),
        other => exec_err!("array_position does not support type '{other:?}'"),
    }
}

/// Searches for an element in a list array using the flat values buffer and offsets directly,
/// avoiding per-row subarray allocation. Dispatches to typed fast paths by element data type.
fn generic_array_position<O: OffsetSizeTrait>(
    array: &ArrayRef,
    element: &ArrayRef,
) -> Result<ArrayRef, DataFusionError> {
    let list_array = array
        .as_any()
        .downcast_ref::<GenericListArray<O>>()
        .ok_or_else(|| DataFusionError::Internal("expected list array".into()))?;

    let values = list_array.values();
    let offsets = list_array.offsets();
    let elem_type = values.data_type().clone();

    match &elem_type {
        DataType::Boolean => position_boolean::<O>(list_array, offsets, values, element),
        DataType::Int8 => position_primitive::<O, Int8Type>(list_array, offsets, values, element),
        DataType::Int16 => position_primitive::<O, Int16Type>(list_array, offsets, values, element),
        DataType::Int32 => position_primitive::<O, Int32Type>(list_array, offsets, values, element),
        DataType::Int64 => position_primitive::<O, Int64Type>(list_array, offsets, values, element),
        DataType::Float32 => position_float::<O, Float32Type>(list_array, offsets, values, element),
        DataType::Float64 => position_float::<O, Float64Type>(list_array, offsets, values, element),
        DataType::Decimal128(_, _) => {
            position_primitive::<O, Decimal128Type>(list_array, offsets, values, element)
        }
        DataType::Date32 => {
            position_primitive::<O, Date32Type>(list_array, offsets, values, element)
        }
        DataType::Timestamp(arrow::datatypes::TimeUnit::Microsecond, _) => {
            position_primitive::<O, TimestampMicrosecondType>(list_array, offsets, values, element)
        }
        DataType::Utf8 => position_string::<O, i32>(list_array, offsets, values, element),
        DataType::LargeUtf8 => position_string::<O, i64>(list_array, offsets, values, element),
        DataType::Utf8View => position_string_view::<O>(list_array, offsets, values, element),
        // Fallback to ScalarValue for complex types (nested arrays, etc.)
        _ => position_fallback::<O>(list_array, offsets, values, element),
    }
}

/// Compute the combined null buffer from list array and element nulls.
fn combined_nulls(
    list_array_nulls: Option<&NullBuffer>,
    element_nulls: Option<&NullBuffer>,
) -> Option<NullBuffer> {
    match (list_array_nulls, element_nulls) {
        (Some(a), Some(b)) => NullBuffer::union(Some(a), Some(b)),
        (Some(a), None) => Some(a.clone()),
        (None, Some(b)) => Some(b.clone()),
        (None, None) => None,
    }
}

/// Fast path for primitive types: downcast once, iterate using offsets into the flat buffer.
fn position_primitive<O: OffsetSizeTrait, T: ArrowPrimitiveType>(
    list_array: &GenericListArray<O>,
    offsets: &arrow::buffer::OffsetBuffer<O>,
    values: &ArrayRef,
    element: &ArrayRef,
) -> Result<ArrayRef, DataFusionError>
where
    T::Native: PartialEq,
{
    let values_typed = values.as_primitive::<T>();
    let element_typed = element.as_primitive::<T>();
    let num_rows = list_array.len();
    let nulls = combined_nulls(list_array.nulls(), element.nulls());
    let mut result = vec![0i64; num_rows];

    for (row_index, &[start, end]) in offsets.array_windows::<2>().enumerate() {
        if nulls.as_ref().is_some_and(|n| n.is_null(row_index)) {
            continue;
        }
        let start = start.as_usize();
        let end = end.as_usize();
        let search_val = element_typed.value(row_index);
        for i in start..end {
            if !values_typed.is_null(i) && values_typed.value(i) == search_val {
                result[row_index] = (i - start + 1) as i64;
                break;
            }
        }
    }

    Ok(Arc::new(Int64Array::new(ScalarBuffer::from(result), nulls)))
}

/// Float path: same as primitive but treats NaN == NaN (Spark's ordering.equiv() semantics).
fn position_float<O: OffsetSizeTrait, T: ArrowPrimitiveType>(
    list_array: &GenericListArray<O>,
    offsets: &arrow::buffer::OffsetBuffer<O>,
    values: &ArrayRef,
    element: &ArrayRef,
) -> Result<ArrayRef, DataFusionError>
where
    T::Native: PartialEq + Float,
{
    let values_typed = values.as_primitive::<T>();
    let element_typed = element.as_primitive::<T>();
    let num_rows = list_array.len();
    let nulls = combined_nulls(list_array.nulls(), element.nulls());
    let mut result = vec![0i64; num_rows];

    for (row_index, &[start, end]) in offsets.array_windows::<2>().enumerate() {
        if nulls.as_ref().is_some_and(|n| n.is_null(row_index)) {
            continue;
        }
        let start = start.as_usize();
        let end = end.as_usize();
        let search_val = element_typed.value(row_index);
        let search_is_nan = search_val.is_nan();
        for i in start..end {
            if !values_typed.is_null(i) {
                let v = values_typed.value(i);
                if (search_is_nan && v.is_nan()) || v == search_val {
                    result[row_index] = (i - start + 1) as i64;
                    break;
                }
            }
        }
    }

    Ok(Arc::new(Int64Array::new(ScalarBuffer::from(result), nulls)))
}

/// Boolean path.
fn position_boolean<O: OffsetSizeTrait>(
    list_array: &GenericListArray<O>,
    offsets: &arrow::buffer::OffsetBuffer<O>,
    values: &ArrayRef,
    element: &ArrayRef,
) -> Result<ArrayRef, DataFusionError> {
    let values_typed = values
        .as_any()
        .downcast_ref::<BooleanArray>()
        .ok_or_else(|| DataFusionError::Internal("expected boolean array".into()))?;
    let element_typed = element
        .as_any()
        .downcast_ref::<BooleanArray>()
        .ok_or_else(|| DataFusionError::Internal("expected boolean array".into()))?;
    let num_rows = list_array.len();
    let nulls = combined_nulls(list_array.nulls(), element.nulls());
    let mut result = vec![0i64; num_rows];

    for (row_index, &[start, end]) in offsets.array_windows::<2>().enumerate() {
        if nulls.as_ref().is_some_and(|n| n.is_null(row_index)) {
            continue;
        }
        let start = start.as_usize();
        let end = end.as_usize();
        let search_val = element_typed.value(row_index);
        for i in start..end {
            if !values_typed.is_null(i) && values_typed.value(i) == search_val {
                result[row_index] = (i - start + 1) as i64;
                break;
            }
        }
    }

    Ok(Arc::new(Int64Array::new(ScalarBuffer::from(result), nulls)))
}

/// String path: downcast once, iterate using offsets into the flat string buffer.
fn position_string<O: OffsetSizeTrait, S: OffsetSizeTrait>(
    list_array: &GenericListArray<O>,
    offsets: &arrow::buffer::OffsetBuffer<O>,
    values: &ArrayRef,
    element: &ArrayRef,
) -> Result<ArrayRef, DataFusionError> {
    let values_typed = values.as_string::<S>();
    let element_typed = element.as_string::<S>();
    let num_rows = list_array.len();
    let nulls = combined_nulls(list_array.nulls(), element.nulls());
    let mut result = vec![0i64; num_rows];

    for (row_index, &[start, end]) in offsets.array_windows::<2>().enumerate() {
        if nulls.as_ref().is_some_and(|n| n.is_null(row_index)) {
            continue;
        }
        let start = start.as_usize();
        let end = end.as_usize();
        let search_val = element_typed.value(row_index);
        for i in start..end {
            if !values_typed.is_null(i) && values_typed.value(i) == search_val {
                result[row_index] = (i - start + 1) as i64;
                break;
            }
        }
    }

    Ok(Arc::new(Int64Array::new(ScalarBuffer::from(result), nulls)))
}

fn position_string_view<O: OffsetSizeTrait>(
    list_array: &GenericListArray<O>,
    offsets: &arrow::buffer::OffsetBuffer<O>,
    values: &ArrayRef,
    element: &ArrayRef,
) -> Result<ArrayRef, DataFusionError> {
    let values_typed = values.as_string_view();
    let element_typed = element.as_string_view();
    let num_rows = list_array.len();
    let nulls = combined_nulls(list_array.nulls(), element.nulls());
    let mut result = vec![0i64; num_rows];

    for (row_index, &[start, end]) in offsets.array_windows::<2>().enumerate() {
        if nulls.as_ref().is_some_and(|n| n.is_null(row_index)) {
            continue;
        }
        let start = start.as_usize();
        let end = end.as_usize();
        let search_val = element_typed.value(row_index);
        for i in start..end {
            if !values_typed.is_null(i) && values_typed.value(i) == search_val {
                result[row_index] = (i - start + 1) as i64;
                break;
            }
        }
    }

    Ok(Arc::new(Int64Array::new(ScalarBuffer::from(result), nulls)))
}

/// Fallback for complex types (nested arrays, structs, etc.) using ScalarValue comparison.
fn position_fallback<O: OffsetSizeTrait>(
    list_array: &GenericListArray<O>,
    offsets: &arrow::buffer::OffsetBuffer<O>,
    values: &ArrayRef,
    element: &ArrayRef,
) -> Result<ArrayRef, DataFusionError> {
    let num_rows = list_array.len();
    let nulls = combined_nulls(list_array.nulls(), element.nulls());
    let mut result = vec![0i64; num_rows];

    for (row_index, &[start, end]) in offsets.array_windows::<2>().enumerate() {
        if nulls.as_ref().is_some_and(|n| n.is_null(row_index)) {
            continue;
        }
        let start = start.as_usize();
        let end = end.as_usize();
        let search_scalar = ScalarValue::try_from_array(element, row_index)?;
        for i in start..end {
            if !values.is_null(i) {
                let item_scalar = ScalarValue::try_from_array(values, i)?;
                if search_scalar == item_scalar {
                    result[row_index] = (i - start + 1) as i64;
                    break;
                }
            }
        }
    }

    Ok(Arc::new(Int64Array::new(ScalarBuffer::from(result), nulls)))
}
