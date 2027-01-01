use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, GenericListArray, Int64Array, MutableArrayData, OffsetSizeTrait,
    make_array,
};
use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer};
use datafusion::arrow::datatypes::DataType;
use datafusion_common::utils::take_function_args;
use datafusion_common::{Result, ScalarValue, exec_datafusion_err, plan_err};
use datafusion_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility};
use lakeserve_common::error_condition::condition_message;

/// `slice(array, start, length)`: the `length` elements of an array from its element `start` on,
/// counted from 1, or from the end for a negative `start`.
///
/// A slice ends with the array, and is empty if it starts outside of it, also before its first
/// element. The `start` and the `length` are BIGINT.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkSlice {
    signature: Signature,
}

impl Default for SparkSlice {
    fn default() -> Self {
        Self::new()
    }
}

impl SparkSlice {
    pub fn new() -> Self {
        Self {
            signature: Signature::any(3, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for SparkSlice {
    fn name(&self) -> &str {
        "spark_slice"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        match arg_types {
            [
                array @ (DataType::List(_) | DataType::LargeList(_) | DataType::Null),
                DataType::Int64,
                DataType::Int64,
            ] => Ok(array.clone()),
            _ => plan_err!("slice takes an array and two BIGINT, got {arg_types:?}"),
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let scalar = args
            .args
            .iter()
            .all(|arg| matches!(arg, ColumnarValue::Scalar(_)));
        let rows = if scalar { 1 } else { args.number_rows };
        let [array, start, length] = take_function_args("slice", args.args)?;
        let start = start.into_array(rows)?;
        let length = length.into_array(rows)?;
        let (start, length) = (start.as_primitive(), length.as_primitive());
        let array = array.into_array(rows)?;
        let sliced: ArrayRef = match array.data_type() {
            DataType::Null => array,
            DataType::LargeList(_) => Arc::new(slices(array.as_list::<i64>(), start, length)?),
            _ => Arc::new(slices(array.as_list::<i32>(), start, length)?),
        };
        Ok(if scalar {
            ColumnarValue::Scalar(ScalarValue::try_from_array(&sliced, 0)?)
        } else {
            ColumnarValue::Array(sliced)
        })
    }
}

fn slices<O: OffsetSizeTrait>(
    array: &GenericListArray<O>,
    start: &Int64Array,
    length: &Int64Array,
) -> Result<GenericListArray<O>> {
    let (DataType::List(field) | DataType::LargeList(field)) = array.data_type() else {
        return plan_err!("slice of {}", array.data_type());
    };
    let nulls = NullBuffer::union_many([array.nulls(), start.nulls(), length.nulls()]);
    let values = array.values().to_data();
    let mut sliced = MutableArrayData::new(vec![&values], false, 0);
    let mut lengths = Vec::with_capacity(array.len());
    for (row, bounds) in array.value_offsets().windows(2).enumerate() {
        if nulls.as_ref().is_some_and(|nulls| nulls.is_null(row)) {
            lengths.push(0);
            continue;
        }
        let (first, end) = (bounds[0].as_usize(), bounds[1].as_usize());
        let (skipped, taken) = range(end - first, start.value(row), length.value(row))?;
        sliced.try_extend(0, first + skipped, first + skipped + taken)?;
        lengths.push(taken);
    }
    Ok(GenericListArray::try_new(
        Arc::clone(field),
        OffsetBuffer::from_lengths(lengths),
        make_array(sliced.freeze()),
        nulls,
    )?)
}

/// How many elements a slice of an array of `size` elements skips, and how many it takes.
fn range(size: usize, start: i64, length: i64) -> Result<(usize, usize)> {
    let invalid = |nested: &str, parameter: &str, parameters: &[(&str, &str)]| {
        let mut all = vec![("parameter", parameter), ("functionName", "`slice`")];
        all.extend(parameters);
        let name = format!("INVALID_PARAMETER_VALUE.{nested}");
        exec_datafusion_err!("{}", condition_message(&name, &all))
    };
    if start == 0 {
        return Err(invalid("START", "`start`", &[]));
    }
    if length < 0 {
        let length = length.to_string();
        return Err(invalid("LENGTH", "`length`", &[("length", &length)]));
    }
    // An index or a length that is no usize is beyond the end of any array.
    let index = usize::try_from(start.unsigned_abs()).unwrap_or(usize::MAX);
    let skipped = if start > 0 {
        Some(index - 1)
    } else {
        size.checked_sub(index)
    };
    Ok(match skipped.filter(|skipped| *skipped < size) {
        Some(skipped) => {
            let length = usize::try_from(length).unwrap_or(usize::MAX);
            (skipped, length.min(size - skipped))
        }
        None => (0, 0),
    })
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{LargeListArray, ListArray};
    use datafusion::arrow::datatypes::{Field, Int32Type};
    use datafusion_common::config::ConfigOptions;

    use super::*;

    type Row = Option<Vec<Option<i32>>>;

    fn slice(array: ArrayRef, start: ColumnarValue, length: ColumnarValue) -> Result<ArrayRef> {
        let number_rows = array.len();
        let field = Arc::new(Field::new("a", array.data_type().clone(), true));
        let index = Arc::new(Field::new("i", DataType::Int64, true));
        SparkSlice::new()
            .invoke_with_args(ScalarFunctionArgs {
                args: vec![ColumnarValue::Array(array), start, length],
                arg_fields: vec![Arc::clone(&field), Arc::clone(&index), index],
                number_rows,
                return_field: field,
                config_options: Arc::new(ConfigOptions::default()),
            })?
            .into_array(number_rows)
    }

    fn rows<O: OffsetSizeTrait>(array: &ArrayRef) -> Vec<Row> {
        let list = array.as_list::<O>().iter();
        list.map(|row| row.map(|row| row.as_primitive::<Int32Type>().iter().collect()))
            .collect()
    }

    #[test]
    fn slices_start_and_end_within_the_array() -> Result<()> {
        for (size, start, length, expected) in [
            (3, 1, 2, (0, 2)),
            (3, 3, 5, (2, 1)),
            (3, 4, 2, (0, 0)),
            (3, -1, 2, (2, 1)),
            (3, -3, 2, (0, 2)),
            (3, -4, 2, (0, 0)),
            (3, -2, 0, (1, 0)),
            (3, 2, i64::MAX, (1, 2)),
            (3, i64::MAX, i64::MAX, (0, 0)),
            (3, i64::MIN, i64::MAX, (0, 0)),
            (0, 1, 1, (0, 0)),
            (0, -1, 1, (0, 0)),
        ] {
            assert_eq!(
                range(size, start, length)?,
                expected,
                "{size} {start} {length}"
            );
        }
        Ok(())
    }

    #[test]
    fn rows_have_their_own_slices() -> Result<()> {
        // The first row is sliced away, so that the offsets of the input do not start at 0.
        let input: [Row; 6] = [
            Some(vec![Some(9), Some(9)]),
            Some(vec![Some(1), None, Some(3)]),
            None,
            Some(vec![Some(4)]),
            Some(vec![]),
            Some(vec![Some(5), Some(6)]),
        ];
        let starts = || {
            let starts = Int64Array::from(vec![Some(-2), Some(0), None, Some(1), Some(1)]);
            ColumnarValue::Array(Arc::new(starts))
        };
        let length = || ColumnarValue::Scalar(ScalarValue::Int64(Some(2)));
        let expected = vec![
            Some(vec![None, Some(3)]),
            None,
            None,
            Some(vec![]),
            Some(vec![Some(5), Some(6)]),
        ];
        let list = ListArray::from_iter_primitive::<Int32Type, _, _>(input.clone()).slice(1, 5);
        let sliced = slice(Arc::new(list), starts(), length())?;
        assert_eq!(rows::<i32>(&sliced), expected);
        let list = LargeListArray::from_iter_primitive::<Int32Type, _, _>(input).slice(1, 5);
        let sliced = slice(Arc::new(list), starts(), length())?;
        assert_eq!(rows::<i64>(&sliced), expected);
        Ok(())
    }

    #[test]
    fn a_slice_starts_at_an_element_and_has_a_length() {
        let text = |result: Result<_>| result.err().map(|e| e.strip_backtrace());
        assert_eq!(
            text(range(3, 0, 1)).as_deref(),
            Some(
                "Execution error: [INVALID_PARAMETER_VALUE.START] The value of parameter(s) \
                 `start` in `slice` is invalid: Expects a positive or a negative value for \
                 `start`, but got 0."
            )
        );
        assert_eq!(
            text(range(3, 1, -1)).as_deref(),
            Some(
                "Execution error: [INVALID_PARAMETER_VALUE.LENGTH] The value of parameter(s) \
                 `length` in `slice` is invalid: Expects `length` greater than or equal to 0, \
                 but got -1."
            )
        );
    }
}
