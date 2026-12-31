//! Spark's `overlay`, which replaces a part of a STRING or BINARY.
//! <https://github.com/apache/spark/blob/v4.1.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/stringExpressions.scala>

use std::ops::Range;
use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, BinaryBuilder, StringBuilder};
use datafusion::arrow::datatypes::{DataType, Int32Type};
use datafusion_common::{Result, ScalarValue};
use datafusion_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility};

use crate::error::{invalid_arg_count_exec_err, unsupported_data_types_exec_err};

/// `overlay(input, replace, position[, length])`: `input` with `replace` instead of the `length`
/// characters or bytes from `position`, which is what [`slice`] takes. Without a length, or with a
/// negative one, it is that of `replace`.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkOverlay {
    signature: Signature,
}

impl Default for SparkOverlay {
    fn default() -> Self {
        Self::new()
    }
}

impl SparkOverlay {
    pub fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for SparkOverlay {
    fn name(&self) -> &str {
        "overlay"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        Ok(match arg_types.first() {
            Some(DataType::Binary) => DataType::Binary,
            _ => DataType::Utf8,
        })
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let rows = args.number_rows;
        let is_scalar = args
            .args
            .iter()
            .all(|arg| matches!(arg, ColumnarValue::Scalar(_)));
        let rows = if is_scalar { rows.min(1) } else { rows };
        let arrays = args
            .args
            .iter()
            .map(|arg| arg.to_array(rows))
            .collect::<Result<Vec<_>>>()?;
        let (input, replace, position, length) = match arrays.as_slice() {
            [input, replace, position] => (input, replace, position, None),
            [input, replace, position, length] => (input, replace, position, Some(length)),
            _ => {
                return Err(invalid_arg_count_exec_err(
                    self.name(),
                    (3, 4),
                    arrays.len(),
                ));
            }
        };
        let position = position.as_primitive::<Int32Type>();
        let length = length.map(|length| length.as_primitive::<Int32Type>());
        // The position and length of each row without a NULL.
        let part = |row: usize| {
            let is_valid = arrays.iter().all(|array| array.is_valid(row));
            is_valid.then(|| {
                let length = length.map_or(-1, |length| length.value(row));
                (position.value(row), length)
            })
        };
        let output: ArrayRef = if input.data_type() == &DataType::Binary {
            let (input, replace) = (input.as_binary::<i32>(), replace.as_binary::<i32>());
            let mut builder = BinaryBuilder::with_capacity(rows, input.value_data().len());
            for row in 0..rows {
                match part(row) {
                    Some((position, length)) => {
                        let (input, replace) = (input.value(row), replace.value(row));
                        let length = length_of(length, replace.len());
                        let (before, after) = kept(input.len(), position, length);
                        builder.append_value([&input[before], replace, &input[after]].concat());
                    }
                    None => builder.append_null(),
                }
            }
            Arc::new(builder.finish())
        } else {
            let (input, replace) = (input.as_string::<i32>(), replace.as_string::<i32>());
            let mut builder = StringBuilder::with_capacity(rows, input.value_data().len());
            // The byte at which each character begins, and the end.
            let mut starts = vec![];
            for row in 0..rows {
                match part(row) {
                    Some((position, length)) => {
                        let (input, replace) = (input.value(row), replace.value(row));
                        starts.clear();
                        starts.extend(input.char_indices().map(|(start, _)| start));
                        let characters = starts.len();
                        starts.push(input.len());
                        let length = length_of(length, replace.chars().count());
                        let (before, after) = kept(characters, position, length);
                        let text =
                            |part: Range<usize>| &input[starts[part.start]..starts[part.end]];
                        builder.append_value([text(before), replace, text(after)].concat());
                    }
                    None => builder.append_null(),
                }
            }
            Arc::new(builder.finish())
        };
        if is_scalar && rows == 1 {
            let scalar = ScalarValue::try_from_array(&output, 0)?;
            return Ok(ColumnarValue::Scalar(scalar));
        }
        Ok(ColumnarValue::Array(output))
    }

    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        if !(3..=4).contains(&types.len()) {
            return Err(invalid_arg_count_exec_err(self.name(), (3, 4), types.len()));
        }
        let (values, positions) = types.split_at(2);
        let is_position = |t: &DataType| t.is_numeric() || t.is_string() || t.is_null();
        if values.iter().any(DataType::is_nested) || !positions.iter().all(is_position) {
            return Err(unsupported_data_types_exec_err(
                self.name(),
                "STRING, STRING, INT[, INT] or BINARY, BINARY, INT[, INT]",
                types,
            ));
        }
        let is_binary = values.iter().any(DataType::is_binary)
            && values.iter().all(|t| t.is_binary() || t.is_null());
        let value = if is_binary {
            DataType::Binary
        } else {
            DataType::Utf8
        };
        let mut coerced = vec![value; 2];
        coerced.extend(positions.iter().map(|_| DataType::Int32));
        Ok(coerced)
    }
}

/// The number of characters or bytes to replace.
fn length_of(length: i32, replace: usize) -> i32 {
    if length < 0 {
        i32::try_from(replace).unwrap_or(i32::MAX)
    } else {
        length
    }
}

/// What remains of a value of `size` characters or bytes before and after the replaced part.
fn kept(size: usize, position: i32, length: i32) -> (Range<usize>, Range<usize>) {
    (
        slice(size, 1, position.wrapping_sub(1)),
        slice(size, position.wrapping_add(length), i32::MAX),
    )
}

/// `UTF8String.substringSQL` and `ByteArray.subStringSQL`: the `length` ones from 1-based `position`
/// of a value of `size`. The position 0 is 1, and a negative one counts from the end.
fn slice(size: usize, position: i32, length: i32) -> Range<usize> {
    let size = i64::try_from(size).unwrap_or(i64::MAX);
    let start = match i64::from(position) {
        position if position > 0 => position - 1,
        position if position < 0 => size + position,
        _ => 0,
    };
    let end = (start + i64::from(length)).clamp(0, size);
    let start = start.clamp(0, end);
    start as usize..end as usize
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_part_is_replaced_as_spark_does() {
        let overlay = |position, length| {
            let input = "Spark SQL";
            let (before, after) = kept(input.len(), position, length_of(length, 2));
            format!("{}ab{}", &input[before], &input[after])
        };
        for (position, length, expected) in [
            (0, -1, "abpark SQL"),
            (0, 0, "abSpark SQL"),
            (-1, -1, "abSpark SQL"),
            (-1, 0, "abL"),
            (-3, -1, "abL"),
            (-3, 4, "abSpark SQL"),
            (-12, 4, "abpark SQL"),
            (-12, 20, "abQL"),
            (3, 20, "Spab"),
            (3, -5, "Spabk SQL"),
            (10, 4, "Spark SQLab"),
            (20, -1, "Spark SQLab"),
            (i32::MIN, 0, "Spark SQLabSpark SQ"),
        ] {
            assert_eq!(overlay(position, length), expected, "{position}, {length}");
        }
    }
}
