//! Spark's `substring` of a BINARY, a byte slice as `ByteArray.subStringSQL` takes it.
//! <https://github.com/apache/spark/blob/v4.1.0/common/unsafe/src/main/java/org/apache/spark/unsafe/types/ByteArray.java#L101>

use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, BinaryBuilder};
use datafusion::arrow::datatypes::{DataType, Int64Type};
use datafusion_common::{Result, exec_err};
use datafusion_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility};

use crate::error::{invalid_arg_count_exec_err, unsupported_data_types_exec_err};

/// `spark_binary_substring(bytes, position[, length])`: the `length` bytes (all to the end without
/// a length) from 1-based `position`, where 0 is 1 and a negative position counts from the end.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkBinarySubstring {
    signature: Signature,
}

impl Default for SparkBinarySubstring {
    fn default() -> Self {
        Self::new()
    }
}

impl SparkBinarySubstring {
    pub fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for SparkBinarySubstring {
    fn name(&self) -> &str {
        "spark_binary_substring"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Binary)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let rows = args.number_rows;
        let arrays = args
            .args
            .iter()
            .map(|arg| arg.to_array(rows))
            .collect::<Result<Vec<ArrayRef>>>()?;
        let (bytes, position, length) = match arrays.as_slice() {
            [bytes, position] => (bytes, position, None),
            [bytes, position, length] => (bytes, position, Some(length)),
            _ => {
                return Err(invalid_arg_count_exec_err(
                    self.name(),
                    (2, 3),
                    arrays.len(),
                ));
            }
        };
        let bytes = bytes.as_binary::<i32>();
        let position = position.as_primitive::<Int64Type>();
        let length = length.map(|length| length.as_primitive::<Int64Type>());
        let mut builder = BinaryBuilder::with_capacity(rows, 0);
        for row in 0..rows {
            if bytes.is_null(row)
                || position.is_null(row)
                || length.is_some_and(|length| length.is_null(row))
            {
                builder.append_null();
                continue;
            }
            let value = bytes.value(row);
            let length = length.map_or(i64::from(i32::MAX), |length| length.value(row));
            builder.append_value(substring(value, position.value(row), length));
        }
        Ok(ColumnarValue::Array(Arc::new(builder.finish())))
    }

    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        if !(2..=3).contains(&types.len()) {
            return Err(invalid_arg_count_exec_err(self.name(), (2, 3), types.len()));
        }
        if !matches!(
            types[0],
            DataType::Binary | DataType::LargeBinary | DataType::BinaryView | DataType::Null
        ) {
            return Err(unsupported_data_types_exec_err(
                self.name(),
                "BINARY, INT[, INT]",
                types,
            ));
        }
        let mut coerced = vec![DataType::Binary];
        for t in &types[1..] {
            if !t.is_integer() && *t != DataType::Null {
                return exec_err!(
                    "{}: positions and lengths are integers, not {t}",
                    self.name()
                );
            }
            coerced.push(DataType::Int64);
        }
        Ok(coerced)
    }
}

/// `ByteArray.subStringSQL`: Spark's arithmetic, in which the end comes from the start before a
/// negative start is clamped.
fn substring(bytes: &[u8], position: i64, length: i64) -> &[u8] {
    let len = bytes.len() as i64;
    if position > len {
        return &[];
    }
    let start = match position {
        p if p > 0 => p - 1,
        p if p < 0 => len + p,
        _ => 0,
    };
    let end = if len - start < length {
        len
    } else {
        start.saturating_add(length)
    };
    let start = start.max(0);
    if start >= end {
        return &[];
    }
    &bytes[start as usize..end as usize]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slices_as_spark_does() {
        let bytes = b"Spark SQL";
        for (position, length, expected) in [
            (5, i64::from(i32::MAX), &b"k SQL"[..]),
            (0, 3, b"Spa"),
            (1, 3, b"Spa"),
            (-3, 2, b"SQ"),
            (-20, 15, b"Spar"),
            (10, 1, b""),
            (2, 0, b""),
            (2, -1, b""),
        ] {
            assert_eq!(
                substring(bytes, position, length),
                expected,
                "{position}, {length}"
            );
        }
    }
}
