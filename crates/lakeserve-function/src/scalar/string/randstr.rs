use std::sync::Arc;

use datafusion::arrow::array::StringArray;
use datafusion::arrow::datatypes::DataType;
use datafusion_common::{Result, ScalarValue, exec_err};
use datafusion_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility};

use crate::scalar::math::xorshift::SparkXorShiftRandom;

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct Randstr {
    signature: Signature,
}

impl Default for Randstr {
    fn default() -> Self {
        Self::new()
    }
}

impl Randstr {
    pub fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Volatile),
        }
    }
}

impl ScalarUDFImpl for Randstr {
    fn name(&self) -> &str {
        "randstr"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs {
            args, number_rows, ..
        } = args;

        if args.is_empty() || args.len() > 2 {
            return exec_err!(
                "`randstr` requires 1 or 2 arguments (length, [seed]), got {}",
                args.len()
            );
        }

        let length = match &args[0] {
            ColumnarValue::Scalar(ScalarValue::Int32(Some(v))) => i64::from(*v),
            ColumnarValue::Scalar(ScalarValue::Int64(Some(v))) => *v,
            ColumnarValue::Scalar(ScalarValue::Int16(Some(v))) => i64::from(*v),
            other => {
                return exec_err!(
                    "`randstr` expects a constant integer length, got {:?}",
                    other.data_type()
                );
            }
        };
        let length = checked_length(length, number_rows)?;

        let seed = if args.len() == 2 {
            match &args[1] {
                ColumnarValue::Scalar(ScalarValue::Int32(Some(v))) => Some(*v as i64),
                ColumnarValue::Scalar(ScalarValue::Int64(Some(v))) => Some(*v),
                ColumnarValue::Scalar(ScalarValue::Int16(Some(v))) => Some(*v as i64),
                ColumnarValue::Scalar(ScalarValue::Null)
                | ColumnarValue::Scalar(ScalarValue::Int32(None))
                | ColumnarValue::Scalar(ScalarValue::Int64(None)) => None,
                other => {
                    return exec_err!(
                        "`randstr` expects an integer seed, got {:?}",
                        other.data_type()
                    );
                }
            }
        } else {
            None
        };

        match seed {
            Some(seed_val) => {
                let mut rng = SparkXorShiftRandom::new(seed_val);
                let values: Vec<String> = (0..number_rows)
                    .map(|_| generate_random_string(&mut rng, length))
                    .collect();
                let array = StringArray::from(values);
                Ok(ColumnarValue::Array(Arc::new(array)))
            }
            None => {
                let mut rng = SparkXorShiftRandom::new(rand::random::<i64>());
                let values: Vec<String> = (0..number_rows)
                    .map(|_| generate_random_string(&mut rng, length))
                    .collect();
                let array = StringArray::from(values);
                Ok(ColumnarValue::Array(Arc::new(array)))
            }
        }
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        if arg_types.is_empty() || arg_types.len() > 2 {
            return exec_err!(
                "`randstr` requires 1 or 2 arguments, got {}",
                arg_types.len()
            );
        }

        let mut result = Vec::with_capacity(arg_types.len());

        if arg_types[0].is_integer() {
            result.push(DataType::Int32);
        } else {
            return exec_err!(
                "`randstr` expects integer type for length, got {:?}",
                arg_types[0]
            );
        }

        if arg_types.len() == 2 {
            if arg_types[1].is_integer() || arg_types[1].is_null() {
                result.push(DataType::Int64);
            } else {
                return exec_err!(
                    "`randstr` expects integer type for seed, got {:?}",
                    arg_types[1]
                );
            }
        }

        Ok(result)
    }
}

/// The length of the strings, which must not be negative, and whose `rows` strings must fit the
/// 2^31 - 1 bytes of a string array.
fn checked_length(length: i64, rows: usize) -> Result<usize> {
    let Ok(length) = usize::try_from(length) else {
        return exec_err!(
            "[INVALID_PARAMETER_VALUE.LENGTH] The value of parameter(s) `length` in `randstr` is invalid: Expects `length` greater than or equal to 0, but got {length}."
        );
    };
    if !matches!(length.checked_mul(rows), Some(total) if total <= i32::MAX as usize) {
        return exec_err!(
            "`randstr` of length {length} for {rows} rows needs more than the {} bytes a batch of strings can hold; use a smaller length",
            i32::MAX
        );
    }
    Ok(length)
}

/// Generates a random alphanumeric string (0-9, a-z, A-Z) of the specified length.
fn generate_random_string(rng: &mut SparkXorShiftRandom, length: usize) -> String {
    let mut result = String::with_capacity(length);
    for _ in 0..length {
        let v = (rng.next_int() % 62).unsigned_abs() as u8;
        let ch = if v < 10 {
            b'0' + v
        } else if v < 36 {
            b'a' + (v - 10)
        } else {
            b'A' + (v - 36)
        };
        result.push(ch as char);
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lengths_are_checked_before_allocating() -> Result<()> {
        assert_eq!(checked_length(0, 8192)?, 0);
        assert_eq!(checked_length(3, 8192)?, 3);
        assert!(
            checked_length(-1, 1)
                .is_err_and(|e| e.to_string().contains("[INVALID_PARAMETER_VALUE.LENGTH]"))
        );
        assert!(checked_length(i64::from(i32::MAX), 1).is_ok());
        assert!(checked_length(i64::from(i32::MAX), 2).is_err());
        assert!(checked_length(i64::MAX, 1).is_err());
        Ok(())
    }
}
