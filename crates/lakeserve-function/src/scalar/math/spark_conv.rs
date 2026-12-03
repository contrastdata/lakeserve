use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, StringArray, as_primitive_array};
use datafusion::arrow::datatypes::{DataType, Int32Type};
use datafusion_common::cast::as_generic_string_array;
use datafusion_common::{Result, ScalarValue, exec_err};
use datafusion_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility};

use crate::error::{
    invalid_arg_count_exec_err, unsupported_data_type_exec_err, unsupported_data_types_exec_err,
};

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkConv {
    signature: Signature,
}

impl Default for SparkConv {
    fn default() -> Self {
        Self::new()
    }
}

impl SparkConv {
    pub fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for SparkConv {
    fn name(&self) -> &str {
        "spark_conv"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        match arg_types.first() {
            Some(DataType::Utf8) => Ok(DataType::Utf8),
            Some(DataType::Utf8View) => Ok(DataType::Utf8View),
            Some(DataType::LargeUtf8) => Ok(DataType::LargeUtf8),
            _ => Ok(DataType::Utf8),
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs { args, .. } = args;

        let [num, from_base, to_base] = args.as_slice() else {
            return Err(invalid_arg_count_exec_err("spark_conv", (3, 3), args.len()));
        };

        if matches!(num, ColumnarValue::Array(_)) {
            return invoke_vectorized(num, from_base, to_base);
        }

        let num_str = match num {
            ColumnarValue::Scalar(scalar) if scalar.is_null() => {
                return Ok(ColumnarValue::Scalar(ScalarValue::Utf8(None)));
            }
            ColumnarValue::Scalar(scalar) => scalar.to_string(),
            _ => {
                return Err(unsupported_data_type_exec_err(
                    "spark_conv",
                    "Scalar String or Int",
                    &num.data_type(),
                ));
            }
        };

        match (from_base, to_base) {
            (
                ColumnarValue::Scalar(ScalarValue::Int32(Some(from))),
                ColumnarValue::Scalar(ScalarValue::Int32(Some(to))),
            ) => Ok(ColumnarValue::Scalar(ScalarValue::Utf8(spark_convert(
                &num_str, *from, *to,
            )))),
            _ => {
                let types = vec![num.data_type(), from_base.data_type(), to_base.data_type()];
                Err(unsupported_data_types_exec_err(
                    "spark_conv",
                    "(Utf8 | Utf8View | LargeUtf8 | Int32, Int32, Int32)",
                    &types,
                ))
            }
        }
    }

    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        let [input_type, from_base_type, to_base_type] = types else {
            return Err(invalid_arg_count_exec_err(
                "spark_conv",
                (3, 3),
                types.len(),
            ));
        };

        let valid_string: bool = matches!(
            input_type,
            DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8 | DataType::Int32
        );
        let valid_from: bool = matches!(from_base_type, DataType::Int32);
        let valid_to: bool = matches!(to_base_type, DataType::Int32);

        if valid_string && valid_from && valid_to {
            Ok(vec![
                input_type.clone(),
                from_base_type.clone(),
                to_base_type.clone(),
            ])
        } else {
            Err(unsupported_data_types_exec_err(
                "spark_conv",
                "Utf8 | Utf8View | LargeUtf8 | Int32, Int32, Int32",
                types,
            ))
        }
    }
}

fn invoke_vectorized(
    num: &ColumnarValue,
    from_base: &ColumnarValue,
    to_base: &ColumnarValue,
) -> Result<ColumnarValue> {
    let from: i32 = match from_base {
        ColumnarValue::Scalar(ScalarValue::Int32(Some(v))) => *v,
        _ => {
            return Err(unsupported_data_types_exec_err(
                "spark_conv",
                "(..., Int32, Int32)",
                &[num.data_type(), from_base.data_type(), to_base.data_type()],
            ));
        }
    };

    let to: i32 = match to_base {
        ColumnarValue::Scalar(ScalarValue::Int32(Some(v))) => *v,
        _ => {
            return Err(unsupported_data_types_exec_err(
                "spark_conv",
                "(..., Int32, Int32)",
                &[num.data_type(), from_base.data_type(), to_base.data_type()],
            ));
        }
    };

    let array: &ArrayRef = match num {
        ColumnarValue::Array(array) => array,
        _ => {
            return exec_err!("Expected array input for `num` in spark_conv");
        }
    };

    let len: usize = array.len();

    if !(2..=36).contains(&from) || !(2..=36).contains(&to.abs()) {
        return Ok(ColumnarValue::Array(Arc::new(StringArray::from_iter(
            std::iter::repeat_n(None::<String>, len),
        ))));
    }
    let result: StringArray = match array.data_type() {
        DataType::Utf8 => {
            let strings = as_generic_string_array::<i32>(array)?;
            strings
                .iter()
                .map(|opt| opt.and_then(|s| spark_convert(s, from, to)))
                .collect()
        }
        DataType::LargeUtf8 => {
            let strings = as_generic_string_array::<i64>(array)?;
            strings
                .iter()
                .map(|opt| opt.and_then(|s| spark_convert(s, from, to)))
                .collect()
        }
        DataType::Int32 => {
            let ints = as_primitive_array::<Int32Type>(array);
            ints.iter()
                .map(|opt| opt.and_then(|v| spark_convert(&v.to_string(), from, to)))
                .collect()
        }
        _ => {
            return Err(unsupported_data_types_exec_err(
                "spark_conv",
                "(Utf8 | LargeUtf8 | Int32, Int32, Int32)",
                &[
                    array.data_type().clone(),
                    from_base.data_type(),
                    to_base.data_type(),
                ],
            ));
        }
    };

    Ok(ColumnarValue::Array(Arc::new(result)))
}

/// `number`, digits in `from`, in `to`, as Spark's `NumberConverter` converts it: the digits up to
/// the first that is not one of `from` read as an unsigned 64-bit number (all ones when it
/// overflows); a minus sign negates it in two's complement for a positive `to`, and a negative
/// `to` writes a negative number with a minus sign. `None` for a base outside 2 to 36.
/// <https://github.com/apache/spark/blob/v4.1.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/util/NumberConverter.scala>
pub fn spark_convert(number: &str, from: i32, to: i32) -> Option<String> {
    if !(2..=36).contains(&from) || !(2..=36).contains(&to.abs()) {
        return None;
    }
    // `UTF8String#trim` strips the ASCII space only.
    let number = number.trim_matches(' ');
    let (mut negative, digits) = match number.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, number),
    };
    let mut value: u64 = 0;
    for digit in digits.chars() {
        let Some(digit) = digit.to_digit(36).filter(|digit| *digit < from as u32) else {
            break;
        };
        match value
            .checked_mul(from as u64)
            .and_then(|value| value.checked_add(u64::from(digit)))
        {
            Some(next) => value = next,
            None => {
                value = u64::MAX;
                break;
            }
        }
    }
    let mut signed = value as i64;
    if negative && to > 0 {
        signed = if signed < 0 {
            -1
        } else {
            signed.wrapping_neg()
        };
    }
    if to < 0 && signed < 0 {
        signed = signed.wrapping_neg();
        negative = true;
    }
    let mut value = signed as u64;
    let radix = u64::from(to.unsigned_abs());
    let mut out = Vec::new();
    loop {
        let digit = (value % radix) as u32;
        out.push(char::from_digit(digit, 36)?.to_ascii_uppercase());
        value /= radix;
        if value == 0 {
            break;
        }
    }
    if negative && to < 0 {
        out.push('-');
    }
    Some(out.iter().rev().collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn converts_as_spark_does() {
        for (number, from, to, expected) in [
            ("10", 10, 2, Some("1010")),
            ("255", 10, 16, Some("FF")),
            ("100", 2, 10, Some("4")),
            ("-10", 16, -10, Some("-16")),
            ("-1", 10, 16, Some("FFFFFFFFFFFFFFFF")),
            ("-10", 10, 10, Some("18446744073709551606")),
            ("12abc", 10, 10, Some("12")),
            ("abc", 10, 16, Some("0")),
            ("18446744073709551616", 10, 16, Some("FFFFFFFFFFFFFFFF")),
            (" 36 ", 10, 36, Some("10")),
            ("\t36", 10, 36, Some("0")),
            ("36\u{a0}", 10, 36, Some("10")),
            ("10", 1, 10, None),
            ("10", 10, 37, None),
        ] {
            assert_eq!(
                spark_convert(number, from, to).as_deref(),
                expected,
                "conv({number}, {from}, {to})"
            );
        }
    }
}
