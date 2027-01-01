use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, StringArray};
use datafusion::arrow::datatypes::DataType;
use datafusion_common::Result;
use datafusion_common::cast::{as_int32_array, as_string_array};
use datafusion_common::utils::take_function_args;
use datafusion_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility};

use crate::error::{invalid_arg_count_exec_err, unsupported_data_types_exec_err};
use crate::functions_utils::make_scalar_function;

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

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        make_scalar_function(conv, vec![])(&args.args)
    }

    /// Spark casts the number to a string and the bases to integers.
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        let [number, from, to] = types else {
            return Err(invalid_arg_count_exec_err(
                "spark_conv",
                (3, 3),
                types.len(),
            ));
        };
        let base = |base: &DataType| base.is_null() || base.is_integer() || base.is_string();
        if number.is_nested() || !base(from) || !base(to) {
            return Err(unsupported_data_types_exec_err(
                "spark_conv",
                "STRING, INT, INT",
                types,
            ));
        }
        Ok(vec![DataType::Utf8, DataType::Int32, DataType::Int32])
    }
}

fn conv(args: &[ArrayRef]) -> Result<ArrayRef> {
    let [numbers, from, to] = take_function_args("spark_conv", args)?;
    let numbers = as_string_array(numbers)?;
    let (from, to) = (as_int32_array(from)?, as_int32_array(to)?);
    let converted: StringArray = numbers
        .iter()
        .zip(from.iter().zip(to))
        .map(|(number, (from, to))| spark_convert(number?, from?, to?))
        .collect();
    Ok(Arc::new(converted))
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
    if number.is_empty() {
        return None;
    }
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
