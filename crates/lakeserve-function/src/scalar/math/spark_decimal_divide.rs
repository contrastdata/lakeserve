//! Spark's decimal division: the result type of `Divide.resultDecimalType` (with
//! `spark.sql.decimalOperations.allowPrecisionLoss`, the default) and Spark's rounding.
//!
//! Spark divides the two values to 39 significant digits, truncating, and then rounds the quotient
//! half up to the result scale. Here the quotient is computed in 256-bit integers truncated to one
//! digit beyond the result scale and then rounded half away from zero, which gives the same value:
//! a result has at most 38 digits, so that extra digit is always within Spark's 39.

use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, AsArray, Decimal128Array, PrimitiveArray};
use datafusion::arrow::datatypes::{DataType, Decimal128Type, i256};
use datafusion_common::utils::take_function_args;
use datafusion_common::{Result, exec_err};
use datafusion_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};

const MAX_PRECISION: u8 = 38;
const MINIMUM_ADJUSTED_SCALE: i8 = 6;

/// Spark's `DecimalType.adjustPrecisionScale`.
pub(crate) fn adjust_precision_scale(precision: i32, scale: i32) -> (u8, i8) {
    if precision <= i32::from(MAX_PRECISION) {
        (precision as u8, scale as i8)
    } else if scale < 0 {
        (MAX_PRECISION, scale as i8)
    } else {
        let int_digits = precision - scale;
        let min_scale = scale.min(i32::from(MINIMUM_ADJUSTED_SCALE));
        let adjusted = (i32::from(MAX_PRECISION) - int_digits).max(min_scale);
        (MAX_PRECISION, adjusted as i8)
    }
}

/// The type of `Decimal(p1, s1) / Decimal(p2, s2)` in Spark.
pub fn spark_decimal_divide_type(p1: u8, s1: i8, p2: u8, s2: i8) -> (u8, i8) {
    let (p1, s1, p2, s2) = (i32::from(p1), i32::from(s1), i32::from(p2), i32::from(s2));
    let int_digits = p1 - s1 + s2;
    let scale = i32::from(MINIMUM_ADJUSTED_SCALE).max(s1 + p2 + 1);
    adjust_precision_scale(int_digits + scale, scale)
}

/// The decimal type Spark gives an integral operand of decimal arithmetic.
pub fn spark_integral_decimal_type(data_type: &DataType) -> Option<(u8, i8)> {
    match data_type {
        DataType::Int8 | DataType::UInt8 => Some((3, 0)),
        DataType::Int16 | DataType::UInt16 => Some((5, 0)),
        DataType::Int32 | DataType::UInt32 => Some((10, 0)),
        DataType::Int64 | DataType::UInt64 => Some((20, 0)),
        DataType::Decimal128(p, s) => Some((*p, *s)),
        _ => None,
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkDecimalDivide {
    signature: Signature,
    left: (u8, i8),
    right: (u8, i8),
    precision: u8,
    scale: i8,
    /// Whether overflow is an error (ANSI) instead of NULL.
    fail_on_overflow: bool,
}

impl SparkDecimalDivide {
    /// The built-in registration is stable across plans. The function's hash includes
    /// its operand types and overflow behavior.
    pub fn into_udf(self) -> ScalarUDF {
        ScalarUDF::from(self).with_reuse_registration("lakeserve.spark_decimal_divide")
    }

    /// Divides decimals of the given types, after integral operands are cast to decimals.
    pub fn new(left: (u8, i8), right: (u8, i8), fail_on_overflow: bool) -> Self {
        let (precision, scale) = spark_decimal_divide_type(left.0, left.1, right.0, right.1);
        Self {
            signature: Signature::exact(
                vec![
                    DataType::Decimal128(left.0, left.1),
                    DataType::Decimal128(right.0, right.1),
                ],
                Volatility::Immutable,
            ),
            left,
            right,
            precision,
            scale,
            fail_on_overflow,
        }
    }

    /// The decimal precision and scale of the two operands.
    pub fn operands(&self) -> ((u8, i8), (u8, i8)) {
        (self.left, self.right)
    }

    pub fn fail_on_overflow(&self) -> bool {
        self.fail_on_overflow
    }

    pub fn result_type(&self) -> DataType {
        DataType::Decimal128(self.precision, self.scale)
    }
}

fn pow10(exponent: u32) -> Option<i256> {
    i256::from_i128(10).checked_pow(exponent)
}

/// `a / b` for `a` at `scale_a` and `b` at `scale_b`, rounded half away from zero to `scale`.
/// Returns `None` when an intermediate value overflows 256 bits.
fn divide(a: i128, scale_a: i8, b: i128, scale_b: i8, scale: i8) -> Option<i256> {
    let (a, b) = (i256::from_i128(a), i256::from_i128(b));
    // Truncated quotient at `scale + 1`: a * 10^(scale_b + scale + 1 - scale_a) / b.
    let exponent = i32::from(scale_b) + i32::from(scale) + 1 - i32::from(scale_a);
    let truncated = if exponent >= 0 {
        a.checked_mul(pow10(exponent as u32)?)?.checked_div(b)?
    } else {
        a.checked_div(b.checked_mul(pow10((-exponent) as u32)?)?)?
    };
    let ten = i256::from_i128(10);
    let quotient = truncated.checked_div(ten)?;
    let digit = truncated.checked_rem(ten)?;
    let five = i256::from_i128(5);
    Some(if digit >= five {
        quotient.checked_add(i256::ONE)?
    } else if digit <= five.wrapping_neg() {
        quotient.checked_sub(i256::ONE)?
    } else {
        quotient
    })
}

impl ScalarUDFImpl for SparkDecimalDivide {
    fn name(&self) -> &str {
        "spark_decimal_divide"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(self.result_type())
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let rows = args.number_rows;
        // The signature makes the arguments decimals of the operand types.
        let [left, right] = take_function_args(self.name(), args.args)?;
        let (left, right) = (left.to_array(rows)?, right.to_array(rows)?);
        let (a, b) = (
            left.as_primitive::<Decimal128Type>(),
            right.as_primitive::<Decimal128Type>(),
        );
        let (scale_a, scale_b) = (self.left.1, self.right.1);
        // A precision is at most 38, so the power fits.
        let limit = i256::from_i128(10).wrapping_pow(u32::from(self.precision));
        let mut overflow = false;
        let values: Decimal128Array = a
            .iter()
            .zip(b.iter())
            .map(|pair| match pair {
                (Some(a), Some(b)) if b != 0 => {
                    let value = divide(a, scale_a, b, scale_b, self.scale)
                        .filter(|v| *v < limit && *v > limit.wrapping_neg())
                        .and_then(|v| v.to_i128());
                    if value.is_none() {
                        overflow = true;
                    }
                    value
                }
                // Division by zero is guarded before this function; NULL in, NULL out.
                _ => None,
            })
            .collect();
        if overflow && self.fail_on_overflow {
            return exec_err!(
                "[NUMERIC_VALUE_OUT_OF_RANGE] The result of the division does not fit in DECIMAL({}, {})",
                self.precision,
                self.scale
            );
        }
        let values: PrimitiveArray<Decimal128Type> =
            values.with_precision_and_scale(self.precision, self.scale)?;
        Ok(ColumnarValue::Array(Arc::new(values) as ArrayRef))
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn result_types_follow_spark() {
        // Wide operands: the scale is cut to the minimum adjusted scale.
        assert_eq!(spark_decimal_divide_type(38, 4, 38, 4), (38, 6));
        // decimal(10, 2) / decimal(10, 2) -> precision 10 - 2 + 2 + 13 = 23, scale 13.
        assert_eq!(spark_decimal_divide_type(10, 2, 10, 2), (23, 13));
        // decimal(25, 2) / decimal(2, 1): precision 25 - 2 + 1 + 6 = 30, scale max(6, 2 + 2 + 1) = 6.
        assert_eq!(spark_decimal_divide_type(25, 2, 2, 1), (30, 6));
    }

    #[test]
    fn quotients_round_half_away_from_zero() {
        // 2438842.38 / 7.0 at scale 6 = 348406.054285714... -> 348406.054286.
        let v = divide(243_884_238, 2, 70, 1, 6).unwrap();
        assert_eq!(v.to_i128().unwrap(), 348_406_054_286);
        // -1 / 3 at scale 6 -> -0.333333; 2 / 3 -> 0.666667; -2 / 3 -> -0.666667.
        assert_eq!(divide(-1, 0, 3, 0, 6).unwrap().to_i128().unwrap(), -333_333);
        assert_eq!(divide(2, 0, 3, 0, 6).unwrap().to_i128().unwrap(), 666_667);
        assert_eq!(divide(-2, 0, 3, 0, 6).unwrap().to_i128().unwrap(), -666_667);
        // 1 / 8 at scale 2: 0.125 -> 0.13.
        assert_eq!(divide(1, 0, 8, 0, 2).unwrap().to_i128().unwrap(), 13);
    }
}
