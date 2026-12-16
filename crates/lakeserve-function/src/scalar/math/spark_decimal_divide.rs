//! Spark's decimal division: the result type of `Divide.resultDecimalType` (with
//! `spark.sql.decimalOperations.allowPrecisionLoss`, the default) and Spark's rounding.
//!
//! Spark divides the two values to 39 significant digits, truncating, and then rounds the quotient
//! half up to the result scale. Here the quotient is computed in integers truncated to one
//! digit beyond the result scale and then rounded half away from zero, which gives the same value:
//! a result has at most 38 digits, so that extra digit is always within Spark's 39.

use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, AsArray, Decimal128Array, PrimitiveArray};
use datafusion::arrow::datatypes::{
    DataType, Decimal128Type, i256, validate_decimal_precision_and_scale,
};
use datafusion_common::utils::take_function_args;
use datafusion_common::{Result, ScalarValue, exec_err};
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

/// The power of ten that gives the unscaled quotient one extra digit for rounding.
/// All rows in a batch have the same input and result scales.
#[derive(Clone, Copy)]
enum Scale {
    Dividend(i256),
    Divisor(i256),
}

impl Scale {
    fn new(scale_a: i8, scale_b: i8, scale: i8) -> Option<Self> {
        // a * 10^(scale_b + scale + 1 - scale_a) / b
        let exponent = i32::from(scale_b) + i32::from(scale) + 1 - i32::from(scale_a);
        let factor = i256::from_i128(10).checked_pow(exponent.unsigned_abs())?;
        Some(if exponent >= 0 {
            Self::Dividend(factor)
        } else {
            Self::Divisor(factor)
        })
    }

    fn divide_wide(self, a: i128, b: i128) -> Option<i128> {
        let (a, b) = (i256::from_i128(a), i256::from_i128(b));
        let truncated = match self {
            Self::Dividend(factor) => a.checked_mul(factor)?.checked_div(b)?,
            Self::Divisor(factor) => a.checked_div(b.checked_mul(factor)?)?,
        };
        let (quotient, digit) = truncated.checked_div_rem(i256::from_i128(10))?;
        let five = i256::from_i128(5);
        let rounded = if digit >= five {
            quotient.checked_add(i256::ONE)?
        } else if digit <= five.wrapping_neg() {
            quotient.checked_sub(i256::ONE)?
        } else {
            quotient
        };
        rounded.to_i128()
    }
}

/// A wider intermediate can still give a small result. Retry just that pair in 256 bits.
fn divide_narrow(a: i128, b: i128, factor: i128) -> Option<i128> {
    let truncated = a.checked_mul(factor)?.checked_div(b)?;
    let digit = truncated % 10;
    Some(truncated / 10 + if digit.abs() >= 5 { digit.signum() } else { 0 })
}

/// If a constant divides the factor at the result scale exactly, division needs
/// only an integer multiplication. Remove the extra digit before testing divisibility.
fn exact_multiplier(factor: i128, right: &ColumnarValue) -> Option<i128> {
    let ColumnarValue::Scalar(ScalarValue::Decimal128(Some(b), ..)) = right else {
        return None;
    };
    let factor = factor / 10;
    (factor != 0 && *b != 0 && factor % b == 0).then(|| factor / b)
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
        let left = left.to_array(rows)?;
        let a = left.as_primitive::<Decimal128Type>();
        let scale = Scale::new(self.left.1, self.right.1, self.scale);
        let factor = match scale {
            Some(Scale::Dividend(factor)) => factor.to_i128(),
            _ => None,
        };
        // Check that the result has at most 38 digits before computing the limit in i128.
        validate_decimal_precision_and_scale::<Decimal128Type>(self.precision, self.scale)?;
        let limit = 10_i128.pow(u32::from(self.precision));
        let mut overflow = false;
        let mut checked = |value: Option<i128>| {
            let value = value.filter(|v| *v < limit && *v > -limit);
            overflow |= value.is_none();
            value
        };
        let values: Decimal128Array =
            if let Some(multiplier) = factor.and_then(|f| exact_multiplier(f, &right)) {
                // This product is the final result. If it exceeds i128, it exceeds DECIMAL(38).
                a.iter()
                    .map(|v| v.and_then(|v| checked(v.checked_mul(multiplier))))
                    .collect()
            } else {
                let right = right.to_array(rows)?;
                let b = right.as_primitive::<Decimal128Type>();
                a.iter()
                    .zip(b.iter())
                    .map(|pair| match pair {
                        (Some(a), Some(b)) if b != 0 => {
                            let value = factor
                                .and_then(|f| divide_narrow(a, b, f))
                                .or_else(|| scale?.divide_wide(a, b));
                            checked(value)
                        }
                        // Division by zero is guarded before this function. NULL in, NULL out.
                        _ => None,
                    })
                    .collect()
            };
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
    use datafusion::arrow::array::Array;
    use datafusion::arrow::datatypes::Field;
    use datafusion_common::config::ConfigOptions;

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
        assert_eq!(
            Scale::new(2, 1, 6).unwrap().divide_wide(243_884_238, 70),
            Some(348_406_054_286)
        );
        let scale = Scale::new(0, 0, 6).unwrap();
        assert_eq!(scale.divide_wide(-1, 3), Some(-333_333));
        assert_eq!(scale.divide_wide(2, 3), Some(666_667));
        assert_eq!(scale.divide_wide(-2, 3), Some(-666_667));
        // 1 / 8 at scale 2: 0.125 -> 0.13.
        assert_eq!(Scale::new(0, 0, 2).unwrap().divide_wide(1, 8), Some(13));
    }

    fn evaluate(
        udf: &SparkDecimalDivide,
        left: Vec<Option<i128>>,
        right: ColumnarValue,
    ) -> Result<Vec<Option<i128>>> {
        let array = Decimal128Array::from(left).with_precision_and_scale(udf.left.0, udf.left.1)?;
        let rows = array.len();
        let output = udf.invoke_with_args(ScalarFunctionArgs {
            args: vec![ColumnarValue::Array(Arc::new(array)), right],
            arg_fields: vec![],
            number_rows: rows,
            return_field: Arc::new(Field::new("r", udf.result_type(), true)),
            config_options: Arc::new(ConfigOptions::default()),
        })?;
        let output = output.to_array(rows)?;
        assert_eq!(output.data_type(), &udf.result_type());
        Ok(output.as_primitive::<Decimal128Type>().iter().collect())
    }

    fn samples(precision: u8) -> Vec<Option<i128>> {
        let max = 10_i128.pow(precision.into()) - 1;
        let mut values = vec![None, Some(0)];
        for v in [1, 2, 3, 4, 5, 7, 8, 25, 125, 1_000_000, max / 2, max] {
            if v <= max {
                values.extend([Some(v), Some(-v)]);
            }
        }
        values
    }

    #[test]
    fn scalar_and_column_divisors_match_wide_division() -> Result<()> {
        for (left, right) in [
            ((10, 2), (1, 0)),
            ((16, 4), (8, 3)),
            ((10, 2), (2, -5)), // The extra digit needs no scaling.
            ((10, 2), (2, -6)), // Scale the divisor.
            ((1, 0), (38, 0)),  // Scaling some dividends overflows i128.
            ((38, 6), (1, 0)),
            ((38, 0), (38, 0)),
            ((38, 6), (38, 6)),
            ((38, 0), (38, 38)), // Even the factor needs 256 bits.
            ((38, 38), (38, 0)),
        ] {
            let udf = SparkDecimalDivide::new(left, right, false);
            let limit = 10_i128.pow(udf.precision.into());
            let scale = Scale::new(left.1, right.1, udf.scale).unwrap();
            let dividends = samples(left.0);
            for divisor in samples(right.0) {
                let expected: Vec<_> = dividends
                    .iter()
                    .map(|a| {
                        let value = scale.divide_wide((*a)?, divisor?)?;
                        (value > -limit && value < limit).then_some(value)
                    })
                    .collect();
                let scalar = ScalarValue::Decimal128(divisor, right.0, right.1);
                let column = scalar.to_array_of_size(dividends.len())?;
                for rhs in [ColumnarValue::Scalar(scalar), ColumnarValue::Array(column)] {
                    assert_eq!(
                        evaluate(&udf, dividends.clone(), rhs)?,
                        expected,
                        "{left:?} / {right:?} with divisor {divisor:?}"
                    );
                }
            }
        }
        Ok(())
    }

    #[test]
    fn overflow_checks_apply_to_rounded_results_and_skip_nulls_and_zero_divisors() -> Result<()> {
        let max = 10_i128.pow(38) - 1;
        let udf = SparkDecimalDivide::new((38, 0), (1, 0), true);
        let two = ColumnarValue::Scalar(ScalarValue::Decimal128(Some(2), 1, 0));
        let last = max / 500_000;
        assert_eq!(
            evaluate(&udf, vec![Some(last), None], two.clone())?,
            [Some(last * 500_000), None]
        );
        for value in [last + 1, -last - 1, max] {
            let error = evaluate(&udf, vec![Some(value)], two.clone()).unwrap_err();
            assert!(error.to_string().contains("NUMERIC_VALUE_OUT_OF_RANGE"));
        }
        let divisors = Decimal128Array::from(vec![Some(1), None, Some(0), Some(3), Some(-3)])
            .with_precision_and_scale(1, 0)?;
        let inputs = vec![None, Some(max), Some(max), Some(2), Some(-1)];
        assert_eq!(
            evaluate(&udf, inputs, ColumnarValue::Array(Arc::new(divisors)))?,
            [None, None, None, Some(666_667), Some(333_333)]
        );
        Ok(())
    }
}
