//! Spark's `round` (HALF_UP) and `bround` (HALF_EVEN).
//!
//! Spark rounds a double through `BigDecimal(double)`, the double's shortest decimal
//! representation, so `round(1.005D, 2)` is `1.01` although the double lies below 1.005; a float
//! is rounded as the double it widens to. Decimals keep a decimal type, with an integral digit
//! more than the input has, and integers round at negative scales only.
//! <https://github.com/apache/spark/blob/v4.1.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/mathExpressions.scala#L1464>

use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, PrimitiveArray};
use datafusion::arrow::datatypes::{
    DataType, Decimal128Type, Field, FieldRef, Float32Type, Float64Type, Int8Type, Int16Type,
    Int32Type, Int64Type,
};
use datafusion_common::{Result, ScalarValue, exec_err, internal_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};

use crate::error::{invalid_arg_count_exec_err, unsupported_data_types_exec_err};

const MAX_DECIMAL_PRECISION: u8 = 38;

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkRound {
    signature: Signature,
    half_even: bool,
}

impl SparkRound {
    /// `round`: ties away from zero.
    pub fn half_up() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
            half_even: false,
        }
    }

    /// `bround`: ties to the even neighbour.
    pub fn half_even() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
            half_even: true,
        }
    }
}

impl ScalarUDFImpl for SparkRound {
    fn name(&self) -> &str {
        if self.half_even {
            "spark_bround"
        } else {
            "spark_round"
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        // The scale, if it is a literal: `Some(None)` for a NULL one.
        let scale = match args.scalar_arguments.get(1) {
            None => Some(Some(0)),
            Some(Some(value)) if value.is_null() => Some(None),
            Some(Some(value)) => match value.cast_to(&DataType::Int32)? {
                ScalarValue::Int32(scale) => Some(scale),
                _ => None,
            },
            Some(None) => None,
        };
        let data_type = match args.arg_fields[0].data_type() {
            DataType::Decimal128(precision, input_scale) => {
                let Some(scale) = scale else {
                    return exec_err!(
                        "{}: the scale of a DECIMAL must be a constant INT",
                        self.name()
                    );
                };
                let (precision, scale) =
                    decimal_result_type(*precision, *input_scale, scale.unwrap_or(0));
                DataType::Decimal128(precision, scale)
            }
            other => other.clone(),
        };
        Ok(Arc::new(Field::new(self.name(), data_type, true)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs {
            args,
            number_rows,
            return_field,
            ..
        } = args;
        let scale = match args.get(1) {
            None => Some(0),
            Some(ColumnarValue::Scalar(ScalarValue::Int32(scale))) => *scale,
            Some(ColumnarValue::Scalar(value)) if value.is_null() => None,
            Some(_) => return exec_err!("{}: the scale must be a constant INT", self.name()),
        };
        let Some(value) = args.first() else {
            return Err(invalid_arg_count_exec_err(self.name(), (1, 2), 0));
        };
        let Some(scale) = scale else {
            return Ok(ColumnarValue::Scalar(ScalarValue::try_from(
                return_field.data_type(),
            )?));
        };
        let array = value.to_array(number_rows)?;
        let half_even = self.half_even;
        let rounded: ArrayRef = match array.data_type() {
            DataType::Float64 => Arc::new(
                array
                    .as_primitive::<Float64Type>()
                    .unary::<_, Float64Type>(|v| round_double(v, scale, half_even)),
            ),
            DataType::Float32 => Arc::new(
                array
                    .as_primitive::<Float32Type>()
                    .unary::<_, Float32Type>(|v| {
                        round_double(f64::from(v), scale, half_even) as f32
                    }),
            ),
            // Like Java's `BigDecimal.intValue`, a result out of range keeps its low bits, which
            // is what `as` keeps.
            DataType::Int8 => Arc::new(
                array
                    .as_primitive::<Int8Type>()
                    .unary::<_, Int8Type>(|v| round_integer(v.into(), scale, half_even) as i8),
            ),
            DataType::Int16 => Arc::new(
                array
                    .as_primitive::<Int16Type>()
                    .unary::<_, Int16Type>(|v| round_integer(v.into(), scale, half_even) as i16),
            ),
            DataType::Int32 => Arc::new(
                array
                    .as_primitive::<Int32Type>()
                    .unary::<_, Int32Type>(|v| round_integer(v.into(), scale, half_even) as i32),
            ),
            DataType::Int64 => Arc::new(
                array
                    .as_primitive::<Int64Type>()
                    .unary::<_, Int64Type>(|v| round_integer(v.into(), scale, half_even) as i64),
            ),
            DataType::Decimal128(_, input_scale) => {
                let DataType::Decimal128(precision, output_scale) = return_field.data_type() else {
                    return internal_err!("{}: a decimal input gives a decimal", self.name());
                };
                let max = 10_i128.pow(u32::from(*precision));
                let input_scale = i32::from(*input_scale);
                let output_scale = i32::from(*output_scale);
                let result: PrimitiveArray<Decimal128Type> = array
                    .as_primitive::<Decimal128Type>()
                    .iter()
                    .map(|v| {
                        v.and_then(|v| {
                            round_unscaled(v, input_scale, scale, half_even)
                                .and_then(|v| rescale(v, scale.min(input_scale), output_scale))
                                .filter(|v| v.abs() < max)
                        })
                    })
                    .collect();
                Arc::new(result.with_precision_and_scale(*precision, output_scale as i8)?)
            }
            other => {
                return Err(unsupported_data_types_exec_err(
                    self.name(),
                    "a number",
                    std::slice::from_ref(other),
                ));
            }
        };
        Ok(ColumnarValue::Array(rounded))
    }

    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        let value = match types.first() {
            Some(DataType::Null) => DataType::Float64,
            Some(DataType::UInt8 | DataType::UInt16) => DataType::Int32,
            Some(DataType::UInt32 | DataType::UInt64) => DataType::Int64,
            Some(DataType::Float16) => DataType::Float32,
            Some(
                t @ (DataType::Float32
                | DataType::Float64
                | DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::Decimal128(_, _)),
            ) => t.clone(),
            Some(DataType::Decimal256(_, s)) => {
                DataType::Decimal128(MAX_DECIMAL_PRECISION, (*s).min(MAX_DECIMAL_PRECISION as i8))
            }
            _ => {
                return Err(unsupported_data_types_exec_err(
                    self.name(),
                    "a number and an INT scale",
                    types,
                ));
            }
        };
        match types.len() {
            1 => Ok(vec![value]),
            2 => Ok(vec![value, DataType::Int32]),
            n => Err(invalid_arg_count_exec_err(self.name(), (1, 2), n)),
        }
    }
}

/// The decimal type Spark gives a rounded DECIMAL(precision, scale): one more integral digit, and
/// the smaller of the two scales, or none for a negative one.
fn decimal_result_type(precision: u8, scale: i8, round_scale: i32) -> (u8, i8) {
    let integral = i32::from(precision) - i32::from(scale) + 1;
    let (precision, scale) = if round_scale < 0 {
        (integral.max(1 - round_scale), 0)
    } else {
        let scale = i32::from(scale).min(round_scale);
        (integral + scale, scale)
    };
    (
        precision.clamp(1, i32::from(MAX_DECIMAL_PRECISION)) as u8,
        scale as i8,
    )
}

/// `value` × 10^-`scale` rounded to a multiple of 10^-`to`, as a count of those multiples;
/// `None` if it does not fit.
fn round_unscaled(value: i128, scale: i32, to: i32, half_even: bool) -> Option<i128> {
    let drop = scale - to;
    if drop <= 0 {
        return Some(value);
    }
    let Some(divisor) = 10_i128.checked_pow(drop as u32) else {
        return Some(0);
    };
    let (quotient, remainder) = (value / divisor, (value % divisor).abs());
    let twice = remainder * 2;
    let up = twice > divisor || (twice == divisor && (!half_even || quotient % 2 != 0));
    Some(if up {
        quotient + value.signum()
    } else {
        quotient
    })
}

/// A count of 10^-`from` units as a count of 10^-`to` units, `to` being at least `from`.
fn rescale(value: i128, from: i32, to: i32) -> Option<i128> {
    value.checked_mul(10_i128.checked_pow((to - from) as u32)?)
}

/// An integer rounded at `scale`, which changes it only when negative.
fn round_integer(value: i128, scale: i32, half_even: bool) -> i128 {
    if scale >= 0 {
        return value;
    }
    round_unscaled(value, 0, scale, half_even)
        .and_then(|units| rescale(units, scale, 0))
        .unwrap_or(0)
}

/// A double rounded at `scale` as Spark rounds it: its shortest decimal representation rounded
/// to a multiple of 10^-`scale`. Infinities and NaN are kept, and a zero result is positive, as a
/// `BigDecimal` zero has no sign.
pub fn round_double(value: f64, scale: i32, half_even: bool) -> f64 {
    if !value.is_finite() {
        return value;
    }
    if value == 0.0 {
        return 0.0;
    }
    if let Some(rounded) = round_by_scaling(value, scale) {
        return rounded;
    }
    round_shortest_decimal(value, scale, half_even)
}

/// Rounds a double by multiplying it, or returns `None` if that may not give the double nearest to
/// its rounded decimal: when the digits to drop are close to a half, or the result has too many.
fn round_by_scaling(value: f64, scale: i32) -> Option<f64> {
    // Powers of ten up to 10^22 are doubles.
    let power = 10_f64.powi(Some(scale).filter(|scale| (0..=15).contains(scale))?);
    let scaled = value.abs() * power;
    if scaled >= (1_u64 << 50) as f64 {
        return None;
    }
    let units = scaled.floor();
    let dropped = scaled - units;
    // The product and the shortest decimal are each within a unit in the last place.
    if (dropped - 0.5).abs() <= scaled * (4.0 * f64::EPSILON) {
        return None;
    }
    let units = if dropped > 0.5 { units + 1.0 } else { units };
    if units == 0.0 {
        return Some(0.0);
    }
    // Both are exact, so the division gives the double nearest to the decimal.
    Some((units / power).copysign(value))
}

fn round_shortest_decimal(value: f64, scale: i32, half_even: bool) -> f64 {
    let text = format!("{:e}", value.abs());
    let Some((mantissa, exponent)) = text.split_once('e') else {
        return value;
    };
    let Ok(exponent) = exponent.parse::<i32>() else {
        return value;
    };
    let digits = mantissa.replace('.', "");
    let Ok(units) = digits.parse::<i128>() else {
        return value;
    };
    // value = units × 10^unit_exponent
    let unit_exponent = exponent - (digits.len() as i32 - 1);
    if unit_exponent >= -scale {
        return value;
    }
    let Some(rounded) = round_unscaled(units, -unit_exponent, scale, half_even) else {
        return value;
    };
    if rounded == 0 {
        return 0.0;
    }
    let magnitude = format!("{rounded}e{}", -scale)
        .parse::<f64>()
        .unwrap_or(value.abs());
    if value < 0.0 { -magnitude } else { magnitude }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{Decimal128Array, Float64Array};
    use datafusion_common::config::ConfigOptions;

    use super::*;

    #[test]
    fn doubles_round_their_shortest_decimal_representation() {
        for (value, scale, half_up, half_even) in [
            (2.675, 2, 2.68, 2.68),
            (1.005, 2, 1.01, 1.0),
            (0.285, 2, 0.29, 0.28),
            (2.5, 0, 3.0, 2.0),
            (-2.5, 0, -3.0, -2.0),
            (1.15, 1, 1.2, 1.2),
            (123.456, -1, 120.0, 120.0),
            (25.0, -1, 30.0, 20.0),
            (1e16 + 4.0, -1, 1e16, 1e16),
            (1e308, 2, 1e308, 1e308),
            (-0.001, 2, 0.0, 0.0),
            (5e-324, 2, 0.0, 0.0),
        ] {
            assert_eq!(
                round_double(value, scale, false),
                half_up,
                "round({value}, {scale})"
            );
            assert_eq!(
                round_double(value, scale, true),
                half_even,
                "bround({value}, {scale})"
            );
        }
        assert!(round_double(f64::NAN, 1, false).is_nan());
        assert_eq!(round_double(f64::INFINITY, 2, false), f64::INFINITY);
        assert_eq!(
            round_double(f64::from(2.675_f32), 2, false) as f32,
            2.67_f32
        );
    }

    /// Scaling gives the same doubles as the digits, for numbers close to a half too.
    #[test]
    fn scaling_rounds_as_the_shortest_decimal_does() {
        let mut state = 11_u64;
        let mut random = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        let mut scaled = 0;
        for round in 0..200_000 {
            let scale = (random() % 17) as i32;
            let digits = (random() % 1_000_000_000) as f64;
            let value = match round % 4 {
                0 => f64::from_bits(random()),
                1 => digits / 10_f64.powi((random() % 12) as i32),
                // The decimals that end with a 5, and the doubles next to them.
                2 => (digits * 10.0 + 5.0) / 10_f64.powi(scale + 1),
                _ => f64::from_bits(((digits * 10.0 + 5.0) / 10_f64.powi(scale + 1)).to_bits() + 1),
            };
            let Some(rounded) = value
                .is_finite()
                .then(|| round_by_scaling(value, scale))
                .flatten()
            else {
                continue;
            };
            scaled += 1;
            for half_even in [false, true] {
                assert_eq!(
                    rounded.to_bits(),
                    round_shortest_decimal(value, scale, half_even).to_bits(),
                    "round({value:?}, {scale})"
                );
            }
        }
        assert!(scaled > 50_000, "{scaled}");
    }

    #[test]
    fn decimals_keep_a_decimal_type() -> Result<()> {
        assert_eq!(decimal_result_type(2, 1, 0), (2, 0));
        assert_eq!(decimal_result_type(4, 3, 2), (4, 2));
        assert_eq!(decimal_result_type(5, 2, -2), (4, 0));
        assert_eq!(decimal_result_type(38, 10, 4), (33, 4));
        assert_eq!(decimal_result_type(38, 0, 2), (38, 0));
        let input = Decimal128Array::from(vec![Some(25), Some(35), Some(-25), None])
            .with_precision_and_scale(2, 1)?;
        let round = |udf: SparkRound| -> Result<Vec<Option<i128>>> {
            let output = udf.invoke_with_args(ScalarFunctionArgs {
                args: vec![
                    ColumnarValue::Array(Arc::new(input.clone())),
                    ColumnarValue::Scalar(ScalarValue::Int32(Some(0))),
                ],
                arg_fields: vec![],
                number_rows: 4,
                return_field: Arc::new(Field::new("r", DataType::Decimal128(2, 0), true)),
                config_options: Arc::new(ConfigOptions::default()),
            })?;
            Ok(output
                .to_array(4)?
                .as_primitive::<Decimal128Type>()
                .iter()
                .collect())
        };
        assert_eq!(
            round(SparkRound::half_up())?,
            vec![Some(3), Some(4), Some(-3), None]
        );
        assert_eq!(
            round(SparkRound::half_even())?,
            vec![Some(2), Some(4), Some(-2), None]
        );
        Ok(())
    }

    #[test]
    fn integers_round_at_negative_scales_and_a_null_scale_gives_null() -> Result<()> {
        assert_eq!(
            [15, 25, -25, 7].map(|v| round_integer(v, -1, false)),
            [20, 30, -30, 10]
        );
        assert_eq!(
            [15, 25, -25, 7].map(|v| round_integer(v, -1, true)),
            [20, 20, -20, 10]
        );
        assert_eq!(round_integer(15, 2, false), 15);
        assert_eq!(
            round_integer(i128::from(i32::MAX), -1, false) as i32,
            -2_147_483_646
        );
        let output = SparkRound::half_up().invoke_with_args(ScalarFunctionArgs {
            args: vec![
                ColumnarValue::Array(Arc::new(Float64Array::from(vec![1.5]))),
                ColumnarValue::Scalar(ScalarValue::Int32(None)),
            ],
            arg_fields: vec![],
            number_rows: 1,
            return_field: Arc::new(Field::new("r", DataType::Float64, true)),
            config_options: Arc::new(ConfigOptions::default()),
        })?;
        assert!(output.to_array(1)?.is_null(0));
        Ok(())
    }
}
