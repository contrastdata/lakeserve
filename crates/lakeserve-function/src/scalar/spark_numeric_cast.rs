//! Spark's casts of numbers to integer and DECIMAL types where Arrow's casts differ from Spark's.
//!
//! - ANSI mode: a value that does not fit fails, with `CAST_OVERFLOW` for an integer type (NaN
//!   and the infinities included) and `NUMERIC_VALUE_OUT_OF_RANGE` for a DECIMAL, the value
//!   written as Spark writes it.
//! - `try_cast`: the same values, NULL where ANSI mode fails.
//! - Without ANSI mode, Java's casts: a DOUBLE or FLOAT saturates to INT or BIGINT (NaN is 0), and
//!   to SMALLINT and TINYINT takes the low bits of that INT; integers and the integral part of a
//!   DECIMAL wrap. A value that does not fit a DECIMAL is NULL.
//!
//! Fractions are truncated toward zero for integer types. A DOUBLE (and a FLOAT, as a DOUBLE)
//! becomes a DECIMAL from its shortest decimal representation, rounded half up, as Spark's
//! `Decimal(double)`; NaN and the infinities become NULL in every mode.

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, Int8Array, Int16Array, Int32Array, Int64Array, PrimitiveArray,
};
use arrow::compute::{CastOptions, cast_with_options};
use arrow::datatypes::{
    DataType, Decimal128Type, Decimal256Type, DecimalType, Field, Float32Type, Float64Type,
    Int8Type, Int16Type, Int32Type, Int64Type, i256,
};
use datafusion_common::{DataFusionError, Result, ScalarValue, exec_datafusion_err, exec_err};
use lakeserve_common_datafusion::type_name::spark_sql_type;

use crate::scalar::spark_cast::SparkCastMode;
use crate::scalar::spark_string_to_decimal::decimal_from_f64;

/// Whether Spark's cast of a number of type `from` to `to` differs from Arrow's: to an integer type
/// from a floating-point type, a DECIMAL or a wider integer type, to a DECIMAL from a floating-point
/// type or where the value may not fit, and to a floating-point type from a DECIMAL that Arrow does
/// not round exactly.
pub(super) fn differs(from: &DataType, to: &DataType) -> bool {
    match to {
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => {
            from.is_decimal() || integer_cast_can_overflow(from, to)
        }
        DataType::Decimal128(precision, scale) | DataType::Decimal256(precision, scale) => {
            decimal_cast_can_overflow(from, *precision, *scale)
        }
        DataType::Float32 | DataType::Float64 => decimal_float_needs_exact_rounding(from, to),
        _ => false,
    }
}

/// Arrow first rounds the unscaled coefficient and then scales the result.
fn decimal_float_needs_exact_rounding(from: &DataType, to: &DataType) -> bool {
    let (DataType::Decimal128(p, s) | DataType::Decimal256(p, s)) = from else {
        return false;
    };
    match to {
        DataType::Float64 => *s != 0 && (*p > 15 || s.unsigned_abs() > 22),
        // Arrow converts through f64 even for an unscaled integer.
        DataType::Float32 if *s == 0 => *p > 15,
        DataType::Float32 => *p > 6 || s.unsigned_abs() > 10,
        _ => false,
    }
}

/// Whether casting a number of type `from` to the integer type `to` can overflow: from any
/// floating-point type, and from a wider integer type.
fn integer_cast_can_overflow(from: &DataType, to: &DataType) -> bool {
    if !to.is_integer() {
        return false;
    }
    match from {
        DataType::Float16 | DataType::Float32 | DataType::Float64 => true,
        from if from.is_integer() => {
            from.primitive_width() > to.primitive_width()
                || from.is_unsigned_integer() != to.is_unsigned_integer()
        }
        _ => false,
    }
}

pub(super) fn decimal_cast_can_overflow(from: &DataType, precision: u8, scale: i8) -> bool {
    let integer_digits = i16::from(precision) - i16::from(scale);
    match from {
        DataType::Decimal128(from_precision, from_scale)
        | DataType::Decimal256(from_precision, from_scale) => {
            let source_integer_digits = i16::from(*from_precision) - i16::from(*from_scale);
            integer_digits < source_integer_digits
                || (integer_digits == source_integer_digits && scale < *from_scale)
        }
        DataType::Int8 | DataType::UInt8 => scale < 0 || integer_digits < 3,
        DataType::Int16 | DataType::UInt16 => scale < 0 || integer_digits < 5,
        DataType::Int32 | DataType::UInt32 => scale < 0 || integer_digits < 10,
        DataType::Int64 | DataType::UInt64 => scale < 0 || integer_digits < 20,
        _ => true,
    }
}

/// The sign, digits and decimal exponent of the first digit of Rust's `{:e}` (`-1.2345e6`).
fn shortest_digits(shortest: &str) -> (&'static str, String, i32) {
    let (mantissa, exponent) = shortest.split_once('e').unwrap_or((shortest, "0"));
    let exponent: i32 = exponent.parse().unwrap_or(0);
    let (sign, mantissa) = match mantissa.strip_prefix('-') {
        Some(m) => ("-", m),
        None => ("", mantissa),
    };
    (
        sign,
        mantissa.chars().filter(|c| *c != '.').collect(),
        exponent,
    )
}

/// Digits with the first at 10^`exponent`, in plain notation.
fn plain_digits(digits: &str, exponent: i32) -> String {
    let point = exponent + 1;
    if point <= 0 {
        format!("0.{}{digits}", "0".repeat((-point) as usize))
    } else if point as usize >= digits.len() {
        format!("{digits}{}", "0".repeat(point as usize - digits.len()))
    } else {
        format!(
            "{}.{}",
            &digits[..point as usize],
            &digits[point as usize..]
        )
    }
}

/// A double as Java's `Double.toString` writes it (a float as `Float.toString`, from its own
/// shortest digits in `shortest`): plain between 10^-3 and 10^7, else `d.dddE±n`.
fn java_number(value: f64, shortest: &str) -> String {
    if value.is_nan() {
        return "NaN".to_string();
    }
    if value.is_infinite() {
        return if value > 0.0 { "Infinity" } else { "-Infinity" }.to_string();
    }
    if value == 0.0 {
        return if value.is_sign_negative() {
            "-0.0"
        } else {
            "0.0"
        }
        .to_string();
    }
    let (sign, digits, exponent) = shortest_digits(shortest);
    if (1e-3..1e7).contains(&value.abs()) {
        let plain = plain_digits(&digits, exponent);
        if plain.contains('.') {
            format!("{sign}{plain}")
        } else {
            format!("{sign}{plain}.0")
        }
    } else {
        let (first, rest) = digits.split_at(1);
        let rest = if rest.is_empty() { "0" } else { rest };
        format!("{sign}{first}.{rest}E{exponent}")
    }
}

/// A double as Spark's messages write a `Decimal(double)`: Java's `Double.toString` read as a
/// `BigDecimal` and written plain, so `128.0` keeps its fraction and `1.0E20` loses it.
fn plain_double(value: f64) -> String {
    let java = java_number(value, &format!("{value:e}"));
    let Some((mantissa, exponent)) = java.split_once('E') else {
        return java;
    };
    let exponent: i32 = exponent.parse().unwrap_or(0);
    let (sign, mantissa) = match mantissa.strip_prefix('-') {
        Some(m) => ("-", m),
        None => ("", mantissa),
    };
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let digits = format!("{whole}{fraction}");
    // The value is `digits` × 10^-scale.
    let scale = fraction.len() as i32 - exponent;
    let plain = if scale <= 0 {
        format!("{digits}{}", "0".repeat((-scale) as usize))
    } else if scale as usize >= digits.len() {
        format!("0.{}{digits}", "0".repeat(scale as usize - digits.len()))
    } else {
        let point = digits.len() - scale as usize;
        format!("{}.{}", &digits[..point], &digits[point..])
    };
    format!("{sign}{plain}")
}

/// The value at `row` as Spark's `CAST_OVERFLOW` writes a literal of its type.
fn spark_value(array: &ArrayRef, row: usize) -> String {
    match array.data_type() {
        DataType::Float64 => {
            let v = array.as_primitive::<Float64Type>().value(row);
            let text = java_number(v, &format!("{v:e}"));
            if v.is_finite() {
                format!("{text}D")
            } else {
                text
            }
        }
        DataType::Float32 => {
            let v = array.as_primitive::<Float32Type>().value(row);
            java_number(f64::from(v), &format!("{v:e}"))
        }
        DataType::Int64 => format!("{}L", array.as_primitive::<Int64Type>().value(row)),
        DataType::Int32 => array.as_primitive::<Int32Type>().value(row).to_string(),
        DataType::Int16 => format!("{}S", array.as_primitive::<Int16Type>().value(row)),
        DataType::Int8 => format!("{}Y", array.as_primitive::<Int8Type>().value(row)),
        DataType::Decimal128(..) | DataType::Decimal256(..) => {
            format!("{}BD", plain_value(array, row))
        }
        _ => ScalarValue::try_from_array(array, row)
            .map(|v| v.to_string())
            .unwrap_or_default(),
    }
}

/// The value at `row` in plain notation, as Spark's `NUMERIC_VALUE_OUT_OF_RANGE` writes it.
fn plain_value(array: &ArrayRef, row: usize) -> String {
    match array.data_type() {
        DataType::Float64 => plain_double(array.as_primitive::<Float64Type>().value(row)),
        DataType::Float32 => {
            plain_double(f64::from(array.as_primitive::<Float32Type>().value(row)))
        }
        DataType::Decimal128(p, s) => Decimal128Type::format_decimal(
            array.as_primitive::<Decimal128Type>().value(row),
            *p,
            *s,
        ),
        DataType::Decimal256(p, s) => Decimal256Type::format_decimal(
            array.as_primitive::<Decimal256Type>().value(row),
            *p,
            *s,
        ),
        _ => ScalarValue::try_from_array(array, row)
            .map(|v| v.to_string())
            .unwrap_or_default(),
    }
}

/// The bounds of an integer type.
fn integer_bounds(to: &DataType) -> Option<(i64, i64)> {
    match to {
        DataType::Int8 => Some((i8::MIN.into(), i8::MAX.into())),
        DataType::Int16 => Some((i16::MIN.into(), i16::MAX.into())),
        DataType::Int32 => Some((i32::MIN.into(), i32::MAX.into())),
        DataType::Int64 => Some((i64::MIN, i64::MAX)),
        _ => None,
    }
}

/// Integers as an array of `to`, an integer type: each value narrowed as Java narrows a `long`.
fn narrowed(values: Vec<Option<i64>>, to: &DataType) -> ArrayRef {
    let values = values.into_iter();
    match to {
        DataType::Int8 => Arc::new(values.map(|v| v.map(|v| v as i8)).collect::<Int8Array>()),
        DataType::Int16 => Arc::new(values.map(|v| v.map(|v| v as i16)).collect::<Int16Array>()),
        DataType::Int32 => Arc::new(values.map(|v| v.map(|v| v as i32)).collect::<Int32Array>()),
        _ => Arc::new(values.collect::<Int64Array>()),
    }
}

/// A double or float cast to the integer type `to`, `None` for a value that does not fit, which
/// Spark checks as `floor(x) <= MAX && ceil(x) >= MIN` in the source's precision.
fn float_to_integer(value: f64, is_f32: bool, to: &DataType, mode: SparkCastMode) -> Option<i64> {
    let (min, max) = integer_bounds(to)?;
    if mode == SparkCastMode::Legacy {
        // Java: to int and long saturating (NaN is 0); to short and byte through int.
        return Some(match to {
            DataType::Int64 => value as i64,
            _ => i64::from(value as i32),
        });
    }
    let fits = if is_f32 {
        let v = value as f32;
        v.floor() <= max as f32 && v.ceil() >= min as f32
    } else {
        value.floor() <= max as f64 && value.ceil() >= min as f64
    };
    // Within the bounds, Rust's cast truncates toward zero, and saturates at 2^63 as Java does.
    fits.then_some(value as i64)
}

/// The integral part of the decimal at `row`, truncated toward zero, and whether it fits an
/// `i128` (else its low 128 bits, which wrap as Java's `longValue` does).
fn decimal_integral(array: &ArrayRef, row: usize) -> (i128, bool) {
    match array.data_type() {
        DataType::Decimal128(_, s) => {
            let v = array.as_primitive::<Decimal128Type>().value(row);
            let factor = 10_i128.pow(u32::from(s.unsigned_abs()));
            match (*s >= 0, v.checked_mul(factor)) {
                (true, _) => (v / factor, true),
                (false, Some(v)) => (v, true),
                (false, None) => (v.wrapping_mul(factor), false),
            }
        }
        DataType::Decimal256(_, s) => {
            let v = array.as_primitive::<Decimal256Type>().value(row);
            let factor = i256::from_i128(10).wrapping_pow(u32::from(s.unsigned_abs()));
            let v = if *s >= 0 {
                v.wrapping_div(factor)
            } else {
                v.wrapping_mul(factor)
            };
            (v.as_i128(), v.to_i128().is_some())
        }
        _ => (0, false),
    }
}

/// The cast of `input` to the integer type `to`, and the first row that does not fit.
fn to_integer(
    input: &ArrayRef,
    to: &DataType,
    mode: SparkCastMode,
) -> Result<(ArrayRef, Option<usize>)> {
    let Some((min, max)) = integer_bounds(to) else {
        return exec_err!("cannot cast a number to {to}");
    };
    let mut overflow = None;
    let mut values = Vec::with_capacity(input.len());
    for row in 0..input.len() {
        if input.is_null(row) {
            values.push(None);
            continue;
        }
        let value = match input.data_type() {
            DataType::Float64 => float_to_integer(
                input.as_primitive::<Float64Type>().value(row),
                false,
                to,
                mode,
            ),
            DataType::Float32 => float_to_integer(
                f64::from(input.as_primitive::<Float32Type>().value(row)),
                true,
                to,
                mode,
            ),
            DataType::Decimal128(..) | DataType::Decimal256(..) => {
                let (v, exact) = decimal_integral(input, row);
                match mode {
                    SparkCastMode::Legacy => Some(v as i64),
                    _ => {
                        (exact && v >= i128::from(min) && v <= i128::from(max)).then_some(v as i64)
                    }
                }
            }
            DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => {
                let v = match input.data_type() {
                    DataType::Int8 => i64::from(input.as_primitive::<Int8Type>().value(row)),
                    DataType::Int16 => i64::from(input.as_primitive::<Int16Type>().value(row)),
                    DataType::Int32 => i64::from(input.as_primitive::<Int32Type>().value(row)),
                    _ => input.as_primitive::<Int64Type>().value(row),
                };
                match mode {
                    SparkCastMode::Legacy => Some(v),
                    _ => (v >= min && v <= max).then_some(v),
                }
            }
            other => return exec_err!("cannot cast a number from {other}"),
        };
        if value.is_none() && overflow.is_none() {
            overflow = Some(row);
        }
        values.push(value);
    }
    Ok((narrowed(values, to), overflow))
}

/// Doubles and floats cast to a decimal type, and the first that does not fit; NaN and the
/// infinities are NULL.
fn floats_to_decimal<T: DecimalType>(
    input: &ArrayRef,
    precision: u8,
    scale: i8,
) -> Result<(ArrayRef, Option<usize>)> {
    let (mut text, mut digits) = (String::new(), vec![]);
    let mut overflow = None;
    let values: PrimitiveArray<T> = (0..input.len())
        .map(|row| {
            if input.is_null(row) {
                return None;
            }
            let v = match input.data_type() {
                DataType::Float32 => f64::from(input.as_primitive::<Float32Type>().value(row)),
                _ => input.as_primitive::<Float64Type>().value(row),
            };
            if !v.is_finite() {
                return None;
            }
            let value = decimal_from_f64::<T>(v, precision, scale, &mut text, &mut digits);
            if value.is_none() && overflow.is_none() {
                overflow = Some(row);
            }
            value
        })
        .collect();
    Ok((
        Arc::new(values.with_precision_and_scale(precision, scale)?),
        overflow,
    ))
}

/// For a batch with one scale, bracket division by its power of ten with
/// integer products using the ceiling of the scaled reciprocal.
struct CompactDecimalScale {
    divisor: u64,
    reciprocal: u64,
    exponent: u32,
}

impl CompactDecimalScale {
    fn new(scale: i8) -> Option<Self> {
        if scale <= 0 {
            return None;
        }
        let divisor = 10_u64.checked_pow(scale as u32)?;
        let exponent = 63 + divisor.ilog2();
        let reciprocal = (1_u128 << exponent).div_ceil(u128::from(divisor)) as u64;
        Some(Self {
            divisor,
            reciprocal,
            exponent,
        })
    }

    fn bounds(&self, magnitude: u64) -> (u64, u64, u32) {
        let leading = magnitude.leading_zeros();
        let normalized = u128::from(magnitude << leading);
        let product = normalized * u128::from(self.reciprocal);
        // The reciprocal is less than one unit above its exact value.
        // Round the lower endpoint down and the upper up to whole high words.
        let lower = ((product - normalized) >> 64) as u64;
        let upper = (product >> 64) as u64 + 1;
        (lower, upper, self.exponent + leading - 64)
    }
}

/// Round a compact decimal quotient to odd with at least two guard bits.
/// The final integer-to-float cast then rounds directly to nearest-even, even
/// when the exact quotient is just above or below a floating-point midpoint.
fn quotient_with_guard_bits(
    value: u64,
    divisor: u64,
    divisor_log2: u32,
    precision: u32,
) -> (u64, u32) {
    let shift = (precision + 2 + divisor_log2).saturating_sub(value.ilog2());
    // divisor and value fit in 64 bits, and precision is at most 53. The
    // shifted dividend needs at most 64 + 53 + 3 bits.
    let dividend = u128::from(value) << shift;
    let divisor = u128::from(divisor);
    let quotient = dividend / divisor;
    (
        (quotient as u64) | u64::from(!dividend.is_multiple_of(divisor)),
        shift,
    )
}

/// The cast of `input` to `to`, and the first row that does not fit.
pub(super) fn cast(
    input: &ArrayRef,
    to: &DataType,
    mode: SparkCastMode,
) -> Result<(ArrayRef, Option<usize>)> {
    let from_float = matches!(input.data_type(), DataType::Float32 | DataType::Float64);
    match to {
        DataType::Float64 | DataType::Float32 => {
            let DataType::Decimal128(precision, scale) = input.data_type() else {
                let text = arrow::compute::cast(input, &DataType::Utf8)?;
                return Ok((arrow::compute::cast(&text, to)?, None));
            };
            let input = input.as_primitive::<Decimal128Type>();
            if *scale == 0 {
                let output: ArrayRef = if *to == DataType::Float64 {
                    Arc::new(input.unary::<_, Float64Type>(|v| v as f64))
                } else {
                    Arc::new(input.unary::<_, Float32Type>(|v| v as f32))
                };
                return Ok((output, None));
            }
            // If both operands are exact machine floats, hardware division (or
            // multiplication for a negative scale) performs the only rounding.
            macro_rules! convert {
                ($float:ty, $arrow:ty, $max_scale:literal, $bits:ty, $fraction:literal) => {{
                    let factor = 10_i128
                        .checked_pow(u32::from(scale.unsigned_abs()))
                        .unwrap_or(0) as $float;
                    let compact = CompactDecimalScale::new(*scale);
                    input.try_unary::<_, $arrow, DataFusionError>(|v| {
                        if let Some(compact) = &compact
                            && let Ok(n) = i64::try_from(v)
                        {
                            let magnitude = n.unsigned_abs();
                            if magnitude == 0 {
                                return Ok(0.0);
                            }
                            if magnitude <= 1 << <$float>::MANTISSA_DIGITS
                                && scale.unsigned_abs() <= $max_scale
                            {
                                return Ok(n as $float / factor);
                            }
                            let (lower, upper, shift) = compact.bounds(magnitude);
                            let rounded = upper as $float;
                            let (rounded, shift) = if rounded == lower as $float {
                                (rounded, shift)
                            } else {
                                let (significand, shift) = quotient_with_guard_bits(
                                    magnitude,
                                    compact.divisor,
                                    compact.divisor.ilog2(),
                                    <$float>::MANTISSA_DIGITS,
                                );
                                (significand as $float, shift)
                            };
                            let binary_scale = <$float>::from_bits(
                                <$float>::to_bits(1.0) - ((shift as $bits) << $fraction),
                            );
                            let result = rounded * binary_scale;
                            return Ok(if n < 0 { -result } else { result });
                        }
                        let approx = v as $float;
                        if scale.unsigned_abs() <= $max_scale && approx as i128 == v {
                            Ok(if *scale >= 0 {
                                approx / factor
                            } else {
                                approx * factor
                            })
                        } else {
                            Decimal128Type::format_decimal(v, *precision, *scale)
                                .parse::<$float>()
                                .map_err(|e| DataFusionError::Internal(e.to_string()))
                        }
                    })?
                }};
            }
            let output: ArrayRef = if *to == DataType::Float64 {
                Arc::new(convert!(f64, Float64Type, 22, u64, 52))
            } else {
                Arc::new(convert!(f32, Float32Type, 10, u32, 23))
            };
            Ok((output, None))
        }
        DataType::Decimal128(p, s) if from_float => {
            floats_to_decimal::<Decimal128Type>(input, *p, *s)
        }
        DataType::Decimal256(p, s) if from_float => {
            floats_to_decimal::<Decimal256Type>(input, *p, *s)
        }
        DataType::Decimal128(..) | DataType::Decimal256(..) => {
            // Integers and decimals: Arrow's cast, which rounds half up, NULL where a value does
            // not fit.
            let options = CastOptions {
                safe: true,
                ..Default::default()
            };
            let output = cast_with_options(input, to, &options)?;
            let overflow = (output.null_count() > input.null_count())
                .then(|| (0..input.len()).find(|&i| input.is_valid(i) && output.is_null(i)))
                .flatten();
            Ok((output, overflow))
        }
        _ => to_integer(input, to, mode),
    }
}

/// Spark's error for the value in `row` of `input` that does not fit the type of `to`.
pub(super) fn overflow_error(
    input: &ArrayRef,
    row: usize,
    from: &Field,
    to: &Field,
) -> DataFusionError {
    let float = match input.data_type() {
        DataType::Float32 => f64::from(input.as_primitive::<Float32Type>().value(row)),
        DataType::Float64 => input.as_primitive::<Float64Type>().value(row),
        _ => 0.0,
    };
    let (from_type, to_type) = (spark_sql_type(from), spark_sql_type(to));
    match to.data_type() {
        DataType::Decimal128(p, s) | DataType::Decimal256(p, s) => exec_datafusion_err!(
            "[NUMERIC_VALUE_OUT_OF_RANGE.WITH_SUGGESTION]  {} cannot be represented as Decimal({p}, {s}). If necessary set \"spark.sql.ansi.enabled\" to \"false\" to bypass this error, and return NULL instead.",
            plain_value(input, row)
        ),
        DataType::Timestamp(..) if !float.is_finite() => exec_datafusion_err!(
            "[CAST_INVALID_INPUT] The value {} of the type \"{from_type}\" cannot be cast to \"{to_type}\" because it is malformed. Correct the value as per the syntax, or change its target type. Use `try_cast` to tolerate malformed input and return NULL instead.",
            spark_value(input, row)
        ),
        _ => exec_datafusion_err!(
            "[CAST_OVERFLOW] The value {} of the type \"{from_type}\" cannot be cast to \"{to_type}\" due to an overflow. Use `try_cast` to tolerate overflow and return NULL instead.",
            spark_value(input, row)
        ),
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::{Decimal128Array, Float32Array, Float64Array};

    use super::*;

    fn written(array: &ArrayRef) -> Vec<String> {
        (0..array.len()).map(|i| spark_value(array, i)).collect()
    }

    fn ints(array: &ArrayRef) -> Result<Vec<Option<i64>>> {
        let array = arrow::compute::cast(array, &DataType::Int64)?;
        Ok(array.as_primitive::<Int64Type>().iter().collect())
    }

    #[test]
    fn writes_values_as_spark() -> Result<()> {
        let doubles: ArrayRef = Arc::new(Float64Array::from(vec![
            f64::NAN,
            1e10,
            f64::INFINITY,
            123456.7,
            12345678.9,
            -1e300,
            100.0,
            0.001,
            1e-5,
            2147483648.0,
        ]));
        assert_eq!(
            written(&doubles),
            [
                "NaN",
                "1.0E10D",
                "Infinity",
                "123456.7D",
                "1.23456789E7D",
                "-1.0E300D",
                "100.0D",
                "0.001D",
                "1.0E-5D",
                "2.147483648E9D"
            ]
        );
        let floats: ArrayRef = Arc::new(Float32Array::from(vec![1e10_f32, 3e9, f32::NAN]));
        assert_eq!(written(&floats), ["1.0E10", "3.0E9", "NaN"]);
        let longs: ArrayRef = Arc::new(Int64Array::from(vec![3_000_000_000]));
        assert_eq!(written(&longs), ["3000000000L"]);
        let decimals: ArrayRef = Arc::new(
            Decimal128Array::from(vec![30_000_000_007_i128]).with_precision_and_scale(11, 1)?,
        );
        assert_eq!(written(&decimals), ["3000000000.7BD"]);
        assert_eq!(plain_double(1e20), "100000000000000000000");
        assert_eq!(plain_double(99999999.995), "99999999.995");
        assert_eq!(plain_double(128.0), "128.0");
        assert_eq!(plain_double(-129.0), "-129.0");
        assert_eq!(plain_double(1e-5), "0.000010");
        Ok(())
    }

    // The answers of Spark 4.1.
    #[test]
    fn casts_to_integers_as_spark() -> Result<()> {
        let doubles: ArrayRef = Arc::new(Float64Array::from(vec![
            f64::NAN,
            1e10,
            -1e10,
            1.5,
            -1.5,
            9.3e18,
            2147483647.9,
        ]));
        let (legacy, _) = cast(&doubles, &DataType::Int32, SparkCastMode::Legacy)?;
        assert_eq!(
            ints(&legacy)?,
            [
                Some(0),
                Some(2_147_483_647),
                Some(-2_147_483_648),
                Some(1),
                Some(-1),
                Some(2_147_483_647),
                Some(2_147_483_647)
            ]
        );
        let (legacy, _) = cast(&doubles, &DataType::Int16, SparkCastMode::Legacy)?;
        assert_eq!(ints(&legacy)?[2], Some(0));
        let (strict, overflow) = cast(&doubles, &DataType::Int32, SparkCastMode::Null)?;
        assert_eq!(overflow, Some(0));
        assert_eq!(
            ints(&strict)?,
            [
                None,
                None,
                None,
                Some(1),
                Some(-1),
                None,
                Some(2_147_483_647)
            ]
        );
        let (bigint, _) = cast(&doubles, &DataType::Int64, SparkCastMode::Legacy)?;
        assert_eq!(ints(&bigint)?[5], Some(i64::MAX));

        let longs: ArrayRef = Arc::new(Int64Array::from(vec![123_456_789_012, 300]));
        let (wrapped, _) = cast(&longs, &DataType::Int32, SparkCastMode::Legacy)?;
        assert_eq!(ints(&wrapped)?, [Some(-1_097_262_572), Some(300)]);
        let (wrapped, _) = cast(&longs, &DataType::Int8, SparkCastMode::Legacy)?;
        assert_eq!(ints(&wrapped)?[1], Some(44));

        let decimals: ArrayRef = Arc::new(
            Decimal128Array::from(vec![30_000_000_007_i128, -21_474_836_489, 1279])
                .with_precision_and_scale(11, 1)?,
        );
        let (wrapped, _) = cast(&decimals, &DataType::Int32, SparkCastMode::Legacy)?;
        assert_eq!(
            ints(&wrapped)?,
            [Some(-1_294_967_296), Some(-2_147_483_648), Some(127)]
        );
        let (strict, overflow) = cast(&decimals, &DataType::Int8, SparkCastMode::Fail)?;
        assert_eq!(overflow, Some(0));
        assert_eq!(ints(&strict)?[2], Some(127));
        Ok(())
    }

    #[test]
    fn decimal_float_rounding_at_binary_boundaries() -> Result<()> {
        let mut values = vec![
            0,
            i128::from(i64::MIN),
            i128::from(i64::MAX),
            12345678998765433,
        ];
        for bit in 0..126 {
            for offset in -2..=2 {
                let value = (1_i128 << bit) + offset;
                values.extend([value, -value]);
            }
        }
        for scale in 0..=38 {
            let mut values = values.clone();
            // A midpoint times the divisor, and its immediate decimal neighbours,
            // exercise the reciprocal bounds when the final rounding bit is tied.
            for precision in [f32::MANTISSA_DIGITS, f64::MANTISSA_DIGITS] {
                let midpoint = (1_i64 << precision) + 1;
                if let Some(center) = 10_i64
                    .checked_pow(scale as u32)
                    .and_then(|divisor| midpoint.checked_mul(divisor))
                {
                    for offset in -1..=1 {
                        let value = i128::from(center) + offset;
                        values.extend([value, -value]);
                    }
                }
            }
            let decimals: ArrayRef = Arc::new(
                Decimal128Array::from(values.clone()).with_precision_and_scale(38, scale)?,
            );
            let (single, _) = cast(&decimals, &DataType::Float32, SparkCastMode::Fail)?;
            let (double, _) = cast(&decimals, &DataType::Float64, SparkCastMode::Fail)?;
            for (i, v) in values.iter().enumerate() {
                let text = format!("{v}e-{scale}");
                assert_eq!(
                    Some(single.as_primitive::<Float32Type>().value(i).to_bits()),
                    text.parse::<f32>().ok().map(f32::to_bits),
                    "{text}"
                );
                assert_eq!(
                    Some(double.as_primitive::<Float64Type>().value(i).to_bits()),
                    text.parse::<f64>().ok().map(f64::to_bits),
                    "{text}"
                );
            }
        }
        Ok(())
    }

    #[test]
    fn casts_doubles_to_decimals_as_spark() -> Result<()> {
        let doubles: ArrayRef =
            Arc::new(Float64Array::from(vec![1.005, f64::NAN, 1e20, 0.1 + 0.2]));
        let (out, overflow) = cast(&doubles, &DataType::Decimal128(10, 2), SparkCastMode::Fail)?;
        let out = out.as_primitive::<Decimal128Type>();
        assert_eq!(out.value(0), 101);
        assert!(out.is_null(1));
        assert_eq!(overflow, Some(2));
        assert_eq!(out.value(3), 30);
        let floats: ArrayRef = Arc::new(Float32Array::from(vec![1.1_f32]));
        let (out, _) = cast(&floats, &DataType::Decimal128(38, 18), SparkCastMode::Fail)?;
        assert_eq!(
            out.as_primitive::<Decimal128Type>().value(0),
            1_100_000_023_841_858_000
        );
        Ok(())
    }
}
