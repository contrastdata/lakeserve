//! Spark's cast of a string to DECIMAL: the string is read as Java's `BigDecimal` reads it, after
//! trimming characters up to the space, so `1.5E2` and `.5` are numbers. The value is rounded
//! half up to the target scale. A malformed string or a value that does not fit is an error, or
//! NULL for `try_cast` and without ANSI mode.
//! <https://github.com/apache/spark/blob/v4.1.0/sql/api/src/main/scala/org/apache/spark/sql/types/Decimal.scala>

use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, PrimitiveArray};
use datafusion::arrow::datatypes::{
    ArrowNativeType, ArrowNativeTypeOp, DataType, Decimal128Type, Decimal256Type, DecimalType,
};
use datafusion_common::cast::{as_large_string_array, as_string_array, as_string_view_array};
use datafusion_common::{Result, ScalarValue, exec_datafusion_err, exec_err, plan_err};
use datafusion_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility};

/// `spark_string_to_decimal(value, NULL of the target type, fail_on_error)`.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkStringToDecimal {
    signature: Signature,
}

impl Default for SparkStringToDecimal {
    fn default() -> Self {
        Self::new()
    }
}

impl SparkStringToDecimal {
    pub fn new() -> Self {
        Self {
            signature: Signature::any(3, Volatility::Immutable),
        }
    }
}

/// A number as `digits` × 10^`exponent`, the digits without leading zeros.
struct Number {
    negative: bool,
    exponent: i64,
}

/// The first code point of each run of ten decimal digits (general category `Nd`) of Unicode 15,
/// which Java 21's `Character.digit` reads.
const DIGIT_ZEROS: [u32; 68] = [
    0x30, 0x660, 0x6F0, 0x7C0, 0x966, 0x9E6, 0xA66, 0xAE6, 0xB66, 0xBE6, 0xC66, 0xCE6, 0xD66,
    0xDE6, 0xE50, 0xED0, 0xF20, 0x1040, 0x1090, 0x17E0, 0x1810, 0x1946, 0x19D0, 0x1A80, 0x1A90,
    0x1B50, 0x1BB0, 0x1C40, 0x1C50, 0xA620, 0xA8D0, 0xA900, 0xA9D0, 0xA9F0, 0xAA50, 0xABF0, 0xFF10,
    0x104A0, 0x10D30, 0x11066, 0x110F0, 0x11136, 0x111D0, 0x112F0, 0x11450, 0x114D0, 0x11650,
    0x116C0, 0x11730, 0x118E0, 0x11950, 0x11C50, 0x11D50, 0x11DA0, 0x11F50, 0x16A60, 0x16AC0,
    0x16B50, 0x1D7CE, 0x1D7D8, 0x1D7E2, 0x1D7EC, 0x1D7F6, 0x1E140, 0x1E2F0, 0x1E4F0, 0x1E950,
    0x1FBF0,
];

/// The value of a decimal digit in any script, as Java's `Character.digit(c, 10)`.
fn digit(c: char) -> Option<u8> {
    if c.is_ascii() {
        return c.is_ascii_digit().then(|| c as u8 - b'0');
    }
    let c = u32::from(c);
    let zero = DIGIT_ZEROS[DIGIT_ZEROS.partition_point(|&z| z <= c).checked_sub(1)?];
    (c - zero < 10).then(|| (c - zero) as u8)
}

/// Reads `value` as `BigDecimal(value.trim())` does, the significant digits into `digits`.
fn parse(value: &str, digits: &mut Vec<u8>) -> Option<Number> {
    digits.clear();
    let mut chars = value.trim_matches(|c: char| c <= ' ').chars().peekable();
    let negative = matches!(chars.peek()?, '-' | '+') && chars.next() == Some('-');
    let (mut seen_digit, mut seen_point, mut fraction_digits) = (false, false, 0_i64);
    let mut exponent_follows = false;
    for c in chars.by_ref() {
        match c {
            '.' if !seen_point => seen_point = true,
            'e' | 'E' => {
                exponent_follows = true;
                break;
            }
            c => {
                let d = digit(c)?;
                seen_digit = true;
                if seen_point {
                    fraction_digits += 1;
                }
                if d != 0 || !digits.is_empty() {
                    digits.push(d);
                }
            }
        }
    }
    if !seen_digit {
        return None;
    }
    let mut exponent = 0_i64;
    if exponent_follows {
        let negative_exponent = matches!(chars.peek()?, '-' | '+') && chars.next() == Some('-');
        chars.peek()?;
        for c in chars {
            exponent = exponent * 10 + i64::from(digit(c)?);
            if exponent > i64::from(i32::MAX) {
                return None;
            }
        }
        if negative_exponent {
            exponent = -exponent;
        }
    }
    Some(Number {
        negative,
        exponent: exponent - fraction_digits,
    })
}

/// The unscaled value of `number` at `scale`, rounded half up, or `None` if it needs more than
/// `precision` digits.
fn to_unscaled<T: DecimalType>(
    number: &Number,
    digits: &[u8],
    precision: u8,
    scale: i8,
) -> Option<T::Native> {
    let ten = T::Native::usize_as(10);
    let precision = i64::from(precision);
    let shift = number.exponent + i64::from(scale);
    let (kept, round_up, zeros) = if shift >= 0 {
        if !digits.is_empty() && digits.len() as i64 + shift > precision {
            return None;
        }
        (digits, false, if digits.is_empty() { 0 } else { shift })
    } else {
        let dropped = shift.unsigned_abs();
        if dropped > digits.len() as u64 {
            (&digits[..0], false, 0)
        } else {
            let keep = digits.len() - dropped as usize;
            if keep as i64 > precision {
                return None;
            }
            (&digits[..keep], digits[keep] >= 5, 0)
        }
    };
    if round_up && kept.len() as i64 == precision && kept.iter().all(|&d| d == 9) {
        return None;
    }
    let mut value = kept.iter().fold(T::Native::usize_as(0), |v, &d| {
        v.mul_wrapping(ten)
            .add_wrapping(T::Native::usize_as(d as usize))
    });
    if round_up {
        value = value.add_wrapping(T::Native::usize_as(1));
    }
    if zeros > 0 {
        value = value.mul_wrapping(ten.pow_wrapping(zeros as u32));
    }
    Some(if number.negative {
        value.neg_wrapping()
    } else {
        value
    })
}

/// A double as Spark's `Decimal(double)` takes it: by its shortest decimal representation, as
/// Java's `Double.toString` writes it, rounded half up to `scale`. `None` for NaN, the infinities
/// and values that need more than `precision` digits. `text` and `digits` are scratch space.
pub(crate) fn decimal_from_f64<T: DecimalType>(
    value: f64,
    precision: u8,
    scale: i8,
    text: &mut String,
    digits: &mut Vec<u8>,
) -> Option<T::Native> {
    use std::fmt::Write;
    if !value.is_finite() {
        return None;
    }
    text.clear();
    write!(text, "{value:e}").ok()?;
    let number = parse(text, digits)?;
    to_unscaled::<T>(&number, digits, precision, scale)
}

/// The most digits of Spark's DECIMAL.
const MAX_PRECISION: i64 = 38;

fn convert<'a, T: DecimalType>(
    values: impl Iterator<Item = Option<&'a str>>,
    precision: u8,
    scale: i8,
    fail_on_error: bool,
) -> Result<ArrayRef> {
    let mut digits = Vec::new();
    let out = values
        .map(|value| {
            let Some(value) = value else {
                return Ok(None);
            };
            let Some(number) = parse(value, &mut digits) else {
                if fail_on_error {
                    let sql_value = value.replace('\\', "\\\\").replace('\'', "\\'");
                    return Err(exec_datafusion_err!(
                        "[CAST_INVALID_INPUT] The value '{sql_value}' of the type \"STRING\" cannot be cast to \"DECIMAL({precision},{scale})\" because it is malformed. Correct the value as per the syntax, or change its target type. Use `try_cast` to tolerate malformed input and return NULL instead."
                    ));
                }
                return Ok(None);
            };
            // As Spark, a value with more integral digits than any DECIMAL holds fails before
            // it is rounded.
            if !digits.is_empty() && digits.len() as i64 + number.exponent > MAX_PRECISION {
                if fail_on_error {
                    return Err(exec_datafusion_err!(
                        "[NUMERIC_OUT_OF_SUPPORTED_RANGE] The value {value} cannot be interpreted as a numeric since it has more than {MAX_PRECISION} digits."
                    ));
                }
                return Ok(None);
            }
            match to_unscaled::<T>(&number, &digits, precision, scale) {
                Some(v) => Ok(Some(v)),
                None if fail_on_error => Err(exec_datafusion_err!(
                    "[NUMERIC_VALUE_OUT_OF_RANGE.WITH_SUGGESTION] {} cannot be represented as Decimal({precision}, {scale}). If necessary set \"spark.sql.ansi.enabled\" to \"false\" to bypass this error, and return NULL instead.",
                    value.trim_matches(|c: char| c <= ' ')
                )),
                None => Ok(None),
            }
        })
        .collect::<Result<PrimitiveArray<T>>>()?;
    Ok(Arc::new(out.with_precision_and_scale(precision, scale)?))
}

pub(super) fn convert_strings<T: DecimalType>(
    array: &ArrayRef,
    precision: u8,
    scale: i8,
    fail_on_error: bool,
) -> Result<ArrayRef> {
    match array.data_type() {
        DataType::Utf8 => convert::<T>(
            as_string_array(array)?.iter(),
            precision,
            scale,
            fail_on_error,
        ),
        DataType::LargeUtf8 => convert::<T>(
            as_large_string_array(array)?.iter(),
            precision,
            scale,
            fail_on_error,
        ),
        DataType::Utf8View => convert::<T>(
            as_string_view_array(array)?.iter(),
            precision,
            scale,
            fail_on_error,
        ),
        other => exec_err!("spark_string_to_decimal: expected a string, got {other}"),
    }
}

impl ScalarUDFImpl for SparkStringToDecimal {
    fn name(&self) -> &str {
        "spark_string_to_decimal"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        match arg_types {
            [
                _,
                to @ (DataType::Decimal128(..) | DataType::Decimal256(..)),
                _,
            ] => Ok(to.clone()),
            _ => plan_err!(
                "spark_string_to_decimal takes a string, a NULL of the target DECIMAL type and whether to fail on error"
            ),
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [
            value,
            _,
            ColumnarValue::Scalar(ScalarValue::Boolean(Some(fail_on_error))),
        ] = args.args.as_slice()
        else {
            return exec_err!(
                "spark_string_to_decimal: whether to fail on error must be a constant"
            );
        };
        let is_scalar = matches!(value, ColumnarValue::Scalar(_));
        let array = value.to_array(if is_scalar { 1 } else { args.number_rows })?;
        let out = match args.return_field.data_type() {
            DataType::Decimal128(p, s) => {
                convert_strings::<Decimal128Type>(&array, *p, *s, *fail_on_error)?
            }
            DataType::Decimal256(p, s) => {
                convert_strings::<Decimal256Type>(&array, *p, *s, *fail_on_error)?
            }
            other => return exec_err!("spark_string_to_decimal: cannot return {other}"),
        };
        if is_scalar {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(&out, 0)?))
        } else {
            Ok(ColumnarValue::Array(out))
        }
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{AsArray, StringArray};

    use super::*;

    fn cast(values: &[&str], precision: u8, scale: i8, fail: bool) -> Result<Vec<Option<String>>> {
        let array: ArrayRef = Arc::new(StringArray::from(values.to_vec()));
        let out = convert_strings::<Decimal128Type>(&array, precision, scale, fail)?;
        let out = out.as_primitive::<Decimal128Type>();
        Ok((0..out.len())
            .map(|i| out.is_valid(i).then(|| out.value_as_string(i)))
            .collect())
    }

    fn one(value: &str, precision: u8, scale: i8) -> Option<String> {
        cast(&[value], precision, scale, false).ok()?.remove(0)
    }

    // The answers of Spark 4.1.
    #[test]
    fn reads_as_spark() {
        for (value, precision, scale, expected) in [
            ("0E-10", 38, 10, Some("0.0000000000")),
            ("1.5E2", 10, 2, Some("150.00")),
            ("-2.5e-1", 5, 3, Some("-0.250")),
            ("1E+3", 10, 0, Some("1000")),
            (".5e1", 10, 2, Some("5.00")),
            ("1e5", 10, 0, Some("100000")),
            (
                "12345678901234567890e5",
                38,
                0,
                Some("1234567890123456789000000"),
            ),
            ("1e-2", 5, 2, Some("0.01")),
            ("1.5e-3", 5, 2, Some("0.00")),
            ("1.255", 4, 2, Some("1.26")),
            ("-1.255", 4, 2, Some("-1.26")),
            (" 1.5 ", 4, 2, Some("1.50")),
            ("\t+7\n", 4, 2, Some("7.00")),
            ("1.", 4, 2, Some("1.00")),
            ("-0.004", 4, 2, Some("0.00")),
            ("0.005", 4, 2, Some("0.01")),
            ("00012.50", 4, 2, Some("12.50")),
            ("9.994", 3, 2, Some("9.99")),
            ("9.995", 3, 2, None),
            ("123.456", 5, 2, Some("123.46")),
            ("1234.5", 5, 2, None),
            ("1e40", 38, 0, None),
            ("1.2.3", 10, 2, None),
            ("E5", 10, 2, None),
            ("1e", 10, 2, None),
            ("1e+", 10, 2, None),
            (".", 10, 2, None),
            ("", 10, 2, None),
            ("abc", 10, 2, None),
            ("1 2", 10, 2, None),
            ("--1", 10, 2, None),
            ("1e99999999999", 10, 2, None),
            ("1e-99999", 10, 2, Some("0.00")),
            ("0e99999", 10, 2, Some("0.00")),
            ("10e37", 38, 0, None),
            ("\u{0661}\u{0662}", 10, 2, Some("12.00")),
            ("\u{FF11}\u{FF12}", 5, 0, Some("12")),
            ("\u{0663}.\u{0665}e\u{0661}", 5, 1, Some("35.0")),
            ("\u{1D7CE}\u{1D7E3}", 5, 0, Some("1")),
            ("\u{0BEF}", 5, 0, Some("9")),
            ("\u{0BF0}", 5, 0, None),
            ("1\u{00A0}", 5, 0, None),
        ] {
            assert_eq!(
                one(value, precision, scale).as_deref(),
                expected,
                "{value:?}"
            );
        }
    }

    #[test]
    fn takes_doubles_as_spark() {
        let decimal = |v: f64, precision: u8, scale: i8| {
            decimal_from_f64::<Decimal128Type>(v, precision, scale, &mut String::new(), &mut vec![])
        };
        assert_eq!(decimal(1e26, 38, 10), Some(10_i128.pow(36)));
        assert_eq!(decimal(-1e26, 38, 10), Some(-(10_i128.pow(36))));
        assert_eq!(decimal(0.1 + 0.2, 10, 2), Some(30));
        assert_eq!(decimal(1.005, 10, 2), Some(101));
        assert_eq!(decimal(-2.5, 10, 0), Some(-3));
        assert_eq!(decimal(123.456, 5, 2), Some(12346));
        assert_eq!(decimal(1234.5, 5, 2), None);
        assert_eq!(decimal(f64::NAN, 5, 2), None);
        assert_eq!(decimal(5e-324, 5, 2), Some(0));
    }

    #[test]
    fn fails_as_ansi_spark() -> Result<()> {
        let fails = |value: &str, precision: u8, scale: i8, class: &str| matches!(cast(&[value], precision, scale, true), Err(e) if e.to_string().contains(class));
        assert!(fails("1.2.3", 10, 2, "[CAST_INVALID_INPUT]"));
        assert!(fails("1234.5", 5, 2, "[NUMERIC_VALUE_OUT_OF_RANGE"));
        assert!(fails("1e40", 38, 0, "[NUMERIC_OUT_OF_SUPPORTED_RANGE]"));
        assert_eq!(cast(&["7"], 5, 2, true)?, vec![Some("7.00".to_string())]);
        Ok(())
    }
}
