//! Spark's casts of strings to numbers and BOOLEAN. They take other strings than Arrow's do: `4d` is
//! a number, `on` is not a BOOLEAN.
//! <https://github.com/apache/spark/blob/v4.1.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/Cast.scala>

use std::str::FromStr;
use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayAccessor, ArrayIter, ArrayRef, AsArray, BooleanArray, NullBufferBuilder,
    PrimitiveArray,
};
use datafusion::arrow::compute::{CastOptions, cast_with_options};
use datafusion::arrow::datatypes::{
    ArrowNativeTypeOp, ArrowPrimitiveType, DataType, Field, FieldRef, Float32Type, Float64Type,
    Int8Type, Int16Type, Int32Type, Int64Type,
};
use datafusion::physical_expr::{PhysicalExpr, ScalarFunctionExpr};
use datafusion_common::{DataFusionError, Result, exec_datafusion_err, internal_err};
use datafusion_expr::{
    ColumnarValue, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use lakeserve_common::utils::string::spark_trim_all;
use num::Float;

use crate::error::{invalid_arg_count_exec_err, unsupported_data_type_exec_err};
use crate::functions_utils::make_scalar_function;
use crate::scalar::spark_cast_mode::SparkCastMode;

/// The types that [`SparkStringCast`] casts to, with the end of the function's name and Spark's name
/// for each.
const TARGETS: [(DataType, &str, &str); 7] = [
    (DataType::Boolean, "boolean", "BOOLEAN"),
    (DataType::Int8, "int8", "TINYINT"),
    (DataType::Int16, "int16", "SMALLINT"),
    (DataType::Int32, "int32", "INT"),
    (DataType::Int64, "int64", "BIGINT"),
    (DataType::Float32, "float32", "FLOAT"),
    (DataType::Float64, "float64", "DOUBLE"),
];

/// The modes of [`SparkStringCast`], with the start of the function's name for each.
const MODES: [(SparkCastMode, &str); 3] = [
    (SparkCastMode::Legacy, "spark_cast_string_to_"),
    (SparkCastMode::Fail, "spark_ansi_cast_string_to_"),
    (SparkCastMode::Null, "spark_try_cast_string_to_"),
];

/// The cast of a string to one type in one mode. Its name tells both, so that the name is all it
/// takes to send the function to a worker.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkStringCast {
    signature: Signature,
    target: DataType,
    mode: SparkCastMode,
    name: String,
}

impl SparkStringCast {
    /// The cast to `target` in `mode`, if it is a type of [`TARGETS`].
    pub fn try_new(target: &DataType, mode: SparkCastMode) -> Option<Self> {
        let is_target = |(data_type, ..): &&(DataType, &str, &str)| data_type == target;
        let (_, suffix, _) = TARGETS.iter().find(is_target)?;
        Some(Self::of(target.clone(), suffix, mode))
    }

    pub fn from_name(name: &str) -> Option<Self> {
        MODES.into_iter().find_map(|(mode, prefix)| {
            let suffix = name.strip_prefix(prefix)?;
            let mut targets = TARGETS.into_iter();
            let (target, ..) = targets.find(|(_, name, _)| *name == suffix)?;
            Some(Self::of(target, suffix, mode))
        })
    }

    /// The cast to INT without ANSI mode.
    pub fn int32() -> Self {
        Self::of(DataType::Int32, "int32", SparkCastMode::Legacy)
    }

    /// The cast to DOUBLE without ANSI mode.
    pub fn float64() -> Self {
        Self::of(DataType::Float64, "float64", SparkCastMode::Legacy)
    }

    /// The string that `expr` casts, if it is a call of this function.
    pub fn input_of(expr: &Expr) -> Option<&Expr> {
        match expr {
            Expr::ScalarFunction(call) if call.func.inner().is::<Self>() => call.args.first(),
            _ => None,
        }
    }

    /// [`Self::input_of`] for a physical expression.
    pub fn physical_input_of(expr: &Arc<dyn PhysicalExpr>) -> Option<&Arc<dyn PhysicalExpr>> {
        ScalarFunctionExpr::try_downcast_func::<Self>(expr.as_ref())?
            .args()
            .first()
    }

    fn of(target: DataType, suffix: &str, mode: SparkCastMode) -> Self {
        let prefix = MODES.into_iter().find(|(other, _)| *other == mode);
        let prefix = prefix.map_or("", |(_, prefix)| prefix);
        Self {
            signature: Signature::uniform(
                1,
                vec![DataType::Utf8, DataType::LargeUtf8, DataType::Utf8View],
                Volatility::Immutable,
            ),
            target,
            mode,
            name: format!("{prefix}{suffix}"),
        }
    }
}

impl ScalarUDFImpl for SparkStringCast {
    fn name(&self) -> &str {
        &self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(self.target.clone())
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let nullable = self.mode != SparkCastMode::Fail
            || args.arg_fields.iter().any(|field| field.is_nullable());
        Ok(Arc::new(Field::new(
            &self.name,
            self.target.clone(),
            nullable,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let (name, target, mode) = (self.name.clone(), self.target.clone(), self.mode);
        make_scalar_function(
            move |args| match args {
                [array] => cast_strings(array, &name, &target, mode),
                _ => Err(invalid_arg_count_exec_err(&name, (1, 1), args.len())),
            },
            vec![],
        )(&args.args)
    }
}

/// Casts strings to a type of [`TARGETS`] for the function `name`.
pub(super) fn cast_strings(
    array: &ArrayRef,
    name: &str,
    target: &DataType,
    mode: SparkCastMode,
) -> Result<ArrayRef> {
    match array.data_type() {
        DataType::Utf8 => cast_all(array.as_string::<i32>(), target, mode),
        DataType::LargeUtf8 => cast_all(array.as_string::<i64>(), target, mode),
        DataType::Utf8View => cast_all(array.as_string_view(), target, mode),
        other => Err(unsupported_data_type_exec_err(name, "STRING", other)),
    }
}

fn cast_all<'a>(
    strings: impl ArrayAccessor<Item = &'a str> + Copy,
    target: &DataType,
    mode: SparkCastMode,
) -> Result<ArrayRef> {
    let output = parse_all(strings, target, mode)?;
    if mode == SparkCastMode::Fail
        && output.null_count() > strings.null_count()
        && let Some(row) =
            (0..strings.len()).find(|&row| strings.is_valid(row) && output.is_null(row))
    {
        let mut targets = TARGETS.into_iter();
        let name = targets.find_map(|(data_type, _, name)| (data_type == *target).then_some(name));
        return Err(invalid_input(strings.value(row), name.unwrap_or_default()));
    }
    Ok(output)
}

/// Spark's error for a string that ANSI mode does not cast to its type `target`.
pub(crate) fn invalid_input(value: &str, target: &str) -> DataFusionError {
    let value = value.replace('\\', "\\\\").replace('\'', "\\'");
    exec_datafusion_err!(
        "[CAST_INVALID_INPUT] The value '{value}' of the type \"STRING\" cannot be cast to \"{target}\" because it is malformed. Correct the value as per the syntax, or change its target type. Use `try_cast` to tolerate malformed input and return NULL instead."
    )
}

fn parse_all<'a>(
    strings: impl ArrayAccessor<Item = &'a str>,
    target: &DataType,
    mode: SparkCastMode,
) -> Result<ArrayRef> {
    // Only without ANSI mode does an integer lose its fraction, for `try_cast` too.
    let fraction = mode == SparkCastMode::Legacy;
    Ok(match target {
        DataType::Boolean => Arc::new(
            ArrayIter::new(strings)
                .map(|value| value.and_then(parse_boolean))
                .collect::<BooleanArray>(),
        ),
        DataType::Int8 => numbers::<Int8Type>(strings, |_, value| parse_integer(value, fraction)),
        DataType::Int16 => numbers::<Int16Type>(strings, |_, value| parse_integer(value, fraction)),
        DataType::Int32 => numbers::<Int32Type>(strings, |_, value| parse_integer(value, fraction)),
        DataType::Int64 => numbers::<Int64Type>(strings, |_, value| parse_integer(value, fraction)),
        DataType::Float32 => floats::<Float32Type>(strings)?,
        DataType::Float64 => floats::<Float64Type>(strings)?,
        other => return internal_err!("no cast from STRING to {other}"),
    })
}

/// The numbers that `parse` makes of each row's string. A range of rows, whose length is known,
/// collects faster than an iterator over the strings.
fn numbers<'a, T: ArrowPrimitiveType>(
    strings: impl ArrayAccessor<Item = &'a str>,
    parse: impl Fn(usize, &str) -> Option<T::Native>,
) -> ArrayRef {
    let mut nulls = NullBufferBuilder::new(strings.len());
    let values = (0..strings.len()).map(|row| {
        let number = if strings.is_valid(row) {
            parse(row, strings.value(row))
        } else {
            None
        };
        nulls.append(number.is_some());
        number.unwrap_or_default()
    });
    let values = values.collect::<Vec<_>>();
    Arc::new(PrimitiveArray::<T>::new(values.into(), nulls.finish()))
}

/// Arrow's cast is faster than a loop over [`parse_float`] and gives the same numbers, but it
/// refuses some strings that Spark takes, and keeps the sign of a NaN, which does not count.
fn floats<'a, T>(strings: impl ArrayAccessor<Item = &'a str>) -> Result<ArrayRef>
where
    T: ArrowPrimitiveType<Native: Float + FromStr>,
{
    let options = CastOptions {
        safe: true,
        ..Default::default()
    };
    let array = cast_with_options(&strings, &T::DATA_TYPE, &options)?;
    let cast = array.as_primitive::<T>();
    // Without an early exit, which would keep the compiler from using SIMD.
    let any_nan = cast.values().iter().fold(false, |any, v| any | v.is_nan());
    if cast.null_count() == strings.null_count() && !any_nan {
        return Ok(array);
    }
    Ok(numbers::<T>(strings, |row, value| {
        let number = if cast.is_valid(row) {
            cast.value(row)
        } else {
            parse_float(value)?
        };
        Some(if number.is_nan() {
            T::Native::nan()
        } else {
            number
        })
    }))
}

/// The integer in `value`, without the digits that follow a decimal point if it may have a
/// `fraction`.
fn parse_integer<T>(value: &str, fraction: bool) -> Option<T>
where
    T: ArrowNativeTypeOp + Into<i64> + TryFrom<i64>,
{
    let (negative, digits) = match spark_trim_all(value).as_bytes() {
        [b'-', digits @ ..] => (true, digits),
        [b'+', digits @ ..] | digits => (false, digits),
    };
    if digits.is_empty() {
        return None;
    }
    let most = T::MAX_TOTAL_ORDER.into().unsigned_abs();
    let mut result = 0_u64;
    for (index, byte) in digits.iter().enumerate() {
        match byte {
            // Another digit after more than a tenth of the greatest value is out of range.
            b'0'..=b'9' if result <= most / 10 => result = result * 10 + u64::from(byte - b'0'),
            b'.' if fraction && digits[index + 1..].iter().all(u8::is_ascii_digit) => break,
            _ => return None,
        }
    }
    let result = if negative {
        0_i64.checked_sub_unsigned(result)?
    } else {
        i64::try_from(result).ok()?
    };
    result.try_into().ok()
}

/// The number in `value`, also written with Java's suffix for a `double` or `float`, as in `4d`.
fn parse_float<T: FromStr>(value: &str) -> Option<T> {
    let value = spark_trim_all(value);
    let number = match value.as_bytes() {
        [.., b'0'..=b'9' | b'.', b'd' | b'D' | b'f' | b'F'] => &value[..value.len() - 1],
        _ => value,
    };
    number.parse().ok()
}

fn parse_boolean(value: &str) -> Option<bool> {
    let value = spark_trim_all(value);
    let is_any = |words: [&str; 5]| words.iter().any(|word| value.eq_ignore_ascii_case(word));
    if is_any(["t", "true", "y", "yes", "1"]) {
        Some(true)
    } else if is_any(["f", "false", "n", "no", "0"]) {
        Some(false)
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{LargeStringArray, StringArray, StringViewArray};

    use super::*;

    #[test]
    fn integers_lose_their_fraction() {
        for (value, expected) in [
            ("100", Some(100)),
            (" +100 ", Some(100)),
            ("\t7\u{0}", Some(7)),
            ("1.23", Some(1)),
            ("-4.56", Some(-4)),
            (".9", Some(0)),
            ("1.", Some(1)),
            (".", Some(0)),
            ("9223372036854775807.99", Some(i64::MAX)),
            ("-9223372036854775808", Some(i64::MIN)),
            ("9223372036854775808", None),
            ("-9223372036854775809", None),
            ("123.a", None),
            ("1.2.3", None),
            ("1e2", None),
            ("\u{a0}7", None),
            ("", None),
            (" ", None),
            ("+", None),
            ("+-7", None),
        ] {
            assert_eq!(parse_integer::<i64>(value, true), expected, "{value:?}");
            let whole = expected.filter(|_| !value.contains('.'));
            assert_eq!(parse_integer::<i64>(value, false), whole, "{value:?}");
        }
    }

    #[test]
    fn integers_stop_at_the_range_of_their_type() {
        for (value, expected) in [
            ("127", Some(127)),
            ("-128.9", Some(-128)),
            ("000000000000000000000000000127", Some(127)),
            ("12.8888888888888888888888888888", Some(12)),
            ("128", None),
            ("-129", None),
            ("1270", None),
            ("99999999999999999999999999999", None),
            ("99999x", None),
        ] {
            assert_eq!(parse_integer::<i8>(value, true), expected, "{value:?}");
        }
    }

    #[test]
    fn floats_take_a_suffix_and_words() {
        for (value, expected) in [
            (" 1.5 ", Some(1.5)),
            (".5", Some(0.5)),
            ("1.", Some(1.0)),
            ("1e2", Some(100.0)),
            ("4d", Some(4.0)),
            ("4.F", Some(4.0)),
            ("-inf", Some(f64::NEG_INFINITY)),
            ("Infinity", Some(f64::INFINITY)),
            ("1e400", Some(f64::INFINITY)),
            ("infd", None),
            ("d", None),
            (".", None),
            ("1e", None),
            ("1_000", None),
            ("", None),
        ] {
            assert_eq!(parse_float::<f64>(value), expected, "{value:?}");
        }
    }

    #[test]
    fn floats_that_arrow_refuses_convert_beside_the_others() -> Result<()> {
        for (strings, expected) in [
            (vec![Some("1.5"), None], vec![Some(1.5), None]),
            (vec![Some("-NaN")], vec![Some(f64::NAN)]),
            (
                vec![Some("1.5"), Some("4d"), None, Some("\u{0}7"), Some("x")],
                vec![Some(1.5), Some(4.0), None, Some(7.0), None],
            ),
        ] {
            let array: ArrayRef = Arc::new(StringArray::from(strings.clone()));
            let output = cast_strings(&array, "test", &DataType::Float64, SparkCastMode::Legacy)?;
            let bits = |value: Option<f64>| value.map(f64::to_bits);
            let output = output.as_primitive::<Float64Type>().iter().map(bits);
            assert!(output.eq(expected.into_iter().map(bits)), "{strings:?}");
        }
        Ok(())
    }

    #[test]
    fn booleans_are_words() {
        for value in ["t", "TRUE", " y", "Yes", "1"] {
            assert_eq!(parse_boolean(value), Some(true), "{value:?}");
        }
        for value in ["F", "false", "n", "NO", "0 "] {
            assert_eq!(parse_boolean(value), Some(false), "{value:?}");
        }
        for value in ["", "on", "2", "1.0", "tru", "true\u{a0}"] {
            assert_eq!(parse_boolean(value), None, "{value:?}");
        }
    }

    #[test]
    fn every_target_casts_every_string_array() -> Result<()> {
        let values = vec![Some("1"), Some("x"), Some("300"), None];
        let inputs = [
            Arc::new(StringArray::from(values.clone())) as ArrayRef,
            Arc::new(LargeStringArray::from(values.clone())) as ArrayRef,
            Arc::new(StringViewArray::from(values)) as ArrayRef,
        ];
        for (target, name, _) in TARGETS {
            for input in &inputs {
                let output = cast_strings(input, name, &target, SparkCastMode::Legacy)?;
                assert_eq!(output.data_type(), &target);
                let fits = !matches!(target, DataType::Boolean | DataType::Int8);
                let valid = (0..4).map(|row| output.is_valid(row)).collect::<Vec<_>>();
                assert_eq!(valid, [true, false, fits, false], "{name}");
            }
            for (mode, _) in MODES {
                let cast = SparkStringCast::try_new(&target, mode);
                assert!(cast.is_some());
                let name = cast.as_ref().map(ScalarUDFImpl::name).unwrap_or_default();
                assert_eq!(SparkStringCast::from_name(name), cast);
            }
        }
        assert!(SparkStringCast::try_new(&DataType::Date32, SparkCastMode::Fail).is_none());
        assert!(SparkStringCast::from_name("spark_cast_string_to_date32").is_none());
        Ok(())
    }

    #[test]
    fn ansi_mode_fails_for_the_first_string_that_does_not_convert() -> Result<()> {
        let cast = |values: Vec<Option<&str>>, target: DataType, mode| {
            let array: ArrayRef = Arc::new(StringArray::from(values));
            cast_strings(&array, "test", &target, mode)
        };
        for (value, target, name) in [
            ("on", DataType::Boolean, "BOOLEAN"),
            ("300", DataType::Int8, "TINYINT"),
            ("1.0", DataType::Int64, "BIGINT"),
            ("4dd", DataType::Float32, "FLOAT"),
            ("", DataType::Float64, "DOUBLE"),
        ] {
            let values = vec![None, Some("1"), Some(value), Some("x")];
            let error = cast(values.clone(), target.clone(), SparkCastMode::Fail);
            let message = format!(
                "[CAST_INVALID_INPUT] The value '{value}' of the type \"STRING\" cannot be cast to \"{name}\" because it is malformed."
            );
            assert!(error.is_err_and(|error| error.to_string().contains(&message)));
            let output = cast(values, target.clone(), SparkCastMode::Null)?;
            assert_eq!(output.null_count(), 3, "{name}");
            let output = cast(vec![None, Some(" 1 ")], target, SparkCastMode::Fail)?;
            assert_eq!(output.null_count(), 1, "{name}");
        }
        let quoted = cast(vec![Some(r"a\it's")], DataType::Int32, SparkCastMode::Fail);
        assert!(quoted.is_err_and(|error| error.to_string().contains(r"'a\\it\'s'")));
        Ok(())
    }

    #[test]
    fn only_ansi_mode_keeps_an_input_from_being_null() -> Result<()> {
        for (mode, _) in MODES {
            for nullable in [false, true] {
                let Some(cast) = SparkStringCast::try_new(&DataType::Int32, mode) else {
                    return internal_err!("no cast to INT");
                };
                let field = cast.return_field_from_args(ReturnFieldArgs {
                    arg_fields: &[Arc::new(Field::new("value", DataType::Utf8, nullable))],
                    scalar_arguments: &[None],
                })?;
                assert_eq!(field.data_type(), &DataType::Int32);
                assert_eq!(field.is_nullable(), nullable || mode != SparkCastMode::Fail);
            }
        }
        Ok(())
    }
}
