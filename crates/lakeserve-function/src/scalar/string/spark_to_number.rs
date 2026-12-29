use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, Decimal128Builder, new_empty_array};
use datafusion::arrow::datatypes::{DECIMAL128_MAX_PRECISION, DataType, Field, FieldRef};
use datafusion_common::{Result, ScalarValue, exec_err, internal_err, plan_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature,
};
use datafusion_expr_common::signature::Volatility;

use crate::error::{invalid_arg_count_exec_err, unsupported_data_type_exec_err};

/// The type of a NULL format, as in Spark.
const NULL_FORMAT_TYPE: DataType = DataType::Decimal128(10, 0);

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkToNumber {
    safe: bool,
    signature: Signature,
}

impl SparkToNumber {
    pub fn new(safe: bool) -> Self {
        Self {
            safe,
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }

    pub fn safe(&self) -> bool {
        self.safe
    }
}

impl Default for SparkToNumber {
    fn default() -> Self {
        Self::new(false)
    }
}

impl ScalarUDFImpl for SparkToNumber {
    fn name(&self) -> &str {
        if self.safe {
            "try_to_number"
        } else {
            "to_number"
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

    /// Spark: `TryToNumber.nullable = true`, unconditional. `ToNumber` declares none and
    /// inherits `BinaryExpression`'s `left.nullable || right.nullable`, so the strict spelling
    /// is `nullable = false` over non-null arguments. Both spellings report a nullable field
    /// here, so the strict spelling differs from Spark over non-null arguments.
    /// <https://github.com/apache/spark/blob/v4.2.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/numberFormatExpressions.scala#L183>
    /// <https://github.com/apache/spark/blob/v4.2.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/numberFormatExpressions.scala#L145>
    /// <https://github.com/apache/spark/blob/v4.2.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/Expression.scala#L720>
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let Some(Some(format)) = args.scalar_arguments.get(1) else {
            // The type depends on the format, so Spark requires a constant too.
            return plan_err!(
                "`{}` function requires the format argument to be a string literal",
                self.name()
            );
        };
        let data_type = match format.try_as_str() {
            Some(Some(format)) => NumberFormat::try_new(format)?.data_type(),
            Some(None) => NULL_FORMAT_TYPE,
            None if format.is_null() => NULL_FORMAT_TYPE,
            None => return internal_err!("Expected UTF-8 format string"),
        };
        Ok(Arc::new(Field::new(self.name(), data_type, true)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [values, format] = args.args.as_slice() else {
            return Err(invalid_arg_count_exec_err(
                self.name(),
                (2, 2),
                args.args.len(),
            ));
        };
        let format = match format {
            ColumnarValue::Scalar(format) => format.try_as_str().flatten().map(str::to_string),
            // A constant can arrive expanded, so the rows of an array hold the same format.
            ColumnarValue::Array(formats) if formats.is_empty() => {
                return Ok(ColumnarValue::Array(new_empty_array(args.return_type())));
            }
            ColumnarValue::Array(formats) => ScalarValue::try_from_array(formats, 0)?
                .try_as_str()
                .flatten()
                .map(str::to_string),
        };
        let Some(format) = format else {
            return Ok(ColumnarValue::Scalar(ScalarValue::try_from(
                &NULL_FORMAT_TYPE,
            )?));
        };
        let format = NumberFormat::try_new(&format)?;
        match values {
            ColumnarValue::Scalar(value) => {
                let numbers = to_numbers(&value.to_array()?, &format, self.safe)?;
                Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                    &numbers, 0,
                )?))
            }
            ColumnarValue::Array(values) => Ok(ColumnarValue::Array(to_numbers(
                values, &format, self.safe,
            )?)),
        }
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let func_name = self.name();
        if arg_types.len() != 2 {
            return Err(invalid_arg_count_exec_err(
                func_name,
                (2, 2),
                arg_types.len(),
            ));
        }
        for arg_type in arg_types {
            match arg_type {
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Null => {}
                _ => {
                    return Err(unsupported_data_type_exec_err(
                        func_name, "STRING", arg_type,
                    ));
                }
            }
        }
        Ok(vec![DataType::Utf8, DataType::Utf8])
    }
}

fn to_numbers(values: &ArrayRef, format: &NumberFormat, safe: bool) -> Result<ArrayRef> {
    let mut numbers =
        Decimal128Builder::with_capacity(values.len()).with_data_type(format.data_type());
    for value in values.as_string::<i32>().iter() {
        match value.map(|value| (value, format.parse(value))) {
            Some((_, Some(number))) => numbers.append_value(number),
            Some((value, None)) if !safe => {
                return exec_err!("The value '{value}' does not match the number format");
            }
            Some((_, None)) | None => numbers.append_null(),
        }
    }
    Ok(Arc::new(numbers.finish()))
}

/// A run of digits in a format. A run that starts with `0` takes exactly as many digits as it is
/// long, one that starts with `9` takes at most as many.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct DigitRun {
    len: usize,
    exact: bool,
}

/// An optional sign: `S` allows `+` and `-`, `MI` only `-`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Sign {
    plus: bool,
}

/// A number format of `to_number`, as Spark's `ToNumberParser` reads it.
/// <https://github.com/apache/spark/blob/v4.2.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/util/ToNumberParser.scala>
#[derive(Debug, PartialEq, Eq)]
struct NumberFormat {
    leading_sign: Option<Sign>,
    trailing_sign: Option<Sign>,
    /// `PR`: a negative number is written between angle brackets.
    brackets: bool,
    dollar: bool,
    /// The digit runs before the decimal point, which thousands separators divide, from the last
    /// to the first.
    whole: Vec<DigitRun>,
    point: bool,
    fraction: usize,
    precision: u8,
}

impl NumberFormat {
    fn try_new(format: &str) -> Result<Self> {
        let upper = format.to_uppercase();
        let digits = upper.bytes().filter(|b| matches!(b, b'0' | b'9')).count();
        if digits == 0 {
            return exec_err!(
                "The format is invalid: '{format}'. The format string requires at least one number digit."
            );
        }
        if digits > usize::from(DECIMAL128_MAX_PRECISION) {
            return exec_err!(
                "The format is invalid: '{format}'. A number has at most {DECIMAL128_MAX_PRECISION} digits."
            );
        }
        let mut rest = upper.as_str();
        let leading_sign = take_sign_token(&mut rest);
        let dollar = take(&mut rest, '$');
        let whole = take_while(&mut rest, |c| matches!(c, '0' | '9' | ',' | 'G'));
        let point = take(&mut rest, '.') || take(&mut rest, 'D');
        let fraction = if point {
            take_while(&mut rest, |c| matches!(c, '0' | '9')).len()
        } else {
            0
        };
        if rest.starts_with('$') {
            return exec_err!(
                "The format is invalid: '{format}'. Currency characters must appear before digits in the number format."
            );
        }
        if point && rest.starts_with([',', 'G']) {
            return exec_err!(
                "The format is invalid: '{format}'. Thousands separators (, or G) must appear before the decimal point."
            );
        }
        let trailing_sign = take_sign_token(&mut rest);
        let brackets = trailing_sign.is_none() && rest == "PR";
        if brackets {
            rest = "";
        }
        if !rest.is_empty() {
            return exec_err!("The format is invalid: '{format}'. Unexpected '{rest}'.");
        }

        if leading_sign.is_some() && leading_sign == trailing_sign {
            return exec_err!("The format is invalid: '{format}'. It has the same sign twice.");
        }

        let mut runs = vec![];
        if !whole.is_empty() {
            for run in whole.rsplit([',', 'G']) {
                if run.is_empty() {
                    return exec_err!(
                        "The format is invalid: '{format}'. Thousands separators (, or G) must have digits on both sides."
                    );
                }
                runs.push(DigitRun {
                    len: run.len(),
                    exact: run.starts_with('0'),
                });
            }
        }
        Ok(Self {
            leading_sign,
            trailing_sign,
            brackets,
            dollar,
            whole: runs,
            point,
            fraction,
            precision: digits as u8,
        })
    }

    fn data_type(&self) -> DataType {
        DataType::Decimal128(self.precision, self.fraction as i8)
    }

    /// The unscaled value of the number written as this format describes it.
    fn parse(&self, value: &str) -> Option<i128> {
        let mut rest = value;
        let mut number = Digits::default();
        let opened = self.brackets && take(&mut rest, '<');
        let mut negative = opened;
        negative ^= take_sign(&mut rest, self.leading_sign);
        if self.dollar && !take(&mut rest, '$') {
            return None;
        }

        if !self.whole.is_empty() {
            // The groups are compared from the last one, and a value can leave out the first ones.
            let mut lengths = [0_usize; DECIMAL128_MAX_PRECISION as usize];
            let mut last = 0;
            loop {
                lengths[last] = number.take(&mut rest);
                if !take(&mut rest, ',') {
                    break;
                }
                last += 1;
                if last == self.whole.len() {
                    return None;
                }
            }
            for (i, run) in self.whole.iter().enumerate() {
                let len = last.checked_sub(i).map_or(0, |group| lengths[group]);
                if len > run.len || run.exact && len != run.len {
                    return None;
                }
            }
        }
        let mut fraction = 0;
        if self.point && take(&mut rest, '.') && self.fraction > 0 {
            fraction = number.take(&mut rest);
            if fraction > self.fraction {
                return None;
            }
        }

        negative ^= take_sign(&mut rest, self.trailing_sign);
        if opened && !take(&mut rest, '>') || !rest.is_empty() || number.count == 0 {
            return None;
        }
        // The value has no more digits than the format, which has at most 38.
        let unscaled = number.value * 10_i128.pow((self.fraction - fraction) as u32);
        Some(if negative { -unscaled } else { unscaled })
    }
}

/// The digits read so far.
#[derive(Default)]
struct Digits {
    value: i128,
    count: usize,
}

impl Digits {
    /// Reads digits and the whitespace between them, and returns the number of digits.
    fn take(&mut self, rest: &mut &str) -> usize {
        let before = self.count;
        loop {
            match rest.as_bytes().first() {
                Some(digit @ b'0'..=b'9') => {
                    // Too many digits do not match any format, so their value does not matter.
                    self.value = self
                        .value
                        .wrapping_mul(10)
                        .wrapping_add(i128::from(digit - b'0'));
                    self.count += 1;
                    *rest = &rest[1..];
                }
                Some(_) => match rest.chars().next() {
                    Some(c) if is_java_whitespace(c) => *rest = &rest[c.len_utf8()..],
                    _ => break,
                },
                None => break,
            }
        }
        self.count - before
    }
}

/// Reads the longest prefix whose characters are accepted.
fn take_while<'a>(rest: &mut &'a str, accept: fn(char) -> bool) -> &'a str {
    let end = rest.find(|c| !accept(c)).unwrap_or(rest.len());
    let (taken, after) = rest.split_at(end);
    *rest = after;
    taken
}

/// Reads the sign token of a format.
fn take_sign_token(rest: &mut &str) -> Option<Sign> {
    let (after, plus) = match rest.strip_prefix('S') {
        Some(after) => (after, true),
        None => (rest.strip_prefix("MI")?, false),
    };
    *rest = after;
    Some(Sign { plus })
}

fn take(rest: &mut &str, expected: char) -> bool {
    match rest.strip_prefix(expected) {
        Some(after) => {
            *rest = after;
            true
        }
        None => false,
    }
}

/// Reads an optional sign and returns whether it is a minus.
fn take_sign(rest: &mut &str, sign: Option<Sign>) -> bool {
    let Some(sign) = sign else { return false };
    take(rest, '-') || {
        if sign.plus {
            take(rest, '+');
        }
        false
    }
}

/// Java's `Character.isWhitespace`.
fn is_java_whitespace(c: char) -> bool {
    matches!(c, '\u{1c}'..='\u{1f}')
        || c.is_whitespace() && !matches!(c, '\u{85}' | '\u{a0}' | '\u{2007}' | '\u{202f}')
}
