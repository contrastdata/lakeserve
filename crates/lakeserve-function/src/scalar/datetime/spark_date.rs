use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::sync::Arc;

use chrono::NaiveDate;
use datafusion::arrow::array::{Array, Date32Array, new_null_array};
use datafusion::arrow::datatypes::{DataType, Date32Type};
use datafusion_common::{Result, ScalarValue, exec_err};
use datafusion_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility};
use lakeserve_common::utils::string::spark_trim_all;
use lakeserve_common_datafusion::utils::items::ItemTaker;

use crate::scalar::datetime::format::DateTimeFormat;
use crate::scalar::datetime::timestamp_parser::plain_date;
use crate::scalar::datetime::utils::{special_constant, string_array_iter};
use crate::scalar::spark_string_cast::invalid_input;

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkDate {
    signature: Signature,
    is_try: bool,
}

impl SparkDate {
    /// Creates a SparkDate.
    ///
    /// When `is_try` is true, returns NULL on invalid input (for try_cast).
    /// When `is_try` is false, throws an error on invalid input (for cast).
    pub fn new(is_try: bool) -> Self {
        Self {
            signature: Signature::variadic_any(Volatility::Immutable),
            is_try,
        }
    }

    pub fn is_try(&self) -> bool {
        self.is_try
    }

    pub(crate) fn string_to_date32(value: &str, is_try: bool) -> Result<Option<i32>> {
        match plain_date(value).or_else(|| parse_date_text(value)) {
            Some(date) => Ok(Some(Date32Type::from_naive_date(date))),
            None if is_try => Ok(None),
            None => Err(invalid_input(value, &DataType::Date32)),
        }
    }

    fn formatted_string_to_date32(
        value: &str,
        format: &DateTimeFormat,
        is_try: bool,
    ) -> Result<Option<i32>> {
        match format
            .parse_date_value(value)
            .map(Date32Type::from_naive_date)
        {
            Ok(v) => Ok(Some(v)),
            Err(_e) if is_try => Ok(None),
            Err(e) => Err(e),
        }
    }
}

impl ScalarUDFImpl for SparkDate {
    fn name(&self) -> &str {
        "spark_date"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Date32)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs {
            args,
            config_options,
            ..
        } = args;
        if let [value] = args.as_slice()
            && let Some(special) = special_constant(value, &DataType::Date32, &config_options)?
        {
            return Ok(special);
        }
        let (arg, format) = match args.len() {
            1 => (args.one()?, None),
            2 => {
                let (arg, format) = args.two()?;
                (arg, Some(format))
            }
            _ => return exec_err!("spark_date requires 1 or 2 arguments"),
        };
        let is_try = self.is_try;
        match (arg, format) {
            (ColumnarValue::Array(array), Some(ColumnarValue::Array(format_array))) => {
                parse_array_with_format_array(&array, &format_array, is_try)
            }
            (ColumnarValue::Scalar(scalar), Some(ColumnarValue::Array(format_array))) => {
                let arrays = ColumnarValue::values_to_arrays(&[
                    ColumnarValue::Scalar(scalar),
                    ColumnarValue::Array(format_array),
                ])?;
                let array = arrays[0].clone();
                let format_array = arrays[1].clone();
                parse_array_with_format_array(&array, &format_array, is_try)
            }
            (ColumnarValue::Array(array), format) => {
                let format = match format {
                    Some(ColumnarValue::Scalar(scalar)) => {
                        match parse_scalar_date_format(&scalar)? {
                            Some(format) => Some(format),
                            None => {
                                return Ok(ColumnarValue::Array(new_null_array(
                                    &DataType::Date32,
                                    array.len(),
                                )));
                            }
                        }
                    }
                    Some(ColumnarValue::Array(_)) => unreachable!(),
                    None => None,
                };
                let array = string_array_iter(array.as_ref())?
                    .map(|value| {
                        value
                            .map(|value| match &format {
                                Some(format) => {
                                    Self::formatted_string_to_date32(value, format, is_try)
                                }
                                None => Self::string_to_date32(value, is_try),
                            })
                            .transpose()
                            .map(Option::flatten)
                    })
                    .collect::<Result<Date32Array>>()?;
                Ok(ColumnarValue::Array(Arc::new(array)))
            }
            (ColumnarValue::Scalar(scalar), format) => {
                let format = match format {
                    Some(ColumnarValue::Scalar(scalar)) => {
                        match parse_scalar_date_format(&scalar)? {
                            Some(format) => Some(format),
                            None => {
                                return Ok(ColumnarValue::Scalar(ScalarValue::Date32(None)));
                            }
                        }
                    }
                    Some(ColumnarValue::Array(_)) => unreachable!(),
                    None => None,
                };
                let value = match scalar.try_as_str() {
                    Some(x) => x
                        .map(|v| match &format {
                            Some(format) => Self::formatted_string_to_date32(v, format, is_try),
                            None => Self::string_to_date32(v, is_try),
                        })
                        .transpose()?
                        .flatten(),
                    _ => {
                        return exec_err!("expected string scalar for `date`");
                    }
                };
                Ok(ColumnarValue::Scalar(ScalarValue::Date32(value)))
            }
        }
    }
}

/// The date that Spark's `DateTimeUtils.stringToDate` reads: a year of 4 to 7 digits, which can
/// have a month and a day. Only a date with a day can have a `T` or a space and any text after it.
fn parse_date_text(text: &str) -> Option<NaiveDate> {
    let mut bytes = spark_trim_all(text).bytes().peekable();
    let sign = match bytes.next_if(|byte| matches!(byte, b'+' | b'-')) {
        Some(b'-') => -1,
        _ => 1,
    };
    let mut segments = [0_u32, 1, 1];
    let mut segment = 0;
    loop {
        let (mut value, mut digits) = (0, 0);
        while let Some(digit) = bytes.next_if(u8::is_ascii_digit) {
            digits += 1;
            if digits > 7 {
                return None;
            }
            value = value * 10 + u32::from(digit - b'0');
        }
        let lengths = if segment == 0 { 4..=7 } else { 1..=2 };
        if !lengths.contains(&digits) {
            return None;
        }
        segments[segment] = value;
        match bytes.next() {
            None => break,
            Some(b'-') if segment < 2 => segment += 1,
            Some(b' ' | b'T') if segment == 2 => break,
            Some(_) => return None,
        }
    }
    let [year, month, day] = segments;
    NaiveDate::from_ymd_opt(sign * i32::try_from(year).ok()?, month, day)
}

fn parse_scalar_date_format(format: &ScalarValue) -> Result<Option<DateTimeFormat>> {
    match format.try_as_str() {
        Some(Some(pattern)) => Ok(Some(DateTimeFormat::for_parsing(pattern)?)),
        Some(None) => Ok(None),
        None => exec_err!("spark_date format argument must be a string scalar"),
    }
}

fn parse_array_with_format_array(
    array: &Arc<dyn datafusion::arrow::array::Array>,
    format_array: &Arc<dyn datafusion::arrow::array::Array>,
    is_try: bool,
) -> Result<ColumnarValue> {
    if array.len() != format_array.len() {
        return exec_err!("spark_date value and format arrays must have the same length");
    }
    let mut cache = HashMap::<String, DateTimeFormat>::new();
    let formats = string_array_iter(format_array.as_ref())?;
    let array = parse_array_with_formats(array, formats, &mut cache, is_try)?;
    Ok(ColumnarValue::Array(Arc::new(array)))
}

fn parse_array_with_formats<'f>(
    array: &Arc<dyn datafusion::arrow::array::Array>,
    formats: impl Iterator<Item = Option<&'f str>>,
    cache: &mut HashMap<String, DateTimeFormat>,
    is_try: bool,
) -> Result<Date32Array> {
    parse_values_with_formats(string_array_iter(array.as_ref())?, formats, cache, is_try)
}

fn parse_values_with_formats<'v, 'f>(
    values: impl Iterator<Item = Option<&'v str>>,
    formats: impl Iterator<Item = Option<&'f str>>,
    cache: &mut HashMap<String, DateTimeFormat>,
    is_try: bool,
) -> Result<Date32Array> {
    values
        .zip(formats)
        .map(|(value, format)| match (value, format) {
            (Some(value), Some(format)) => {
                let format = get_or_parse_format(cache, format)?;
                SparkDate::formatted_string_to_date32(value, format, is_try)
            }
            _ => Ok(None),
        })
        .collect::<Result<_>>()
}

fn get_or_parse_format<'a>(
    cache: &'a mut HashMap<String, DateTimeFormat>,
    pattern: &str,
) -> Result<&'a DateTimeFormat> {
    match cache.entry(pattern.to_string()) {
        Entry::Occupied(entry) => Ok(entry.into_mut()),
        Entry::Vacant(entry) => Ok(entry.insert(DateTimeFormat::for_parsing(pattern)?)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scalar::datetime::timestamp_parser::PLAIN_DATE_PATTERN;
    use crate::scalar::datetime::timestamp_parser::tests::hostile_timestamps;

    #[test]
    fn plain_dates_are_read_as_any_other() -> Result<()> {
        let format = DateTimeFormat::for_parsing(PLAIN_DATE_PATTERN)?;
        let mut plain = 0;
        for text in hostile_timestamps() {
            if let Some(date) = plain_date(&text) {
                plain += 1;
                assert_eq!(Some(date), parse_date_text(&text), "{text:?}");
                assert_eq!(date, format.parse_date_value(&text)?, "{text:?}");
            }
        }
        assert!(plain > 1_000);
        Ok(())
    }
}
