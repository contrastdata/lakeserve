use std::sync::Arc;

use arrow::array::{AsArray, Date32Array};
use arrow::datatypes::{DataType, Date32Type};
use chrono::{Datelike, Duration};
use datafusion_common::{Result, ScalarValue, exec_err};
use datafusion_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility};

use crate::error::arithmetic_overflow_err;

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkTrunc(Signature);

impl Default for SparkTrunc {
    fn default() -> Self {
        Self(Signature::exact(
            vec![DataType::Date32, DataType::Utf8],
            Volatility::Immutable,
        ))
    }
}

#[derive(Clone, Copy)]
pub enum DateTruncUnit {
    Week,
    Month,
    Quarter,
    Year,
}

pub const DATE_TRUNC_UNITS: &[(&str, DateTruncUnit)] = &[
    ("week", DateTruncUnit::Week),
    ("month", DateTruncUnit::Month),
    ("mm", DateTruncUnit::Month),
    ("mon", DateTruncUnit::Month),
    ("quarter", DateTruncUnit::Quarter),
    ("year", DateTruncUnit::Year),
    ("yy", DateTruncUnit::Year),
    ("yyyy", DateTruncUnit::Year),
];

impl DateTruncUnit {
    pub fn parse(s: &str) -> Option<Self> {
        DATE_TRUNC_UNITS
            .iter()
            .find(|(name, _)| name.eq_ignore_ascii_case(s))
            .map(|(_, unit)| *unit)
    }

    fn truncate(self, days: i32) -> Result<i32> {
        if let Self::Week = self {
            // 1970-01-01 was a Thursday. Spark weeks start on Monday.
            let previous = days.wrapping_sub(7);
            return Ok(previous
                .wrapping_add(1)
                .wrapping_add(3_i32.wrapping_sub(previous).rem_euclid(7)));
        }
        // Gregorian month lengths repeat every 400 years, including before the epoch.
        let date = chrono::DateTime::UNIX_EPOCH.date_naive()
            + Duration::days(i64::from(days.rem_euclid(146097)));
        let offset = match self {
            Self::Month => date.day0(),
            Self::Quarter => {
                let first = date
                    .with_day(1)
                    .and_then(|d| d.with_month0(3 * (d.month0() / 3)));
                let Some(first) = first else {
                    return exec_err!("invalid start of quarter for {date}");
                };
                return days
                    .checked_sub((date - first).num_days() as i32)
                    .ok_or_else(|| arithmetic_overflow_err(&DataType::Int32, None));
            }
            Self::Year => date.ordinal0(),
            Self::Week => unreachable!(),
        };
        Ok(days.wrapping_sub(offset as i32))
    }
}

impl ScalarUDFImpl for SparkTrunc {
    fn name(&self) -> &str {
        "spark_trunc"
    }
    fn signature(&self) -> &Signature {
        &self.0
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Date32)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [dates, formats] = args.args.as_slice() else {
            return exec_err!("trunc requires a date and a format");
        };
        if let ColumnarValue::Scalar(format) = formats {
            let unit = format.try_as_str().flatten().and_then(DateTruncUnit::parse);
            return match (dates, unit) {
                (ColumnarValue::Scalar(ScalarValue::Date32(d)), u) => Ok(ColumnarValue::Scalar(
                    ScalarValue::Date32(d.zip(u).map(|(d, u)| u.truncate(d)).transpose()?),
                )),
                (ColumnarValue::Array(a), Some(u)) => Ok(ColumnarValue::Array(Arc::new(
                    a.as_primitive::<Date32Type>()
                        .try_unary::<_, Date32Type, _>(|d| u.truncate(d))?,
                ))),
                (ColumnarValue::Array(a), None) => Ok(ColumnarValue::Array(Arc::new(
                    Date32Array::new_null(a.len()),
                ))),
                _ => exec_err!("trunc requires a date"),
            };
        }
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let days = arrays[0].as_primitive::<Date32Type>();
        let result = days
            .iter()
            .zip(arrays[1].as_string::<i32>().iter())
            .map(|(d, f)| {
                d.zip(f.and_then(DateTruncUnit::parse))
                    .map(|(d, u)| u.truncate(d))
                    .transpose()
            })
            .collect::<Result<Date32Array>>()?;
        Ok(ColumnarValue::Array(Arc::new(result)))
    }
}
