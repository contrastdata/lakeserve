//! The text of the values of a column, for the functions that write them in a format of their
//! own, such as `to_json` and `to_csv`.
//!
//! A writer is prepared once for a column, and those of its nested columns with it, and then
//! writes one value at a time.

use std::fmt::{Display, Write};
use std::ops::Range;
use std::sync::Arc;

use chrono::{DateTime, Offset, Utc};
use datafusion::arrow::array::timezone::Tz;
use datafusion::arrow::array::{Array, ArrayRef, AsArray, MapArray};
use datafusion::arrow::buffer::NullBuffer;
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{
    DataType, Date32Type, Decimal32Type, Decimal64Type, Decimal128Type, Decimal256Type,
    DurationMicrosecondType, Field, FieldRef, Float32Type, Float64Type, Int8Type, Int16Type,
    Int32Type, Int64Type, IntervalUnit, IntervalYearMonthType, TimeUnit, TimestampMicrosecondType,
    UInt8Type, UInt16Type, UInt32Type, UInt64Type,
};
use datafusion_common::{Result, exec_datafusion_err, exec_err};
use lakeserve_common::spec::{
    DayTimeIntervalField, SPARK_INTERVAL_METADATA_KEY, SparkIntervalMetadata,
    YearMonthIntervalField,
};
use lakeserve_common_datafusion::display::{
    array_value_to_string, spark_f32_to_string, spark_f64_to_string,
};
use lakeserve_common_datafusion::formatter::{
    SparkDayTimeIntervalFormatter, SparkYearMonthIntervalFormatter,
};

use crate::scalar::datetime::format::{
    DateTimeFormat, DateTimeFormatInput, TimePrecision, TimeZoneDisplay, TimestampKind,
};

/// Appends the value at an index, which is not NULL.
pub(crate) type WriteValue<'a> = Box<dyn Fn(usize, &mut String) -> Result<()> + 'a>;

/// Writes the values of a column.
pub(crate) struct ColumnWriter<'a> {
    nulls: Option<NullBuffer>,
    write: WriteValue<'a>,
}

impl<'a> ColumnWriter<'a> {
    pub(crate) fn new(array: &ArrayRef, write: WriteValue<'a>) -> Self {
        Self {
            // The values of a column of NULLs are NULL without a buffer that says so.
            nulls: array.logical_nulls(),
            write,
        }
    }

    pub(crate) fn is_null(&self, index: usize) -> bool {
        self.nulls
            .as_ref()
            .is_some_and(|nulls| nulls.is_null(index))
    }

    /// Appends the value at `index`, or `null` in place of a NULL.
    pub(crate) fn write_or(&self, index: usize, null: &str, output: &mut String) -> Result<()> {
        if self.is_null(index) {
            output.push_str(null);
            Ok(())
        } else {
            (self.write)(index, output)
        }
    }

    /// Appends the value at `index`, which is not NULL.
    pub(crate) fn write(&self, index: usize, output: &mut String) -> Result<()> {
        (self.write)(index, output)
    }
}

/// How dates and timestamps are written.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct DateTimeFormats {
    pub(crate) date: DateTimeFormat,
    pub(crate) timestamp: DateTimeFormat,
    pub(crate) timestamp_ntz: DateTimeFormat,
}

impl DateTimeFormats {
    pub(crate) const DATE_OPTION: &'static str = "dateFormat";
    pub(crate) const TIMESTAMP_OPTION: &'static str = "timestampFormat";
    pub(crate) const TIMESTAMP_NTZ_OPTION: &'static str = "timestampNTZFormat";
    const DATE_DEFAULT: &'static str = "yyyy-MM-dd";
    const TIMESTAMP_DEFAULT: &'static str = "yyyy-MM-dd'T'HH:mm:ss.SSSXXX";
    const TIMESTAMP_NTZ_DEFAULT: &'static str = "yyyy-MM-dd'T'HH:mm:ss.SSS";

    /// The formats that a function's options name, and Spark's defaults for the others.
    pub(crate) fn try_new(option: impl Fn(&str) -> Option<String>) -> Result<Self> {
        let format = |name, default: &str| match option(name) {
            Some(format) => DateTimeFormat::for_formatting(&format),
            None => DateTimeFormat::for_formatting(default),
        };
        Ok(Self {
            date: format(Self::DATE_OPTION, Self::DATE_DEFAULT)?,
            timestamp: format(Self::TIMESTAMP_OPTION, Self::TIMESTAMP_DEFAULT)?,
            timestamp_ntz: format(Self::TIMESTAMP_NTZ_OPTION, Self::TIMESTAMP_NTZ_DEFAULT)?,
        })
    }
}

impl Default for DateTimeFormats {
    #[expect(clippy::expect_used)]
    fn default() -> Self {
        Self::try_new(|_| None).expect("the default formats are valid")
    }
}

/// The array itself, with its values in place if it was encoded.
pub(crate) fn decoded(array: &ArrayRef) -> Result<ArrayRef> {
    match array.data_type() {
        DataType::Dictionary(_, values) => Ok(cast(array, values)?),
        DataType::RunEndEncoded(_, values) => Ok(cast(array, values.data_type())?),
        _ => Ok(Arc::clone(array)),
    }
}

/// The values of a column of arrays or maps, and where those of each row are.
pub(crate) struct Elements<T> {
    pub(crate) values: T,
    pub(crate) range: Box<dyn Fn(usize) -> Range<usize>>,
}

/// The elements of a column of arrays, and `None` for other columns.
pub(crate) fn list_elements(array: &ArrayRef) -> Option<Elements<(ArrayRef, FieldRef)>> {
    match array.data_type() {
        DataType::List(field) => {
            let list = array.as_list::<i32>().clone();
            Some(Elements {
                values: (Arc::clone(list.values()), Arc::clone(field)),
                range: Box::new(move |row| {
                    let offsets = list.value_offsets();
                    offsets[row] as usize..offsets[row + 1] as usize
                }),
            })
        }
        DataType::LargeList(field) => {
            let list = array.as_list::<i64>().clone();
            Some(Elements {
                values: (Arc::clone(list.values()), Arc::clone(field)),
                range: Box::new(move |row| {
                    let offsets = list.value_offsets();
                    offsets[row] as usize..offsets[row + 1] as usize
                }),
            })
        }
        DataType::FixedSizeList(field, size) => {
            let list = array.as_fixed_size_list().clone();
            let size = *size as usize;
            Some(Elements {
                values: (Arc::clone(list.values()), Arc::clone(field)),
                range: Box::new(move |row| {
                    let start = list.value_offset_at(row);
                    start..start + size
                }),
            })
        }
        _ => None,
    }
}

/// The keys and the values of a column of maps.
pub(crate) type MapColumns = [(ArrayRef, FieldRef); 2];

pub(crate) fn map_elements(map: &MapArray) -> Elements<MapColumns> {
    let map = map.clone();
    let fields = map.entries().fields();
    let values = [
        (Arc::clone(map.keys()), Arc::clone(&fields[0])),
        (Arc::clone(map.values()), Arc::clone(&fields[1])),
    ];
    Elements {
        values,
        range: Box::new(move |row| {
            let offsets = map.value_offsets();
            offsets[row] as usize..offsets[row + 1] as usize
        }),
    }
}

macro_rules! display_writer {
    ($array:expr, $t:ty) => {{
        let values = $array.as_primitive::<$t>().clone();
        Box::new(move |index, output: &mut String| {
            write!(output, "{}", values.value(index))?;
            Ok(())
        })
    }};
}

macro_rules! string_writer {
    ($values:expr) => {{
        let values = $values.clone();
        Box::new(move |index, output: &mut String| {
            output.push_str(values.value(index));
            Ok(())
        })
    }};
}

macro_rules! decimal_writer {
    ($array:expr, $t:ty, $scale:expr) => {{
        let values = $array.as_primitive::<$t>().clone();
        let scale = $scale;
        Box::new(move |index, output: &mut String| {
            push_big_decimal(values.value(index), scale, output);
            Ok(())
        })
    }};
}

/// Writes the values of a type that is not nested as Spark's generators do, and `None` for a type
/// that each format writes in its own way. `timezone` replaces the one of the column's type.
pub(crate) fn plain_writer<'a>(
    array: &ArrayRef,
    field: &Field,
    formats: &'a DateTimeFormats,
    timezone: Option<&str>,
) -> Result<Option<WriteValue<'a>>> {
    let write: WriteValue<'a> = match array.data_type() {
        DataType::Boolean => {
            let values = array.as_boolean().clone();
            Box::new(move |index, output| {
                output.push_str(if values.value(index) { "true" } else { "false" });
                Ok(())
            })
        }
        DataType::Int8 => display_writer!(array, Int8Type),
        DataType::Int16 => display_writer!(array, Int16Type),
        DataType::Int32 => display_writer!(array, Int32Type),
        DataType::Int64 => display_writer!(array, Int64Type),
        DataType::UInt8 => display_writer!(array, UInt8Type),
        DataType::UInt16 => display_writer!(array, UInt16Type),
        DataType::UInt32 => display_writer!(array, UInt32Type),
        DataType::UInt64 => display_writer!(array, UInt64Type),
        DataType::Float32 => {
            let values = array.as_primitive::<Float32Type>().clone();
            Box::new(move |index, output| {
                output.push_str(&spark_f32_to_string(values.value(index)));
                Ok(())
            })
        }
        DataType::Float64 => {
            let values = array.as_primitive::<Float64Type>().clone();
            Box::new(move |index, output| {
                output.push_str(&spark_f64_to_string(values.value(index)));
                Ok(())
            })
        }
        DataType::Decimal32(_, scale) => decimal_writer!(array, Decimal32Type, *scale),
        DataType::Decimal64(_, scale) => decimal_writer!(array, Decimal64Type, *scale),
        DataType::Decimal128(_, scale) => decimal_writer!(array, Decimal128Type, *scale),
        DataType::Decimal256(_, scale) => decimal_writer!(array, Decimal256Type, *scale),
        DataType::Utf8 => string_writer!(array.as_string::<i32>()),
        DataType::LargeUtf8 => string_writer!(array.as_string::<i64>()),
        DataType::Utf8View => string_writer!(array.as_string_view()),
        DataType::Date32 | DataType::Date64 => {
            let values = cast(array, &DataType::Date32)?
                .as_primitive::<Date32Type>()
                .clone();
            Box::new(move |index, output| {
                let days = values.value(index);
                let datetime = DateTime::<Utc>::from_timestamp(i64::from(days) * 86_400, 0)
                    .ok_or_else(|| exec_datafusion_err!("date out of range: {days} days"))?
                    .naive_utc();
                output.push_str(&formats.date.format(DateTimeFormatInput {
                    datetime,
                    timezone: None,
                    zone_id: None,
                    timestamp_kind: TimestampKind::Normal,
                    precision: TimePrecision::Second,
                })?);
                Ok(())
            })
        }
        DataType::Timestamp(_, zone) => timestamp_writer(
            array,
            zone.as_ref()
                .map(|zone| timezone.map_or_else(|| Arc::clone(zone), Arc::from)),
            formats,
        )?,
        DataType::Interval(IntervalUnit::YearMonth) => {
            let (start, end) = match interval_metadata(field)? {
                Some(SparkIntervalMetadata::YearMonth {
                    start_field,
                    end_field,
                }) => (start_field, end_field),
                _ => (YearMonthIntervalField::Year, YearMonthIntervalField::Month),
            };
            let values = array.as_primitive::<IntervalYearMonthType>().clone();
            Box::new(move |index, output| {
                let months = values.value(index);
                write!(
                    output,
                    "{}",
                    SparkYearMonthIntervalFormatter(months, start, end)
                )?;
                Ok(())
            })
        }
        DataType::Duration(TimeUnit::Microsecond) => {
            let (start, end) = match interval_metadata(field)? {
                Some(SparkIntervalMetadata::DayTime {
                    start_field,
                    end_field,
                }) => (start_field, end_field),
                _ => (DayTimeIntervalField::Day, DayTimeIntervalField::Second),
            };
            let values = array.as_primitive::<DurationMicrosecondType>().clone();
            Box::new(move |index, output| {
                let micros = values.value(index);
                write!(
                    output,
                    "{}",
                    SparkDayTimeIntervalFormatter(micros, start, end)
                )?;
                Ok(())
            })
        }
        DataType::Interval(_) => {
            let array = Arc::clone(array);
            Box::new(move |index, output| {
                output.push_str(&array_value_to_string(&array, index)?);
                Ok(())
            })
        }
        _ => return Ok(None),
    };
    Ok(Some(write))
}

/// Writes the values of a type that is not nested, or fails for `function`.
pub(crate) fn required_plain_writer<'a>(
    function: &str,
    array: &ArrayRef,
    field: &Field,
    formats: &'a DateTimeFormats,
    timezone: Option<&str>,
) -> Result<WriteValue<'a>> {
    match plain_writer(array, field, formats, timezone)? {
        Some(writer) => Ok(writer),
        None => exec_err!(
            "{function} does not support data type: {}",
            array.data_type()
        ),
    }
}

fn timestamp_writer<'a>(
    array: &ArrayRef,
    timezone: Option<Arc<str>>,
    formats: &'a DateTimeFormats,
) -> Result<WriteValue<'a>> {
    let micros = DataType::Timestamp(TimeUnit::Microsecond, timezone.clone());
    let values = cast(array, &micros)?
        .as_primitive::<TimestampMicrosecondType>()
        .clone();
    let datetime = |micros| {
        DateTime::<Utc>::from_timestamp_micros(micros)
            .ok_or_else(|| exec_datafusion_err!("timestamp out of range: {micros} microseconds"))
    };
    let Some(name) = timezone else {
        return Ok(Box::new(move |index, output| {
            output.push_str(&formats.timestamp_ntz.format(DateTimeFormatInput {
                datetime: datetime(values.value(index))?.naive_utc(),
                timezone: None,
                zone_id: None,
                timestamp_kind: TimestampKind::Normal,
                precision: TimePrecision::Microsecond,
            })?);
            Ok(())
        }));
    };
    let zone: Tz = name.parse()?;
    Ok(Box::new(move |index, output| {
        let local = datetime(values.value(index))?.with_timezone(&zone);
        output.push_str(&formats.timestamp.format(DateTimeFormatInput {
            datetime: local.naive_local(),
            timezone: Some(TimeZoneDisplay {
                offset: local.offset().fix(),
                name: Some(&name),
            }),
            zone_id: Some(&name),
            timestamp_kind: TimestampKind::Normal,
            precision: TimePrecision::Microsecond,
        })?);
        Ok(())
    }))
}

fn interval_metadata(field: &Field) -> Result<Option<SparkIntervalMetadata>> {
    field
        .metadata()
        .get(SPARK_INTERVAL_METADATA_KEY)
        .map(|value| {
            SparkIntervalMetadata::from_json(value).map_err(|error| exec_datafusion_err!("{error}"))
        })
        .transpose()
}

/// Appends a decimal like Java's `BigDecimal.toString`: with all the digits of its scale, and in
/// scientific notation if it has more than five zeros after the point or a negative scale.
fn push_big_decimal(unscaled: impl Display, scale: i8, output: &mut String) {
    let text = unscaled.to_string();
    let digits = match text.strip_prefix('-') {
        Some(digits) => {
            output.push('-');
            digits
        }
        None => &text,
    };
    let scale = i64::from(scale);
    let whole = digits.len() as i64 - scale;
    if scale == 0 {
        output.push_str(digits);
    } else if scale > 0 && whole > 0 {
        let (whole, fraction) = digits.split_at(whole as usize);
        output.push_str(whole);
        output.push('.');
        output.push_str(fraction);
    } else if scale > 0 && whole > -6 {
        output.push_str("0.");
        output.extend(std::iter::repeat_n('0', whole.unsigned_abs() as usize));
        output.push_str(digits);
    } else {
        let (first, others) = digits.split_at(1);
        output.push_str(first);
        if !others.is_empty() {
            output.push('.');
            output.push_str(others);
        }
        let exponent = whole - 1;
        output.push('E');
        if exponent > 0 {
            output.push('+');
        }
        output.push_str(&exponent.to_string());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decimals_read_like_java() {
        for (unscaled, scale, expected) in [
            (-5_i64, 1, "-0.5"),
            (-12345, 2, "-123.45"),
            (12345, 2, "123.45"),
            (150, 2, "1.50"),
            (-1, 3, "-0.001"),
            (0, 2, "0.00"),
            (7, 0, "7"),
            (-7, 0, "-7"),
            (1, 6, "0.000001"),
            (1, 7, "1E-7"),
            (100_000_000_000, 18, "1.00000000000E-7"),
            (0, 18, "0E-18"),
            (5, -2, "5E+2"),
        ] {
            let mut output = String::new();
            push_big_decimal(unscaled, scale, &mut output);
            assert_eq!(output, expected, "{unscaled} scale {scale}");
        }
    }
}
