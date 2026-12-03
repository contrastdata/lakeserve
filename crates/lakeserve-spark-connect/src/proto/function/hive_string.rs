//! Result rows as Spark prints them in its function examples (`HiveResult.hiveResultString`):
//! one string per row, with the columns separated by tabs.

use datafusion::arrow::array::{Array, ArrayRef, AsArray, RecordBatch};
use datafusion::arrow::datatypes::{
    DataType, DurationMicrosecondType, DurationMillisecondType, DurationNanosecondType,
    DurationSecondType, IntervalUnit, IntervalYearMonthType, TimeUnit,
};
use lakeserve_common_datafusion::display::{ArrayFormatter, FormatOptions};
use lakeserve_common_datafusion::variant::is_marked_variant_storage_type;

const MICROS_PER_SECOND: u64 = 1_000_000;
const MICROS_PER_MINUTE: u64 = 60 * MICROS_PER_SECOND;
const MICROS_PER_HOUR: u64 = 60 * MICROS_PER_MINUTE;
const MICROS_PER_DAY: u64 = 24 * MICROS_PER_HOUR;

/// Timestamps print in `time_zone`, the session time zone.
pub(super) fn hive_rows(batches: &[RecordBatch], time_zone: &str) -> Result<Vec<String>, String> {
    let options = FormatOptions::default().with_timezone(Some(time_zone));
    let mut rows = vec![];
    for batch in batches {
        for row in 0..batch.num_rows() {
            let values = batch
                .columns()
                .iter()
                .map(|column| hive_string(column.as_ref(), row, false, &options))
                .collect::<Result<Vec<_>, _>>()?;
            rows.push(values.join("\t"));
        }
    }
    Ok(rows)
}

/// Spark prints a null as `NULL` at the top level and `null` inside a value, and quotes strings
/// only inside a value.
fn hive_string(
    array: &dyn Array,
    row: usize,
    nested: bool,
    options: &FormatOptions,
) -> Result<String, String> {
    if array.is_null(row) || matches!(array.data_type(), DataType::Null) {
        return Ok(if nested { "null" } else { "NULL" }.to_string());
    }
    let value = match array.data_type() {
        DataType::Utf8 => quote(array.as_string::<i32>().value(row), nested),
        DataType::LargeUtf8 => quote(array.as_string::<i64>().value(row), nested),
        DataType::Utf8View => quote(array.as_string_view().value(row), nested),
        DataType::Binary => utf8(array.as_binary::<i32>().value(row)),
        DataType::LargeBinary => utf8(array.as_binary::<i64>().value(row)),
        DataType::BinaryView => utf8(array.as_binary_view().value(row)),
        DataType::FixedSizeBinary(_) => utf8(array.as_fixed_size_binary().value(row)),
        DataType::Interval(IntervalUnit::YearMonth) => {
            year_month(array.as_primitive::<IntervalYearMonthType>().value(row))
        }
        DataType::Duration(unit) => day_time(match unit {
            TimeUnit::Second => array
                .as_primitive::<DurationSecondType>()
                .value(row)
                .saturating_mul(1_000_000),
            TimeUnit::Millisecond => array
                .as_primitive::<DurationMillisecondType>()
                .value(row)
                .saturating_mul(1_000),
            TimeUnit::Microsecond => array.as_primitive::<DurationMicrosecondType>().value(row),
            TimeUnit::Nanosecond => {
                array.as_primitive::<DurationNanosecondType>().value(row) / 1_000
            }
        }),
        DataType::List(_) => sequence(&array.as_list::<i32>().value(row), options)?,
        DataType::LargeList(_) => sequence(&array.as_list::<i64>().value(row), options)?,
        DataType::FixedSizeList(_, _) => sequence(&array.as_fixed_size_list().value(row), options)?,
        DataType::Map(_, _) => {
            let entries = array.as_map().value(row);
            // Spark sorts the printed entries.
            let mut items = (0..entries.len())
                .map(|i| {
                    Ok(format!(
                        "{}:{}",
                        hive_string(entries.column(0).as_ref(), i, true, options)?,
                        hive_string(entries.column(1).as_ref(), i, true, options)?
                    ))
                })
                .collect::<Result<Vec<_>, String>>()?;
            items.sort();
            format!("{{{}}}", items.join(","))
        }
        DataType::Struct(fields) if !is_marked_variant_storage_type(array.data_type()) => {
            let items = fields
                .iter()
                .zip(array.as_struct().columns())
                .map(|(field, column)| {
                    Ok(format!(
                        "\"{}\":{}",
                        field.name(),
                        hive_string(column.as_ref(), row, true, options)?
                    ))
                })
                .collect::<Result<Vec<_>, String>>()?;
            format!("{{{}}}", items.join(","))
        }
        // Numbers, decimals, dates, timestamps, times, calendar intervals and variants print as
        // Spark casts them to strings, timestamps in the session time zone.
        _ => ArrayFormatter::try_new(array, options)
            .and_then(|formatter| formatter.value(row).try_to_string())
            .map_err(|e| e.to_string())?,
    };
    Ok(value)
}

fn quote(value: &str, nested: bool) -> String {
    if nested {
        format!("\"{value}\"")
    } else {
        value.to_string()
    }
}

fn utf8(value: &[u8]) -> String {
    String::from_utf8_lossy(value).into_owned()
}

fn sequence(values: &ArrayRef, options: &FormatOptions) -> Result<String, String> {
    let items = (0..values.len())
        .map(|i| hive_string(values.as_ref(), i, true, options))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(format!("[{}]", items.join(",")))
}

/// `1-2` for one year and two months.
fn year_month(months: i32) -> String {
    let sign = if months < 0 { "-" } else { "" };
    let months = months.unsigned_abs();
    format!("{sign}{}-{}", months / 12, months % 12)
}

/// `1 02:03:04.000000000` for one day, two hours, three minutes and four seconds.
fn day_time(micros: i64) -> String {
    let sign = if micros < 0 { "-" } else { "" };
    let micros = micros.unsigned_abs();
    let days = micros / MICROS_PER_DAY;
    let hours = micros % MICROS_PER_DAY / MICROS_PER_HOUR;
    let minutes = micros % MICROS_PER_HOUR / MICROS_PER_MINUTE;
    let seconds = micros % MICROS_PER_MINUTE / MICROS_PER_SECOND;
    let nanos = micros % MICROS_PER_SECOND * 1_000;
    format!("{sign}{days} {hours:02}:{minutes:02}:{seconds:02}.{nanos:09}")
}

#[cfg(test)]
mod tests {
    use super::{day_time, year_month};

    #[test]
    fn intervals_print_in_hive_style() {
        assert_eq!(year_month(13), "1-1");
        assert_eq!(year_month(-13), "-1-1");
        assert_eq!(day_time(131_401_001_001), "1 12:30:01.001001000");
        assert_eq!(day_time(-2_000_000), "-0 00:00:02.000000000");
    }
}
