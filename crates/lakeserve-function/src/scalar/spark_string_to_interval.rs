//! Spark's casts of strings to intervals, whose text depends on the fields of the type: `3` is an
//! INTERVAL DAY, `3 04:05` an INTERVAL DAY TO MINUTE. Each can be written as a literal, too.
//! <https://github.com/apache/spark/blob/v4.1.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/util/IntervalUtils.scala>

use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, Int64Array, IntervalMonthDayNanoArray};
use datafusion::arrow::datatypes::{DataType, Field, IntervalUnit};
use datafusion_common::{DataFusionError, Result, exec_datafusion_err, exec_err};
use lakeserve_common::spec::IntervalFieldType::{self, *};
use lakeserve_common::spec::{SPARK_INTERVAL_METADATA_KEY, SparkIntervalMetadata};
use lakeserve_common::utils::string::spark_trim_all;
use regex::{Captures, Regex};

use crate::scalar::datetime::spark_interval::string_to_calendar_interval;
use crate::scalar::datetime::utils::string_array_iter;
use crate::scalar::spark_cast::SparkCastMode;
use crate::scalar::spark_temporal_cast::from_counts;

/// Casts the strings in `array` to the interval type of `to`. Without ANSI mode, a malformed INTERVAL
/// is NULL, but one with fields an error.
pub(super) fn cast_strings_to_intervals(
    array: &ArrayRef,
    to: &Field,
    mode: SparkCastMode,
) -> Result<ArrayRef> {
    let strings = string_array_iter(array.as_ref())?;
    if matches!(
        to.data_type(),
        DataType::Interval(IntervalUnit::MonthDayNano)
    ) {
        let intervals = strings.map(|value| match value.map(string_to_calendar_interval) {
            Some(Err(error)) if mode == SparkCastMode::Fail => Err(error),
            interval => Ok(interval.and_then(Result::ok)),
        });
        return Ok(Arc::new(
            intervals.collect::<Result<IntervalMonthDayNanoArray>>()?,
        ));
    }
    let format = IntervalFormat::try_new(to)?;
    let counts = strings.map(|value| match value.map(|value| format.parse(value)) {
        Some(Err(error)) if mode != SparkCastMode::Null => Err(error),
        count => Ok(count.and_then(Result::ok)),
    });
    from_counts(counts.collect::<Result<Int64Array>>()?, to.data_type())
}

/// The text of the values of an interval type.
pub(crate) struct IntervalFormat {
    start: IntervalFieldType,
    regex: Regex,
    /// What the text looks like, for an error message.
    text: String,
    type_name: String,
}

/// The fields, their names, and the letters that stand for them in a format.
const FIELDS: [(IntervalFieldType, &str, &str); 6] = [
    (Year, "YEAR", "y"),
    (Month, "MONTH", "m"),
    (Day, "DAY", "d"),
    (Hour, "HOUR", "h"),
    (Minute, "MINUTE", "m"),
    (Second, "SECOND", "s"),
];

const SECOND: i64 = 1_000_000;

/// The months or microseconds in a field.
fn count_of(field: IntervalFieldType) -> i64 {
    match field {
        Year => 12,
        Month => 1,
        Day => 86_400 * SECOND,
        Hour => 3_600 * SECOND,
        Minute => 60 * SECOND,
        Second => SECOND,
    }
}

impl IntervalFormat {
    pub(crate) fn try_new(to: &Field) -> Result<Self> {
        let metadata = to.metadata().get(SPARK_INTERVAL_METADATA_KEY);
        let interval = metadata
            .map(|json| SparkIntervalMetadata::from_json(json))
            .transpose()
            .map_err(|error| exec_datafusion_err!("{error}"))?;
        let (start, end) = match interval {
            Some(interval) => (interval.start_field(), interval.end_field()),
            None if matches!(to.data_type(), DataType::Interval(_)) => (Year, Month),
            None => (Day, Second),
        };
        let digits = match start {
            Year | Month => "+",
            Day => "{1,9}",
            Hour => "{1,10}",
            Minute => "{1,12}",
            Second => "{1,13}",
        };
        let mut fields = format!("([+|-])?([0-9]{digits})");
        let mut text = String::from("[+|-]");
        let mut unit = String::new();
        for (field, name, letter) in FIELDS {
            if field == start {
                text += letter;
                unit += name;
            } else if start < field && field <= end {
                let (separator, digits) = match field {
                    Month => ("-", "+"),
                    Hour => (" ", "{1,2}"),
                    _ => (":", "{1,2}"),
                };
                fields += &format!("{separator}([0-9]{digits})");
                text += &format!("{separator}{letter}");
                if field == end {
                    unit += &format!(" TO {name}");
                }
            }
        }
        if end == Second {
            fields += "(\\.[0-9]{1,9})?";
            text += ".n";
        }
        let literal_unit = unit.replace(' ', "\\s+");
        let regex = format!("(?i)^(?:{fields}|INTERVAL\\s+([+|-])?'{fields}'\\s+{literal_unit})$");
        Ok(Self {
            start,
            regex: Regex::new(&regex).map_err(|error| exec_datafusion_err!("{error}"))?,
            text: format!("`{text}`, `INTERVAL [+|-]'{text}' {unit}`"),
            type_name: format!("interval {}", unit.to_lowercase()),
        })
    }

    /// The months or microseconds in the interval with this text.
    pub(crate) fn parse(&self, text: &str) -> Result<i64> {
        let trimmed = spark_trim_all(text);
        match self.regex.captures(trimmed) {
            Some(groups) => self.count(trimmed, &groups),
            None => {
                let kind = if self.start < Day {
                    "year-month"
                } else {
                    "day-time"
                };
                exec_err!(
                    "[INVALID_INTERVAL_FORMAT.UNMATCHED_FORMAT_STRING] Error parsing '{text}' to interval. Please ensure that the value provided is in a valid format for defining an interval. You can reference the documentation for the correct format. Interval string does not match {kind} format of {} when cast to {}: {text}.",
                    self.text,
                    self.type_name
                )
            }
        }
    }

    fn count(&self, text: &str, groups: &Captures) -> Result<i64> {
        let mut parts = groups
            .iter()
            .skip(1)
            .flatten()
            .map(|part| part.as_str())
            .peekable();
        let mut sign = 1;
        while let Some(part) = parts.next_if(|part| matches!(*part, "+" | "|" | "-")) {
            sign *= if part == "-" { -1 } else { 1 };
        }
        let mut count = 0_i64;
        let mut fields = FIELDS.iter().map(|(field, ..)| *field);
        for part in parts {
            let value = if let Some(fraction) = part.strip_prefix('.') {
                // Nanoseconds, of which microseconds remain.
                format!("{fraction:0<9}")[..6].parse().ok()
            } else {
                let field = fields.find(|field| *field >= self.start);
                let limit = match field {
                    _ if field == Some(self.start) => i64::MAX,
                    Some(Month) => 11,
                    Some(Hour) => 23,
                    _ => 59,
                };
                let value = part.parse::<i64>().ok().filter(|value| *value <= limit);
                value
                    .zip(field)
                    .and_then(|(value, field)| value.checked_mul(count_of(field)))
            };
            count = value
                .and_then(|value| count.checked_add(value))
                .ok_or_else(|| self.out_of_range(text))?;
        }
        let count = sign * count;
        if self.start < Day && i32::try_from(count).is_err() {
            return Err(self.out_of_range(text));
        }
        Ok(count)
    }

    fn out_of_range(&self, text: &str) -> DataFusionError {
        exec_datafusion_err!(
            "[INVALID_INTERVAL_FORMAT.INTERVAL_PARSING] Error parsing '{text}' to interval. Please ensure that the value provided is in a valid format for defining an interval. A field of the {} is out of range.",
            self.type_name
        )
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{Array, StringArray};
    use datafusion::arrow::datatypes::TimeUnit;

    use super::*;
    use crate::scalar::spark_cast::field_of_name;
    use crate::scalar::spark_temporal_cast::counts;

    fn cast(text: &str, unit: &str, mode: SparkCastMode) -> Result<Option<i64>> {
        let data_type = if unit.starts_with("interval year") || unit.starts_with("interval month") {
            DataType::Interval(IntervalUnit::YearMonth)
        } else {
            DataType::Duration(TimeUnit::Microsecond)
        };
        let array: ArrayRef = Arc::new(StringArray::from(vec![text]));
        let output = cast_strings_to_intervals(&array, &field_of_name(&data_type, unit)?, mode)?;
        output
            .is_valid(0)
            .then(|| counts(&output).map(|counts| counts.value(0)))
            .transpose()
    }

    #[test]
    fn the_text_of_an_interval_depends_on_its_fields() -> Result<()> {
        let of = |text, unit| cast(text, unit, SparkCastMode::Legacy);
        for (text, unit, seconds) in [
            ("3", "interval day", 3 * 86_400),
            (" -3 ", "interval hour", -3 * 3_600),
            ("+3", "interval minute", 180),
            ("1 2", "interval day to hour", 93_600),
            ("1 2:3", "interval day to minute", 93_780),
            ("-1 2:3:4", "interval day to second", -93_784),
            ("100:3", "interval hour to minute", 360_180),
            (
                "INTERVAL -'-1:30' MINUTE TO SECOND",
                "interval minute to second",
                90,
            ),
            ("interval '5' day", "interval day", 432_000),
        ] {
            assert_eq!(of(text, unit)?, Some(seconds * SECOND), "{text}");
        }
        assert_eq!(of("-1.23", "interval second")?, Some(-1_230_000));
        assert_eq!(of("1.1234567", "interval second")?, Some(1_123_456));
        assert_eq!(of("-1-11", "interval year to month")?, Some(-23));
        assert_eq!(of("2", "interval year")?, Some(24));
        for (text, unit) in [
            ("3 04", "interval day"),
            ("3", "interval day to hour"),
            ("1.5", "interval hour"),
            ("1 24:00", "interval day to minute"),
            ("1-12", "interval year to month"),
            ("interval '5' hour", "interval day"),
            ("178956971", "interval year"),
            ("x", "interval second"),
        ] {
            assert!(of(text, unit).is_err(), "{text}");
            assert_eq!(cast(text, unit, SparkCastMode::Null)?, None);
        }
        Ok(())
    }
}
