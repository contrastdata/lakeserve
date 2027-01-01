use datafusion::arrow::datatypes::IntervalMonthDayNano;
use datafusion_common::{Result, exec_datafusion_err};
use lakeserve_sql_analyzer::literal::interval::IntervalValue;
use lakeserve_sql_analyzer::parser::parse_interval;

// TODO: support alternative form of interval strings
//   In Spark, interval strings can be specified in two forms.
//   For example, the `INTERVAL HOUR` type can have the following string representations.
//   1. `[+|-]h`
//   2. `INTERVAL [+|-]'[+|-]h' HOUR`
//   The first form cannot be parsed since the start and end field information is lost in
//   Arrow types. Types such as `INTERVAL DAY` and `INTERVAL HOUR` has the same physical type
//   in Arrow, and we cannot distinguish `[+|-]d` from `[+|-]h`.

pub(crate) fn string_to_calendar_interval(value: &str) -> Result<IntervalMonthDayNano> {
    let interval = parse_interval(value).map_err(|e| exec_datafusion_err!("{e}"))?;
    match interval {
        IntervalValue::YearMonth { months, .. } => Ok(IntervalMonthDayNano {
            months,
            days: 0,
            nanoseconds: 0,
        }),
        IntervalValue::Microsecond { microseconds, .. } => {
            day_time_interval_to_calendar_interval(microseconds)
        }
        IntervalValue::MonthDayNanosecond {
            months,
            days,
            nanoseconds,
        } => Ok(IntervalMonthDayNano {
            months,
            days,
            nanoseconds,
        }),
    }
}

fn day_time_interval_to_calendar_interval(microseconds: i64) -> Result<IntervalMonthDayNano> {
    const MICROSECONDS_PER_DAY: i64 = 24 * 60 * 60 * 1_000_000;

    let days = i32::try_from(microseconds / MICROSECONDS_PER_DAY).map_err(|_| {
        exec_datafusion_err!("microseconds overflow for calendar interval: {microseconds}")
    })?;
    Ok(IntervalMonthDayNano {
        months: 0,
        days,
        nanoseconds: microseconds % MICROSECONDS_PER_DAY * 1_000,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn day_time_interval_preserves_calendar_days_and_microsecond_remainder() -> Result<()> {
        const MICROSECONDS_PER_DAY: i64 = 24 * 60 * 60 * 1_000_000;

        assert_eq!(
            day_time_interval_to_calendar_interval(MICROSECONDS_PER_DAY + 5)?,
            IntervalMonthDayNano::new(0, 1, 5_000)
        );
        assert_eq!(
            day_time_interval_to_calendar_interval(-MICROSECONDS_PER_DAY - 5)?,
            IntervalMonthDayNano::new(0, -1, -5_000)
        );
        Ok(())
    }
}
