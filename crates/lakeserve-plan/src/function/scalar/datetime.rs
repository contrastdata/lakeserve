use std::sync::Arc;

use datafusion::arrow::compute::can_cast_types;
use datafusion::arrow::datatypes::{
    DataType, IntervalDayTimeType, IntervalUnit, IntervalYearMonthType, TimeUnit,
};
use datafusion::functions::expr_fn;
use datafusion_common::{DFSchemaRef, ScalarValue};
use datafusion_expr::expr::{self, Expr};
use datafusion_expr::{
    BinaryExpr, ExprSchemable, HigherOrderUDF, Operator, ScalarUDF, cast, lit, try_cast, when,
};
use datafusion_functions::core::expr_ext::FieldAccessor;
use datafusion_spark::function::datetime::make_dt_interval::SparkMakeDtInterval;
use datafusion_spark::function::datetime::make_interval::SparkMakeInterval;
use lakeserve_common::utils::datetime::{
    MICROS_PER_DAY, is_fixed_zero_offset_timezone, time_unit_to_multiplier,
};
use lakeserve_common_datafusion::literal::LiteralEvaluator;
use lakeserve_common_datafusion::utils::items::ItemTaker;
use lakeserve_common_datafusion::variant::is_variant_storage_field;
use lakeserve_function::scalar::datetime::convert_tz::{ConvertTz, ConvertTzLazy};
use lakeserve_function::scalar::datetime::spark_date::SparkDate;
use lakeserve_function::scalar::datetime::spark_date_format::SparkDateFormat;
use lakeserve_function::scalar::datetime::spark_date_part::SparkDatePart;
use lakeserve_function::scalar::datetime::spark_date_trunc::SparkDateTrunc;
use lakeserve_function::scalar::datetime::spark_last_day::SparkLastDay;
use lakeserve_function::scalar::datetime::spark_make_time::SparkMakeTime;
use lakeserve_function::scalar::datetime::spark_make_timestamp_ntz::SparkMakeTimestampNtz;
use lakeserve_function::scalar::datetime::spark_make_ym_interval::SparkMakeYmInterval;
use lakeserve_function::scalar::datetime::spark_next_day::SparkNextDay;
use lakeserve_function::scalar::datetime::spark_time::SparkTime;
use lakeserve_function::scalar::datetime::spark_time_bucket::{BucketSize, SparkTimeBucket};
use lakeserve_function::scalar::datetime::spark_time_diff::SparkTimeDiff;
use lakeserve_function::scalar::datetime::spark_time_trunc::SparkTimeTrunc;
use lakeserve_function::scalar::datetime::spark_timestamp::SparkTimestamp;
use lakeserve_function::scalar::datetime::spark_trunc::{
    DATE_TRUNC_UNITS, DateTruncUnit, SparkTrunc,
};
use lakeserve_function::scalar::datetime::spark_unix_timestamp::SparkUnixTimestamp;
use lakeserve_function::scalar::datetime::spark_window_buckets::SparkWindowBuckets;
use lakeserve_function::scalar::datetime::spark_year::SparkYear;
use lakeserve_function::scalar::datetime::timestamp_cast::{
    cast_timestamp_ltz_to_ntz, cast_timestamp_ntz_to_ltz,
};
use lakeserve_function::scalar::datetime::timestamp_now::TimestampNow;
use lakeserve_function::scalar::explode::{Explode, ExplodeKind};
use lakeserve_function::scalar::misc::raise_error::RaiseError;
use lakeserve_sql_analyzer::literal::interval::IntervalValue;
use lakeserve_sql_analyzer::parser::parse_interval;

use super::lambda::lambda_with_fresh_parameter;
use crate::config::DefaultTimestampType;
use crate::error::{PlanError, PlanResult};
use crate::function::common::{
    ScalarFunction, ScalarFunctionBuilder, ScalarFunctionInput, expr_contains_spark_cast_to_variant,
};
use crate::function::datetime_utils::{
    add_interval_in_session_timezone, floor_divide, has_constant_offset,
    with_session_timezone_label,
};

fn integer_part(expr: Expr, part: &str) -> Expr {
    if matches!(expr, Expr::Literal(ScalarValue::Null, _)) {
        return lit(ScalarValue::Int32(None));
    }
    cast(
        expr_fn::date_part(lit(part.to_uppercase()), expr),
        DataType::Int32,
    )
}

/// A function of a date or timestamp. A NULL without a type is a TIMESTAMP.
fn of_timestamp(function: impl Fn(Expr) -> Expr + Send + Sync + 'static) -> ScalarFunction {
    ScalarFunctionBuilder::custom(move |input| {
        let arg = input.arguments.one()?;
        let arg = match arg.get_type(input.function_context.schema)? {
            DataType::Null => cast(arg, DataType::Timestamp(TimeUnit::Microsecond, None)),
            _ => arg,
        };
        Ok(function(arg))
    })
}

fn years(arg: Expr) -> Expr {
    integer_part(arg, "YEAR")
}

fn trunc_part_conversion(part: Expr) -> Expr {
    Expr::Case(expr::Case {
        expr: None,
        when_then_expr: vec![
            (
                Box::new(
                    part.clone()
                        .ilike(lit("mon"))
                        .or(part.clone().ilike(lit("mm"))),
                ),
                Box::new(lit("month")),
            ),
            (
                Box::new(
                    part.clone()
                        .ilike(lit("yy"))
                        .or(part.clone().ilike(lit("yyyy"))),
                ),
                Box::new(lit("year")),
            ),
            (
                Box::new(part.clone().ilike(lit("dd"))),
                Box::new(lit("day")),
            ),
        ],
        else_expr: Some(Box::new(part)),
    })
}

fn trunc(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let (date, part) = input.arguments.two()?;
    let plain_date = matches!(date, Expr::Column(_) | Expr::Literal(..))
        && date.get_type(input.function_context.schema)? == DataType::Date32;
    // Spark truncates the date of a TIMESTAMP in the session time zone.
    let date = with_session_timezone_label(
        date,
        input.function_context.schema,
        &input.function_context.plan_config.session_timezone_label(),
    )?;
    let date = if date.get_type(input.function_context.schema)?.is_string() {
        ScalarUDF::from(SparkDate::new(
            !input.function_context.plan_config.ansi_mode,
        ))
        .call(vec![date])
    } else {
        cast(date, DataType::Date32)
    };
    let trunc = ScalarUDF::from(SparkTrunc::default());
    if let Expr::Literal(value, _) = &part
        && let Some(format) = value.try_as_str()
    {
        return Ok(if format.and_then(DateTruncUnit::parse).is_some() {
            trunc.call(vec![date, cast(part, DataType::Utf8)])
        } else {
            lit(ScalarValue::Date32(None))
        });
    }
    let part = cast(part, DataType::Utf8);
    if plain_date {
        return Ok(trunc.call(vec![date, part]));
    }
    // Spark evaluates the format first. An invalid format must skip even a failing date cast.
    let branches = DATE_TRUNC_UNITS
        .iter()
        .map(|(name, _)| {
            (
                Box::new(lit(*name)),
                Box::new(trunc.call(vec![date.clone(), lit(*name)])),
            )
        })
        .collect();
    Ok(Expr::Case(expr::Case::new(
        Some(Box::new(expr_fn::lower(part))),
        branches,
        Some(Box::new(lit(ScalarValue::Date32(None)))),
    )))
}

fn date_trunc(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let (part, timestamp) = input.arguments.two()?;
    let timezone = input.function_context.plan_config.session_timezone_label();
    // Spark casts the input to TIMESTAMP before truncating it in the session zone.
    let timestamp = match timestamp.get_type(input.function_context.schema)? {
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
            ScalarUDF::from(SparkTimestamp::try_new(
                Some(input.function_context.plan_config.session_timezone.clone()),
                input.function_context.plan_config.ansi_mode,
                false,
            )?)
            .call(vec![timestamp])
        }
        DataType::Timestamp(_, None) => cast_timestamp_ntz_to_ltz(timestamp, &timezone, false),
        DataType::Date32 | DataType::Date64 => cast_timestamp_ntz_to_ltz(
            cast(timestamp, DataType::Timestamp(TimeUnit::Microsecond, None)),
            &timezone,
            false,
        ),
        _ => timestamp,
    };
    // Spark truncates TIMESTAMP in the session time zone, whatever zone labels the values.
    let timestamp =
        with_session_timezone_label(timestamp, input.function_context.schema, &timezone)?;
    let truncated =
        ScalarUDF::from(SparkDateTrunc::new()).call(vec![trunc_part_conversion(part), timestamp]);
    let truncated = match truncated.get_type(input.function_context.schema)? {
        DataType::Timestamp(TimeUnit::Microsecond, _) => truncated,
        DataType::Timestamp(_, tz) => {
            cast(truncated, DataType::Timestamp(TimeUnit::Microsecond, tz))
        }
        other => Err(PlanError::InternalError(format!(
            "date_trunc expected a timestamp result, got {other:?}"
        )))?,
    };
    Ok(truncated)
}

fn interval_arithmetic(input: ScalarFunctionInput, unit: &str, op: Operator) -> PlanResult<Expr> {
    let schema = input.function_context.schema;
    let (date, interval) = input.arguments.two()?;
    // An integer count that reads a column is added as a number: making the interval from text
    // formats and parses a string for each row. A constant count folds into an interval literal,
    // which keeps the order of the dates.
    let integer_count = !interval.column_refs().is_empty()
        && interval
            .get_type(schema)
            .is_ok_and(|data_type| data_type.is_integer());

    let interval = match unit.to_lowercase().as_str() {
        "years" | "year" => match interval {
            Expr::Literal(ScalarValue::Int32(Some(years)), metadata) => Expr::Literal(
                ScalarValue::IntervalYearMonth(Some(IntervalYearMonthType::make_value(years, 0))),
                metadata,
            ),
            // Months as a BIGINT, so that a count too large fails the cast instead of wrapping.
            _ if integer_count => cast(
                cast(
                    cast(cast(interval, DataType::Int32), DataType::Int64) * lit(12_i64),
                    DataType::Int32,
                ),
                DataType::Interval(IntervalUnit::YearMonth),
            ),
            _ => cast(
                format_interval(interval, "years"),
                DataType::Interval(IntervalUnit::YearMonth),
            ),
        },
        "months" | "month" => match interval {
            Expr::Literal(ScalarValue::Int32(Some(months)), metadata) => Expr::Literal(
                ScalarValue::IntervalYearMonth(Some(IntervalYearMonthType::make_value(0, months))),
                metadata,
            ),
            // A year-month interval holds its months as an INT.
            _ if integer_count => cast(
                cast(interval, DataType::Int32),
                DataType::Interval(IntervalUnit::YearMonth),
            ),
            _ => cast(
                format_interval(interval, "months"),
                DataType::Interval(IntervalUnit::YearMonth),
            ),
        },
        "days" | "day" => match interval {
            Expr::Literal(ScalarValue::Int32(Some(days)), metadata) => Expr::Literal(
                ScalarValue::IntervalDayTime(Some(IntervalDayTimeType::make_value(days, 0))),
                metadata,
            ),
            // Spark adds the days to the date's day number as an INT, which wraps on overflow,
            // as `date + days` does.
            _ if integer_count => {
                return Ok(cast(
                    Expr::BinaryExpr(BinaryExpr {
                        left: Box::new(cast(cast(date, DataType::Date32), DataType::Int32)),
                        op,
                        right: Box::new(cast(interval, DataType::Int32)),
                    }),
                    DataType::Date32,
                ));
            }
            _ => cast(
                format_interval(interval, "days"),
                DataType::Interval(IntervalUnit::DayTime),
            ),
        },
        _ => {
            return Err(PlanError::invalid(format!(
                "add_interval does not support interval unit type '{unit}'"
            )));
        }
    };
    Ok(Expr::BinaryExpr(BinaryExpr {
        left: Box::new(cast(date, DataType::Date32)),
        op,
        right: Box::new(interval),
    }))
}

fn format_interval(interval: Expr, unit: &str) -> Expr {
    Expr::BinaryExpr(BinaryExpr {
        left: Box::new(interval),
        op: Operator::StringConcat,
        right: Box::new(lit(format!(" {unit}"))),
    })
}

fn timestampadd_interval(function_name: &str, unit: &str, quantity: Expr) -> PlanResult<Expr> {
    let zero_i32 = || lit(0_i32);
    let zero_f64 = || lit(0_f64);
    let quantity_i32 = || cast(quantity.clone(), DataType::Int32);
    let quantity_f64 = || cast(quantity.clone(), DataType::Float64);
    let make_interval = |args: Vec<Expr>| ScalarUDF::from(SparkMakeInterval::new()).call(args);
    let make_dt_interval = |args: Vec<Expr>| ScalarUDF::from(SparkMakeDtInterval::new()).call(args);

    let normalized = unit.trim().to_uppercase();
    match normalized.as_str() {
        "YEAR" => Ok(make_interval(vec![quantity_i32()])),
        "QUARTER" => Ok(make_interval(vec![
            zero_i32(),
            cast(quantity.clone() * lit(3_i32), DataType::Int32),
        ])),
        "MONTH" => Ok(make_interval(vec![zero_i32(), quantity_i32()])),
        "WEEK" => Ok(make_dt_interval(vec![
            cast(quantity.clone() * lit(7_i32), DataType::Int32),
            zero_i32(),
            zero_i32(),
            zero_f64(),
        ])),
        "DAY" | "DAYOFYEAR" => Ok(make_dt_interval(vec![
            quantity_i32(),
            zero_i32(),
            zero_i32(),
            zero_f64(),
        ])),
        "HOUR" => Ok(make_dt_interval(vec![
            zero_i32(),
            quantity_i32(),
            zero_i32(),
            zero_f64(),
        ])),
        "MINUTE" => Ok(make_dt_interval(vec![
            zero_i32(),
            zero_i32(),
            quantity_i32(),
            zero_f64(),
        ])),
        "SECOND" => Ok(make_dt_interval(vec![
            zero_i32(),
            zero_i32(),
            zero_i32(),
            quantity_f64(),
        ])),
        "MILLISECOND" => Ok(make_dt_interval(vec![
            zero_i32(),
            zero_i32(),
            zero_i32(),
            quantity_f64() / lit(1_000_f64),
        ])),
        "MICROSECOND" => Ok(make_dt_interval(vec![
            zero_i32(),
            zero_i32(),
            zero_i32(),
            quantity_f64() / lit(1_000_000_f64),
        ])),
        _ => Err(PlanError::invalid(format!(
            "{function_name} does not support interval unit type '{unit}'"
        ))),
    }
}

fn timestampadd_with_name(input: ScalarFunctionInput, function_name: &str) -> PlanResult<Expr> {
    let (unit, quantity, timestamp) = input.arguments.three()?;
    let unit = match &unit {
        Expr::Literal(ScalarValue::Utf8(Some(s)), _)
        | Expr::Literal(ScalarValue::LargeUtf8(Some(s)), _) => s.clone(),
        Expr::Column(col) => col.name().to_string(),
        _ => {
            return Err(PlanError::invalid(format!(
                "{function_name} unit must be a string literal or keyword"
            )));
        }
    };
    let interval = timestampadd_interval(function_name, &unit, quantity)?;
    // Spark adds to a TIMESTAMP_NTZ value as a wall-clock time, and keeps its type.
    if let DataType::Timestamp(_, None) = timestamp.get_type(input.function_context.schema)? {
        return Ok(timestamp + interval);
    }
    let timezone = input.function_context.plan_config.session_timezone_label();
    let timestamp = cast(
        timestamp,
        DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::clone(&timezone))),
    );
    // Spark adds days, weeks, months, quarters and years to the wall-clock time in the session
    // time zone, and shorter units to the instant (`DateTimeUtils.timestampAdd`).
    let calendar_unit = matches!(
        unit.trim().to_uppercase().as_str(),
        "DAY" | "DAYOFYEAR" | "WEEK" | "MONTH" | "QUARTER" | "YEAR"
    );
    if calendar_unit && !has_constant_offset(&timezone) {
        return Ok(add_interval_in_session_timezone(
            timestamp, interval, false, &timezone, false,
        ));
    }
    Ok(timestamp + interval)
}

fn timestampadd(input: ScalarFunctionInput) -> PlanResult<Expr> {
    timestampadd_with_name(input, "timestampadd")
}

fn dateadd(input: ScalarFunctionInput, function_name: &str) -> PlanResult<Expr> {
    match input.arguments.len() {
        2 => interval_arithmetic(input, "days", Operator::Plus),
        3 => timestampadd_with_name(input, function_name),
        _ => Err(PlanError::invalid(format!(
            "{function_name} requires 2 or 3 arguments"
        ))),
    }
}

/// Spark's `make_date`. A date that does not exist is an error, or NULL without ANSI mode.
fn make_date(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let (year, month, day) = input.arguments.three()?;
    if let Some(Expr::Literal(_, metadata)) = [&year, &month, &day]
        .into_iter()
        .find(|argument| matches!(argument, Expr::Literal(ScalarValue::Null, _)))
    {
        return Ok(Expr::Literal(ScalarValue::Date32(None), metadata.clone()));
    }
    let [year, month, day] = [year, month, day].map(|part| cast(part, DataType::Int32));
    if input.function_context.plan_config.ansi_mode {
        return Ok(expr_fn::make_date(year, month, day));
    }
    let midnight = [lit(0), lit(0), lit(0)];
    let parts = [year, month, day].into_iter().chain(midnight).collect();
    Ok(cast(
        ScalarUDF::from(SparkMakeTimestampNtz::new(true)).call(parts),
        DataType::Date32,
    ))
}

/// Days between two dates, an INT as Spark's `DateDiff` gives.
fn date_days_arithmetic(dt1: Expr, dt2: Expr, op: Operator) -> Expr {
    let (dt1, dt2) = match (&dt1, &dt2) {
        (Expr::Literal(ScalarValue::Date32(_), _), Expr::Literal(ScalarValue::Date32(_), _)) => {
            (dt1, dt2)
        }
        _ => (cast(dt1, DataType::Date32), cast(dt2, DataType::Date32)),
    };
    let dt1 = cast(dt1, DataType::Int32);
    let dt2 = cast(dt2, DataType::Int32);
    Expr::BinaryExpr(BinaryExpr {
        left: Box::new(dt1),
        op,
        right: Box::new(dt2),
    })
}

fn timestamp_micros(expr: Expr) -> Expr {
    cast(
        cast(expr, DataType::Timestamp(TimeUnit::Microsecond, None)),
        DataType::Int64,
    )
}

/// Spark's `LocalDateTime.until(end, DAYS)`, which counts whole days and truncates toward zero.
fn timestamp_day_diff(start: Expr, end: Expr) -> Expr {
    let day = lit(86_400_000_000_i64);
    let day_number = |value: Expr| {
        let micros = timestamp_micros(value);
        micros.clone() / day.clone()
            - when((micros.clone() % day.clone()).lt(lit(0_i64)), lit(1_i64))
                .otherwise(lit(0_i64))
                .unwrap_or(lit(0_i64))
    };
    let start = cast(start, DataType::Timestamp(TimeUnit::Microsecond, None));
    let end = cast(end, DataType::Timestamp(TimeUnit::Microsecond, None));
    let days = day_number(end.clone()) - day_number(start.clone());
    let (start_time, end_time) = (timestamp_time_micros(start), timestamp_time_micros(end));
    days.clone()
        - when(
            days.clone()
                .gt(lit(0_i64))
                .and(end_time.clone().lt(start_time.clone())),
            lit(1_i64),
        )
        .when(
            days.lt(lit(0_i64)).and(end_time.gt(start_time)),
            lit(-1_i64),
        )
        .otherwise(lit(0_i64))
        .unwrap_or(lit(0_i64))
}

/// Microseconds since midnight. `date_trunc` works in nanoseconds, which fail outside 1677-2262.
fn timestamp_time_micros(expr: Expr) -> Expr {
    let day = lit(86_400_000_000_i64);
    ((timestamp_micros(expr) % day.clone()) + day.clone()) % day
}

fn timestamp_months(expr: Expr) -> Expr {
    integer_part(expr.clone(), "YEAR") * lit(12) + integer_part(expr, "MONTH")
}

/// Spark's `LocalDateTime.until(end, MONTHS)`, which moves the end date a day toward the start when
/// its time of day is not reached, and then counts whole months by the day of month.
fn timestamp_month_diff(start: Expr, end: Expr) -> PlanResult<Expr> {
    let start = cast(start, DataType::Timestamp(TimeUnit::Microsecond, None));
    let end = cast(end, DataType::Timestamp(TimeUnit::Microsecond, None));
    let start_date = cast(start.clone(), DataType::Date32);
    let end_date = cast(end.clone(), DataType::Date32);
    let start_time = timestamp_time_micros(start);
    let end_time = timestamp_time_micros(end);
    let end_day = cast(end_date.clone(), DataType::Int32);
    let end_date = cast(
        when(
            end_date
                .clone()
                .gt(start_date.clone())
                .and(end_time.clone().lt(start_time.clone())),
            end_day.clone() - lit(1_i32),
        )
        .when(
            end_date.lt(start_date.clone()).and(end_time.gt(start_time)),
            end_day.clone() + lit(1_i32),
        )
        .otherwise(end_day)?,
        DataType::Date32,
    );
    let packed = |date: Expr| {
        cast(timestamp_months(date.clone()), DataType::Int64) * lit(32_i64)
            + cast(integer_part(date, "DAY"), DataType::Int64)
    };
    Ok((packed(end_date) - packed(start_date)) / lit(32_i64))
}

fn timestampdiff_calendar_unit(unit: &str, start: Expr, end: Expr) -> PlanResult<Expr> {
    let months = timestamp_month_diff(start, end)?;
    match unit {
        "MONTH" => Ok(months),
        "QUARTER" => Ok(months / lit(3_i64)),
        "YEAR" => Ok(months / lit(12_i64)),
        _ => Err(PlanError::internal(format!(
            "invalid timestampdiff calendar unit: {unit}"
        ))),
    }
}

fn timestampdiff_fixed_unit(unit: &str, start: Expr, end: Expr) -> Expr {
    let start_ts = timestamp_micros(start);
    let end_ts = timestamp_micros(end);
    let diff_micros = cast(
        Expr::BinaryExpr(BinaryExpr {
            left: Box::new(end_ts),
            op: Operator::Minus,
            right: Box::new(start_ts),
        }),
        DataType::Int64,
    );
    let divisor = match unit {
        "MILLISECOND" => 1_000i64,
        "SECOND" => 1_000_000i64,
        "MINUTE" => 60_000_000i64,
        "HOUR" => 3_600_000_000i64,
        "WEEK" => 7 * 24 * 3_600_000_000i64,
        _ => 1i64,
    };
    diff_micros / lit(divisor)
}

fn datediff(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let ScalarFunctionInput {
        arguments: args,
        function_context,
    } = input;
    match args.len() {
        2 => {
            let [start, end] = <[Expr; 2]>::try_from(args)
                .map_err(|_| PlanError::invalid("datediff requires 2 or 3 arguments"))?;
            Ok(date_days_arithmetic(start, end, Operator::Minus))
        }
        3 => {
            let [unit, start, end] = <[Expr; 3]>::try_from(args)
                .map_err(|_| PlanError::invalid("datediff requires 2 or 3 arguments"))?;
            let unit_str = match &unit {
                Expr::Literal(ScalarValue::Utf8(Some(s)), _)
                | Expr::Literal(ScalarValue::LargeUtf8(Some(s)), _) => s.to_uppercase(),
                Expr::Column(col) => col.name().to_uppercase(),
                _ => {
                    return Err(PlanError::invalid(
                        "datediff unit must be a string literal or keyword",
                    ));
                }
            };
            match unit_str.as_str() {
                // Spark counts every unit between the wall-clock times in the session time zone.
                "DAY" | "MONTH" | "YEAR" | "QUARTER" | "HOUR" | "MINUTE" | "SECOND"
                | "MILLISECOND" | "MICROSECOND" | "WEEK" => {
                    // The session time zone as configured, which `ConvertTz` reads like Spark. The
                    // label would read an offset with seconds as UTC.
                    let session_timezone = &function_context.plan_config.session_timezone;
                    let timezone = session_timezone.as_ref();
                    let is_fixed_offset =
                        timezone.starts_with(['+', '-']) || is_fixed_zero_offset_timezone(timezone);
                    let is_ltz = |value: &Expr| {
                        matches!(
                            value.get_type(function_context.schema),
                            Ok(DataType::Timestamp(_, Some(_)))
                        )
                    };
                    let has_ltz = is_ltz(&start) || is_ltz(&end);
                    let local = |value: Expr| -> PlanResult<Expr> {
                        Ok(match value.get_type(function_context.schema)? {
                            DataType::Timestamp(_, Some(_)) => {
                                cast_timestamp_ltz_to_ntz(value, session_timezone, false)
                            }
                            // Spark casts TIMESTAMP_NTZ to TIMESTAMP when the other value is one,
                            // which moves a wall-clock time in a DST gap forward, and fails with
                            // long overflow near the ends of the range, also at a fixed offset.
                            DataType::Timestamp(_, None)
                                if has_ltz && !is_fixed_zero_offset_timezone(timezone) =>
                            {
                                cast_timestamp_ltz_to_ntz(
                                    cast_timestamp_ntz_to_ltz(value, session_timezone, false),
                                    session_timezone,
                                    false,
                                )
                            }
                            _ => value,
                        })
                    };
                    // A fixed offset moves both wall-clock times of TIMESTAMP values alike.
                    let same_offset = is_fixed_offset && is_ltz(&start) && is_ltz(&end);
                    match unit_str.as_str() {
                        "DAY" => Ok(timestamp_day_diff(local(start)?, local(end)?)),
                        "HOUR" | "MINUTE" | "SECOND" | "MILLISECOND" | "MICROSECOND" | "WEEK" => {
                            let (start, end) = match same_offset {
                                true => (start, end),
                                false => (local(start)?, local(end)?),
                            };
                            Ok(timestampdiff_fixed_unit(&unit_str, start, end))
                        }
                        _ => timestampdiff_calendar_unit(&unit_str, local(start)?, local(end)?),
                    }
                }
                other => Err(PlanError::unsupported(format!("datediff unit: {other}"))),
            }
        }
        n => Err(PlanError::invalid(format!(
            "datediff requires 2 or 3 arguments, got {n}"
        ))),
    }
}

fn session_timezone(input: &ScalarFunctionInput) -> Expr {
    lit(input
        .function_context
        .plan_config
        .session_timezone
        .to_string())
}

/// Formats the date of a value. `to_char` formats TIMESTAMP values in nanoseconds, which fail
/// before 1677, so they are cast to the date in the time zone of their label, which `to_char`
/// would read.
fn date_to_char(input: ScalarFunctionInput, format: &str) -> PlanResult<Expr> {
    let value = input.arguments.one()?;
    let value = match value.get_type(input.function_context.schema)? {
        DataType::Timestamp(_, Some(_)) => cast(value, DataType::Date32),
        _ => value,
    };
    Ok(expr_fn::to_char(value, lit(format)))
}

fn current_timezone(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let session_tz = session_timezone(&input);
    input.arguments.zero()?;
    Ok(session_tz)
}

fn coerce_datetime_format(
    function_name: &str,
    format: Expr,
    schema: &DFSchemaRef,
) -> PlanResult<Expr> {
    let data_type = format.get_type(schema)?;
    if data_type.is_nested() {
        Err(PlanError::invalid(format!(
            "{function_name} format argument must be a string, got {data_type}"
        )))
    } else if data_type.is_string() {
        Ok(format)
    } else {
        Ok(cast(format, DataType::Utf8))
    }
}

fn declare_nullable_result(expr: Expr, nullable: bool, schema: &DFSchemaRef) -> PlanResult<Expr> {
    if nullable && !expr.nullable(schema)? {
        let null = lit(ScalarValue::try_from(&expr.get_type(schema)?)?);
        Ok(when(lit(true), expr).otherwise(null)?)
    } else {
        Ok(expr)
    }
}

fn to_date(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let null_on_error = !input.function_context.plan_config.ansi_mode;
    parse_date(input, null_on_error)
}

/// Spark's `try_to_date`: `to_date`, with NULL for what it cannot parse.
fn try_to_date(input: ScalarFunctionInput) -> PlanResult<Expr> {
    parse_date(input, true)
}

fn parse_date(input: ScalarFunctionInput, null_on_error: bool) -> PlanResult<Expr> {
    if input.arguments.len() == 1 {
        // If format is not supplied, the function is a synonym for cast(expr AS DATE).
        let expr = input.arguments[0].clone();
        let data_type = expr.get_type(input.function_context.schema)?;
        if data_type.is_string() || data_type.is_numeric() || data_type == DataType::Boolean {
            let expr = if data_type.is_string() {
                expr
            } else {
                cast(expr, DataType::Utf8)
            };
            Ok(ScalarUDF::from(SparkDate::new(null_on_error)).call(vec![expr]))
        } else {
            Ok(cast(expr, DataType::Date32))
        }
    } else if input.arguments.len() == 2 {
        let expr = input.arguments[0].clone();
        let format = coerce_datetime_format(
            "to_date",
            input.arguments[1].clone(),
            input.function_context.schema,
        )?;
        let expr_type = expr.get_type(input.function_context.schema);
        let date = match &expr_type {
            Ok(DataType::Timestamp(_, _)) => Some(expr_fn::to_local_time(vec![expr.clone()])),
            Ok(DataType::Date32 | DataType::Date64) => Some(expr.clone()),
            _ => None,
        };
        if let Some(date) = date {
            let nullable = null_on_error
                || expr.nullable(input.function_context.schema)?
                || format.nullable(input.function_context.schema)?;
            return declare_nullable_result(
                cast(date, DataType::Date32),
                nullable,
                input.function_context.schema,
            );
        }
        // Spark implicitly casts atomic inputs to string before formatted parsing.
        // Leave nested inputs to the parser's existing type rejection.
        let expr = match expr_type {
            Ok(data_type) if data_type.is_string() || data_type.is_nested() => expr,
            _ => cast(expr, DataType::Utf8),
        };
        Ok(ScalarUDF::from(SparkDate::new(null_on_error)).call(vec![expr, format]))
    } else {
        Err(PlanError::invalid("to_date requires 1 or 2 arguments"))
    }
}

fn validate_unix_timestamp_format(format: &Expr, schema: &DFSchemaRef) -> PlanResult<()> {
    match format.get_type(schema)? {
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Null => Ok(()),
        data_type => Err(PlanError::invalid(format!(
            "unix_timestamp format argument must be a string, got {data_type}"
        ))),
    }
}

fn unix_timestamp(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let timezone = input.function_context.plan_config.session_timezone.clone();
    let ansi_mode = input.function_context.plan_config.ansi_mode;
    if input.arguments.is_empty() {
        let expr = ScalarUDF::from(TimestampNow::new(timezone, TimeUnit::Second)).call(vec![]);
        Ok(cast(expr, DataType::Int64))
    } else if input.arguments.len() == 1 {
        Ok(ScalarUDF::from(SparkUnixTimestamp::new(timezone, ansi_mode)).call(input.arguments))
    } else if input.arguments.len() == 2 {
        let (expr, format) = input.arguments.two()?;
        if matches!(
            expr.get_type(input.function_context.schema)?,
            DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, _) | DataType::Null
        ) {
            validate_unix_timestamp_format(&format, input.function_context.schema)?;
            let nullable = !ansi_mode
                || expr.nullable(input.function_context.schema)?
                || format.nullable(input.function_context.schema)?;
            let result =
                ScalarUDF::from(SparkUnixTimestamp::new(timezone, ansi_mode)).call(vec![expr]);
            declare_nullable_result(result, nullable, input.function_context.schema)
        } else {
            Ok(
                ScalarUDF::from(SparkUnixTimestamp::new(timezone, ansi_mode))
                    .call(vec![expr, format]),
            )
        }
    } else {
        Err(PlanError::invalid(
            "unix_timestamp requires 0, 1, or 2 arguments",
        ))
    }
}

fn to_unix_timestamp(input: ScalarFunctionInput) -> PlanResult<Expr> {
    if !(1..=2).contains(&input.arguments.len()) {
        Err(PlanError::invalid(
            "to_unix_timestamp requires 1 or 2 arguments",
        ))
    } else {
        unix_timestamp(input)
    }
}

/// Dispatch for `next_day(date, day_of_week)`.
///
/// Reads `PlanConfig::ansi_mode` at planning time and bakes it into the UDF
/// so the runtime path chooses between erroring (ANSI=true) and returning
/// NULL (ANSI=false) on malformed day-of-week strings.
fn next_day(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let ansi_mode = input.function_context.plan_config.ansi_mode;
    let udf = ScalarUDF::from(SparkNextDay::new(ansi_mode));
    Ok(udf.call(input.arguments))
}

pub(super) fn date_format(expr: Expr, format: Expr, timezone: String) -> Expr {
    date_format_with_args(vec![expr, format], timezone)
}

fn date_format_with_args(arguments: Vec<Expr>, timezone: String) -> Expr {
    ScalarUDF::from(SparkDateFormat::new(timezone.into())).call(arguments)
}

fn timestamp_data_type(input: &ScalarFunctionInput, timestamp_ntz: bool) -> DataType {
    let timezone = if timestamp_ntz {
        None
    } else {
        Some(input.function_context.plan_config.session_timezone.clone())
    };
    DataType::Timestamp(TimeUnit::Microsecond, timezone)
}

fn timestamp_null(input: &ScalarFunctionInput, timestamp_ntz: bool) -> Expr {
    let timezone = if timestamp_ntz {
        None
    } else {
        Some(input.function_context.plan_config.session_timezone.clone())
    };
    lit(ScalarValue::TimestampMicrosecond(None, timezone))
}

fn is_null_literal(expr: &Expr) -> bool {
    matches!(expr, Expr::Literal(value, _) if value.is_null())
}

fn to_timestamp(input: ScalarFunctionInput, timestamp_ntz: bool) -> PlanResult<Expr> {
    timestamp_with_try(input, timestamp_ntz, false)
}

fn to_time(input: ScalarFunctionInput) -> PlanResult<Expr> {
    time_with_try(input, false)
}

fn try_to_time(input: ScalarFunctionInput) -> PlanResult<Expr> {
    time_with_try(input, true)
}

/// Shared `to_time` / `try_to_time` planner. Routes through `SparkTime`, which
/// parses strings (with an optional Spark Java datetime pattern) or casts
/// time/timestamp args.
/// `to_time` errors on failure (Spark's `ToTime` is ANSI-invariant); `try_to_time`
/// (`is_try`) returns NULL.
fn time_with_try(input: ScalarFunctionInput, is_try: bool) -> PlanResult<Expr> {
    let udf = ScalarUDF::from(SparkTime::new(is_try));
    if input.arguments.len() == 1 {
        Ok(udf.call(input.arguments))
    } else if input.arguments.len() == 2 {
        // Pass `expr` through unchanged so `SparkTime::coerce_types` validates it
        // and the kernel dispatches by type (strings parse with the format,
        // TIME/TIMESTAMP cast directly), exactly as in the 1-arg form. Forcing a
        // cast to Utf8 here would route non-string inputs through string parsing,
        // bypassing the coercion checks and diverging from the 1-arg behavior.
        let (expr, format) = input.arguments.two()?;
        Ok(udf.call(vec![expr, format]))
    } else {
        let name = if is_try { "try_to_time" } else { "to_time" };
        Err(PlanError::invalid(format!(
            "{name} requires 1 or 2 arguments"
        )))
    }
}

fn try_to_timestamp(input: ScalarFunctionInput, timestamp_ntz: bool) -> PlanResult<Expr> {
    timestamp_with_try(input, timestamp_ntz, true)
}

/// Shared `to_timestamp` / `try_to_timestamp` (+ `_ntz`) planner.
///
/// The 1-arg form goes through `cast` / `try_cast`, which route strings to
/// `SparkTimestamp` (honoring ANSI for the strict variant) and cast other types.
/// The 2-arg form parses the value with the given format via `SparkTimestamp`.
fn timestamp_with_try(
    input: ScalarFunctionInput,
    timestamp_ntz: bool,
    is_try: bool,
) -> PlanResult<Expr> {
    let data_type = timestamp_data_type(&input, timestamp_ntz);
    let ansi_mode = input.function_context.plan_config.ansi_mode;
    let timezone = if timestamp_ntz {
        None
    } else {
        Some(input.function_context.plan_config.session_timezone.clone())
    };
    if input.arguments.len() == 1 {
        let expr_type = input.arguments[0].get_type(input.function_context.schema)?;
        // Spark counts the seconds of a number for a TIMESTAMP, and reads another number or a
        // BOOLEAN as a string.
        if expr_type.is_numeric() && !timestamp_ntz {
            return Ok(cast(timestamp_seconds(input)?, data_type));
        }
        let expr = input.arguments.one()?;
        let is_text = expr_type.is_numeric() || expr_type == DataType::Boolean;
        let (expr, expr_type) = if is_text {
            (cast(expr, DataType::Utf8), DataType::Utf8)
        } else {
            (expr, expr_type)
        };
        if matches!(
            expr_type,
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
        ) {
            // Strings parse through SparkTimestamp, which honors ANSI (errors
            // under ANSI, NULL otherwise) for the strict variant.
            let udf = ScalarUDF::from(SparkTimestamp::try_new(timezone, ansi_mode, is_try)?);
            Ok(udf.call(vec![expr]))
        } else {
            // Timestamp-with-tz is re-based to the session zone; other types cast.
            let expr = match expr_type {
                DataType::Timestamp(_, Some(_)) => expr_fn::to_local_time(vec![expr]),
                _ => expr,
            };
            if is_try {
                Ok(try_cast(expr, data_type))
            } else {
                Ok(cast(expr, data_type))
            }
        }
    } else if input.arguments.len() == 2 {
        let null = timestamp_null(&input, timestamp_ntz);
        if input.arguments.iter().any(is_null_literal) {
            return Ok(null);
        }
        let arguments = input.arguments;
        Ok(cast(
            ScalarUDF::from(SparkTimestamp::try_new(
                match &data_type {
                    DataType::Timestamp(_, timezone) => timezone.clone(),
                    _ => None,
                },
                ansi_mode,
                is_try,
            )?)
            .call(arguments),
            data_type,
        ))
    } else {
        let name = match (is_try, timestamp_ntz) {
            (false, false) => "to_timestamp",
            (true, false) => "try_to_timestamp",
            (false, true) => "to_timestamp_ntz",
            (true, true) => "try_to_timestamp_ntz",
        };
        Err(PlanError::invalid(format!(
            "{name} requires 1 or 2 arguments"
        )))
    }
}

fn from_unixtime(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let (expr, format) = if input.arguments.len() == 1 {
        let expr = input.arguments.one()?;
        // default format is "yyyy-MM-dd HH:mm:ss"
        Ok((expr, lit("yyyy-MM-dd HH:mm:ss")))
    } else if input.arguments.len() == 2 {
        input.arguments.two()
    } else {
        return Err(PlanError::invalid(
            "from_unixtime requires 1 or 2 arguments",
        ));
    }?;

    let timezone = input.function_context.plan_config.session_timezone.clone();
    let expr = cast(
        expr,
        DataType::Timestamp(TimeUnit::Second, Some(timezone.clone())),
    );
    Ok(date_format(expr, format, timezone.to_string()))
}

/// The whole units of `micros_per_unit` since 1970. A unit that began before 1970 is negative.
fn unix_time_unit(input: ScalarFunctionInput, micros_per_unit: i64) -> PlanResult<Expr> {
    let arg = input.arguments.one()?;
    let timezone = input.function_context.plan_config.session_timezone.clone();
    let micros = cast(
        cast(
            arg,
            DataType::Timestamp(TimeUnit::Microsecond, Some(timezone)),
        ),
        DataType::Int64,
    );
    floor_divide(micros, micros_per_unit)
}

fn current_timestamp_microseconds(input: ScalarFunctionInput) -> PlanResult<Expr> {
    if input.arguments.is_empty() {
        let timezone = input.function_context.plan_config.session_timezone.clone();
        Ok(ScalarUDF::from(TimestampNow::new(timezone, TimeUnit::Microsecond)).call(vec![]))
    } else {
        Err(PlanError::invalid(format!(
            "current_timestamp takes 0 arguments, got {:?}",
            input.arguments
        )))
    }
}

/// Spark's `current_time([precision])`: the time of day of the current timestamp in the session
/// time zone, with `precision` (0 to 6, by default 6) fractional digits of the second.
fn current_time(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;
    let precision = match arguments.as_slice() {
        [] => 6,
        [precision] => match LiteralEvaluator::new()
            .evaluate(precision)?
            .cast_to(&DataType::Int64)?
        {
            ScalarValue::Int64(Some(p)) if (0..=6).contains(&p) => p as u32,
            other => {
                return Err(PlanError::invalid(format!(
                    "current_time: the precision must be an integer from 0 to 6, not {other}"
                )));
            }
        },
        _ => {
            return Err(PlanError::invalid(
                "current_time takes at most one argument",
            ));
        }
    };
    let timezone = &function_context.plan_config.session_timezone;
    let now = ScalarUDF::from(TimestampNow::new(
        Arc::clone(timezone),
        TimeUnit::Microsecond,
    ))
    .call(vec![]);
    let local = cast_timestamp_ltz_to_ntz(now, timezone, false);
    let micros = time_micros(local);
    let unit = 10_i64.pow(6 - precision);
    let time = cast(
        micros / lit(unit) * lit(unit),
        DataType::Time64(TimeUnit::Microsecond),
    );
    // Precisions 0 and 3 have their own TIME types; the others keep microseconds.
    Ok(match precision {
        0 => cast(time, DataType::Time32(TimeUnit::Second)),
        3 => cast(time, DataType::Time32(TimeUnit::Millisecond)),
        _ => time,
    })
}

/// Spark's `time_bucket(bucketSize, ts[, origin])`: buckets of wall-clock time from `origin`
/// (`1970-01-01 00:00:00` by default); a TIMESTAMP is bucketed in the session time zone.
fn time_bucket(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;
    let (size, time, origin) = match arguments.len() {
        2 => {
            let (size, time) = arguments.two()?;
            (size, time, None)
        }
        3 => {
            let (size, time, origin) = arguments.three()?;
            (size, time, Some(origin))
        }
        n => {
            return Err(PlanError::invalid(format!(
                "time_bucket takes 2 or 3 arguments, not {n}"
            )));
        }
    };
    let size = LiteralEvaluator::new().evaluate(&size).map_err(|_| {
        PlanError::AnalysisError(
            "[DATATYPE_MISMATCH.NON_FOLDABLE_INPUT] time_bucket: the input `bucketSize` should be a foldable interval expression".to_string(),
        )
    })?;
    let size = BucketSize::try_from_scalar(&size)?;
    let schema = function_context.schema;
    let timezone = &function_context.plan_config.session_timezone;
    let ntz = DataType::Timestamp(TimeUnit::Microsecond, None);
    let local = match time.get_type(schema)? {
        DataType::Timestamp(_, Some(_)) => true,
        DataType::Timestamp(_, None) => false,
        other => {
            return Err(PlanError::AnalysisError(format!(
                "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] time_bucket: the second parameter requires the TIMESTAMP or TIMESTAMP_NTZ type, not {other}"
            )));
        }
    };
    let wall = |e: Expr| {
        if local {
            cast_timestamp_ltz_to_ntz(e, timezone, false)
        } else {
            cast(e, ntz.clone())
        }
    };
    let origin = match origin {
        Some(origin) => {
            let same = match origin.get_type(schema)? {
                DataType::Timestamp(_, tz) => tz.is_some() == local,
                _ => false,
            };
            if !same {
                return Err(PlanError::AnalysisError(
                    "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] time_bucket: the third parameter must have the type of the second".to_string(),
                ));
            }
            wall(origin)
        }
        None => lit(ScalarValue::TimestampMicrosecond(Some(0), None)),
    };
    let bucket =
        ScalarUDF::from(SparkTimeBucket::new()).call(vec![lit(size.scalar()), wall(time), origin]);
    Ok(if local {
        cast_timestamp_ntz_to_ltz(bucket, timezone, false)
    } else {
        bucket
    })
}

/// The microseconds since midnight of a TIME (or of the time of day of a TIMESTAMP).
fn time_micros(time: Expr) -> Expr {
    cast(
        cast(time, DataType::Time64(TimeUnit::Microsecond)),
        DataType::Int64,
    )
}

/// Spark's `time_to_seconds`: the seconds since midnight of a TIME, a DECIMAL(14, 6).
fn time_to_seconds(time: Expr) -> Expr {
    cast(
        cast(time_micros(time), DataType::Decimal128(20, 0))
            * lit(ScalarValue::Decimal128(Some(1), 7, 6)),
        DataType::Decimal128(14, 6),
    )
}

/// Spark's `time_from_seconds`, `time_from_millis` and `time_from_micros`: the TIME that many
/// units after midnight, the fraction of a decimal or double kept to the microsecond; a value
/// outside the day is an error.
fn time_from(input: ScalarFunctionInput, unit: TimeUnit) -> PlanResult<Expr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;
    let value = arguments.one()?;
    let per_unit = 1_000_000 / time_unit_to_multiplier(&unit);
    let micros = match value.get_type(function_context.schema)? {
        DataType::Decimal32(..)
        | DataType::Decimal64(..)
        | DataType::Decimal128(..)
        | DataType::Decimal256(..) => cast(
            cast(value, DataType::Decimal128(38, 6))
                * lit(ScalarValue::Decimal128(Some(i128::from(per_unit)), 7, 0)),
            DataType::Int64,
        ),
        DataType::Float16 | DataType::Float32 | DataType::Float64 => cast(
            cast(value, DataType::Float64) * lit(per_unit as f64),
            DataType::Int64,
        ),
        _ => cast(value, DataType::Int64) * lit(per_unit),
    };
    let day = 86_400_000_000_i64;
    Ok(when(
        micros.clone().lt(lit(0_i64)).or(micros.clone().gt_eq(lit(day))),
        ScalarUDF::from(RaiseError::new()).call(vec![lit(
            "[DATETIME_FIELD_OUT_OF_BOUNDS] the time is outside the day: 00:00:00 to 23:59:59.999999",
        )]),
    )
    .otherwise(cast(micros, DataType::Time64(TimeUnit::Microsecond)))?)
}

fn current_localtimestamp_microseconds(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let expr = current_timestamp_microseconds(input)?;
    Ok(expr_fn::to_local_time(vec![expr]))
}

fn convert_tz(
    from_tz: Expr,
    to_tz: Expr,
    ts: Expr,
    classic: bool,
    with_null_short_circuit: bool,
) -> PlanResult<Expr> {
    let func = ConvertTz::new(classic);
    if with_null_short_circuit {
        let arguments = [from_tz, to_tz, ts]
            .into_iter()
            .map(|argument| lambda_with_fresh_parameter(argument, "_convert_tz"))
            .collect::<PlanResult<Vec<_>>>()?;
        Ok(Expr::HigherOrderFunction(expr::HigherOrderFunction::new(
            Arc::new(HigherOrderUDF::new_from_impl(ConvertTzLazy::new(
                func.with_null_short_circuit(),
            ))),
            arguments,
        )))
    } else {
        Ok(ScalarUDF::from(func).call(vec![from_tz, to_tz, ts]))
    }
}

// TODO: Reject every non-atomic time-zone type during analysis, even when Arrow can cast
//  it to Utf8 (for example, ARRAY). Spark's VariantType remains a supported atomic type.
fn validate_convert_timezone_zone(expr: &Expr, schema: &DFSchemaRef) -> PlanResult<()> {
    let field = expr.to_field(schema)?.1;
    if !can_cast_types(field.data_type(), &DataType::Utf8)
        && !is_variant_storage_field(field.as_ref())
    {
        return Err(PlanError::invalid(format!(
            "convert_timezone time zone arguments must be castable to string, got {}",
            field.data_type()
        )));
    }
    Ok(())
}

/// A helper function for processing the input NTZ timestamp.
fn ntz_timestamp_and_unit(
    ts: Expr,
    schema: &DFSchemaRef,
    ansi_mode: bool,
) -> PlanResult<(Expr, TimeUnit)> {
    match ts.get_type(schema)? {
        DataType::Timestamp(unit, Some(_)) => Ok((expr_fn::to_local_time(vec![ts]), unit)),
        DataType::Timestamp(unit, None) => Ok((ts, unit)),
        DataType::Null => {
            let unit = TimeUnit::Microsecond;
            Ok((cast(ts, DataType::Timestamp(unit, None)), unit))
        }
        DataType::Date32 | DataType::Date64 => {
            let unit = TimeUnit::Microsecond;
            Ok((cast(ts, DataType::Timestamp(unit, None)), unit))
        }
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
            let unit = TimeUnit::Microsecond;
            let ts =
                ScalarUDF::from(SparkTimestamp::try_new(None, ansi_mode, false)?).call(vec![ts]);
            Ok((ts, unit))
        }
        x => Err(PlanError::invalid(format!(
            "invalid NTZ timestamp type: {x:?}"
        ))),
    }
}

fn convert_timezone(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let session_tz = input.function_context.plan_config.session_timezone.clone();
    let args = input.arguments;
    let (from_tz, to_tz, ts) = match args.len() {
        3 => Ok(args.three()?),
        2 => {
            let (to_tz, ts) = args.two()?;
            Ok((lit(session_tz.to_string()), to_tz, ts))
        }
        _ => Err(PlanError::invalid(format!(
            "convert_timezone takes 2 or 3 arguments, got {args:?}"
        ))),
    }?;
    validate_convert_timezone_zone(&from_tz, input.function_context.schema)?;
    validate_convert_timezone_zone(&to_tz, input.function_context.schema)?;
    let (ts, _unit) = ntz_timestamp_and_unit(
        ts,
        input.function_context.schema,
        input.function_context.plan_config.ansi_mode,
    )?;
    let requires_scalar_evaluation =
        [&from_tz, &to_tz, &ts]
            .into_iter()
            .try_fold(false, |found, argument| {
                if found {
                    PlanResult::Ok(true)
                } else {
                    expr_contains_spark_cast_to_variant(argument)
                }
            })?;

    if requires_scalar_evaluation {
        Ok(
            ScalarUDF::from(ConvertTz::new(true).with_null_short_circuit())
                .call(vec![from_tz, to_tz, ts]),
        )
    } else {
        convert_tz(from_tz, to_tz, ts, true, true)
    }
}

/// A helper function for processing the input timestamp for
/// `from_utc_timestamp` and `to_utc_timestamp` functions.
/// These functions expect timestamps with time zone, but consider the value
/// relative to the UTC time zone.
fn utc_ntz_timestamp_and_unit(
    ts: Expr,
    schema: &DFSchemaRef,
    session_tz: &Arc<str>,
    ansi_mode: bool,
) -> PlanResult<(Expr, TimeUnit)> {
    let (ts, unit) = match ts.get_type(schema)? {
        DataType::Timestamp(unit, Some(_)) => (ts, unit),
        DataType::Timestamp(unit, None) => {
            let ts = cast(ts, DataType::Timestamp(unit, Some(session_tz.clone())));
            (ts, unit)
        }
        DataType::Date32 | DataType::Date64 => {
            let unit = TimeUnit::Microsecond;
            let ts = cast(ts, DataType::Timestamp(unit, Some(session_tz.clone())));
            (ts, unit)
        }
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
            let unit = TimeUnit::Microsecond;
            let ts = ScalarUDF::from(SparkTimestamp::try_new(
                Some(session_tz.clone()),
                ansi_mode,
                false,
            )?)
            .call(vec![ts]);
            (ts, unit)
        }
        x => {
            return Err(PlanError::invalid(format!(
                "invalid UTC NTZ timestamp type: {x:?}"
            )));
        }
    };
    let ts = cast(ts, DataType::Timestamp(unit, None));
    Ok((ts, unit))
}

// TODO: Match Spark's foldability-aware zone eval for `from_utc_timestamp` and `to_utc_timestamp`:
//  a foldable NULL skips the timestamp, a non-NULL foldable zone is validated eagerly,
//  and a dynamic zone is skipped for a NULL timestamp.
fn from_utc_timestamp(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let session_tz = input.function_context.plan_config.session_timezone.clone();
    let (ts, to_tz) = input.arguments.two()?;
    let (ts, unit) = utc_ntz_timestamp_and_unit(
        ts,
        input.function_context.schema,
        &session_tz,
        input.function_context.plan_config.ansi_mode,
    )?;
    let ts = convert_tz(lit("UTC"), to_tz, ts, false, false)?;
    // The wall-clock time in UTC is the instant. Arrow's cast would compute it with Chrono, which
    // does not represent Spark's full range.
    let ts = cast(
        cast(ts, DataType::Int64),
        DataType::Timestamp(unit, Some(Arc::from("UTC"))),
    );
    Ok(cast(ts, DataType::Timestamp(unit, Some(session_tz))))
}

fn to_utc_timestamp(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let session_tz = input.function_context.plan_config.session_timezone.clone();
    let (ts, from_tz) = input.arguments.two()?;
    let (ts, unit) = utc_ntz_timestamp_and_unit(
        ts,
        input.function_context.schema,
        &session_tz,
        input.function_context.plan_config.ansi_mode,
    )?;
    let ts = convert_tz(from_tz, lit("UTC"), ts, false, false)?;
    // The wall-clock time in UTC is the instant. Arrow's cast would compute it with Chrono, which
    // does not represent Spark's full range.
    let ts = cast(
        cast(ts, DataType::Int64),
        DataType::Timestamp(unit, Some(Arc::from("UTC"))),
    );
    Ok(cast(ts, DataType::Timestamp(unit, Some(session_tz))))
}

fn make_timestamp_ltz(args: Vec<Expr>, session_tz: &Arc<str>, is_try: bool) -> PlanResult<Expr> {
    let ntz_ts = if args.len() == 2 || args.len() == 6 {
        ScalarUDF::from(SparkMakeTimestampNtz::new(is_try)).call(args)
    } else if args.len() == 3 || args.len() == 7 {
        let mut args = args;
        let Some(from_tz) = args.pop() else {
            unreachable!()
        };
        let ntz_ts = ScalarUDF::from(SparkMakeTimestampNtz::new(is_try)).call(args);
        convert_tz(from_tz, lit(session_tz.to_string()), ntz_ts, true, false)?
    } else {
        return Err(PlanError::invalid(format!(
            "{}make_timestamp_ltz requires 2, 3, 6 or 7 arguments, got {:?}",
            if is_try { "try_" } else { "" },
            args
        )));
    };
    Ok(cast(
        ntz_ts,
        DataType::Timestamp(TimeUnit::Microsecond, Some(session_tz.clone())),
    ))
}

fn make_timestamp_ntz(args: Vec<Expr>, is_try: bool) -> PlanResult<Expr> {
    if args.len() == 2 || args.len() == 6 {
        Ok(ScalarUDF::from(SparkMakeTimestampNtz::new(is_try)).call(args))
    } else {
        Err(PlanError::invalid(format!(
            "{}make_timestamp_ntz requires 2 or 6 arguments, got {:?}",
            if is_try { "try_" } else { "" },
            args
        )))
    }
}

fn make_timestamp(input: ScalarFunctionInput, is_try: bool) -> PlanResult<Expr> {
    let session_tz = &input.function_context.plan_config.session_timezone;
    let is_try = is_try || !input.function_context.plan_config.ansi_mode;
    let mut args = input.arguments;
    if args.len() == 1 {
        args.push(lit(ScalarValue::Time64Microsecond(Some(0))));
    }
    match input.function_context.plan_config.default_timestamp_type {
        DefaultTimestampType::TimestampLtz => make_timestamp_ltz(args, session_tz, is_try),
        DefaultTimestampType::TimestampNtz => {
            if args.len() == 3 || args.len() == 7 {
                args.pop();
            }
            make_timestamp_ntz(args, is_try)
        }
    }
}

/// Spark's `timestamp_seconds`: seconds of an integer, and of a decimal or floating-point number
/// with their fraction to the microsecond, where a NaN or an infinity is NULL.
fn timestamp_seconds(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;
    let seconds = arguments.one()?;
    let micros = match seconds.get_type(function_context.schema)? {
        DataType::Decimal32(..)
        | DataType::Decimal64(..)
        | DataType::Decimal128(..)
        | DataType::Decimal256(..) => cast(
            cast(seconds, DataType::Decimal128(38, 6))
                * lit(ScalarValue::Decimal128(Some(1_000_000), 7, 0)),
            DataType::Int64,
        ),
        DataType::Float16 | DataType::Float32 | DataType::Float64 => {
            let seconds = cast(seconds, DataType::Float64);
            when(
                expr_fn::isnan(seconds.clone()).or(seconds
                    .clone()
                    .eq(lit(f64::INFINITY))
                    .or(seconds.clone().eq(lit(f64::NEG_INFINITY)))),
                lit(ScalarValue::Int64(None)),
            )
            .otherwise(cast(seconds * lit(1_000_000_f64), DataType::Int64))?
        }
        _ => cast(seconds, DataType::Int64) * lit(1_000_000_i64),
    };
    Ok(cast(
        micros,
        DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
    ))
}

/// The day of the week, from Sunday as 1.
fn day_of_week(date: Expr) -> Expr {
    integer_part(date, "DOW") + lit(1)
}

/// The day of the week, from Monday as 0.
fn weekday(date: Expr) -> Expr {
    (integer_part(date, "DOW") + lit(6)) % lit(7)
}

fn date_part(part: Expr, date: Expr) -> Expr {
    if matches!(&part, Expr::Literal(name, _) if name.is_null()) {
        return lit(ScalarValue::Float64(None));
    }
    if let Expr::Literal(name, _) = &part
        && let Some(name) = name.try_as_str().flatten()
    {
        // The names that Spark has and DataFusion lacks, or counts from 0.
        match name.to_ascii_lowercase().as_str() {
            "dayofweek" | "dow" => return day_of_week(date),
            "dayofweek_iso" | "dow_iso" => return weekday(date) + lit(1),
            "yearofweek" => return integer_part(date, "ISOYEAR"),
            _ => {}
        }
    }
    ScalarUDF::from(SparkDatePart::new()).call(vec![part, date])
}

fn months_between(input: ScalarFunctionInput) -> PlanResult<Expr> {
    // args extraction:
    let ScalarFunctionInput {
        mut arguments,
        function_context,
    } = input;
    let round_off = (arguments.len() == 3)
        .then(|| arguments.pop())
        .flatten()
        .unwrap_or(lit(true));
    let (date1, date2) = arguments.two()?;

    // consts:
    let seconds_per_day: i64 = 24 * 60 * 60;
    let seconds_in_month = cast(lit(31 * seconds_per_day), DataType::Float64);

    // helper functions:
    let seconds_in_day = |dt: Expr, tu: TimeUnit| {
        (cast(dt.clone(), DataType::Int64)
            - cast(expr_fn::date_trunc(lit("DAY"), dt), DataType::Int64))
            / lit(time_unit_to_multiplier(&tu))
    };

    // Spark reads TIMESTAMP values in the session time zone, and counts the seconds of a day
    // since its start, which is not the wall-clock time on a DST day.
    // The session time zone as configured, which `ConvertTz` reads like Spark. The label would read
    // an offset with seconds as UTC.
    let session_timezone = &function_context.plan_config.session_timezone;
    let ensure_timestamp = |dt: Expr| match dt.get_type(function_context.schema) {
        Ok(DataType::Timestamp(_, Some(_))) => {
            let local = cast_timestamp_ltz_to_ntz(dt.clone(), session_timezone, false);
            let day_start = cast_timestamp_ntz_to_ltz(
                cast(
                    timestamp_micros(local.clone()) - timestamp_time_micros(local.clone()),
                    DataType::Timestamp(TimeUnit::Microsecond, None),
                ),
                session_timezone,
                false,
            );
            let seconds = (timestamp_micros(dt) - timestamp_micros(day_start)) / lit(1_000_000_i64);
            (local, seconds)
        }
        Ok(DataType::Timestamp(time_unit, _tz)) => {
            let seconds = seconds_in_day(dt.clone(), time_unit);
            (dt, seconds)
        }
        _ => {
            let dt = cast(dt, DataType::Timestamp(TimeUnit::Microsecond, None));
            let seconds = seconds_in_day(dt.clone(), TimeUnit::Microsecond);
            (dt, seconds)
        }
    };

    let date_to_months =
        |dt: Expr| integer_part(dt.clone(), "YEAR") * lit(12) + integer_part(dt, "MONTH");

    let is_last_day = |dt: Expr| {
        ScalarUDF::from(SparkLastDay::new())
            .call(vec![cast(dt.clone(), DataType::Date32)])
            .eq(cast(dt, DataType::Date32))
    };

    // prerequisites
    let (date1, seconds1) = ensure_timestamp(date1.clone());
    let (date2, seconds2) = ensure_timestamp(date2.clone());

    // calculations:
    let days1 = integer_part(date1.clone(), "DAY");
    let days2 = integer_part(date2.clone(), "DAY");

    let month_diff = cast(
        date_to_months(date1.clone()) - date_to_months(date2.clone()),
        DataType::Float64,
    );

    let seconds_diff = (days1.clone() - days2.clone()) * lit(seconds_per_day) + seconds1 - seconds2;

    let months_between = when(
        days1
            .eq(days2)
            .or(is_last_day(date1).and(is_last_day(date2))),
        month_diff.clone(),
    )
    .when(lit(true), month_diff + seconds_diff / seconds_in_month)
    .end()?;

    Ok(when(
        round_off,
        expr_fn::round(vec![months_between.clone(), lit(8)]),
    )
    .when(lit(true), months_between)
    .end()?)
}

/// Parses a `window` duration/start-time argument (interval string, day-time
/// interval, or integer number of microseconds, matching Spark's
/// `TimeWindow.parseExpression`) into microseconds. Months/years are rejected
/// (non-constant length).
fn window_interval_micros(expr: &Expr) -> PlanResult<i64> {
    let Expr::Literal(value, _) = expr else {
        return Err(PlanError::invalid(
            "window durations and start time must be literal strings, intervals, or integers",
        ));
    };
    if let Some(s) = value.try_as_str().flatten() {
        return match parse_interval(s)
            .map_err(|e| PlanError::invalid(format!("invalid window interval {s:?}: {e}")))?
        {
            IntervalValue::Microsecond { microseconds, .. } => Ok(microseconds),
            _ => Err(PlanError::invalid(format!(
                "window interval must not contain months or years: {s:?}"
            ))),
        };
    }
    match value {
        // Spark interprets integer literals as microseconds.
        ScalarValue::Int32(Some(v)) => Ok(*v as i64),
        ScalarValue::Int64(Some(v)) => Ok(*v),
        ScalarValue::DurationMicrosecond(Some(v)) => Ok(*v),
        ScalarValue::DurationMillisecond(Some(v)) => Ok(*v * 1_000),
        ScalarValue::DurationSecond(Some(v)) => Ok(*v * 1_000_000),
        ScalarValue::DurationNanosecond(Some(v)) => Ok(*v / 1_000),
        ScalarValue::IntervalDayTime(Some(v)) => {
            Ok(v.days as i64 * MICROS_PER_DAY + v.milliseconds as i64 * 1_000)
        }
        ScalarValue::IntervalMonthDayNano(Some(v)) if v.months == 0 => {
            Ok(v.days as i64 * MICROS_PER_DAY + v.nanoseconds / 1_000)
        }
        _ => Err(PlanError::invalid(
            "window durations and start time must be literal strings, day-time intervals, or integers",
        )),
    }
}

/// The parsed durations (in microseconds) of a Spark `window` call.
#[derive(Debug, Clone, Copy)]
struct WindowSpec {
    window_duration: i64,
    slide_duration: i64,
    start_time: i64,
}

/// Bound on `ceil(windowDuration / slideDuration)`
const MAX_OVERLAPPING_WINDOWS: i64 = 1_000_000;

/// Parses and validates the `window` durations from the full argument list
/// (`args[0]` is the time column; `args[1..]` are window/slide/start).
fn parse_window_spec(args: &[Expr]) -> PlanResult<WindowSpec> {
    if !(2..=4).contains(&args.len()) {
        return Err(PlanError::invalid(format!(
            "window requires 2 to 4 arguments, got {}",
            args.len()
        )));
    }
    let window_duration = window_interval_micros(&args[1])?;
    let slide_duration = match args.get(2) {
        Some(arg) => window_interval_micros(arg)?,
        None => window_duration,
    };
    let start_time = match args.get(3) {
        Some(arg) => window_interval_micros(arg)?,
        None => 0,
    };
    if window_duration <= 0 {
        return Err(PlanError::invalid(
            "window: the window duration must be greater than 0",
        ));
    }
    if slide_duration <= 0 {
        return Err(PlanError::invalid(
            "window: the slide duration must be greater than 0",
        ));
    }
    if slide_duration > window_duration {
        return Err(PlanError::invalid(
            "window: the slide duration must be less than or equal to the window duration",
        ));
    }
    if start_time >= slide_duration || start_time <= -slide_duration {
        return Err(PlanError::invalid(format!(
            "The `abs(start_time)`({start_time}L) must be < the `slide_duration`({slide_duration}L)."
        )));
    }
    let overlapping = (window_duration + slide_duration - 1) / slide_duration;
    if overlapping > MAX_OVERLAPPING_WINDOWS {
        return Err(PlanError::invalid(format!(
            "window: ceil(windowDuration / slideDuration) = {overlapping} exceeds the limit of {MAX_OVERLAPPING_WINDOWS}"
        )));
    }
    Ok(WindowSpec {
        window_duration,
        slide_duration,
        start_time,
    })
}

/// The `window` struct field type: a microsecond timestamp (non-timestamp inputs
/// are cast, matching Spark's cast of the time column to `TimestampType`).
fn window_field_type(
    time_type: &DataType,
    session_tz: &std::sync::Arc<str>,
) -> PlanResult<DataType> {
    Ok(match time_type {
        DataType::Timestamp(_, tz) => DataType::Timestamp(TimeUnit::Microsecond, tz.clone()),
        // Spark casts dates and strings to `TimestampType` (session time zone), so a
        // date becomes midnight in the session time zone, not a naive timestamp.
        DataType::Date32
        | DataType::Date64
        | DataType::Utf8
        | DataType::LargeUtf8
        | DataType::Utf8View => {
            DataType::Timestamp(TimeUnit::Microsecond, Some(session_tz.clone()))
        }
        other => {
            return Err(PlanError::invalid(format!(
                "window requires a timestamp time column, got {other:?}"
            )));
        }
    })
}

/// The Spark `window` time function: buckets a timestamp into `struct<start, end>`
/// windows. The candidate enumeration is deferred to the `SparkWindowBuckets` UDF
/// so the plan stays bounded regardless of the `window/slide` ratio.
fn window(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let schema = input.function_context.schema;
    let args = input.arguments;
    let spec = parse_window_spec(&args)?;
    let session_tz = input.function_context.plan_config.session_timezone.clone();
    let time = args
        .into_iter()
        .next()
        .ok_or_else(|| PlanError::internal("window missing time column"))?;
    let field_type = window_field_type(&time.get_type(schema)?, &session_tz)?;
    let time_ts = cast(time, field_type);
    let buckets = ScalarUDF::from(SparkWindowBuckets::new(
        spec.window_duration,
        spec.slide_duration,
        spec.start_time,
    ))
    .call(vec![time_ts]);
    Ok(ScalarUDF::from(Explode::new(ExplodeKind::Explode)).call(vec![buckets]))
}

/// The Spark `window_time` function: the event-time of a time window, defined as
/// `window.end - 1 microsecond`. Spark validates the argument via column metadata
/// markers; we approximate that with a structural check on the window struct type.
fn window_time(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let schema = input.function_context.schema;
    let arg = input.arguments.one()?;
    let end_type = match arg.get_type(schema)? {
        DataType::Struct(fields)
            if fields.len() == 2
                && fields[0].name() == "start"
                && fields[1].name() == "end"
                && matches!(
                    fields[0].data_type(),
                    DataType::Timestamp(TimeUnit::Microsecond, _)
                )
                && matches!(
                    fields[1].data_type(),
                    DataType::Timestamp(TimeUnit::Microsecond, _)
                ) =>
        {
            fields[1].data_type().clone()
        }
        other => {
            return Err(PlanError::invalid(format!(
                "window_time requires a window column (struct with start and end timestamps), got {other:?}"
            )));
        }
    };
    Ok(cast(
        cast(arg.field("end"), DataType::Int64) - lit(1_i64),
        end_type,
    ))
}

pub(super) fn list_built_in_datetime_functions() -> Vec<(&'static str, ScalarFunction)> {
    use crate::function::common::ScalarFunctionBuilder as F;

    vec![
        (
            "add_years",
            F::custom(|input| interval_arithmetic(input, "years", Operator::Plus)),
        ),
        (
            "add_months",
            F::custom(|input| interval_arithmetic(input, "months", Operator::Plus)),
        ),
        (
            "add_days",
            F::custom(|input| interval_arithmetic(input, "days", Operator::Plus)),
        ),
        ("convert_timezone", F::custom(convert_timezone)),
        ("curdate", F::nullary(expr_fn::current_date)),
        ("current_date", F::nullary(expr_fn::current_date)),
        ("current_time", F::custom(current_time)),
        (
            "current_timestamp",
            F::custom(current_timestamp_microseconds),
        ),
        ("current_timezone", F::custom(current_timezone)),
        ("date_add", F::custom(|input| dateadd(input, "date_add"))),
        ("date_diff", F::custom(datediff)),
        (
            "date_format",
            F::custom(|input| match input.arguments.len() {
                2 => {
                    let timezone = input.function_context.plan_config.session_timezone.clone();
                    // Spark formats a TIMESTAMP: a TIMESTAMP_NTZ is one in the session time zone,
                    // so a local time that the zone skips moves past the gap.
                    let mut arguments = input.arguments;
                    match arguments[0].get_type(input.function_context.schema) {
                        Ok(DataType::Timestamp(_, None)) => {
                            arguments[0] = cast_timestamp_ntz_to_ltz(
                                arguments[0].clone(),
                                &input.function_context.plan_config.session_timezone_label(),
                                false,
                            );
                        }
                        Ok(DataType::Null) => {
                            arguments[0] = cast(arguments[0].clone(), DataType::Date32);
                        }
                        _ => {}
                    }
                    Ok(date_format_with_args(arguments, timezone.to_string()))
                }
                _ => Err(PlanError::invalid("date_format requires 2 arguments")),
            }),
        ),
        ("date_from_unix_date", F::cast(DataType::Date32)),
        ("date_part", F::binary(date_part)),
        (
            "date_sub",
            F::custom(|input| interval_arithmetic(input, "days", Operator::Minus)),
        ),
        ("date_trunc", F::custom(date_trunc)),
        ("dateadd", F::custom(|input| dateadd(input, "dateadd"))),
        ("datediff", F::custom(datediff)),
        ("datepart", F::binary(date_part)),
        ("day", of_timestamp(|arg| integer_part(arg, "DAY"))),
        ("dayname", F::custom(|input| date_to_char(input, "%a"))),
        ("dayofmonth", of_timestamp(|arg| integer_part(arg, "DAY"))),
        ("dayofweek", of_timestamp(day_of_week)),
        ("dayofyear", of_timestamp(|arg| integer_part(arg, "DOY"))),
        ("extract", F::binary(date_part)),
        ("from_unixtime", F::custom(from_unixtime)),
        ("from_utc_timestamp", F::custom(from_utc_timestamp)),
        ("hour", of_timestamp(|arg| integer_part(arg, "HOUR"))),
        ("last_day", F::udf(SparkLastDay::new())),
        (
            "localtimestamp",
            F::custom(current_localtimestamp_microseconds),
        ),
        ("make_date", F::custom(make_date)),
        ("make_dt_interval", F::udf(SparkMakeDtInterval::new())),
        ("make_interval", F::udf(SparkMakeInterval::new())),
        ("make_time", F::udf(SparkMakeTime::new())),
        (
            "make_timestamp",
            F::custom(|input| make_timestamp(input, false)),
        ),
        (
            "make_timestamp_ltz",
            F::custom(|input| {
                make_timestamp_ltz(
                    input.arguments,
                    &input.function_context.plan_config.session_timezone,
                    !input.function_context.plan_config.ansi_mode,
                )
            }),
        ),
        (
            "make_timestamp_ntz",
            F::custom(|input| {
                make_timestamp_ntz(
                    input.arguments,
                    !input.function_context.plan_config.ansi_mode,
                )
            }),
        ),
        ("make_ym_interval", F::udf(SparkMakeYmInterval::new())),
        ("minute", of_timestamp(|arg| integer_part(arg, "MINUTE"))),
        ("month", of_timestamp(|arg| integer_part(arg, "MONTH"))),
        ("monthname", F::custom(|input| date_to_char(input, "%b"))),
        ("months_between", F::custom(months_between)),
        ("next_day", F::custom(next_day)),
        ("now", F::custom(current_timestamp_microseconds)),
        ("quarter", of_timestamp(|arg| integer_part(arg, "QUARTER"))),
        ("second", of_timestamp(|arg| integer_part(arg, "SECOND"))),
        ("time_bucket", F::custom(time_bucket)),
        (
            "time_from_micros",
            F::custom(|input| time_from(input, TimeUnit::Microsecond)),
        ),
        (
            "time_from_millis",
            F::custom(|input| time_from(input, TimeUnit::Millisecond)),
        ),
        (
            "time_from_seconds",
            F::custom(|input| time_from(input, TimeUnit::Second)),
        ),
        ("time_to_micros", F::unary(time_micros)),
        (
            "time_to_millis",
            F::unary(|t| time_micros(t) / lit(1_000_i64)),
        ),
        ("time_to_seconds", F::unary(time_to_seconds)),
        (
            "timestamp_micros",
            F::cast(DataType::Timestamp(
                TimeUnit::Microsecond,
                Some("UTC".into()),
            )),
        ),
        (
            "timestamp_millis",
            F::unary(|arg| {
                cast(
                    cast(arg, DataType::Int64) * lit(1_000_i64),
                    DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                )
            }),
        ),
        ("timestamp_seconds", F::custom(timestamp_seconds)),
        ("timestampadd", F::custom(timestampadd)),
        ("timestamp_add", F::custom(timestampadd)),
        ("timestampdiff", F::custom(datediff)),
        ("timestamp_diff", F::custom(datediff)),
        ("to_date", F::custom(to_date)),
        ("try_to_date", F::custom(try_to_date)),
        ("to_time", F::custom(to_time)),
        ("try_to_time", F::custom(try_to_time)),
        (
            "to_timestamp",
            F::custom(|input| {
                let timestamp_ntz = matches!(
                    input.function_context.plan_config.default_timestamp_type,
                    DefaultTimestampType::TimestampNtz
                );
                to_timestamp(input, timestamp_ntz)
            }),
        ),
        // The description for `to_timestamp_ltz` and `to_timestamp_ntz` are the same:
        //  "Parses the timestamp with the format to a timestamp without time zone. Returns null with invalid input."
        // https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.functions.to_timestamp_ltz.html
        // https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.functions.to_timestamp_ntz.html
        (
            "to_timestamp_ltz",
            F::custom(|input| to_timestamp(input, false)),
        ),
        (
            "to_timestamp_ntz",
            F::custom(|input| to_timestamp(input, true)),
        ),
        ("to_unix_timestamp", F::custom(to_unix_timestamp)),
        ("to_utc_timestamp", F::custom(to_utc_timestamp)),
        ("trunc", F::custom(trunc)),
        ("try_make_interval", F::udf(SparkMakeInterval::new())),
        (
            "try_make_timestamp",
            F::custom(|input| make_timestamp(input, true)),
        ),
        (
            "try_make_timestamp_ltz",
            F::custom(|input| {
                make_timestamp_ltz(
                    input.arguments,
                    &input.function_context.plan_config.session_timezone,
                    true,
                )
            }),
        ),
        (
            "try_make_timestamp_ntz",
            F::custom(|input| make_timestamp_ntz(input.arguments, true)),
        ),
        (
            "try_to_timestamp",
            F::custom(|input| {
                let timestamp_ntz = matches!(
                    input.function_context.plan_config.default_timestamp_type,
                    DefaultTimestampType::TimestampNtz
                );
                try_to_timestamp(input, timestamp_ntz)
            }),
        ),
        ("timediff", F::custom(datediff)),
        ("time_diff", F::udf(SparkTimeDiff::new())),
        ("time_trunc", F::udf(SparkTimeTrunc::new())),
        (
            "unix_date",
            F::unary(|arg| cast(cast(arg, DataType::Date32), DataType::Int32)),
        ),
        ("unix_micros", F::custom(|input| unix_time_unit(input, 1))),
        (
            "unix_millis",
            F::custom(|input| unix_time_unit(input, 1_000)),
        ),
        (
            "unix_seconds",
            F::custom(|input| unix_time_unit(input, 1_000_000)),
        ),
        ("unix_timestamp", F::custom(unix_timestamp)),
        ("weekday", of_timestamp(weekday)),
        (
            "weekofyear",
            F::custom(|input| Ok(cast(date_to_char(input, "%V")?, DataType::Int32))),
        ),
        ("window", F::custom(window)),
        ("window_time", F::custom(window_time)),
        ("year", F::udf(SparkYear::new())),
        ("years", F::unary(years)),
    ]
}
