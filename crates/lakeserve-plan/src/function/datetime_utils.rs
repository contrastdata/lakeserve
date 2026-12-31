use std::ops::{Div, Rem, Sub};
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, IntervalUnit, TimeUnit};
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_common::{DFSchema, ExprSchema, ScalarValue};
use datafusion_expr::{ExprSchemable, Operator, ScalarUDF, cast, expr, lit, when};
use lakeserve_common::spec;
use lakeserve_common::utils::datetime::is_fixed_zero_offset_timezone;
use lakeserve_function::scalar::datetime::spark_timestamp_add_interval::SparkTimestampAddInterval;
use lakeserve_function::scalar::datetime::timestamp_cast::{
    cast_timestamp_ntz_to_ltz, session_wall_clock,
};

use crate::error::PlanResult;

/// `dividend / divisor` of BIGINT values, rounded down. The operator `/` truncates, which takes a
/// time before 1970 to the unit after it.
pub(crate) fn floor_divide(dividend: expr::Expr, divisor: i64) -> PlanResult<expr::Expr> {
    if divisor == 1 {
        return Ok(dividend);
    }
    let quotient = dividend.clone().div(lit(divisor));
    Ok(when(
        dividend.rem(lit(divisor)).lt(lit(0_i64)),
        quotient.clone().sub(lit(1_i64)),
    )
    .otherwise(quotient)?)
}

/// Spark's TIMESTAMP +/- INTERVAL, which adds the months and days of the interval to the
/// wall-clock time in the session time zone (`DateTimeUtils.timestampAddInterval`). Arrow adds a
/// day-time interval as a duration, and the months and days of other intervals in the time zone of
/// the label. Returns `None` when they agree, or when the operands are not a TIMESTAMP and an
/// interval.
pub(crate) fn session_timestamp_interval_arithmetic(
    left: &expr::Expr,
    left_type: &DataType,
    op: Operator,
    right: &expr::Expr,
    right_type: &DataType,
    session_timezone: &Arc<str>,
) -> Option<expr::Expr> {
    let (timestamp, label, interval, interval_type) = match (op, left_type, right_type) {
        (
            Operator::Plus | Operator::Minus,
            DataType::Timestamp(TimeUnit::Microsecond, Some(label)),
            _,
        ) if is_interval(right_type) => (left, label, right, right_type),
        (Operator::Plus, _, DataType::Timestamp(TimeUnit::Microsecond, Some(label)))
            if is_interval(left_type) =>
        {
            (right, label, left, left_type)
        }
        _ => return None,
    };
    // Without DST changes, days are 24 hours, and months agree in the same time zone.
    if has_constant_offset(session_timezone)
        && (matches!(interval_type, DataType::Duration(_)) || label == session_timezone)
    {
        return None;
    }
    // The result is labelled with the session time zone, which functions such as `hour` read it in.
    let timestamp = if label == session_timezone {
        timestamp.clone()
    } else {
        cast(
            timestamp.clone(),
            DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::clone(session_timezone))),
        )
    };
    // A day-time interval shorter than a day only adds to the instant.
    if let expr::Expr::Literal(ScalarValue::DurationMicrosecond(Some(micros)), _) = interval
        && micros.unsigned_abs() < 86_400_000_000
    {
        return Some(if op == Operator::Minus {
            timestamp - interval.clone()
        } else {
            timestamp + interval.clone()
        });
    }
    Some(add_interval_in_session_timezone(
        timestamp,
        interval.clone(),
        op == Operator::Minus,
        session_timezone,
        false,
    ))
}

/// A DATE +/- a day-time interval. With an `INTERVAL DAY` it is a DATE. With a time of day in the
/// type of the interval, whatever its value, it is a TIMESTAMP that counts from midnight in the
/// session time zone.
pub(crate) fn date_interval_arithmetic(
    date: expr::Expr,
    interval: expr::Expr,
    negated: bool,
    session_timezone: &Arc<str>,
    schema: &dyn ExprSchema,
) -> PlanResult<expr::Expr> {
    if !is_day_interval(&interval, schema)? {
        return Ok(add_interval_to_midnight(
            date,
            interval,
            negated,
            session_timezone,
            false,
        ));
    }
    let days = cast(interval, DataType::Interval(IntervalUnit::MonthDayNano));
    Ok(if negated { date - days } else { date + days })
}

/// Adds an interval to the start of a DATE in the session time zone.
pub(crate) fn add_interval_to_midnight(
    date: expr::Expr,
    interval: expr::Expr,
    negated: bool,
    session_timezone: &Arc<str>,
    is_try: bool,
) -> expr::Expr {
    let midnight = cast(date, DataType::Timestamp(TimeUnit::Microsecond, None));
    let midnight = cast_timestamp_ntz_to_ltz(midnight, session_timezone, false);
    add_interval_in_session_timezone(midnight, interval, negated, session_timezone, is_try)
}

/// Adds an interval to a TIMESTAMP like Spark: the months and then the days on the wall-clock time
/// in the session time zone, and the rest on the instant. A day-time interval adds its whole days
/// as days. The result keeps the zone label of the TIMESTAMP. With `is_try`, a result out of range is
/// NULL.
pub(crate) fn add_interval_in_session_timezone(
    timestamp: expr::Expr,
    interval: expr::Expr,
    negated: bool,
    session_timezone: &Arc<str>,
    is_try: bool,
) -> expr::Expr {
    ScalarUDF::from(SparkTimestampAddInterval::new(is_try)).call(vec![
        timestamp,
        interval,
        lit(session_timezone.as_ref()),
        lit(negated),
    ])
}

/// Spark's TIMESTAMP - TIMESTAMP, which subtracts the wall-clock times in the session time zone
/// (`DateTimeUtils.subtractTimestamps`). Arrow subtracts the instants. Returns `None` when they
/// agree, or when the operands are not both TIMESTAMP.
pub(crate) fn session_timestamp_subtraction(
    left: &expr::Expr,
    left_type: &DataType,
    right: &expr::Expr,
    right_type: &DataType,
    session_timezone: &Arc<str>,
) -> Option<expr::Expr> {
    match (left_type, right_type) {
        (
            DataType::Timestamp(TimeUnit::Microsecond, Some(_)),
            DataType::Timestamp(TimeUnit::Microsecond, Some(_)),
        ) if !has_constant_offset(session_timezone) => {
            let timestamp_ntz = DataType::Timestamp(TimeUnit::Microsecond, None);
            Some(
                session_wall_clock(left.clone(), &timestamp_ntz, session_timezone)
                    - session_wall_clock(right.clone(), &timestamp_ntz, session_timezone),
            )
        }
        _ => None,
    }
}

/// Whether a time zone label is UTC or a fixed offset, in which days are 24 hours. Spark's short IDs
/// EST, MST and HST are fixed offsets (`java.time.ZoneId.SHORT_IDS`), unlike the zones of the same
/// names in the time zone database.
pub(crate) fn has_constant_offset(timezone: &str) -> bool {
    is_fixed_zero_offset_timezone(timezone)
        || timezone.starts_with(['+', '-'])
        || matches!(timezone, "EST" | "MST" | "HST")
}

/// Whether the type of a day-time interval is `INTERVAL DAY`. A sum, a `CASE` or a function such as
/// `coalesce` has the widest type of the intervals that it is made of. One that a number scales has
/// every field. A literal, a cast or a column carries its qualifier.
pub(crate) fn is_day_interval(interval: &expr::Expr, schema: &dyn ExprSchema) -> PlanResult<bool> {
    match interval {
        expr::Expr::BinaryExpr(binary)
            if !matches!(binary.op, Operator::Plus | Operator::Minus) =>
        {
            return Ok(false);
        }
        expr::Expr::Cast(_) | expr::Expr::TryCast(_) => {}
        _ => {
            let mut operands = vec![];
            interval.apply_children(|child| {
                operands.push(child.clone());
                Ok(TreeNodeRecursion::Continue)
            })?;
            let mut all_days = None;
            for operand in &operands {
                if matches!(operand.get_type(schema)?, DataType::Duration(_)) {
                    let days = is_day_interval(operand, schema)?;
                    all_days = Some(all_days.unwrap_or(true) && days);
                }
            }
            if let Some(all_days) = all_days {
                return Ok(all_days);
            }
        }
    }
    let field = interval.to_field(schema)?.1;
    let Some(metadata) = field.metadata().get(spec::SPARK_INTERVAL_METADATA_KEY) else {
        return Ok(false);
    };
    Ok(matches!(
        spec::SparkIntervalMetadata::from_json(metadata)?,
        spec::SparkIntervalMetadata::DayTime {
            end_field: spec::DayTimeIntervalField::Day,
            ..
        }
    ))
}

pub(crate) fn is_interval(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Duration(TimeUnit::Microsecond)
            | DataType::Interval(IntervalUnit::YearMonth | IntervalUnit::MonthDayNano)
    )
}

/// Whether the types mix TIMESTAMP_NTZ with TIMESTAMP.
pub(crate) fn is_timestamp_ntz_mix(types: &[DataType]) -> bool {
    types
        .iter()
        .any(|data_type| matches!(data_type, DataType::Timestamp(_, None)))
        && types
            .iter()
            .any(|data_type| matches!(data_type, DataType::Timestamp(_, Some(_))))
}

/// Casts a TIMESTAMP_NTZ or TIMESTAMP value to TIMESTAMP in the session time zone, leaving other
/// values to type coercion.
pub(crate) fn cast_to_session_timestamp(
    value: expr::Expr,
    data_type: &DataType,
    session_timezone: &Arc<str>,
) -> expr::Expr {
    let target = DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::clone(session_timezone)));
    match data_type {
        DataType::Timestamp(_, None) => cast_timestamp_ntz_to_ltz(value, session_timezone, false),
        DataType::Timestamp(_, Some(_)) if data_type != &target => cast(value, target),
        _ => value,
    }
}

/// Labels a TIMESTAMP value with the session time zone, in which Spark reads its fields.
pub(crate) fn with_session_timezone_label(
    value: expr::Expr,
    schema: &DFSchema,
    session_timezone: &Arc<str>,
) -> PlanResult<expr::Expr> {
    Ok(match value.get_type(schema)? {
        DataType::Timestamp(unit, Some(timezone)) if timezone != *session_timezone => cast(
            value,
            DataType::Timestamp(unit, Some(Arc::clone(session_timezone))),
        ),
        _ => value,
    })
}
