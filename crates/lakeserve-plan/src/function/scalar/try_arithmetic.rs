//! `try_add`, `try_subtract`, `try_multiply`, `try_divide` and `try_mod`, and the operators `+`, `-`,
//! `*` and `/` on the operands that Spark casts for them: strings and NULL beside a date, a time, a
//! timestamp or an interval, and numbers that scale an interval.
//!
//! Spark evaluates `+`, `-`, `*`, `/` or `%` under ANSI and gives NULL where the operator would
//! raise an error. For numbers, only an overflow or a zero divisor counts: an error in an operand
//! is still an error. For other operands, Spark also takes the failed cast of a string to NULL.
//! <https://github.com/apache/spark/blob/v4.1.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/TryEval.scala>

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, IntervalUnit, TimeUnit};
use datafusion_common::ScalarValue;
use datafusion_expr::{Expr, ExprSchemable, ScalarUDF, cast, lit};
use lakeserve_common::spec;
use lakeserve_common_datafusion::utils::items::ItemTaker;
use lakeserve_function::scalar::datetime::spark_time::SparkTime;
use lakeserve_function::scalar::math::spark_try_arithmetic::{SparkTryArithmetic, TryOperation};
use lakeserve_function::scalar::spark_cast::{SparkCast, SparkCastMode};
use lakeserve_function::scalar::spark_to_string::SparkToUtf8;

use crate::error::PlanResult;
use crate::function::common::{FunctionContextInput, ScalarFunction, ScalarFunctionInput};
use crate::function::datetime_utils::{
    add_interval_in_session_timezone, add_interval_to_midnight, interval_units, is_day_interval,
    is_interval, with_interval_units,
};
use crate::function::scalar::math::{narrow_integral_operands, spark_minus};

pub(super) fn list_built_in_try_arithmetic_functions() -> Vec<(&'static str, ScalarFunction)> {
    use crate::function::common::ScalarFunctionBuilder as F;

    vec![
        ("try_add", F::custom(try_arithmetic(TryOperation::Add))),
        (
            "try_divide",
            F::custom(try_arithmetic(TryOperation::Divide)),
        ),
        ("try_mod", F::custom(try_arithmetic(TryOperation::Modulo))),
        (
            "try_multiply",
            F::custom(try_arithmetic(TryOperation::Multiply)),
        ),
        (
            "try_subtract",
            F::custom(try_arithmetic(TryOperation::Subtract)),
        ),
    ]
}

fn try_arithmetic(
    operation: TryOperation,
) -> impl Fn(ScalarFunctionInput) -> PlanResult<Expr> + Send + Sync + 'static {
    move |input| {
        let (left, right) = input.arguments.two()?;
        OperandArithmetic {
            operation,
            is_try: true,
            context: input.function_context,
        }
        .plan(left, right)
    }
}

/// The operator of `operation` where one operand is a date, a time, a timestamp or an interval and the
/// other a string or NULL, where a number scales an interval, or where an operand is a time. `None`
/// leaves other operands to the operator.
pub(super) fn interval_operator(
    operation: TryOperation,
    left: &Expr,
    right: &Expr,
    context: &FunctionContextInput<'_>,
) -> PlanResult<Option<Expr>> {
    let (Ok(left_type), Ok(right_type)) = (
        left.get_type(context.schema),
        right.get_type(context.schema),
    ) else {
        return Ok(None);
    };
    let is_cast = |value: &DataType, other: &DataType| {
        (is_string(value) || value.is_null()) && other.is_temporal()
    };
    let scales = matches!(operation, TryOperation::Multiply | TryOperation::Divide)
        && (is_interval(&left_type) || is_interval(&right_type));
    if !is_cast(&left_type, &right_type)
        && !is_cast(&right_type, &left_type)
        && !scales
        && !is_time(&left_type)
        && !is_time(&right_type)
    {
        return Ok(None);
    }
    OperandArithmetic {
        operation,
        is_try: false,
        context: *context,
    }
    .plan(left.clone(), right.clone())
    .map(Some)
}

struct OperandArithmetic<'a> {
    operation: TryOperation,
    /// Whether a failure is NULL instead of an error.
    is_try: bool,
    context: FunctionContextInput<'a>,
}

impl OperandArithmetic<'_> {
    fn plan(self, left: Expr, right: Expr) -> PlanResult<Expr> {
        use TryOperation::*;

        let (Ok(left_type), Ok(right_type)) = (
            left.get_type(self.context.schema),
            right.get_type(self.context.schema),
        ) else {
            // Without the operand types, those of numbers are settled when they are known.
            return Ok(self.call(left, right));
        };
        if is_string(&left_type) != is_string(&right_type) {
            return self.plan_string((left, left_type), (right, right_type));
        }
        Ok(match (self.operation, &left_type, &right_type) {
            (Add, _, time) if is_time(time) && !is_time(&left_type) => {
                return self.plan_time(right, &right_type, left, &left_type);
            }
            (Add | Subtract, time, _) if is_time(time) => {
                return self.plan_time(left, &left_type, right, &right_type);
            }
            (Subtract, DataType::Null, time) if is_time(time) => {
                return self.plan_time(null(time)?, time, right, &right_type);
            }
            (Add, interval, DataType::Timestamp(_, _) | DataType::Date32)
                if is_interval(interval) || interval.is_integer() =>
            {
                return self.plan_dates(right, &right_type, left, &left_type);
            }
            (Add | Subtract, DataType::Timestamp(_, _) | DataType::Date32, interval)
                if is_interval(interval) || interval.is_integer() =>
            {
                return self.plan_dates(left, &left_type, right, &right_type);
            }
            (Add, DataType::Null, DataType::Date32) | (Add, DataType::Date32, DataType::Null) => {
                null(&self.session_timestamp())?
            }
            (Add, DataType::Null, timestamp @ DataType::Timestamp(_, _))
            | (Add, timestamp @ DataType::Timestamp(_, _), DataType::Null) => null(timestamp)?,
            // The difference of two dates or timestamps cannot fail.
            (Subtract, l, r)
                if (l.is_temporal() || r.is_temporal())
                    && !is_interval(l)
                    && !is_interval(r)
                    && (l.is_null() || l.is_temporal())
                    && (r.is_null() || r.is_temporal()) =>
            {
                let left = if l.is_null() { null(r)? } else { left };
                let right = if r.is_null() { null(l)? } else { right };
                return spark_minus(ScalarFunctionInput {
                    arguments: vec![left, right],
                    function_context: self.context,
                });
            }
            // Without ANSI, a FLOAT and an integer make a FLOAT, except in a division.
            (Add | Subtract | Multiply | Modulo, DataType::Float32, r)
                if r.is_integer() && !self.ansi() =>
            {
                self.call(left, cast(right, DataType::Float32))
            }
            (Add | Subtract | Multiply | Modulo, l, DataType::Float32)
                if l.is_integer() && !self.ansi() =>
            {
                self.call(cast(left, DataType::Float32), right)
            }
            _ => {
                let (left, right) = narrow_integral_operands(
                    left,
                    right,
                    &Ok::<_, ()>(left_type),
                    &Ok::<_, ()>(right_type),
                );
                self.call(left, right)
            }
        })
    }

    fn call(&self, left: Expr, right: Expr) -> Expr {
        let function = if self.is_try {
            SparkTryArithmetic::new(self.operation)
        } else {
            SparkTryArithmetic::interval_operator(self.operation)
        };
        ScalarUDF::from(function).call(vec![left, right])
    }

    /// The mode of the casts of strings.
    fn mode(&self) -> SparkCastMode {
        if self.is_try {
            SparkCastMode::Null
        } else {
            SparkCastMode::new(self.ansi())
        }
    }

    fn ansi(&self) -> bool {
        self.context.plan_config.ansi_mode
    }

    fn session_timestamp(&self) -> DataType {
        let timezone = self.context.plan_config.session_timezone_label();
        DataType::Timestamp(TimeUnit::Microsecond, Some(timezone))
    }

    /// A string becomes the type that Spark's coercion gives it for the other operand, or NULL.
    fn plan_string(
        self,
        (left, left_type): (Expr, DataType),
        (right, right_type): (Expr, DataType),
    ) -> PlanResult<Expr> {
        use TryOperation::*;

        let string_first = is_string(&left_type);
        let other = if string_first {
            &right_type
        } else {
            &left_type
        };
        let string_type = if string_first {
            &left_type
        } else {
            &right_type
        };
        let to =
            |string: Expr, to: &DataType| SparkCast::cast(string, string_type, to, self.mode());
        let string = |string: Expr| -> PlanResult<Option<Expr>> {
            Ok(Some(match (self.operation, other) {
                (_, number) if number.is_numeric() => {
                    let target = if number.is_integer() && self.ansi() {
                        DataType::Int64
                    } else {
                        DataType::Float64
                    };
                    to(string, &target)?
                }
                (Multiply, interval) if is_interval(interval) => to(string, &DataType::Float64)?,
                (Divide, interval) if is_interval(interval) && !string_first => {
                    to(string, &DataType::Float64)?
                }
                (Subtract, DataType::Date32) => to(string, &DataType::Date32)?,
                (Subtract, time) if is_time(time) && self.ansi() => {
                    ScalarUDF::from(SparkTime::new(self.is_try)).call(vec![string])
                }
                (Subtract, DataType::Timestamp(TimeUnit::Microsecond, timezone)) => to(
                    string,
                    &DataType::Timestamp(TimeUnit::Microsecond, timezone.clone()),
                )?,
                // A string stands for a TIMESTAMP beside an interval, and so does the result.
                (Add | Subtract, interval)
                    if is_interval(interval)
                        && *interval != DataType::Interval(IntervalUnit::YearMonth)
                        && (string_first || self.operation == Add) =>
                {
                    to(string, &self.session_timestamp())?
                }
                _ => return Ok(None),
            }))
        };
        let to_string = matches!(self.operation, Add | Subtract) && is_interval(other);
        let (left, right) = if string_first {
            match string(left.clone())? {
                Some(left) => (left, right),
                None => return Ok(self.call(left, right)),
            }
        } else {
            match string(right.clone())? {
                Some(right) => (left, right),
                None => return Ok(self.call(left, right)),
            }
        };
        let result = self.plan(left, right)?;
        Ok(if to_string {
            SparkToUtf8::udf(None).call(vec![result])
        } else {
            result
        })
    }

    /// A TIME with a day-time interval, which has the precision of the TIME unless the interval has
    /// seconds, or the difference of two TIMEs, which is an `INTERVAL HOUR TO SECOND`.
    fn plan_time(
        self,
        time: Expr,
        time_type: &DataType,
        other: Expr,
        other_type: &DataType,
    ) -> PlanResult<Expr> {
        use spec::DayTimeIntervalField::{Hour, Second};

        let schema = self.context.schema.as_ref();
        if self.operation == TryOperation::Subtract && (is_time(other_type) || other_type.is_null())
        {
            let other = if other_type.is_null() {
                null(time_type)?
            } else {
                other
            };
            let units = spec::SparkIntervalMetadata::DayTime {
                start_field: Hour,
                end_field: Second,
            };
            return Ok(with_interval_units(self.call(time, other), units, schema)?);
        }
        if other_type.is_null() {
            return null(time_type);
        }
        let has_seconds = match interval_units(&other, schema)? {
            Some(spec::SparkIntervalMetadata::DayTime { end_field, .. }) => end_field == Second,
            _ => true,
        };
        let sum = self.call(time, other);
        Ok(if has_seconds {
            sum
        } else {
            cast(sum, time_type.clone())
        })
    }

    /// A DATE or TIMESTAMP with an interval, or a DATE with a number of days.
    fn plan_dates(
        self,
        date: Expr,
        date_type: &DataType,
        interval: Expr,
        interval_type: &DataType,
    ) -> PlanResult<Expr> {
        let subtract = self.operation == TryOperation::Subtract;
        let timezone = self.context.plan_config.session_timezone_label();
        let add = |timestamp, interval, timezone: &Arc<str>| {
            add_interval_in_session_timezone(timestamp, interval, subtract, timezone, self.is_try)
        };
        Ok(match (date_type, interval_type) {
            // DATE + INTERVAL DAY is a DATE, and with a time of day in the interval's type it is a
            // TIMESTAMP.
            (DataType::Date32, DataType::Duration(TimeUnit::Microsecond)) => {
                if is_day_interval(&interval, self.context.schema)? {
                    let days = cast(interval, DataType::Int64) / lit(86_400_000_000_i64);
                    self.call(date, cast(days, DataType::Int32))
                } else {
                    add_interval_to_midnight(date, interval, subtract, &timezone, self.is_try)
                }
            }
            (DataType::Timestamp(_, None), interval_type) if is_interval(interval_type) => {
                add(date, interval, &Arc::from("UTC"))
            }
            (DataType::Timestamp(_, Some(label)), interval_type) if is_interval(interval_type) => {
                // The result is labelled with the session time zone, as that of the operator.
                let date = if *label == timezone {
                    date
                } else {
                    cast(date, self.session_timestamp())
                };
                add(date, interval, &timezone)
            }
            _ => self.call(date, interval),
        })
    }
}

fn null(data_type: &DataType) -> PlanResult<Expr> {
    Ok(lit(ScalarValue::try_from(data_type)?))
}

fn is_time(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Time32(_) | DataType::Time64(_))
}

fn is_string(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    )
}
