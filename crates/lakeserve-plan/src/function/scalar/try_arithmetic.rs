//! `try_add`, `try_subtract`, `try_multiply`, `try_divide` and `try_mod`.
//!
//! Spark evaluates `+`, `-`, `*`, `/` or `%` under ANSI and gives NULL where the operator would
//! raise an error. For numbers, only an overflow or a zero divisor counts: an error in an operand
//! is still an error. For other operands, Spark also takes the failed cast of a string to NULL.
//! <https://github.com/apache/spark/blob/v4.1.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/TryEval.scala>

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, IntervalUnit, TimeUnit};
use datafusion_common::ScalarValue;
use datafusion_expr::{Expr, ExprSchemable, ScalarUDF, cast, lit, try_cast};
use lakeserve_common::spec;
use lakeserve_common_datafusion::utils::items::ItemTaker;
use lakeserve_function::scalar::datetime::spark_date::SparkDate;
use lakeserve_function::scalar::datetime::spark_timestamp::SparkTimestamp;
use lakeserve_function::scalar::datetime::timestamp_cast::cast_timestamp_ntz_to_ltz;
use lakeserve_function::scalar::math::spark_try_arithmetic::{SparkTryArithmetic, TryOperation};
use lakeserve_function::scalar::spark_to_string::SparkToUtf8;

use crate::error::PlanResult;
use crate::function::common::{FunctionContextInput, ScalarFunction, ScalarFunctionInput};
use crate::function::datetime_utils::{add_interval_in_session_timezone, is_interval};
use crate::function::scalar::math::{narrow_integral_operands, spark_minus};

const TIMESTAMP_NTZ: DataType = DataType::Timestamp(TimeUnit::Microsecond, None);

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
        TryArithmetic {
            operation,
            context: input.function_context,
        }
        .plan(left, right)
    }
}

struct TryArithmetic<'a> {
    operation: TryOperation,
    context: FunctionContextInput<'a>,
}

impl TryArithmetic<'_> {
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
        ScalarUDF::from(SparkTryArithmetic::new(self.operation)).call(vec![left, right])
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
        let string = |string: Expr| -> PlanResult<Option<Expr>> {
            Ok(Some(match (self.operation, other) {
                (_, number) if number.is_numeric() => {
                    let target = if number.is_integer() && self.ansi() {
                        DataType::Int64
                    } else {
                        DataType::Float64
                    };
                    try_cast(string, target)
                }
                (Multiply, interval) if is_interval(interval) => {
                    try_cast(string, DataType::Float64)
                }
                (Divide, interval) if is_interval(interval) && !string_first => {
                    try_cast(string, DataType::Float64)
                }
                (Subtract, DataType::Date32) => {
                    ScalarUDF::from(SparkDate::new(true)).call(vec![string])
                }
                (Subtract, DataType::Timestamp(TimeUnit::Microsecond, timezone)) => {
                    self.string_to_timestamp(string, timezone.clone())?
                }
                // A string stands for a TIMESTAMP beside an interval, and so does the result.
                (Add | Subtract, interval)
                    if is_interval(interval)
                        && *interval != DataType::Interval(IntervalUnit::YearMonth)
                        && (string_first || self.operation == Add) =>
                {
                    self.string_to_timestamp(
                        string,
                        Some(self.context.plan_config.session_timezone_label()),
                    )?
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

    fn string_to_timestamp(&self, string: Expr, timezone: Option<Arc<str>>) -> PlanResult<Expr> {
        let cast = SparkTimestamp::try_new(timezone, self.ansi(), true)?;
        Ok(ScalarUDF::from(cast).call(vec![string]))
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
            add_interval_in_session_timezone(timestamp, interval, subtract, timezone, true)
        };
        Ok(match (date_type, interval_type) {
            // DATE + INTERVAL DAY is a DATE, and with a time of day in the interval's type it is a
            // TIMESTAMP.
            (DataType::Date32, DataType::Duration(TimeUnit::Microsecond)) => {
                if is_day_interval(&interval, self.context.schema)? {
                    let days = cast(interval, DataType::Int64) / lit(86_400_000_000_i64);
                    self.call(date, cast(days, DataType::Int32))
                } else {
                    let midnight =
                        cast_timestamp_ntz_to_ltz(cast(date, TIMESTAMP_NTZ), &timezone, false);
                    add(midnight, interval, &timezone)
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

fn is_string(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    )
}

/// Whether the type of a day-time interval is `INTERVAL DAY`, by the qualifier that a literal, a
/// cast or a column carries.
fn is_day_interval(
    interval: &Expr,
    schema: &dyn datafusion_common::ExprSchema,
) -> PlanResult<bool> {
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
