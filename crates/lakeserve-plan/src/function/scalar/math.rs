use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, IntervalUnit, TimeUnit, i256};
use datafusion::arrow::error::ArrowError;
use datafusion::functions::expr_fn;
use datafusion_common::{DFSchemaRef, ScalarValue};
use datafusion_expr::{
    BinaryExpr, Expr, ExprSchemable, Operator, ScalarUDF, binary_expr, cast, expr, lit, try_cast,
    when,
};
use datafusion_spark::function::math::expr_fn as math_fn;
use half::f16;
use lakeserve_common_datafusion::utils::items::ItemTaker;
use lakeserve_function::error::generic_exec_err;
use lakeserve_function::scalar::datetime::negate_duration::NegateDuration;
use lakeserve_function::scalar::datetime::spark_interval::SparkDayTimeIntervalToCalendarInterval;
use lakeserve_function::scalar::datetime::spark_timestamp::SparkTimestamp;
use lakeserve_function::scalar::math::rand_poisson::RandPoisson;
use lakeserve_function::scalar::math::randn::Randn;
use lakeserve_function::scalar::math::random::Random;
use lakeserve_function::scalar::math::spark_abs::SparkAbs;
use lakeserve_function::scalar::math::spark_bin::SparkBin;
use lakeserve_function::scalar::math::spark_ceil_floor::{SparkCeil, SparkFloor};
use lakeserve_function::scalar::math::spark_checked_arithmetic::SparkCheckedArithmetic;
use lakeserve_function::scalar::math::spark_conv::SparkConv;
use lakeserve_function::scalar::math::spark_decimal_arithmetic::{
    DecimalOperation, SparkDecimalArithmetic,
};
use lakeserve_function::scalar::math::spark_decimal_divide::{
    SparkDecimalDivide, spark_integral_decimal_type,
};
use lakeserve_function::scalar::math::spark_div::SparkDiv;
use lakeserve_function::scalar::math::spark_negative::SparkNegative;
use lakeserve_function::scalar::math::spark_pmod::SparkPmod;
use lakeserve_function::scalar::math::spark_rint::SparkRint;
use lakeserve_function::scalar::math::spark_round::SparkRound;
use lakeserve_function::scalar::math::spark_signum::SparkSignum;
use lakeserve_function::scalar::math::spark_sqrt::SparkSqrt;
use lakeserve_function::scalar::math::spark_unhex::SparkUnHex;
use lakeserve_function::scalar::math::spark_uniform::SparkUniform;
use lakeserve_function::scalar::misc::raise_error::RaiseError;
use lakeserve_function::scalar::spark_cast::{SparkCast, SparkCastMode};
use lakeserve_function::scalar::spark_to_string::{SparkToLargeUtf8, SparkToUtf8, SparkToUtf8View};

use crate::error::{PlanError, PlanResult};
use crate::function::common::{ScalarFunction, ScalarFunctionInput};
use crate::function::datetime_utils::{
    date_interval_arithmetic, date_subtraction, datetime_subtraction_operand,
    session_timestamp_interval_arithmetic, session_timestamp_subtraction,
};
use crate::resolver::{Unified, with_units_of};

fn add_day_time_interval_to_string(
    string: Expr,
    interval: Expr,
    string_type: DataType,
    session_timezone: Arc<str>,
    ansi_mode: bool,
) -> PlanResult<Expr> {
    let timestamp = ScalarUDF::from(SparkTimestamp::try_new(
        Some(session_timezone),
        ansi_mode,
        false,
    )?)
    .call(vec![string]);
    let calendar_interval =
        ScalarUDF::from(SparkDayTimeIntervalToCalendarInterval::new()).call(vec![interval]);
    let shifted = timestamp + calendar_interval;
    match string_type {
        DataType::Utf8 => Ok(SparkToUtf8::udf(None).call(vec![shifted])),
        DataType::LargeUtf8 => Ok(SparkToLargeUtf8::udf(None).call(vec![shifted])),
        DataType::Utf8View => Ok(SparkToUtf8View::udf(None).call(vec![shifted])),
        data_type => Err(PlanError::internal(format!(
            "expected string type for interval arithmetic, got {data_type}"
        ))),
    }
}

/// `expr` as the narrowest decimal holding it if it is an integral literal and `other` is a
/// decimal, as Spark types it (`DecimalType.fromLiteral`): with `x` a DECIMAL(17,2), `x * 100` is a
/// DECIMAL(21,2), not a DECIMAL(28,2).
fn narrow_integral_literal(expr: Expr, other: &Result<DataType, impl std::fmt::Debug>) -> Expr {
    if !matches!(other, Ok(DataType::Decimal128(_, _))) {
        return expr;
    }
    let value: Option<i128> = match &expr {
        Expr::Literal(ScalarValue::Int8(Some(v)), _) => Some((*v).into()),
        Expr::Literal(ScalarValue::Int16(Some(v)), _) => Some((*v).into()),
        Expr::Literal(ScalarValue::Int32(Some(v)), _) => Some((*v).into()),
        Expr::Literal(ScalarValue::Int64(Some(v)), _) => Some((*v).into()),
        Expr::Literal(ScalarValue::UInt8(Some(v)), _) => Some((*v).into()),
        Expr::Literal(ScalarValue::UInt16(Some(v)), _) => Some((*v).into()),
        Expr::Literal(ScalarValue::UInt32(Some(v)), _) => Some((*v).into()),
        Expr::Literal(ScalarValue::UInt64(Some(v)), _) => Some((*v).into()),
        _ => None,
    };
    let Some(value) = value else {
        return expr;
    };
    let digits = value
        .unsigned_abs()
        .checked_ilog10()
        .map_or(1, |log| log + 1);
    cast(expr, DataType::Decimal128(digits as u8, 0))
}

/// The operands of an arithmetic expression, each narrowed by [`narrow_integral_literal`] against
/// the other's type.
pub(super) fn narrow_integral_operands(
    left: Expr,
    right: Expr,
    left_type: &Result<DataType, impl std::fmt::Debug>,
    right_type: &Result<DataType, impl std::fmt::Debug>,
) -> (Expr, Expr) {
    (
        narrow_integral_literal(left, right_type),
        narrow_integral_literal(right, left_type),
    )
}

/// `left op right` for Spark's `+`, `-` or `*` of operands with known types. Integral operands
/// raise an overflow error in ANSI mode instead of wrapping.
fn spark_arithmetic(
    left: Expr,
    op: Operator,
    right: Expr,
    left_type: &Result<DataType, impl std::fmt::Debug>,
    right_type: &Result<DataType, impl std::fmt::Debug>,
    ansi_mode: bool,
) -> Expr {
    if ansi_mode
        && let (Ok(l), Ok(r)) = (left_type, right_type)
        && l.is_signed_integer()
        && r.is_signed_integer()
        && let Some(function) = SparkCheckedArithmetic::new(op)
    {
        return function.into_udf().call(vec![left, right]);
    }
    let (left, right) = narrow_integral_operands(left, right, left_type, right_type);
    binary_expr(left, op, right)
}

/// Spark's decimal `+`, `-` or `*`, if one operand is a DECIMAL and the other a DECIMAL or an
/// integer. Integral operands become decimals of Spark's types, an integer literal of its digits
/// as `DecimalType.fromLiteral` has it. A result whose exact value needs more than 38 digits
/// takes Spark's adjusted type, rounded, which `SparkDecimalArithmetic` computes; one that fits
/// has that type already from Arrow's arithmetic.
fn spark_decimal_arithmetic(
    operation: DecimalOperation,
    (left, left_type): (&Expr, &DataType),
    (right, right_type): (&Expr, &DataType),
    ansi_mode: bool,
) -> Option<Expr> {
    if !matches!(left_type, DataType::Decimal128(_, _))
        && !matches!(right_type, DataType::Decimal128(_, _))
    {
        return None;
    }
    let operand = |expr: &Expr, data_type: &DataType| -> Option<(u8, i8)> {
        let literal = match expr {
            Expr::Literal(value, _) if value.data_type().is_integer() && !value.is_null() => {
                value.cast_to(&DataType::Decimal128(38, 0)).ok()
            }
            _ => None,
        };
        match literal {
            Some(ScalarValue::Decimal128(Some(value), _, _)) => {
                let digits = value.unsigned_abs().checked_ilog10().map_or(1, |d| d + 1);
                Some((digits as u8, 0))
            }
            _ => spark_integral_decimal_type(data_type),
        }
    };
    let (left_decimal, right_decimal) = (operand(left, left_type)?, operand(right, right_type)?);
    let decimal = |(precision, scale)| DataType::Decimal128(precision, scale);
    let (left, right) = (
        cast(left.clone(), decimal(left_decimal)),
        cast(right.clone(), decimal(right_decimal)),
    );
    let (precision, _) = operation.exact_type(left_decimal, right_decimal);
    if precision <= 38 {
        return Some(match operation {
            DecimalOperation::Add => left + right,
            DecimalOperation::Subtract => left - right,
            DecimalOperation::Multiply => left * right,
        });
    }
    Some(
        SparkDecimalArithmetic::new(operation, left_decimal, right_decimal, ansi_mode)
            .into_udf()
            .call(vec![left, right]),
    )
}

/// Arguments:
///   - left: A numeric, STRING, DATE, TIMESTAMP, or INTERVAL expression.
///   - right: If left is a numeric right must be numeric expression, or an INTERVAL otherwise.
///
/// Returns:
///   - If left is a numeric, the common maximum type of the arguments.
///   - If one expression is a STRING and the other is a day-time interval, the result is a STRING.
///   - If left is a DATE and right is a day-time interval the result is a TIMESTAMP.
///   - If both expressions are interval they must be of the same class.
///   - Otherwise, the result type matches left.
///
/// Most of the above conditions are handled by DataFusion. Spark-specific coercion differences are
/// rewritten here before constructing the DataFusion expression. For DataFusion's rules, see:
///   https://github.com/apache/datafusion/blob/a28f2834c6969a0c0eb26165031f8baa1e1156a5/datafusion/expr-common/src/type_coercion/binary.rs#L194
fn spark_plus(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;
    if arguments.len() < 2 {
        Ok(arguments.one()?)
    } else {
        let (left, right) = arguments.two()?;
        let (left_type, right_type) = (
            left.get_type(function_context.schema),
            right.get_type(function_context.schema),
        );
        if let (Ok(left_type), Ok(right_type)) = (&left_type, &right_type)
            && let Some(expr) = session_timestamp_interval_arithmetic(
                &left,
                left_type,
                Operator::Plus,
                &right,
                right_type,
                &function_context.plan_config.session_timezone_label(),
            )
        {
            return Ok(expr);
        }
        if let (Ok(left_type), Ok(right_type)) = (&left_type, &right_type)
            && let Some(expr) = spark_decimal_arithmetic(
                DecimalOperation::Add,
                (&left, left_type),
                (&right, right_type),
                function_context.plan_config.ansi_mode,
            )
        {
            return Ok(expr);
        }
        Ok(match (left_type, right_type) {
            (
                Ok(string_type @ (DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View)),
                Ok(DataType::Duration(TimeUnit::Microsecond)),
            ) => add_day_time_interval_to_string(
                left,
                right,
                string_type,
                Arc::clone(&function_context.plan_config.session_timezone),
                function_context.plan_config.ansi_mode,
            )?,
            (
                Ok(DataType::Duration(TimeUnit::Microsecond)),
                Ok(string_type @ (DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View)),
            ) => add_day_time_interval_to_string(
                right,
                left,
                string_type,
                Arc::clone(&function_context.plan_config.session_timezone),
                function_context.plan_config.ansi_mode,
            )?,
            (Ok(DataType::Date32), Ok(DataType::Duration(TimeUnit::Microsecond))) => {
                date_interval_arithmetic(
                    left,
                    right,
                    false,
                    &function_context.plan_config.session_timezone_label(),
                    function_context.schema,
                )?
            }
            (Ok(DataType::Duration(TimeUnit::Microsecond)), Ok(DataType::Date32)) => {
                date_interval_arithmetic(
                    right,
                    left,
                    false,
                    &function_context.plan_config.session_timezone_label(),
                    function_context.schema,
                )?
            }
            (Ok(DataType::Date32), Ok(DataType::Null)) => {
                let timezone = function_context.plan_config.session_timezone_label();
                lit(ScalarValue::TimestampMicrosecond(None, Some(timezone)))
            }
            (Ok(left_type), Ok(DataType::Date32)) if left_type.is_numeric() => {
                cast(left + cast(right, DataType::Int32), DataType::Date32)
            }
            (Ok(DataType::Date32), Ok(right_type)) if right_type.is_numeric() => {
                cast(cast(left, DataType::Int32) + right, DataType::Date32)
            }
            (left_type, right_type @ Ok(_)) => spark_arithmetic(
                left,
                Operator::Plus,
                right,
                &left_type,
                &right_type,
                function_context.plan_config.ansi_mode,
            ),
            // Without the operand types, fall back to DataFusion's operator rather than fail the
            // query. TODO: An operator such as `Operator::SparkPlus` would keep Spark's semantics.
            (_, Err(_)) => left + right,
        })
    }
}

/// Arguments:
///   - left: A numeric, DATE, TIMESTAMP, or INTERVAL expression.
///   - right: The accepted type depends on the type of expr:
///     - If left is a numeric right must be numeric expression.
///     - If left is a year-month or day-time interval, right must be the same class.
///     - Otherwise right must be a DATE or TIMESTAMP.
///
/// Returns:
///   - If left is a numeric, the result is common maximum type of the arguments.
///   - If left is a DATE and right is a day-time interval the result is a TIMESTAMP.
///   - If left is a TIMESTAMP and right is an interval the result is a TIMESTAMP.
///   - If left and right are DATEs the result is an INTERVAL DAYS.
///   - If left or right are TIMESTAMP the result is an INTERVAL DAY TO SECOND.
///   - If both expressions are interval they must be of the same class.
///   - Otherwise, the result type matches left.
///
/// All of the above conditions should be handled by DataFusion.
/// If there is a discrepancy in parity, check the link below and adjust Lakeserve's logic:
///   https://github.com/apache/datafusion/blob/a28f2834c6969a0c0eb26165031f8baa1e1156a5/datafusion/expr-common/src/type_coercion/binary.rs#L194
pub(super) fn spark_minus(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;
    if arguments.len() < 2 {
        let arg = arguments.one()?;
        spark_unary_negate(
            arg,
            function_context.plan_config.ansi_mode,
            function_context.schema,
        )
    } else {
        let (left, right) = arguments.two()?;
        let (left_type, right_type) = (
            left.get_type(function_context.schema),
            right.get_type(function_context.schema),
        );
        let timezone = function_context.plan_config.session_timezone_label();
        let (left, right) = match (&left_type, &right_type) {
            (Ok(left_type), Ok(right_type)) => {
                let mode = SparkCastMode::new(function_context.plan_config.ansi_mode);
                (
                    datetime_subtraction_operand(left, left_type, right_type, &timezone, mode)?,
                    datetime_subtraction_operand(right, right_type, left_type, &timezone, mode)?,
                )
            }
            _ => (left, right),
        };
        let (left_type, right_type) = (
            left.get_type(function_context.schema),
            right.get_type(function_context.schema),
        );
        if let (Ok(left_type), Ok(right_type)) = (&left_type, &right_type)
            && let Some(expr) = session_timestamp_interval_arithmetic(
                &left,
                left_type,
                Operator::Minus,
                &right,
                right_type,
                &function_context.plan_config.session_timezone_label(),
            )
        {
            return Ok(expr);
        }
        if let (Ok(left_type), Ok(right_type)) = (&left_type, &right_type)
            && let Some(expr) = spark_decimal_arithmetic(
                DecimalOperation::Subtract,
                (&left, left_type),
                (&right, right_type),
                function_context.plan_config.ansi_mode,
            )
        {
            return Ok(expr);
        }
        if let (Ok(left_type), Ok(right_type)) = (&left_type, &right_type)
            && let Some(expr) = session_timestamp_subtraction(
                &left,
                left_type,
                &right,
                right_type,
                &function_context.plan_config.session_timezone_label(),
            )
        {
            return Ok(expr);
        }
        Ok(match (left_type, right_type) {
            (Ok(DataType::Date32), Ok(DataType::Date32)) => {
                date_subtraction(left, right, function_context.schema.as_ref())?
            }
            (Ok(DataType::Date32), Ok(DataType::Duration(TimeUnit::Microsecond))) => {
                date_interval_arithmetic(
                    left,
                    right,
                    true,
                    &function_context.plan_config.session_timezone_label(),
                    function_context.schema,
                )?
            }
            (Ok(DataType::Date32), Ok(right_type)) if right_type.is_numeric() => {
                cast(cast(left, DataType::Int32) - right, DataType::Date32)
            }
            (left_type, right_type @ Ok(_)) => spark_arithmetic(
                left,
                Operator::Minus,
                right,
                &left_type,
                &right_type,
                function_context.plan_config.ansi_mode,
            ),
            // Without the operand types, fall back to DataFusion's operator rather than fail the
            // query. TODO: An operator such as `Operator::SparkMinus` would keep Spark's semantics.
            (_, Err(_)) => left - right,
        })
    }
}

/// Arguments:
///   - left: A numeric or INTERVAL expression.
///   - right: A numeric expression or INTERVAL expression.
///
/// You may not specify an INTERVAL for both arguments.
///
/// Returns:
///   - If both left and right are DECIMAL, the result is DECIMAL.
///   - If left or right is an INTERVAL, the result is of the same type.
///   - If both left and right are integral numeric types, the result is the larger of the two types.
///   - In all other cases the result is a DOUBLE.
///
/// All of the above conditions should be handled by DataFusion.
/// If there is a discrepancy in parity, check the link below and adjust Lakeserve's logic:
///   https://github.com/apache/datafusion/blob/a28f2834c6969a0c0eb26165031f8baa1e1156a5/datafusion/expr-common/src/type_coercion/binary.rs#L194
fn spark_multiply(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;

    let (left, right) = arguments.two()?;
    let (left_type, right_type) = (
        left.get_type(function_context.schema),
        right.get_type(function_context.schema),
    );
    if let (Ok(left_type), Ok(right_type)) = (&left_type, &right_type)
        && let Some(expr) = spark_decimal_arithmetic(
            DecimalOperation::Multiply,
            (&left, left_type),
            (&right, right_type),
            function_context.plan_config.ansi_mode,
        )
    {
        return Ok(expr);
    }
    Ok(match (left_type, right_type) {
        // Spark's day-time interval is a Duration.
        (Ok(DataType::Duration(TimeUnit::Microsecond)), Ok(factor)) => {
            multiply_day_time_interval(left, right, &factor)
        }
        (Ok(factor), Ok(DataType::Duration(TimeUnit::Microsecond))) => {
            multiply_day_time_interval(right, left, &factor)
        }
        (left_type, right_type @ Ok(_)) => spark_arithmetic(
            left,
            Operator::Multiply,
            right,
            &left_type,
            &right_type,
            function_context.plan_config.ansi_mode,
        ),
        // Without the operand types, fall back to DataFusion's operator rather than fail the
        // query. TODO: An operator such as `Operator::SparkMultiply` would keep Spark's semantics.
        (_, Err(_)) => left * right,
    })
}

/// A day-time interval times a number, with half a microsecond rounded away from zero.
fn multiply_day_time_interval(interval: Expr, factor: Expr, factor_type: &DataType) -> Expr {
    let product = cast(interval, DataType::Int64) * factor;
    let product = if factor_type.is_integer() {
        product
    } else {
        expr_fn::round(vec![product])
    };
    cast(product, DataType::Duration(TimeUnit::Microsecond))
}

/// Check if an expression represents a zero literal value.
/// Handles both direct literals and CAST expressions wrapping literals.
fn is_zero_literal(expr: &Expr) -> bool {
    fn is_scalar_zero(scalar: &ScalarValue) -> bool {
        match scalar {
            ScalarValue::Int8(Some(0))
            | ScalarValue::Int16(Some(0))
            | ScalarValue::Int32(Some(0))
            | ScalarValue::Int64(Some(0))
            | ScalarValue::UInt8(Some(0))
            | ScalarValue::UInt16(Some(0))
            | ScalarValue::UInt32(Some(0))
            | ScalarValue::UInt64(Some(0))
            | ScalarValue::Decimal128(Some(0), _, _) => true,
            ScalarValue::Float32(Some(v)) if *v == 0.0 => true,
            ScalarValue::Float64(Some(v)) if *v == 0.0 => true,
            ScalarValue::Float16(Some(f)) if *f == f16::from_f32(0.0) => true,
            ScalarValue::Decimal256(Some(v), _, _) if *v == i256::ZERO => true,
            _ => false,
        }
    }

    match expr {
        // Direct literal
        Expr::Literal(scalar, _) => is_scalar_zero(scalar),
        // CAST(literal AS type) - unwrap the cast and check the inner literal
        Expr::Cast(cast_expr) => {
            if let Expr::Literal(scalar, _) = cast_expr.expr.as_ref() {
                is_scalar_zero(scalar)
            } else {
                false
            }
        }
        // TryCast is similar to Cast
        Expr::TryCast(try_cast_expr) => {
            if let Expr::Literal(scalar, _) = try_cast_expr.expr.as_ref() {
                is_scalar_zero(scalar)
            } else {
                false
            }
        }
        _ => false,
    }
}

/// Returns a guarded divisor expression that handles division by zero at runtime.
///
/// In non-ANSI mode: returns `nullif(divisor, 0)`, which is NULL when the divisor is zero.
/// In ANSI mode: returns `CASE WHEN divisor = 0 THEN raise_error(msg) ELSE divisor END`.
///
/// This wraps the divisor itself (not the entire division expression) to avoid
/// duplicating complex divisor expressions (e.g., window functions) in the plan.
fn make_safe_divisor(
    divisor: Expr,
    divisor_type: &DataType,
    ansi_mode: bool,
    error_message: &str,
) -> Expr {
    // Skip wrapping for Interval/Duration types (cannot be compared to lit(0)).
    if matches!(divisor_type, DataType::Interval(_) | DataType::Duration(_)) {
        return divisor;
    }

    if ansi_mode {
        let zero_check = divisor.clone().eq(lit(0));
        let raise = Expr::ScalarFunction(expr::ScalarFunction {
            func: Arc::new(RaiseError::udf()),
            args: vec![lit(error_message)],
        });
        Expr::Case(expr::Case {
            expr: None,
            when_then_expr: vec![(Box::new(zero_check), Box::new(raise))],
            else_expr: Some(Box::new(divisor)),
        })
    } else {
        expr_fn::nullif(divisor, lit(0))
    }
}

/// Arguments:
///   - dividend: A numeric or INTERVAL expression.
///   - divisor: A numeric expression.
///
/// Returns:
///   - If both dividend and divisor are DECIMAL, the result is DECIMAL.
///   - If dividend is a year-month interval, the result is an INTERVAL YEAR TO MONTH.
///   - If dividend is a day-time interval, the result is an INTERVAL DAY TO SECOND.
///   - In all other cases, a DOUBLE.
///
/// All of the above conditions should be handled by DataFusion.
/// If there is a discrepancy in parity, check the link below and adjust Lakeserve's logic:
///   https://github.com/apache/datafusion/blob/a28f2834c6969a0c0eb26165031f8baa1e1156a5/datafusion/expr-common/src/type_coercion/binary.rs#L194
fn spark_divide(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;

    let (dividend, divisor) = arguments.two()?;

    // Plan-time check for literal zero divisors (fast path, better error UX).
    if is_zero_literal(&divisor) {
        if function_context.plan_config.ansi_mode {
            return Err(PlanError::ArrowError(ArrowError::DivideByZero));
        } else {
            return Ok(Expr::Literal(ScalarValue::Null, None));
        }
    }

    let ansi_mode = function_context.plan_config.ansi_mode;
    let dividend_type = dividend.get_type(function_context.schema);
    let divisor_type = divisor.get_type(function_context.schema);
    let (dividend, divisor) =
        narrow_integral_operands(dividend, divisor, &dividend_type, &divisor_type);
    let dividend_type = dividend.get_type(function_context.schema);
    let divisor_type = divisor.get_type(function_context.schema);

    // Apply runtime zero-divisor guard to the divisor before building the division expression.
    let effective_divisor_type = divisor_type.as_ref().cloned().unwrap_or(DataType::Int32);
    let divisor = make_safe_divisor(
        divisor,
        &effective_divisor_type,
        ansi_mode,
        "Division by zero",
    );

    // Spark's decimal division: its result type and rounding, with integral operands treated as
    // decimals. A floating-point operand makes the division a double division.
    if let (Ok(left), Ok(right)) = (&dividend_type, &divisor_type)
        && (matches!(left, DataType::Decimal128(_, _))
            || matches!(right, DataType::Decimal128(_, _)))
        && let (Some(left), Some(right)) = (
            spark_integral_decimal_type(left),
            spark_integral_decimal_type(right),
        )
    {
        let divide = SparkDecimalDivide::new(left, right, ansi_mode);
        return Ok(divide.into_udf().call(vec![
            cast(dividend, DataType::Decimal128(left.0, left.1)),
            cast(divisor, DataType::Decimal128(right.0, right.1)),
        ]));
    }

    let div_expr = match (&dividend_type, &divisor_type) {
        (Ok(DataType::Decimal128(_, _)), Ok(DataType::Float32 | DataType::Float64))
        | (Ok(DataType::Float32 | DataType::Float64), Ok(DataType::Decimal128(_, _))) => {
            cast(dividend, DataType::Float64) / cast(divisor, DataType::Float64)
        }
        (Ok(DataType::Decimal128(_, _)), Ok(_))
        | (Ok(_), Ok(DataType::Decimal128(_, _)))
        | (Ok(DataType::Decimal256(_, _)), Ok(_))
        | (Ok(_), Ok(DataType::Decimal256(_, _)))
        | (Ok(DataType::Interval(IntervalUnit::YearMonth)), Ok(_))
        | (Ok(DataType::Interval(IntervalUnit::DayTime)), Ok(_)) => dividend / divisor,
        (Ok(DataType::Duration(TimeUnit::Microsecond)), Ok(_)) => {
            // Match duration because we cast Spark's DayTime interval to Duration.
            cast(
                cast(dividend, DataType::Int64) / divisor,
                DataType::Duration(TimeUnit::Microsecond),
            )
        }
        (Ok(_), Ok(_)) => cast(dividend, DataType::Float64) / cast(divisor, DataType::Float64),
        // Without the operand types, fall back to DataFusion's operator rather than fail the
        // query. TODO: An operator such as `Operator::SparkDivide` would keep Spark's semantics.
        (Err(_), _) | (_, Err(_)) => dividend / divisor,
    };

    Ok(div_expr)
}

/// Returns the integral part of the division of dividend by divisor.
///
/// Arguments:
///   - dividend: An expression that evaluates to a numeric or interval.
///   - divisor: A matching interval type if dividend is an interval, a numeric otherwise.
///
/// Returns:
///   A BIGINT
///
fn spark_div(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;

    let (dividend, divisor) = arguments.two()?;

    // Plan-time check for literal zero divisors.
    if is_zero_literal(&divisor) {
        if function_context.plan_config.ansi_mode {
            return Err(PlanError::ArrowError(ArrowError::DivideByZero));
        } else {
            return Ok(Expr::Literal(ScalarValue::Null, None));
        }
    }

    let ansi_mode = function_context.plan_config.ansi_mode;
    let dividend_type = dividend.get_type(function_context.schema);
    let divisor_type = divisor.get_type(function_context.schema);
    let (dividend, divisor) =
        narrow_integral_operands(dividend, divisor, &dividend_type, &divisor_type);
    let dividend_type = dividend.get_type(function_context.schema);
    let divisor_type = divisor.get_type(function_context.schema);

    // Apply runtime zero-divisor guard to the divisor before building the division expression.
    let effective_divisor_type = divisor_type.as_ref().cloned().unwrap_or(DataType::Int32);
    let divisor = make_safe_divisor(
        divisor,
        &effective_divisor_type,
        ansi_mode,
        "Division by zero",
    );

    let div_expr = match (&dividend_type, &divisor_type) {
        (Ok(DataType::Duration(_)), Ok(DataType::Duration(_))) => {
            // Match duration because we cast Spark's DayTime interval to Duration.
            cast(dividend, DataType::Int64) / cast(divisor, DataType::Int64)
        }
        // Keep the original operands intact through grouping and aggregate extraction.
        // SparkDiv's normal argument coercion handles resolved numeric and interval types.
        _ => SparkDiv::udf().call(vec![dividend, divisor]),
    };

    Ok(cast(div_expr, DataType::Int64))
}

fn power(base: Expr, exponent: Expr) -> Expr {
    cast(expr_fn::power(base, exponent), DataType::Float64)
}

fn hypot(expr1: Expr, expr2: Expr) -> Expr {
    let sum_squared = expr1.clone() * expr1 + expr2.clone() * expr2;
    cast(expr_fn::sqrt(sum_squared), DataType::Float64)
}

fn positive(expr: Expr) -> Expr {
    expr
}

fn rint(expr: Expr) -> Expr {
    ScalarUDF::from(SparkRint::new()).call(vec![cast(expr, DataType::Float64)])
}

fn positive_or_null(expr: Expr) -> Expr {
    Expr::Case(expr::Case {
        expr: None,
        when_then_expr: vec![(Box::new(expr.clone().gt(lit(0_f64))), Box::new(expr))],
        else_expr: None,
    })
}

#[inline]
fn eulers_constant() -> Expr {
    lit(std::f64::consts::E)
}

fn ceil_floor(input: ScalarFunctionInput, name: &str) -> PlanResult<Expr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;
    let ansi_mode = function_context.plan_config.ansi_mode;
    // DataFusion bug: `ReturnTypeArgs.scalar_arguments` is None if scalar argument is nested
    let arguments = if arguments.len() == 2 {
        let (arg, target_scale) = arguments.two()?;
        let target_scale = match target_scale {
            Expr::Literal(_, _) => Ok(target_scale),
            Expr::Negative(negative) => {
                if let Expr::Literal(scalar, metadata) = *negative {
                    match scalar {
                        ScalarValue::Int8(v) => Ok(Expr::Literal(
                            ScalarValue::Int32(v.map(|v| -v as i32)),
                            metadata,
                        )),
                        ScalarValue::Int16(v) => Ok(Expr::Literal(
                            ScalarValue::Int32(v.map(|v| -v as i32)),
                            metadata,
                        )),
                        ScalarValue::Int32(v) => {
                            Ok(Expr::Literal(ScalarValue::Int32(v.map(|v| -v)), metadata))
                        }
                        ScalarValue::Int64(v) => Ok(Expr::Literal(
                            ScalarValue::Int32(v.map(|v| -(v as i32))),
                            metadata,
                        )),
                        ScalarValue::UInt8(v) => Ok(Expr::Literal(
                            ScalarValue::Int32(v.map(|v| -(v as i32))),
                            metadata,
                        )),
                        ScalarValue::UInt16(v) => Ok(Expr::Literal(
                            ScalarValue::Int32(v.map(|v| -(v as i32))),
                            metadata,
                        )),
                        ScalarValue::UInt32(v) => Ok(Expr::Literal(
                            ScalarValue::Int32(v.map(|v| -(v as i32))),
                            metadata,
                        )),
                        ScalarValue::UInt64(v) => Ok(Expr::Literal(
                            ScalarValue::Int32(v.map(|v| -(v as i32))),
                            metadata,
                        )),
                        other => Err(generic_exec_err(
                            "ceil",
                            format!("Target scale must be Integer literal, got {other}").as_str(),
                        )),
                    }
                } else {
                    Err(generic_exec_err(
                        "ceil",
                        format!("Target scale must be Integer literal, got {negative}").as_str(),
                    ))
                }
            }
            _ => Err(generic_exec_err(
                "ceil",
                format!("Target scale must be Integer literal, got {target_scale}").as_str(),
            )),
        }?;
        vec![arg, target_scale]
    } else {
        arguments
    };
    let func = if matches!(name.to_lowercase().trim(), "ceil") {
        Arc::new(ScalarUDF::from(SparkCeil::new(ansi_mode)))
    } else {
        Arc::new(ScalarUDF::from(SparkFloor::new(ansi_mode)))
    };
    Ok(Expr::ScalarFunction(expr::ScalarFunction {
        func,
        args: arguments,
    }))
}

/// Spark's `greatest` or `least` by `f`: TIMESTAMP_NTZ mixed with TIMESTAMP compares in the
/// session time zone, and decimals compare as doubles when a float or double is among the
/// arguments, as Spark finds their common type; DataFusion's would make the doubles decimals.
fn greatest_least(
    name: &'static str,
    f: fn(Vec<Expr>) -> Expr,
) -> impl Fn(ScalarFunctionInput) -> PlanResult<Expr> + Send + Sync + 'static {
    move |input| {
        let context = input.function_context;
        let Unified { values, field } = context.unify_without_strings(name, input.arguments)?;
        Ok(with_units_of(f(values), field))
    }
}

/// Spark's `hex`; a BINARY in any layout is hexed as `Binary`, which the function takes.
fn hex(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let value = input.arguments.one()?;
    let value = match value.get_type(input.function_context.schema)? {
        DataType::BinaryView | DataType::LargeBinary => cast(value, DataType::Binary),
        _ => value,
    };
    Ok(math_fn::hex(value))
}

fn ln(expr: Expr) -> Expr {
    expr_fn::ln(positive_or_null(expr))
}

fn log(base: Expr, num: Expr) -> Expr {
    expr_fn::log(positive_or_null(base), positive_or_null(num))
}

/// Spark's `log([base,] number)`, the natural logarithm without a base.
fn log_with_base(input: ScalarFunctionInput) -> PlanResult<Expr> {
    if input.arguments.len() == 1 {
        return Ok(double(ln)(input.arguments.one()?));
    }
    let (base, number) = input.arguments.two()?;
    Ok(double2(log)(base, number))
}

/// Spark's `factorial`, which is NULL out of 0 to 20.
fn factorial(expr: Expr) -> Expr {
    math_fn::factorial(cast(expr, DataType::Int32))
}

fn log10(expr: Expr) -> Expr {
    expr_fn::log10(positive_or_null(expr))
}

fn log1p(expr: Expr) -> Expr {
    expr_fn::ln(positive_or_null(expr + lit(1.0_f64)))
}

fn log2(expr: Expr) -> Expr {
    expr_fn::log2(positive_or_null(expr))
}

fn double(func: impl Fn(Expr) -> Expr) -> impl Fn(Expr) -> Expr {
    move |arg: Expr| func(cast(arg, DataType::Float64))
}

fn double2(func: impl Fn(Expr, Expr) -> Expr) -> impl Fn(Expr, Expr) -> Expr {
    move |arg1: Expr, arg2| func(cast(arg1, DataType::Float64), cast(arg2, DataType::Float64))
}

fn spark_sqrt(arg: Expr) -> Expr {
    ScalarUDF::from(SparkSqrt::new()).call(vec![cast(arg, DataType::Float64)])
}

/// Modulo operation with division-by-zero handling.
///
/// In ANSI mode: raises error for integral/decimal modulo by zero.
/// In non-ANSI mode: returns NULL for modulo by zero.
/// Float/double modulo by zero returns NaN (IEEE 754).
fn spark_modulo(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;

    let (dividend, divisor) = arguments.two()?;

    // Plan-time check for literal zero divisors.
    if is_zero_literal(&divisor) {
        if function_context.plan_config.ansi_mode {
            return Err(PlanError::ArrowError(ArrowError::ArithmeticOverflow(
                "Remainder by zero".to_string(),
            )));
        } else {
            return Ok(Expr::Literal(ScalarValue::Null, None));
        }
    }

    let ansi_mode = function_context.plan_config.ansi_mode;
    let divisor_type = divisor.get_type(function_context.schema);

    // Apply runtime zero-divisor guard to the divisor before building the modulo expression.
    let effective_divisor_type = divisor_type.unwrap_or(DataType::Int32);
    let divisor = make_safe_divisor(
        divisor,
        &effective_divisor_type,
        ansi_mode,
        "Remainder by zero",
    );

    Ok(Expr::BinaryExpr(BinaryExpr {
        left: Box::new(dividend),
        op: Operator::Modulo,
        right: Box::new(divisor),
    }))
}

fn spark_abs(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let ansi_mode = input.function_context.plan_config.ansi_mode;
    let udf = ScalarUDF::from(SparkAbs::new(
        ansi_mode,
        input.function_context.plan_config.exact_spark_compatibility,
    ));
    Ok(udf.call(input.arguments))
}

fn spark_bin(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let ansi_mode = input.function_context.plan_config.ansi_mode;
    let udf = ScalarUDF::from(SparkBin::new(ansi_mode));
    Ok(udf.call(input.arguments))
}

fn spark_pmod(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let ansi_mode = input.function_context.plan_config.ansi_mode;
    let udf = ScalarUDF::from(SparkPmod::new(ansi_mode));
    Ok(udf.call(input.arguments))
}

/// Negate a numeric literal at planning time so a constant operand stays a
/// literal (some functions, e.g. `ceil`/`floor` target scale, require a literal
/// argument and run before the optimizer would fold a `SparkNegative` call).
/// Returns `None` when the value is not a foldable numeric literal or the
/// negation overflows (e.g. `-INT_MIN`), leaving such cases to the runtime UDF.
fn negate_literal(arg: &Expr) -> Option<Expr> {
    let Expr::Literal(value, _) = arg else {
        return None;
    };
    let negated = match value {
        ScalarValue::Int8(Some(v)) => ScalarValue::Int8(Some(v.checked_neg()?)),
        ScalarValue::Int16(Some(v)) => ScalarValue::Int16(Some(v.checked_neg()?)),
        ScalarValue::Int32(Some(v)) => ScalarValue::Int32(Some(v.checked_neg()?)),
        ScalarValue::Int64(Some(v)) => ScalarValue::Int64(Some(v.checked_neg()?)),
        ScalarValue::Float32(Some(v)) => ScalarValue::Float32(Some(-v)),
        ScalarValue::Float64(Some(v)) => ScalarValue::Float64(Some(-v)),
        _ => return None,
    };
    Some(lit(negated))
}

/// Spark's implicit cast of a string argument to DOUBLE.
pub(in crate::function) fn string_to_double(arg: Expr, ansi_mode: bool) -> PlanResult<Expr> {
    let mode = SparkCastMode::new(ansi_mode);
    let (from, to) = (&DataType::Utf8, &DataType::Float64);
    Ok(SparkCast::cast(arg, from, to, mode)?)
}

// TODO: Spark rounds a DOUBLE via `BigDecimal(d).setScale(scale, HALF_UP)` on the shortest
//  decimal representation, while DataFusion computes `(x * 10^scale).round() / 10^scale`,
//  so inexact binary ties differ (e.g. `round('1.005', 2)` is 1.01 in Spark but 1.0 in Lakeserve).
fn spark_round(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let ScalarFunctionInput {
        mut arguments,
        function_context,
    } = input;
    let scale = arguments.get(1).cloned().unwrap_or_else(|| lit(0));
    // TODO: A SQL parameter marker (`:p` or `?`) is resolved as an untyped placeholder whose
    //  value is bound after planning, so a STRING parameter is not cast here and `round(:p)`
    //  still fails to plan, while Spark binds parameters before analysis.
    // TODO: Resolve CASE branch coercion before checking the argument type here. Mixed
    //  CASE expressions can expose the first branch's type instead of their final type,
    //  and their shared coercion does not yet follow Spark's ANSI rules.
    if let Some(value) = arguments.first_mut()
        && matches!(
            value.get_type(function_context.schema),
            Ok(DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View)
        )
    {
        // Guard the string before casting so a NULL scale skips malformed literals too.
        // TODO: Shared expression resolution raises literal division-by-zero errors before
        //  this guard; defer those errors so a NULL scale can skip the entire value.
        let guarded =
            when(scale.is_null(), lit(ScalarValue::Utf8(None))).otherwise(value.clone())?;
        // Preserve Spark's nullable result; the inner ANSI cast still propagates errors.
        *value = try_cast(
            string_to_double(guarded, function_context.plan_config.ansi_mode)?,
            DataType::Float64,
        );
    }
    Ok(ScalarUDF::from(SparkRound::half_up()).call(arguments))
}

/// Spark unary minus / `negative(x)`. Duration negation goes through
/// `NegateDuration`; everything else uses `SparkNegative`, which honors the ANSI
/// overflow semantics with `ansi_mode` baked at planning time.
fn spark_unary_negate(arg: Expr, ansi_mode: bool, schema: &DFSchemaRef) -> PlanResult<Expr> {
    Ok(match arg.get_type(schema) {
        // DataFusion's `Negative` doesn't support Duration types, so route those
        // to the dedicated UDF.
        Ok(DataType::Duration(_)) => ScalarUDF::from(NegateDuration::new()).call(vec![arg]),
        // Spark's unary minus coerces strings to DOUBLE before negating. The
        // cast honors ANSI mode: an invalid string is NULL under ANSI off and
        // errors under ANSI on. (Without this, the `SparkNegative` signature
        // would coerce the string to an interval instead.)
        Ok(DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View) => {
            ScalarUDF::from(SparkNegative::new(ansi_mode))
                .call(vec![string_to_double(arg, ansi_mode)?])
        }
        // Floating-point negation never overflows and is identical in both ANSI
        // modes, so use the native (vectorized, foldable) operator.
        Ok(DataType::Float16 | DataType::Float32 | DataType::Float64) => {
            Expr::Negative(Box::new(arg))
        }
        // A negated numeric literal folds to a literal so constant-arg functions
        // (e.g. `ceil`/`floor` target scale) still see a constant; overflow
        // (`-INT_MIN`) can't fold and falls through to the runtime UDF.
        _ => match negate_literal(&arg) {
            Some(folded) => folded,
            None => ScalarUDF::from(SparkNegative::new(ansi_mode)).call(vec![arg]),
        },
    })
}

fn spark_negative(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;
    let arg = arguments.one()?;
    spark_unary_negate(
        arg,
        function_context.plan_config.ansi_mode,
        function_context.schema,
    )
}

pub(super) fn list_built_in_math_functions() -> Vec<(&'static str, ScalarFunction)> {
    use crate::function::common::ScalarFunctionBuilder as F;

    vec![
        ("%", F::custom(spark_modulo)),
        ("*", F::custom(spark_multiply)),
        ("+", F::custom(spark_plus)),
        ("-", F::custom(spark_minus)),
        ("/", F::custom(spark_divide)),
        ("abs", F::custom(spark_abs)),
        ("acos", F::unary(double(expr_fn::acos))),
        ("acosh", F::unary(double(expr_fn::acosh))),
        ("asin", F::unary(double(expr_fn::asin))),
        ("asinh", F::unary(double(expr_fn::asinh))),
        ("atan", F::unary(double(expr_fn::atan))),
        ("atan2", F::binary(double2(expr_fn::atan2))),
        ("atanh", F::unary(double(expr_fn::atanh))),
        ("bin", F::custom(spark_bin)),
        ("bround", F::udf(SparkRound::half_even())),
        ("cbrt", F::unary(double(expr_fn::cbrt))),
        ("ceil", F::custom(|arg| ceil_floor(arg, "ceil"))),
        ("ceiling", F::custom(|arg| ceil_floor(arg, "ceil"))),
        ("conv", F::udf(SparkConv::new())),
        ("cos", F::unary(double(expr_fn::cos))),
        ("cosh", F::unary(double(expr_fn::cosh))),
        ("cot", F::unary(double(expr_fn::cot))),
        ("csc", F::unary(double(|arg| lit(1.0) / expr_fn::sin(arg)))),
        ("degrees", F::unary(double(expr_fn::degrees))),
        ("div", F::custom(spark_div)),
        ("e", F::nullary(eulers_constant)),
        ("exp", F::unary(double(expr_fn::exp))),
        ("expm1", F::unary(math_fn::expm1)),
        ("factorial", F::unary(factorial)),
        ("floor", F::custom(|arg| ceil_floor(arg, "floor"))),
        (
            "greatest",
            F::custom(greatest_least("greatest", expr_fn::greatest)),
        ),
        ("hex", F::custom(hex)),
        ("hypot", F::binary(hypot)),
        ("least", F::custom(greatest_least("least", expr_fn::least))),
        ("ln", F::unary(double(ln))),
        ("log", F::custom(log_with_base)),
        ("log10", F::unary(double(log10))),
        ("log1p", F::unary(double(log1p))),
        ("log2", F::unary(double(log2))),
        ("mod", F::custom(spark_modulo)),
        ("negative", F::custom(spark_negative)),
        ("pi", F::nullary(expr_fn::pi)),
        ("pmod", F::custom(spark_pmod)),
        ("positive", F::unary(positive)),
        ("pow", F::binary(power)),
        ("power", F::binary(power)),
        ("radians", F::unary(double(expr_fn::radians))),
        ("rand", F::udf(Random::new())),
        ("random_poisson", F::udf(RandPoisson::new())),
        ("randn", F::udf(Randn::new())),
        ("random", F::udf(Random::new())),
        ("rint", F::unary(rint)),
        ("round", F::custom(spark_round)),
        ("sec", F::unary(double(|arg| lit(1.0) / expr_fn::cos(arg)))),
        ("sign", F::udf(SparkSignum::new())),
        ("signum", F::udf(SparkSignum::new())),
        ("sin", F::unary(double(expr_fn::sin))),
        ("sinh", F::unary(double(expr_fn::sinh))),
        ("sqrt", F::unary(spark_sqrt)),
        ("tan", F::unary(double(expr_fn::tan))),
        ("tanh", F::unary(double(expr_fn::tanh))),
        ("unhex", F::udf(SparkUnHex::new())),
        ("uniform", F::udf(SparkUniform::new())),
        ("width_bucket", F::quaternary(math_fn::width_bucket)),
    ]
}

#[cfg(test)]
mod tests {
    use datafusion_common::DataFusionError;

    use super::*;
    use crate::testing::{execute_sql, execute_sql_error};

    #[tokio::test]
    async fn wide_decimal_sign_changes_preserve_all_digits() -> PlanResult<()> {
        // Spark's SPARK-45438 covers values with more than 34 significant digits.
        for (precision, scale) in [(35, 0), (38, 10), (38, 38)] {
            let n = 10_i128.pow(precision.into()) - 1;
            let expected = ScalarValue::Decimal128(Some(n), precision, scale);
            let sql = format!(
                "SELECT abs(x), -x FROM VALUES (CAST('-{n}E-{scale}' AS DECIMAL({precision},{scale}))) AS t(x)"
            );
            for ansi in [false, true] {
                assert_eq!(
                    execute_sql(&sql, ansi).await?,
                    vec![vec![expected.clone(); 2]]
                );
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn integral_overflow_raises_in_ansi_mode_and_wraps_otherwise() -> PlanResult<()> {
        for (sql, error, wrapped) in [
            (
                "SELECT 2147483647 + 1",
                "[ARITHMETIC_OVERFLOW] integer overflow. Use 'try_add'",
                ScalarValue::Int32(Some(i32::MIN)),
            ),
            (
                "SELECT x * 2 FROM VALUES (1073741824) AS t(x)",
                "[ARITHMETIC_OVERFLOW] integer overflow. Use 'try_multiply'",
                ScalarValue::Int32(Some(i32::MIN)),
            ),
            (
                "SELECT x - 2L FROM VALUES (-9223372036854775807L) AS t(x)",
                "[ARITHMETIC_OVERFLOW] long overflow. Use 'try_subtract'",
                ScalarValue::Int64(Some(i64::MAX)),
            ),
            (
                "SELECT -x FROM VALUES (CAST(-2147483647 - 1 AS INT)) AS t(x)",
                "[ARITHMETIC_OVERFLOW] integer overflow. If necessary set",
                ScalarValue::Int32(Some(i32::MIN)),
            ),
            (
                "SELECT x * x FROM VALUES (CAST(200 AS SMALLINT)) AS t(x)",
                "[BINARY_ARITHMETIC_OVERFLOW] 200S * 200S caused overflow",
                ScalarValue::Int16(Some(-25536)),
            ),
            (
                "SELECT x + x FROM VALUES (CAST(127 AS TINYINT)) AS t(x)",
                "[BINARY_ARITHMETIC_OVERFLOW] 127S + 127S caused overflow",
                ScalarValue::Int8(Some(-2)),
            ),
        ] {
            assert!(execute_sql_error(sql, true).await?.contains(error), "{sql}");
            assert_eq!(execute_sql(sql, false).await?, vec![vec![wrapped]], "{sql}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn integral_arithmetic_widens_to_the_wider_operand() -> PlanResult<()> {
        for ansi_mode in [true, false] {
            assert_eq!(
                execute_sql(
                    "SELECT y + 1, x + 1L FROM VALUES (CAST(127 AS TINYINT), 2147483647) AS t(y, x)",
                    ansi_mode,
                )
                .await?,
                vec![vec![
                    ScalarValue::Int32(Some(128)),
                    ScalarValue::Int64(Some(2147483648)),
                ]]
            );
        }
        Ok(())
    }

    #[test]
    fn integral_literals_meeting_decimals_take_their_digits() {
        let decimal: Result<DataType, DataFusionError> = Ok(DataType::Decimal128(17, 2));
        for (value, digits) in [(100, 3), (0, 1), (9, 1), (-12345, 5)] {
            assert_eq!(
                narrow_integral_literal(lit(value), &decimal),
                cast(lit(value), DataType::Decimal128(digits, 0))
            );
        }
        let integer: Result<DataType, DataFusionError> = Ok(DataType::Int64);
        assert_eq!(narrow_integral_literal(lit(100), &integer), lit(100));
        assert_eq!(narrow_integral_literal(lit(1.5), &decimal), lit(1.5));
    }
}
