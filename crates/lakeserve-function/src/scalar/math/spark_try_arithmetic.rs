//! Spark's `try_add`, `try_subtract`, `try_multiply`, `try_divide` and `try_mod`: the operators
//! `+`, `-`, `*`, `/` and `%` with NULL where the operator fails under ANSI. The operators on times
//! and intervals are here too, and fail.
//!
//! The planner gives the operands the types that depend on the session, such as those of strings;
//! see `lakeserve_plan::function::scalar::try_arithmetic`.

use std::collections::HashMap;
use std::sync::Arc;

use chrono::{Duration, Months, NaiveDate};
use datafusion::arrow::array::{Array, ArrayRef, ArrowPrimitiveType, AsArray, PrimitiveArray};
use datafusion::arrow::buffer::{BooleanBuffer, NullBuffer};
use datafusion::arrow::datatypes::{
    DataType, Date32Type, Decimal128Type, DurationMicrosecondType, Field, FieldRef, Float32Type,
    Float64Type, Int8Type, Int16Type, Int32Type, Int64Type, IntervalMonthDayNano,
    IntervalMonthDayNanoType, IntervalUnit, IntervalYearMonthType, Time64MicrosecondType, TimeUnit,
    i256,
};
use datafusion::arrow::util::display::array_value_to_string;
use datafusion_common::utils::take_function_args;
use datafusion_common::{DataFusionError, Result, ScalarValue, exec_datafusion_err, internal_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use lakeserve_common::spec::{self, SPARK_INTERVAL_METADATA_KEY, SparkIntervalMetadata};

use crate::error::unsupported_data_types_exec_err;
use crate::scalar::math::spark_decimal_arithmetic::{
    DecimalOperation, SparkDecimalArithmetic, pow10, round_half_up,
};
use crate::scalar::math::spark_decimal_divide::{SparkDecimalDivide, spark_integral_decimal_type};

const YEAR_MONTH: DataType = DataType::Interval(IntervalUnit::YearMonth);
const DAY_TIME: DataType = DataType::Duration(TimeUnit::Microsecond);
const CALENDAR: DataType = DataType::Interval(IntervalUnit::MonthDayNano);
const TIME: DataType = DataType::Time64(TimeUnit::Microsecond);
const MICROS_PER_DAY: i64 = 86_400_000_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TryOperation {
    Add,
    Subtract,
    Multiply,
    Divide,
    Modulo,
}

impl TryOperation {
    const ALL: [Self; 5] = [
        Self::Add,
        Self::Subtract,
        Self::Multiply,
        Self::Divide,
        Self::Modulo,
    ];

    fn name(self) -> &'static str {
        match self {
            Self::Add => "try_add",
            Self::Subtract => "try_subtract",
            Self::Multiply => "try_multiply",
            Self::Divide => "try_divide",
            Self::Modulo => "try_mod",
        }
    }

    /// The name of the operator on times and intervals, for the operators that they have.
    fn interval_operator_name(self) -> &'static str {
        match self {
            Self::Add => "interval_add",
            Self::Subtract => "interval_subtract",
            Self::Multiply => "interval_multiply",
            Self::Divide => "interval_divide",
            Self::Modulo => "interval_mod",
        }
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkTryArithmetic {
    operation: TryOperation,
    /// Whether a row without a result is an error and not NULL.
    fails: bool,
    signature: Signature,
}

impl SparkTryArithmetic {
    pub fn new(operation: TryOperation) -> Self {
        Self {
            operation,
            fails: false,
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }

    /// The operator on times and intervals. Unlike the `try_*` function, it fails for a result out of
    /// range and for a zero divisor, with or without ANSI.
    pub fn interval_operator(operation: TryOperation) -> Self {
        Self {
            fails: true,
            ..Self::new(operation)
        }
    }

    pub fn from_name(name: &str) -> Option<Self> {
        TryOperation::ALL
            .into_iter()
            .flat_map(|operation| [Self::new(operation), Self::interval_operator(operation)])
            .find(|function| function.name() == name)
    }

    fn unsupported(&self, types: &[DataType]) -> DataFusionError {
        unsupported_data_types_exec_err(
            self.name(),
            "two numbers, or a date, a time, a timestamp or an interval with an operand that fits it",
            types,
        )
    }

    /// Spark's error for a row whose operands have no result.
    fn failure(&self, left: &ArrayRef, right: &ArrayRef, row: usize) -> Result<DataFusionError> {
        let value =
            |array: &ArrayRef| array_value_to_string(array, row).map_err(DataFusionError::from);
        let name = self.operation.name();
        Ok(match self.operation {
            TryOperation::Divide
                if value(right)?.parse::<f64>().is_ok_and(|value| value == 0.0) =>
            {
                exec_datafusion_err!(
                    "[INTERVAL_DIVIDED_BY_ZERO] Division by zero. Use `{name}` to tolerate divisor being 0 and return NULL instead."
                )
            }
            TryOperation::Add | TryOperation::Subtract if *left.data_type() == TIME => {
                let sign = if self.operation == TryOperation::Add {
                    ""
                } else {
                    "-"
                };
                exec_datafusion_err!(
                    "[DATETIME_OVERFLOW] Datetime operation overflow: add {sign}({}) to the time value TIME '{}'.",
                    value(right)?,
                    value(left)?
                )
            }
            _ => exec_datafusion_err!(
                "[INTERVAL_ARITHMETIC_OVERFLOW.WITH_SUGGESTION] Integer overflow while operating with intervals. Use `{name}` to tolerate overflow and return NULL instead."
            ),
        })
    }
}

impl ScalarUDFImpl for SparkTryArithmetic {
    fn name(&self) -> &str {
        if self.fails {
            self.operation.interval_operator_name()
        } else {
            self.operation.name()
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    /// Spark declares the result of a `try_*` function nullable, whatever the operands are.
    /// numeric  <https://github.com/apache/spark/blob/v4.2.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/arithmetic.scala#L236>
    /// fallback <https://github.com/apache/spark/blob/v4.2.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/TryEval.scala#L50>
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let [left, right] = take_function_args(self.name(), args.arg_fields)?;
        let nullable = !self.fails || left.is_nullable() || right.is_nullable();
        let (left, right) = (left.data_type(), right.data_type());
        // The planner can ask before the operands have been coerced.
        let result = operand_types(self.operation, left, right)
            .and_then(|(left, right)| result_type(self.operation, &left, &right))
            .ok_or_else(|| self.unsupported(&[left.clone(), right.clone()]))?;
        let scales = matches!(
            self.operation,
            TryOperation::Multiply | TryOperation::Divide
        );
        let metadata = if scales {
            full_interval_metadata(&result)?
        } else {
            HashMap::new()
        };
        Ok(Arc::new(
            Field::new(self.name(), result, nullable).with_metadata(metadata),
        ))
    }

    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        let [left, right] = take_function_args(self.name(), types)?;
        let (left, right) =
            operand_types(self.operation, left, right).ok_or_else(|| self.unsupported(types))?;
        Ok(vec![left, right])
    }

    fn invoke_with_args(&self, mut args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let constant = args
            .args
            .iter()
            .all(|arg| matches!(arg, ColumnarValue::Scalar(_)));
        if constant {
            args.number_rows = 1;
        }
        let result = self.evaluate(args)?;
        Ok(if constant {
            ColumnarValue::Scalar(ScalarValue::try_from_array(&result, 0)?)
        } else {
            ColumnarValue::Array(result)
        })
    }
}

impl SparkTryArithmetic {
    fn evaluate(&self, args: ScalarFunctionArgs) -> Result<ArrayRef> {
        use TryOperation::*;

        let rows = args.number_rows;
        let [left, right] = take_function_args(self.name(), &args.args)?;
        let (left_type, right_type) = (left.data_type(), right.data_type());
        let operation = self.operation;

        // Decimals have their own functions, which give NULL on overflow and for a zero divisor.
        if let (&DataType::Decimal128(p1, s1), &DataType::Decimal128(p2, s2)) =
            (&left_type, &right_type)
        {
            let (left, right) = ((p1, s1), (p2, s2));
            let decimal = match operation {
                Add => DecimalOperation::Add,
                Subtract => DecimalOperation::Subtract,
                Multiply => DecimalOperation::Multiply,
                Divide => {
                    return SparkDecimalDivide::new(left, right, false)
                        .invoke_with_args(args)?
                        .into_array(rows);
                }
                Modulo => return decimal_modulo(&args.args, rows, left, right),
            };
            return SparkDecimalArithmetic::new(decimal, left, right, false)
                .invoke_with_args(args)?
                .into_array(rows);
        }

        let (left, right) = (left.to_array(rows)?, right.to_array(rows)?);
        macro_rules! integers {
            ($type:ty) => {{
                let (l, r) = (left.as_primitive::<$type>(), right.as_primitive::<$type>());
                match operation {
                    Add => Some(map::<_, _, $type>(l, r, |a, b| a.checked_add(b))),
                    Subtract => Some(map::<_, _, $type>(l, r, |a, b| a.checked_sub(b))),
                    Multiply => Some(map::<_, _, $type>(l, r, |a, b| a.checked_mul(b))),
                    // The remainder of the least value and -1 is 0, not an overflow.
                    Modulo => Some(map::<_, _, $type>(l, r, |a, b| {
                        (b != 0).then(|| a.wrapping_rem(b))
                    })),
                    Divide => None,
                }
            }};
        }
        macro_rules! floats {
            ($type:ty) => {{
                let (l, r) = (left.as_primitive::<$type>(), right.as_primitive::<$type>());
                Some(match operation {
                    Add => map::<_, _, $type>(l, r, |a, b| Some(a + b)),
                    Subtract => map::<_, _, $type>(l, r, |a, b| Some(a - b)),
                    Multiply => map::<_, _, $type>(l, r, |a, b| Some(a * b)),
                    Divide => map::<_, _, $type>(l, r, |a, b| (b != 0.0).then(|| a / b)),
                    Modulo => map::<_, _, $type>(l, r, |a, b| (b != 0.0).then(|| a % b)),
                })
            }};
        }
        let result = match (&left_type, &right_type) {
            (DataType::Int8, DataType::Int8) => integers!(Int8Type),
            (DataType::Int16, DataType::Int16) => integers!(Int16Type),
            (DataType::Int32, DataType::Int32) => integers!(Int32Type),
            (DataType::Int64, DataType::Int64) => integers!(Int64Type),
            (DataType::Float32, DataType::Float32) => floats!(Float32Type),
            (DataType::Float64, DataType::Float64) => floats!(Float64Type),
            (DataType::Date32, _) => date(operation, &left, &right),
            _ => interval(operation, &left, &right),
        };
        let result = result.ok_or_else(|| self.unsupported(&[left_type, right_type]))?;
        if self.fails && result.null_count() > 0 {
            let failed = (0..result.len())
                .find(|&row| result.is_null(row) && left.is_valid(row) && right.is_valid(row));
            if let Some(row) = failed {
                return Err(self.failure(&left, &right, row)?);
            }
        }
        Ok(result)
    }
}

/// The qualifier of an interval that a number scaled: twice an `INTERVAL SECOND` is an
/// `INTERVAL DAY TO SECOND`.
fn full_interval_metadata(data_type: &DataType) -> Result<HashMap<String, String>> {
    let unit = match *data_type {
        YEAR_MONTH => spec::IntervalUnit::YearMonth,
        DAY_TIME => spec::IntervalUnit::DayTime,
        _ => return Ok(HashMap::new()),
    };
    let external = |error| DataFusionError::External(Box::new(error));
    let metadata = SparkIntervalMetadata::try_new(unit, None, None)
        .map_err(external)?
        .map(SparkIntervalMetadata::to_json)
        .transpose()
        .map_err(external)?;
    Ok(metadata
        .map(|metadata| (SPARK_INTERVAL_METADATA_KEY.to_string(), metadata))
        .into_iter()
        .collect())
}

/// The types that the operands are cast to, or `None` if Spark rejects them.
fn operand_types(
    operation: TryOperation,
    left: &DataType,
    right: &DataType,
) -> Option<(DataType, DataType)> {
    use TryOperation::*;

    let both = |data_type: DataType| Some((data_type.clone(), data_type));
    let is_interval = |data_type: &DataType| [YEAR_MONTH, DAY_TIME, CALENDAR].contains(data_type);
    let is_time =
        |data_type: &DataType| matches!(data_type, DataType::Time32(_) | DataType::Time64(_));
    match (left, right) {
        (time, &DAY_TIME) if is_time(time) && matches!(operation, Add | Subtract) => {
            Some((TIME, DAY_TIME))
        }
        (left, right) if is_time(left) && is_time(right) && operation == Subtract => both(TIME),
        (DataType::Null, DataType::Null) => both(DataType::Float64),
        (DataType::Null, other) if operation == Divide && other.is_decimal() => {
            both(DataType::Float64)
        }
        // An interval takes a number to multiply or divide it.
        (interval, number) if is_interval(interval) && matches!(operation, Multiply | Divide) => {
            Some((interval.clone(), interval_factor(interval, number)?))
        }
        (number, interval) if is_interval(interval) && operation == Multiply => {
            Some((interval_factor(interval, number)?, interval.clone()))
        }
        (DataType::Null, other) if other.is_numeric() => operand_types(operation, other, other),
        (other, DataType::Null) if other.is_numeric() => operand_types(operation, other, other),
        (left, right) if left.is_numeric() && right.is_numeric() => {
            numeric_types(operation, left, right)
        }
        (DataType::Date32, DataType::Int8 | DataType::Int16 | DataType::Int32)
            if matches!(operation, Add | Subtract) =>
        {
            Some((DataType::Date32, DataType::Int32))
        }
        (DataType::Date32, interval)
            if matches!(operation, Add | Subtract) && [YEAR_MONTH, CALENDAR].contains(interval) =>
        {
            Some((DataType::Date32, interval.clone()))
        }
        (left, right) if matches!(operation, Add | Subtract) => match (left, right) {
            (DataType::Null, interval) | (interval, DataType::Null) if is_interval(interval) => {
                both(interval.clone())
            }
            (left, right) if left == right && is_interval(left) => both(left.clone()),
            _ => None,
        },
        _ => None,
    }
}

fn interval_factor(interval: &DataType, number: &DataType) -> Option<DataType> {
    match number {
        // Spark scales a calendar interval by a DOUBLE, whatever the number is.
        _ if *interval == CALENDAR && (number.is_numeric() || number.is_null()) => {
            Some(DataType::Float64)
        }
        DataType::Null => Some(DataType::Int64),
        DataType::Decimal128(_, _) => Some(number.clone()),
        _ if number.is_integer() => Some(DataType::Int64),
        _ if number.is_floating() => Some(DataType::Float64),
        _ => None,
    }
}

fn numeric_types(
    operation: TryOperation,
    left: &DataType,
    right: &DataType,
) -> Option<(DataType, DataType)> {
    let common = match (left, right) {
        _ if left.is_integer() && right.is_integer() => {
            if operation == TryOperation::Divide {
                DataType::Float64
            } else {
                // Integers are signed in Spark. An unsigned one can come from a data source.
                let width = |data_type: &DataType| match data_type {
                    DataType::Int8 => 0,
                    DataType::Int16 | DataType::UInt8 => 1,
                    DataType::Int32 | DataType::UInt16 => 2,
                    _ => 3,
                };
                match width(left).max(width(right)) {
                    0 => DataType::Int8,
                    1 => DataType::Int16,
                    2 => DataType::Int32,
                    _ => DataType::Int64,
                }
            }
        }
        (DataType::Float32, DataType::Float32) if operation != TryOperation::Divide => {
            DataType::Float32
        }
        _ if left.is_floating() || right.is_floating() => DataType::Float64,
        _ => {
            let decimal = |data_type: &DataType| {
                spark_integral_decimal_type(data_type)
                    .map(|(precision, scale)| DataType::Decimal128(precision, scale))
            };
            return Some((decimal(left)?, decimal(right)?));
        }
    };
    Some((common.clone(), common))
}

/// The type of the result for operands of [`operand_types`].
fn result_type(operation: TryOperation, left: &DataType, right: &DataType) -> Option<DataType> {
    Some(match (left, right) {
        (&DataType::Decimal128(p1, s1), &DataType::Decimal128(p2, s2)) => {
            let (left, right) = ((p1, s1), (p2, s2));
            let operation = match operation {
                TryOperation::Add => DecimalOperation::Add,
                TryOperation::Subtract => DecimalOperation::Subtract,
                TryOperation::Multiply => DecimalOperation::Multiply,
                TryOperation::Divide => {
                    return Some(SparkDecimalDivide::new(left, right, false).result_type());
                }
                TryOperation::Modulo => {
                    let (precision, scale) = decimal_modulo_type(left, right);
                    return Some(DataType::Decimal128(precision, scale));
                }
            };
            SparkDecimalArithmetic::new(operation, left, right, false).result_type()
        }
        (number, interval) if number.is_numeric() && !interval.is_numeric() => interval.clone(),
        (&TIME, &TIME) => DAY_TIME,
        (left, _) => left.clone(),
    })
}

/// `f` of each pair of values, with NULL where an operand is NULL or `f` gives `None`. `f` also
/// sees whatever values are under NULLs. The loop writes a `bool` and not a bit for each row, so that
/// the compiler can vectorize it.
fn map<L, R, O>(
    left: &PrimitiveArray<L>,
    right: &PrimitiveArray<R>,
    f: impl Fn(L::Native, R::Native) -> Option<O::Native>,
) -> ArrayRef
where
    L: ArrowPrimitiveType,
    R: ArrowPrimitiveType,
    O: ArrowPrimitiveType,
{
    Arc::new(map_values::<L, R, O>(left, right, f))
}

fn map_values<L, R, O>(
    left: &PrimitiveArray<L>,
    right: &PrimitiveArray<R>,
    f: impl Fn(L::Native, R::Native) -> Option<O::Native>,
) -> PrimitiveArray<O>
where
    L: ArrowPrimitiveType,
    R: ArrowPrimitiveType,
    O: ArrowPrimitiveType,
{
    let rows = left.len();
    let mut values = vec![O::Native::default(); rows];
    let mut succeeded = vec![false; rows];
    let mut all = true;
    for (((value, succeeded), &left), &right) in values
        .iter_mut()
        .zip(&mut succeeded)
        .zip(left.values().iter())
        .zip(right.values().iter())
    {
        let result = f(left, right);
        *succeeded = result.is_some();
        all &= result.is_some();
        *value = result.unwrap_or_default();
    }
    let failures = (!all).then(|| NullBuffer::new(BooleanBuffer::from(succeeded)));
    let nulls = NullBuffer::union(left.nulls(), right.nulls());
    PrimitiveArray::new(
        values.into(),
        NullBuffer::union(nulls.as_ref(), failures.as_ref()),
    )
}

/// The type of Spark's `Remainder` of decimals. Its precision is at most that of the operand with
/// the larger scale.
fn decimal_modulo_type((p1, s1): (u8, i8), (p2, s2): (u8, i8)) -> (u8, i8) {
    let scale = s1.max(s2);
    let digits = (p1 as i8 - s1).min(p2 as i8 - s2);
    ((digits + scale) as u8, scale)
}

fn decimal_modulo(
    args: &[ColumnarValue],
    rows: usize,
    left_type: (u8, i8),
    right_type: (u8, i8),
) -> Result<ArrayRef> {
    let [left, right] = take_function_args("try_mod", args)?;
    let (left, right) = (left.to_array(rows)?, right.to_array(rows)?);
    let (precision, scale) = decimal_modulo_type(left_type, right_type);
    let factor = |from: i8| 10_i128.checked_pow(u32::from((scale - from).unsigned_abs()));
    let factors = factor(left_type.1).zip(factor(right_type.1));
    let result = map_values::<_, _, Decimal128Type>(
        left.as_primitive::<Decimal128Type>(),
        right.as_primitive::<Decimal128Type>(),
        |a, b| {
            if b == 0 {
                return None;
            }
            let (left_factor, right_factor) = factors?;
            match (a.checked_mul(left_factor), b.checked_mul(right_factor)) {
                (Some(a), Some(b)) => Some(a.wrapping_rem(b)),
                // An operand of 38 digits can exceed 128 bits at the scale of the other.
                _ => i256::from_i128(a)
                    .checked_mul(i256::from_i128(left_factor))?
                    .checked_rem(i256::from_i128(b).checked_mul(i256::from_i128(right_factor))?)?
                    .to_i128(),
            }
        },
    );
    Ok(Arc::new(result.with_precision_and_scale(precision, scale)?))
}

/// A date with days, a year-month interval or a calendar interval added or subtracted.
fn date(operation: TryOperation, dates: &ArrayRef, right: &ArrayRef) -> Option<ArrayRef> {
    let subtract = match operation {
        TryOperation::Add => false,
        TryOperation::Subtract => true,
        _ => return None,
    };
    let dates = dates.as_primitive::<Date32Type>();
    let signed = move |value: i32| {
        if subtract {
            value.checked_neg()
        } else {
            Some(value)
        }
    };
    Some(match right.data_type() {
        // Spark wraps around here, also under ANSI.
        DataType::Int32 => {
            map::<_, _, Date32Type>(dates, right.as_primitive::<Int32Type>(), |date, days| {
                Some(if subtract {
                    date.wrapping_sub(days)
                } else {
                    date.wrapping_add(days)
                })
            })
        }
        DataType::Interval(IntervalUnit::YearMonth) => map::<_, _, Date32Type>(
            dates,
            right.as_primitive::<IntervalYearMonthType>(),
            |date, months| shift_date(date, signed(months)?, 0),
        ),
        DataType::Interval(IntervalUnit::MonthDayNano) => map::<_, _, Date32Type>(
            dates,
            right.as_primitive::<IntervalMonthDayNanoType>(),
            |date, interval| {
                // Spark adds no hours to a DATE, unless ANSI is off.
                (interval.nanoseconds == 0)
                    .then(|| shift_date(date, signed(interval.months)?, signed(interval.days)?))
                    .flatten()
            },
        ),
        _ => return None,
    })
}

fn shift_date(date: i32, months: i32, days: i32) -> Option<i32> {
    let epoch = NaiveDate::from_ymd_opt(1970, 1, 1)?;
    let date = epoch.checked_add_signed(Duration::days(i64::from(date)))?;
    let magnitude = Months::new(months.unsigned_abs());
    let date = if months < 0 {
        date.checked_sub_months(magnitude)?
    } else {
        date.checked_add_months(magnitude)?
    };
    let date = date.checked_add_signed(Duration::days(i64::from(days)))?;
    i32::try_from(date.signed_duration_since(epoch).num_days()).ok()
}

/// The sum or difference of two intervals or of a time and an interval, the difference of two times,
/// or an interval multiplied or divided by a number.
fn interval(operation: TryOperation, left: &ArrayRef, right: &ArrayRef) -> Option<ArrayRef> {
    use TryOperation::*;

    if matches!(operation, Add | Subtract) {
        let add = operation == Add;
        return Some(match (left.data_type(), right.data_type()) {
            // A time does not go on into another day.
            (&TIME, &DAY_TIME) => map::<_, _, Time64MicrosecondType>(
                left.as_primitive::<Time64MicrosecondType>(),
                right.as_primitive::<DurationMicrosecondType>(),
                |time, micros| {
                    let time = if add {
                        time.checked_add(micros)?
                    } else {
                        time.checked_sub(micros)?
                    };
                    (0..MICROS_PER_DAY).contains(&time).then_some(time)
                },
            ),
            (&TIME, &TIME) if !add => map::<_, _, DurationMicrosecondType>(
                left.as_primitive::<Time64MicrosecondType>(),
                right.as_primitive::<Time64MicrosecondType>(),
                |a, b| a.checked_sub(b),
            ),
            (&YEAR_MONTH, &YEAR_MONTH) => map::<_, _, IntervalYearMonthType>(
                left.as_primitive::<IntervalYearMonthType>(),
                right.as_primitive::<IntervalYearMonthType>(),
                |a, b| {
                    if add {
                        a.checked_add(b)
                    } else {
                        a.checked_sub(b)
                    }
                },
            ),
            (&DAY_TIME, &DAY_TIME) => map::<_, _, DurationMicrosecondType>(
                left.as_primitive::<DurationMicrosecondType>(),
                right.as_primitive::<DurationMicrosecondType>(),
                |a, b| {
                    if add {
                        a.checked_add(b)
                    } else {
                        a.checked_sub(b)
                    }
                },
            ),
            (&CALENDAR, &CALENDAR) => map::<_, _, IntervalMonthDayNanoType>(
                left.as_primitive::<IntervalMonthDayNanoType>(),
                right.as_primitive::<IntervalMonthDayNanoType>(),
                |a, b| {
                    let combine = |a: i32, b: i32| {
                        if add {
                            a.checked_add(b)
                        } else {
                            a.checked_sub(b)
                        }
                    };
                    Some(IntervalMonthDayNano::new(
                        combine(a.months, b.months)?,
                        combine(a.days, b.days)?,
                        if add {
                            a.nanoseconds.checked_add(b.nanoseconds)?
                        } else {
                            a.nanoseconds.checked_sub(b.nanoseconds)?
                        },
                    ))
                },
            ),
            _ => return None,
        });
    }
    let divide = match operation {
        Multiply => false,
        Divide => true,
        _ => return None,
    };
    let (interval, number) = if left.data_type().is_numeric() && !divide {
        (right, left)
    } else {
        (left, right)
    };
    match *interval.data_type() {
        YEAR_MONTH => scale_interval::<IntervalYearMonthType>(
            interval.as_primitive(),
            number,
            divide,
            i64::from,
            |months| i32::try_from(months).ok(),
        ),
        DAY_TIME => scale_interval::<DurationMicrosecondType>(
            interval.as_primitive(),
            number,
            divide,
            |micros| micros,
            Some,
        ),
        CALENDAR => Some(map::<_, _, IntervalMonthDayNanoType>(
            interval.as_primitive::<IntervalMonthDayNanoType>(),
            number.as_primitive_opt::<Float64Type>()?,
            |interval, number| scale_calendar_interval(interval, number, divide),
        )),
        _ => None,
    }
}

/// A year-month or day-time interval multiplied or divided by a number, rounded half away from
/// zero to its months or microseconds.
fn scale_interval<T: ArrowPrimitiveType>(
    intervals: &PrimitiveArray<T>,
    numbers: &ArrayRef,
    divide: bool,
    to_units: impl Fn(T::Native) -> i64,
    from_units: impl Fn(i64) -> Option<T::Native>,
) -> Option<ArrayRef> {
    Some(match numbers.data_type() {
        DataType::Int64 => {
            map::<_, _, T>(intervals, numbers.as_primitive::<Int64Type>(), |a, b| {
                let a = to_units(a);
                from_units(if divide {
                    divide_half_up(i256::from(a), i256::from(b))?
                } else {
                    a.checked_mul(b)?
                })
            })
        }
        DataType::Float64 => {
            map::<_, _, T>(intervals, numbers.as_primitive::<Float64Type>(), |a, b| {
                let a = to_units(a) as f64;
                let value = match divide {
                    true if b == 0.0 => return None,
                    true => a / b,
                    false => a * b,
                };
                // `f64::round` rounds half away from zero. 2^63 is the first value above BIGINT,
                // and a NaN is in no range.
                let value = value.round();
                const LIMIT: f64 = 9_223_372_036_854_775_808.0;
                (-LIMIT..LIMIT)
                    .contains(&value)
                    .then(|| from_units(value as i64))
                    .flatten()
            })
        }
        &DataType::Decimal128(_, scale) => {
            let factor = pow10(u32::try_from(scale).ok()?)?;
            map::<_, _, T>(
                intervals,
                numbers.as_primitive::<Decimal128Type>(),
                |a, b| {
                    let (a, b) = (i256::from(to_units(a)), i256::from_i128(b));
                    from_units(if divide {
                        divide_half_up(a.checked_mul(factor)?, b)?
                    } else {
                        let value = round_half_up(a.checked_mul(b)?, i32::from(scale))?;
                        i64::try_from(value.to_i128()?).ok()?
                    })
                },
            )
        }
        _ => return None,
    })
}

/// `a / b` rounded half away from zero, or `None` for a zero divisor or beyond a BIGINT.
fn divide_half_up(a: i256, b: i256) -> Option<i64> {
    let (quotient, remainder) = a.checked_div_rem(b)?;
    let (rest, divisor) = (remainder.checked_abs()?, b.checked_abs()?);
    let quotient = if rest >= divisor.checked_sub(rest)? {
        if (a < i256::ZERO) == (b < i256::ZERO) {
            quotient.checked_add(i256::ONE)?
        } else {
            quotient.checked_sub(i256::ONE)?
        }
    } else {
        quotient
    };
    i64::try_from(quotient.to_i128()?).ok()
}

/// Spark's `IntervalUtils.multiplyExact` and `divideExact`: the fraction of the months is dropped,
/// and that of the days becomes hours.
fn scale_calendar_interval(
    interval: IntervalMonthDayNano,
    number: f64,
    divide: bool,
) -> Option<IntervalMonthDayNano> {
    if divide && number == 0.0 {
        return None;
    }
    let scale = |value: f64| {
        if divide {
            value / number
        } else {
            value * number
        }
    };
    // As in Java, a cast of a DOUBLE saturates and takes a NaN to 0.
    let months = scale(f64::from(interval.months)) as i64;
    let days = scale(f64::from(interval.days));
    let whole_days = days as i64;
    let micros = scale((interval.nanoseconds / 1_000) as f64)
        + MICROS_PER_DAY as f64 * (days - whole_days as f64);
    Some(IntervalMonthDayNano::new(
        i32::try_from(months).ok()?,
        i32::try_from(whole_days).ok()?,
        // `Math.round` rounds half up, also for a negative number.
        ((micros + 0.5).floor() as i64).checked_mul(1_000)?,
    ))
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{Decimal128Array, Int32Array, Int64Array};
    use datafusion_common::config::ConfigOptions;

    use super::*;

    fn evaluate(operation: TryOperation, left: ArrayRef, right: ArrayRef) -> Result<ArrayRef> {
        let rows = left.len();
        let function = SparkTryArithmetic::new(operation);
        let arg_fields = [&left, &right]
            .map(|array| Arc::new(Field::new("x", array.data_type().clone(), true)) as FieldRef);
        let scalar_arguments = [None, None];
        let return_field = function.return_field_from_args(ReturnFieldArgs {
            arg_fields: &arg_fields,
            scalar_arguments: &scalar_arguments,
        })?;
        let result = function
            .invoke_with_args(ScalarFunctionArgs {
                args: vec![ColumnarValue::Array(left), ColumnarValue::Array(right)],
                arg_fields: arg_fields.to_vec(),
                number_rows: rows,
                return_field: Arc::clone(&return_field),
                config_options: Arc::new(ConfigOptions::default()),
            })?
            .into_array(rows)?;
        assert_eq!(result.data_type(), return_field.data_type());
        Ok(result)
    }

    #[test]
    fn interval_operators_fail_where_a_result_is_missing() -> Result<()> {
        let evaluate = |operation, left: ArrayRef, right: ArrayRef| {
            let rows = left.len();
            let function = SparkTryArithmetic::interval_operator(operation);
            let arg_fields = [&left, &right].map(|array| {
                Arc::new(Field::new("x", array.data_type().clone(), true)) as FieldRef
            });
            let scalar_arguments = [None, None];
            let return_field = function.return_field_from_args(ReturnFieldArgs {
                arg_fields: &arg_fields,
                scalar_arguments: &scalar_arguments,
            })?;
            function
                .invoke_with_args(ScalarFunctionArgs {
                    args: vec![ColumnarValue::Array(left), ColumnarValue::Array(right)],
                    arg_fields: arg_fields.to_vec(),
                    number_rows: rows,
                    return_field,
                    config_options: Arc::new(ConfigOptions::default()),
                })?
                .into_array(rows)
        };
        let days = |days: Vec<Option<i64>>| {
            let micros = days
                .into_iter()
                .map(|days| days.map(|days| days * MICROS_PER_DAY));
            Arc::new(micros.collect::<PrimitiveArray<DurationMicrosecondType>>()) as ArrayRef
        };
        let numbers = |numbers: Vec<Option<i64>>| Arc::new(Int64Array::from(numbers)) as ArrayRef;
        let divided = evaluate(
            TryOperation::Divide,
            days(vec![Some(6), None, Some(1)]),
            numbers(vec![Some(3), Some(0), None]),
        )?;
        assert_eq!(&divided, &days(vec![Some(2), None, None]));
        for (operation, left, right, error) in [
            (
                TryOperation::Divide,
                days(vec![None, Some(6)]),
                numbers(vec![Some(3), Some(0)]),
                "[INTERVAL_DIVIDED_BY_ZERO]",
            ),
            (
                TryOperation::Multiply,
                days(vec![Some(100_000_000)]),
                numbers(vec![Some(3)]),
                "[INTERVAL_ARITHMETIC_OVERFLOW.WITH_SUGGESTION]",
            ),
            (
                TryOperation::Add,
                Arc::new(PrimitiveArray::<Time64MicrosecondType>::from(vec![5_i64])),
                days(vec![Some(1)]),
                "[DATETIME_OVERFLOW]",
            ),
        ] {
            let result = evaluate(operation, left, right).map(|_| ());
            assert!(
                matches!(&result, Err(e) if e.to_string().contains(error)),
                "{result:?}"
            );
        }
        Ok(())
    }

    #[test]
    fn failures_and_nulls_are_null_in_slices() -> Result<()> {
        // A failing value under a NULL stays NULL, and the rows before the slice do not count.
        let left = Int32Array::from(vec![Some(9), Some(i32::MAX), None, Some(1), Some(i32::MAX)]);
        let right = Int32Array::from(vec![Some(9), Some(1), Some(1), Some(1), None]);
        let result = evaluate(
            TryOperation::Add,
            Arc::new(left.slice(1, 4)),
            Arc::new(right.slice(1, 4)),
        )?;
        let expected = Int32Array::from(vec![None, None, Some(2), None]);
        assert_eq!(result.as_primitive::<Int32Type>(), &expected);
        Ok(())
    }

    #[test]
    fn remainder_beyond_128_bits_at_the_common_scale() -> Result<()> {
        let decimals = |values: Vec<i128>, scale| -> Result<ArrayRef> {
            Ok(Arc::new(
                Decimal128Array::from(values).with_precision_and_scale(38, scale)?,
            ))
        };
        let max = 10_i128.pow(38) - 1;
        let result = evaluate(
            TryOperation::Modulo,
            decimals(vec![max, max, 5], 0)?,
            decimals(vec![7_000_000_000, 0, 30_000_000_000], 10)?,
        )?;
        let result = result.as_primitive::<Decimal128Type>();
        let wide = i256::from_i128(max)
            .checked_mul(i256::from_i128(10_i128.pow(10)))
            .and_then(|value| value.checked_rem(i256::from_i128(7_000_000_000)))
            .and_then(|value| value.to_i128());
        assert_eq!(
            result.iter().collect::<Vec<_>>(),
            [wide, None, Some(20_000_000_000)]
        );
        Ok(())
    }

    #[test]
    fn integers_divide_an_interval_half_away_from_zero() {
        let divide = |a: i64, b: i64| divide_half_up(i256::from(a), i256::from(b));
        assert_eq!(divide(5, 2), Some(3));
        assert_eq!(divide(-5, 2), Some(-3));
        assert_eq!(divide(5, -2), Some(-3));
        assert_eq!(divide(4, 3), Some(1));
        assert_eq!(divide(-1, 2), Some(-1));
        assert_eq!(divide(1, 0), None);
        assert_eq!(divide(i64::MIN, -1), None);
        assert_eq!(divide(i64::MIN, i64::MIN), Some(1));
    }

    #[test]
    fn unsupported_operands_are_rejected() {
        for (operation, left, right) in [
            (TryOperation::Multiply, DataType::Date32, DataType::Int32),
            (TryOperation::Divide, DataType::Int32, DAY_TIME),
            (TryOperation::Add, DataType::Date32, DataType::Int64),
            (TryOperation::Add, DataType::Boolean, DataType::Int64),
            (TryOperation::Modulo, DAY_TIME, DataType::Int64),
        ] {
            assert_eq!(operand_types(operation, &left, &right), None);
        }
    }

    #[test]
    fn unsigned_operands_become_signed() -> Result<()> {
        let function = SparkTryArithmetic::new(TryOperation::Add);
        assert_eq!(
            function.coerce_types(&[DataType::UInt32, DataType::Int8])?,
            [DataType::Int64, DataType::Int64]
        );
        let result = evaluate(
            TryOperation::Modulo,
            Arc::new(Int64Array::from(vec![i64::MIN, -7, 7])),
            Arc::new(Int64Array::from(vec![-1, 3, 0])),
        )?;
        let expected = Int64Array::from(vec![Some(0), Some(-1), None]);
        assert_eq!(result.as_primitive::<Int64Type>(), &expected);
        Ok(())
    }
}
