//! Spark's casts between numbers and TIMESTAMP or an INTERVAL. Those hold a count, of microseconds or
//! of months, and Spark casts the count of a larger unit: a TIMESTAMP is a number of seconds, an
//! INTERVAL HOUR one of hours.
//! <https://github.com/apache/spark/blob/v4.1.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/util/IntervalUtils.scala>

use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, Decimal128Array, DurationMicrosecondArray, Int64Array,
    IntervalYearMonthArray, TimestampMicrosecondArray,
};
use datafusion::arrow::compute::{CastOptions, cast_with_options};
use datafusion::arrow::datatypes::{
    DataType, Decimal256Type, Field, Float32Type, Float64Type, Int64Type, IntervalUnit,
    IntervalYearMonthType, TimeUnit, i256,
};
use datafusion_common::{Result, exec_datafusion_err, exec_err};
use lakeserve_common::spec::{
    DayTimeIntervalField, SPARK_INTERVAL_METADATA_KEY, SparkIntervalMetadata,
    YearMonthIntervalField,
};

use crate::scalar::spark_cast::SparkCastMode;
use crate::scalar::spark_numeric_cast;

/// How many of what values of the type of `field` count make one of what Spark casts, if they are
/// of a type that counts.
pub(super) fn unit(field: &Field) -> Result<Option<i64>> {
    const SECOND: i64 = 1_000_000;
    let interval = || {
        let metadata = field.metadata().get(SPARK_INTERVAL_METADATA_KEY);
        metadata.map(|json| {
            SparkIntervalMetadata::from_json(json).map_err(|error| exec_datafusion_err!("{error}"))
        })
    };
    Ok(Some(match field.data_type() {
        DataType::Timestamp(_, Some(_)) | DataType::Time64(TimeUnit::Microsecond) => SECOND,
        DataType::Duration(TimeUnit::Microsecond) => match interval().transpose()? {
            Some(SparkIntervalMetadata::DayTime { end_field, .. }) => match end_field {
                DayTimeIntervalField::Day => 86_400 * SECOND,
                DayTimeIntervalField::Hour => 3_600 * SECOND,
                DayTimeIntervalField::Minute => 60 * SECOND,
                DayTimeIntervalField::Second => SECOND,
            },
            _ => SECOND,
        },
        DataType::Interval(IntervalUnit::YearMonth) => match interval().transpose()? {
            Some(SparkIntervalMetadata::YearMonth {
                end_field: YearMonthIntervalField::Year,
                ..
            }) => 12,
            _ => 1,
        },
        _ => return Ok(None),
    }))
}

/// Casts `array`, whose values count in `unit`, to the numeric or BOOLEAN type `to`. A value that does
/// not fit is NULL.
pub(super) fn to_number(array: &ArrayRef, unit: i64, to: &DataType) -> Result<ArrayRef> {
    let counts = counts(array)?;
    let is_timestamp = matches!(array.data_type(), DataType::Timestamp(..));
    let number: ArrayRef = match to {
        DataType::Boolean => {
            let values = counts.iter().map(|count| count.map(|count| count != 0));
            return Ok(Arc::new(values.collect::<BooleanArray>()));
        }
        DataType::Float64 => {
            return Ok(Arc::new(
                counts.unary::<_, Float64Type>(|count| count as f64 / unit as f64),
            ));
        }
        DataType::Float32 => {
            return Ok(Arc::new(counts.unary::<_, Float32Type>(|count| {
                (count as f64 / unit as f64) as f32
            })));
        }
        // Whole seconds and their fraction, to the microsecond.
        DataType::Decimal128(..) | DataType::Decimal256(..) if unit == 1_000_000 => {
            let seconds: Decimal128Array = counts.unary(i128::from);
            Arc::new(seconds.with_precision_and_scale(19, 6)?)
        }
        _ if unit == 1 => Arc::new(counts),
        // One microsecond before the epoch is second -1, but one before zero of an interval 0.
        _ if is_timestamp => Arc::new(counts.unary::<_, Int64Type>(|count| count.div_euclid(unit))),
        _ => Arc::new(counts.unary::<_, Int64Type>(|count| count / unit)),
    };
    if number.data_type() == to {
        return Ok(number);
    }
    if spark_numeric_cast::differs(number.data_type(), to) {
        return Ok(spark_numeric_cast::cast(&number, to, SparkCastMode::Null)?.0);
    }
    Ok(cast_with_options(&number, to, &CastOptions::default())?)
}

/// Casts the numbers or BOOLEANs in `array` to `to`, a type whose values count in `unit`. A value that
/// does not fit is NULL. TIMESTAMP cuts off what is less than a microsecond, and its greatest value
/// stands for a greater integer. If the cast `saturates`, that is so for a greater floating-point number
/// too, which otherwise does not fit.
pub(super) fn from_number(
    array: &ArrayRef,
    to: &DataType,
    unit: i64,
    saturates: bool,
) -> Result<ArrayRef> {
    let is_timestamp = matches!(to, DataType::Timestamp(..));
    let counts: Int64Array = match array.data_type() {
        // As Spark, which counts microseconds here.
        DataType::Boolean => {
            let values = array.as_boolean().iter();
            values.map(|value| value.map(i64::from)).collect()
        }
        DataType::Float32 | DataType::Float64 => {
            let numbers = to_type(array, &DataType::Float64)?;
            let numbers = numbers.as_primitive::<Float64Type>();
            let fits = |count: f64| {
                saturates || (count.floor() <= i64::MAX as f64 && count.ceil() >= i64::MIN as f64)
            };
            numbers.unary_opt(|number| {
                let count = number * unit as f64;
                (number.is_finite() && fits(count)).then_some(count as i64)
            })
        }
        DataType::Decimal128(_, scale) | DataType::Decimal256(_, scale) => {
            let scale = *scale;
            let numbers = to_type(array, &DataType::Decimal256(76, scale))?;
            let numbers = numbers.as_primitive::<Decimal256Type>();
            let power = i256::from_i128(10).wrapping_pow(u32::from(scale.unsigned_abs()));
            let half = power / i256::from_i128(2);
            numbers.unary_opt(|number| {
                let count = number.checked_mul(i256::from_i128(i128::from(unit)))?;
                if scale <= 0 {
                    return to_i64(count.checked_mul(power)?);
                }
                let rounding = match is_timestamp {
                    true => i256::ZERO,
                    false if count.is_negative() => half.wrapping_neg(),
                    false => half,
                };
                to_i64(count.checked_add(rounding)? / power)
            })
        }
        _ => {
            let numbers = to_type(array, &DataType::Int64)?;
            let numbers = numbers.as_primitive::<Int64Type>();
            if is_timestamp {
                numbers.unary(|number| number.saturating_mul(unit))
            } else {
                numbers.unary_opt(|number| number.checked_mul(unit))
            }
        }
    };
    from_counts(counts, to)
}

/// Cuts off what is less than one `unit` of the intervals in `array`.
pub(super) fn truncate(array: &ArrayRef, unit: i64) -> Result<ArrayRef> {
    let counts = counts(array)?.unary(|count| count - count % unit);
    from_counts(counts, array.data_type())
}

pub(super) fn counts(array: &ArrayRef) -> Result<Int64Array> {
    if let Some(months) = array.as_primitive_opt::<IntervalYearMonthType>() {
        return Ok(months.unary(i64::from));
    }
    let array = match array.data_type() {
        DataType::Timestamp(unit, zone) if *unit != TimeUnit::Microsecond => &to_type(
            array,
            &DataType::Timestamp(TimeUnit::Microsecond, zone.clone()),
        )?,
        _ => array,
    };
    Ok(to_type(array, &DataType::Int64)?
        .as_primitive::<Int64Type>()
        .clone())
}

pub(super) fn from_counts(counts: Int64Array, to: &DataType) -> Result<ArrayRef> {
    Ok(match to {
        DataType::Timestamp(TimeUnit::Microsecond, zone) => {
            let values: TimestampMicrosecondArray = counts.reinterpret_cast();
            Arc::new(values.with_timezone_opt(zone.clone()))
        }
        DataType::Duration(TimeUnit::Microsecond) => {
            Arc::new(counts.reinterpret_cast::<_>() as DurationMicrosecondArray)
        }
        DataType::Interval(IntervalUnit::YearMonth) => {
            let months: IntervalYearMonthArray =
                counts.unary_opt(|count| i32::try_from(count).ok());
            Arc::new(months)
        }
        other => return exec_err!("{other} does not count a unit"),
    })
}

fn to_type(array: &ArrayRef, to: &DataType) -> Result<ArrayRef> {
    let options = CastOptions {
        safe: false,
        ..Default::default()
    };
    Ok(cast_with_options(array, to, &options)?)
}

fn to_i64(value: i256) -> Option<i64> {
    i64::try_from(value.to_i128()?).ok()
}
