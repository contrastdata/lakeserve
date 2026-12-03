//! Spark's `time_bucket(bucketSize, ts[, origin])` (Spark 4.2) on wall-clock times: the start
//! of the bucket of `bucketSize` that holds `ts`, buckets counted from `origin`. A day-time size
//! divides the time since the origin; a year-month size counts calendar months from the origin,
//! with the day clamped to the end of shorter months as `add_months` does. The planner turns
//! TIMESTAMP values into wall-clock times of the session time zone and back.
//! <https://github.com/apache/spark/blob/v4.2.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/datetimeExpressions.scala>

use std::sync::Arc;

use chrono::{DateTime, Datelike, Months, NaiveDateTime};
use datafusion::arrow::array::{Array, ArrayRef, AsArray, TimestampMicrosecondArray};
use datafusion::arrow::datatypes::{DataType, TimeUnit, TimestampMicrosecondType};
use datafusion_common::{Result, ScalarValue, exec_err, plan_err};
use datafusion_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility};

/// The width of a bucket.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BucketSize {
    Micros(i64),
    Months(i32),
}

impl BucketSize {
    /// The size of an interval literal, which must be positive.
    pub fn try_from_scalar(value: &ScalarValue) -> Result<Self> {
        let size = match value {
            ScalarValue::DurationMicrosecond(Some(v)) => Self::Micros(*v),
            ScalarValue::DurationMillisecond(Some(v)) => Self::Micros(v.saturating_mul(1_000)),
            ScalarValue::DurationSecond(Some(v)) => Self::Micros(v.saturating_mul(1_000_000)),
            ScalarValue::IntervalYearMonth(Some(v)) => Self::Months(*v),
            other => {
                return plan_err!(
                    "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] time_bucket: the bucket size must be a day-time or year-month interval, not {}",
                    other.data_type()
                );
            }
        };
        if matches!(size, Self::Micros(v) if v <= 0) || matches!(size, Self::Months(v) if v <= 0) {
            return plan_err!(
                "[DATATYPE_MISMATCH.VALUE_OUT_OF_RANGE] time_bucket: the `bucketSize` must be positive"
            );
        }
        Ok(size)
    }

    /// The literal the UDF takes as its first argument.
    pub fn scalar(self) -> ScalarValue {
        match self {
            Self::Micros(v) => ScalarValue::DurationMicrosecond(Some(v)),
            Self::Months(v) => ScalarValue::IntervalYearMonth(Some(v)),
        }
    }
}

/// `spark_time_bucket(size, ts, origin)` over wall-clock microseconds (`TIMESTAMP_NTZ`).
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkTimeBucket {
    signature: Signature,
}

impl Default for SparkTimeBucket {
    fn default() -> Self {
        Self::new()
    }
}

impl SparkTimeBucket {
    pub fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

fn to_datetime(micros: i64) -> Option<NaiveDateTime> {
    DateTime::from_timestamp_micros(micros).map(|d| d.naive_utc())
}

fn add_months(start: NaiveDateTime, months: i64) -> Option<NaiveDateTime> {
    let n = Months::new(u32::try_from(months.unsigned_abs()).ok()?);
    if months >= 0 {
        start.checked_add_months(n)
    } else {
        start.checked_sub_months(n)
    }
}

/// The start of the bucket of `time`, or `None` past the representable range.
fn bucket(size: BucketSize, time: i64, origin: i64) -> Option<i64> {
    match size {
        BucketSize::Micros(width) => {
            let (time, origin, width) = (i128::from(time), i128::from(origin), i128::from(width));
            i64::try_from(origin + (time - origin).div_euclid(width) * width).ok()
        }
        BucketSize::Months(width) => {
            let (time_at, origin_at) = (to_datetime(time)?, to_datetime(origin)?);
            let mut months = i64::from(time_at.year() - origin_at.year()) * 12
                + i64::from(time_at.month())
                - i64::from(origin_at.month());
            if add_months(origin_at, months)? > time_at {
                months -= 1;
            }
            let months = months.div_euclid(i64::from(width)) * i64::from(width);
            Some(add_months(origin_at, months)?.and_utc().timestamp_micros())
        }
    }
}

impl ScalarUDFImpl for SparkTimeBucket {
    fn name(&self) -> &str {
        "spark_time_bucket"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Timestamp(TimeUnit::Microsecond, None))
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let [size, _, _] = arg_types else {
            return plan_err!("spark_time_bucket takes a size and two wall-clock times");
        };
        let time = DataType::Timestamp(TimeUnit::Microsecond, None);
        Ok(vec![size.clone(), time.clone(), time])
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let rows = args.number_rows;
        let [size, times, origins] = args.args.as_slice() else {
            return exec_err!("spark_time_bucket takes three arguments");
        };
        let ColumnarValue::Scalar(size) = size else {
            return exec_err!("time_bucket: the bucket size must be a constant");
        };
        let size = BucketSize::try_from_scalar(size)?;
        let (times, origins) = (times.to_array(rows)?, origins.to_array(rows)?);
        let (times, origins) = (
            times.as_primitive::<TimestampMicrosecondType>(),
            origins.as_primitive::<TimestampMicrosecondType>(),
        );
        let mut out = Vec::with_capacity(rows);
        for i in 0..rows {
            if times.is_null(i) || origins.is_null(i) {
                out.push(None);
                continue;
            }
            match bucket(size, times.value(i), origins.value(i)) {
                Some(v) => out.push(Some(v)),
                None => return exec_err!("time_bucket: the bucket is out of the TIMESTAMP range"),
            }
        }
        Ok(ColumnarValue::Array(
            Arc::new(TimestampMicrosecondArray::from(out)) as ArrayRef,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn micros(s: &str) -> i64 {
        NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S")
            .map(|d| d.and_utc().timestamp_micros())
            .unwrap_or(i64::MIN)
    }

    // The answers of Spark 4.2.1.
    #[test]
    fn buckets_as_spark() {
        let epoch = micros("1970-01-01 00:00:00");
        let hour = 3_600_000_000;
        for (size, time, origin, expected) in [
            (
                BucketSize::Micros(15 * 60_000_000),
                "2024-01-01 11:27:00",
                epoch,
                "2024-01-01 11:15:00",
            ),
            (
                BucketSize::Micros(15 * 60_000_000),
                "2024-01-01 11:27:00",
                micros("1970-01-01 00:05:00"),
                "2024-01-01 11:20:00",
            ),
            (
                BucketSize::Months(1),
                "2024-07-20 14:30:00",
                micros("2024-06-15 09:00:00"),
                "2024-07-15 09:00:00",
            ),
            (
                BucketSize::Months(1),
                "2024-06-10 14:30:00",
                micros("2024-06-15 09:00:00"),
                "2024-05-15 09:00:00",
            ),
            (
                BucketSize::Months(3),
                "2024-07-20 14:30:00",
                epoch,
                "2024-07-01 00:00:00",
            ),
            (
                BucketSize::Months(12),
                "2024-07-20 14:30:00",
                epoch,
                "2024-01-01 00:00:00",
            ),
            (
                BucketSize::Months(14),
                "2024-01-01 11:27:00",
                epoch,
                "2023-09-01 00:00:00",
            ),
            (
                BucketSize::Micros(24 * hour),
                "1969-12-31 23:00:00",
                epoch,
                "1969-12-31 00:00:00",
            ),
            (
                BucketSize::Micros(7 * 24 * hour),
                "2024-07-20 14:30:00",
                epoch,
                "2024-07-18 00:00:00",
            ),
            (
                BucketSize::Micros(26 * hour),
                "2024-01-01 11:27:00",
                epoch,
                "2024-01-01 04:00:00",
            ),
            (
                BucketSize::Micros(10_000_000),
                "0001-01-01 00:00:07",
                epoch,
                "0001-01-01 00:00:00",
            ),
            (
                BucketSize::Months(1),
                "2024-01-31 10:00:00",
                micros("2023-12-31 00:00:00"),
                "2024-01-31 00:00:00",
            ),
            (
                BucketSize::Months(1),
                "2024-03-01 10:00:00",
                micros("2023-12-31 00:00:00"),
                "2024-02-29 00:00:00",
            ),
        ] {
            assert_eq!(
                bucket(size, micros(time), origin),
                Some(micros(expected)),
                "{size:?} {time}"
            );
        }
    }
}
