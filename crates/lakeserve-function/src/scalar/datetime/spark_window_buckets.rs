use datafusion::arrow::array::Array;
use datafusion::arrow::datatypes::DataType;
use datafusion_common::cast::as_timestamp_microsecond_array;
use datafusion_common::utils::take_function_args;
use datafusion_common::{Result, exec_err};
use datafusion_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility};

use super::time_windows::{TimeWindowsBuilder, time_windows_type};

/// Computes Spark `window` candidates at execute time, so the plan stays bounded
/// regardless of the `windowDuration / slideDuration` ratio. For each input
/// timestamp the UDF returns the list of overlapping windows that contain it; a
/// null timestamp produces an empty list, so a downstream `explode` drops the row.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkWindowBuckets {
    signature: Signature,
    window_duration: i64,
    slide_duration: i64,
    start_time: i64,
}

impl SparkWindowBuckets {
    pub fn new(window_duration: i64, slide_duration: i64, start_time: i64) -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
            window_duration,
            slide_duration,
            start_time,
        }
    }

    pub fn window_duration(&self) -> i64 {
        self.window_duration
    }

    pub fn slide_duration(&self) -> i64 {
        self.slide_duration
    }

    pub fn start_time(&self) -> i64 {
        self.start_time
    }
}

impl ScalarUDFImpl for SparkWindowBuckets {
    fn name(&self) -> &str {
        "window_buckets"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        let [time] = take_function_args(self.name(), arg_types)?;
        time_windows_type(self.name(), time)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs {
            args,
            number_rows,
            return_field,
            ..
        } = args;
        let time = match args.as_slice() {
            [t] => t,
            _ => return exec_err!("window_buckets requires 1 argument"),
        };
        let array = time.to_array(number_rows)?;
        let times = as_timestamp_microsecond_array(&array)?;

        let n = (self.window_duration + self.slide_duration - 1) / self.slide_duration;
        let mut windows = TimeWindowsBuilder::with_capacity(times.len());

        for i in 0..times.len() {
            if !times.is_null(i) {
                let ts = times.value(i);
                let offset_us = (ts - self.start_time).rem_euclid(self.slide_duration);
                let last_start = ts - offset_us;
                for j in 0..n {
                    let ws = last_start - j * self.slide_duration;
                    let we = ws + self.window_duration;
                    if ws <= ts && ts < we {
                        windows.append_window(ws, we);
                    }
                }
            }
            windows.finish_row();
        }

        Ok(ColumnarValue::Array(
            windows.build(return_field.data_type())?,
        ))
    }
}
