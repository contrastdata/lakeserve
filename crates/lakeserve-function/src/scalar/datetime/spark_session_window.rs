use datafusion::arrow::datatypes::DataType;
use datafusion_common::cast::as_timestamp_microsecond_array;
use datafusion_common::utils::take_function_args;
use datafusion_common::{Result, plan_err};
use datafusion_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility};

use super::time_windows::{TimeWindowsBuilder, time_windows_type};

/// The session window of a row alone, from its time to the end of its gap, as a list for `explode`.
/// The list is empty if either is NULL or if the gap is not positive, as Spark drops these rows.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkSessionWindow {
    signature: Signature,
}

impl Default for SparkSessionWindow {
    fn default() -> Self {
        Self::new()
    }
}

impl SparkSessionWindow {
    pub fn new() -> Self {
        Self {
            signature: Signature::any(2, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for SparkSessionWindow {
    fn name(&self) -> &str {
        "session_window"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        match arg_types {
            [start, end] if start == end => time_windows_type(self.name(), start),
            other => plan_err!("session_window expects two equal types, got {other:?}"),
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let [starts, ends] = take_function_args(self.name(), &arrays)?;
        let starts = as_timestamp_microsecond_array(starts)?;
        let ends = as_timestamp_microsecond_array(ends)?;
        let mut windows = TimeWindowsBuilder::with_capacity(starts.len());
        for (start, end) in starts.iter().zip(ends) {
            if let (Some(start), Some(end)) = (start, end)
                && start < end
            {
                windows.append_window(start, end);
            }
            windows.finish_row();
        }
        Ok(ColumnarValue::Array(
            windows.build(args.return_field.data_type())?,
        ))
    }
}
