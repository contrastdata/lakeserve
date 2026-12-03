use std::str::FromStr;
use std::sync::Arc;

use datafusion::arrow::array::{
    ArrayRef, AsArray, Decimal128Array, DurationMicrosecondArray, Int8Array,
};
use datafusion::arrow::compute::kernels::cast_utils::IntervalUnit;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Int64Type, TimeUnit};
use datafusion::arrow::temporal_conversions::MICROSECONDS;
use datafusion_common::utils::take_function_args;
use datafusion_common::{Result, ScalarValue, exec_err};
use datafusion_expr::{
    ColumnarValue, Documentation, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature,
};
use datafusion_functions::datetime::date_part::DatePartFunc;

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkDatePart {
    inner: DatePartFunc,
}

impl Default for SparkDatePart {
    fn default() -> Self {
        Self::new()
    }
}

impl SparkDatePart {
    pub fn new() -> Self {
        Self {
            inner: DatePartFunc::new(),
        }
    }

    fn invoke_seconds(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs {
            args,
            arg_fields,
            number_rows,
            return_field,
            config_options,
        } = args;

        args.get(1).map_or_else(
            || {
                exec_err!(
                    "Spark `date_part` function requires 2 arguments, got {}",
                    arg_fields.len()
                )
            },
            |second_arg| {
                match second_arg.data_type() {
                    DataType::Duration(TimeUnit::Microsecond) => {
                        truncate_duration_microseconds(second_arg.clone())
                    }
                    _ => self.inner.invoke_with_args(ScalarFunctionArgs {
                        args: vec![
                            ColumnarValue::Scalar(ScalarValue::Utf8(Some(
                                "microseconds".to_string(),
                            ))),
                            second_arg.clone(),
                        ],
                        arg_fields: arg_fields.clone(),
                        number_rows,
                        return_field: Arc::new(Field::new(
                            return_field.name(),
                            DataType::Int32,
                            true,
                        )),
                        config_options,
                    }),
                }
                .and_then(|value| value.cast_to(&DataType::Decimal128(8, 0), None))
                .and_then(|value| {
                    let (is_scalar, array) = match value {
                        ColumnarValue::Array(arr) => (false, arr),
                        ColumnarValue::Scalar(scalar) => (true, scalar.to_array()?),
                    };

                    array
                        .as_any()
                        .downcast_ref::<Decimal128Array>()
                        .and_then(|arr| arr.clone().with_precision_and_scale(8, 6).ok())
                        .map_or_else(
                            || {
                                exec_err!(
                                    "Spark `date_part`: Error when cast microseconds to decimal"
                                )
                            },
                            |divided| {
                                if is_scalar {
                                    Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                                        &divided, 0,
                                    )?))
                                } else {
                                    Ok(ColumnarValue::Array(Arc::new(divided)))
                                }
                            },
                        )
                })
            },
        )
    }
}

impl ScalarUDFImpl for SparkDatePart {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn signature(&self) -> &Signature {
        self.inner.signature()
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        self.inner.return_type(arg_types)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let [field, _] = take_function_args(self.name(), args.scalar_arguments)?;

        field
            .and_then(|sv| sv.try_as_str())
            .flatten()
            .filter(|part| !part.is_empty())
            .filter(|part| {
                IntervalUnit::from_str(part).is_ok_and(|unit| matches!(unit, IntervalUnit::Second))
            })
            .map(|_| {
                Ok(Arc::new(Field::new(
                    self.name(),
                    DataType::Decimal128(8, 6),
                    true,
                )))
            })
            .or_else(|| {
                let unit = IntervalUnit::from_str((*field)?.try_as_str()??).ok()?;
                let data_type = interval_part_type(unit, args.arg_fields.get(1)?.data_type())?;
                Some(Ok(Arc::new(Field::new(self.name(), data_type, true))))
            })
            .unwrap_or_else(|| self.inner.return_field_from_args(args))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        match args.return_field.data_type() {
            DataType::Decimal128(8, 6) => self.invoke_seconds(args),
            DataType::Int8
                if matches!(
                    args.args.get(1).map(ColumnarValue::data_type),
                    Some(DataType::Duration(_))
                ) =>
            {
                duration_part(&args.args)
            }
            data_type @ (DataType::Int8 | DataType::Int64) => {
                let data_type = data_type.clone();
                let return_field =
                    Arc::new(Field::new(args.return_field.name(), DataType::Int32, true));
                self.inner
                    .invoke_with_args(ScalarFunctionArgs {
                        return_field,
                        ..args
                    })?
                    .cast_to(&data_type, None)
            }
            _ => self.inner.invoke_with_args(args),
        }
    }

    fn aliases(&self) -> &[String] {
        self.inner.aliases()
    }
    fn documentation(&self) -> Option<&Documentation> {
        self.inner.documentation()
    }
}

/// The type of Spark's `Extract*Interval*` of a part narrower than INT: the months and minutes of an
/// interval, the hours of a day-time interval, and the hours of a calendar interval, which are a
/// BIGINT.
fn interval_part_type(unit: IntervalUnit, data_type: &DataType) -> Option<DataType> {
    use datafusion::arrow::datatypes::IntervalUnit::{MonthDayNano, YearMonth};
    match (unit, data_type) {
        (IntervalUnit::Month, DataType::Interval(YearMonth | MonthDayNano))
        | (IntervalUnit::Minute, DataType::Interval(MonthDayNano) | DataType::Duration(_))
        | (IntervalUnit::Hour, DataType::Duration(_)) => Some(DataType::Int8),
        (IntervalUnit::Hour, DataType::Interval(MonthDayNano)) => Some(DataType::Int64),
        _ => None,
    }
}

/// The hours (of the day) or minutes (of the hour) of a day-time interval, as Spark's
/// `ExtractANSIIntervalHours` and `ExtractANSIIntervalMinutes` take them, negative for a negative
/// interval.
fn duration_part(args: &[ColumnarValue]) -> Result<ColumnarValue> {
    let [ColumnarValue::Scalar(part), value] = args else {
        return exec_err!("Spark `date_part` of an interval requires a literal part");
    };
    let (per_unit, units) = match part.try_as_str().flatten().map(IntervalUnit::from_str) {
        Some(Ok(IntervalUnit::Hour)) => (3_600, 24),
        Some(Ok(IntervalUnit::Minute)) => (60, 60),
        _ => return exec_err!("Spark `date_part`: unexpected interval part {part}"),
    };
    let DataType::Duration(time_unit) = value.data_type() else {
        return exec_err!(
            "Spark `date_part`: expected an interval, got {}",
            value.data_type()
        );
    };
    let per_second = match time_unit {
        TimeUnit::Second => 1,
        TimeUnit::Millisecond => 1_000,
        TimeUnit::Microsecond => 1_000_000,
        TimeUnit::Nanosecond => 1_000_000_000,
    };
    let array = value.cast_to(&DataType::Int64, None)?.into_array(1)?;
    let result: Int8Array = array
        .as_primitive::<Int64Type>()
        .iter()
        .map(|v| v.map(|v| (v / (per_unit * per_second) % units) as i8))
        .collect();
    Ok(match value {
        ColumnarValue::Scalar(_) => ColumnarValue::Scalar(ScalarValue::try_from_array(&result, 0)?),
        ColumnarValue::Array(_) => ColumnarValue::Array(Arc::new(result)),
    })
}

fn truncate_duration_microseconds(value: ColumnarValue) -> Result<ColumnarValue> {
    let (is_scalar, array) = match value {
        ColumnarValue::Array(arr) => (false, arr),
        ColumnarValue::Scalar(scalar) => (true, scalar.to_array()?),
    };

    array
        .as_any()
        .downcast_ref::<DurationMicrosecondArray>()
        .map(|arr| {
            Arc::new(
                arr.iter()
                    .map(|v| v.map(|d| d % (60 * MICROSECONDS)))
                    .collect::<DurationMicrosecondArray>(),
            ) as ArrayRef
        })
        .map_or_else(
            || exec_err!("Spark `date_part`: Error truncating interval to seconds"),
            |result_array| {
                if is_scalar {
                    Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                        &result_array,
                        0,
                    )?))
                } else {
                    Ok(ColumnarValue::Array(result_array))
                }
            },
        )
}
