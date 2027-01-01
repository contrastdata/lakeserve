use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, ListArray, StructArray, TimestampMicrosecondArray};
use datafusion::arrow::buffer::OffsetBuffer;
use datafusion::arrow::datatypes::{DataType, Field, Fields, TimeUnit};
use datafusion_common::{Result, exec_err, plan_err};

/// The type of the time windows of a value of type `time`: a list of structs of a `start` and an `end`.
pub(super) fn time_windows_type(name: &str, time: &DataType) -> Result<DataType> {
    if !matches!(time, DataType::Timestamp(TimeUnit::Microsecond, _)) {
        return plan_err!("{name} expects a Timestamp(Microsecond, *), got {time}");
    }
    let window = DataType::Struct(Fields::from(vec![
        Field::new("start", time.clone(), true),
        Field::new("end", time.clone(), true),
    ]));
    Ok(DataType::List(Arc::new(Field::new("item", window, true))))
}

/// The time windows of each row. A row with none has an empty list, which `explode` drops.
pub(super) struct TimeWindowsBuilder {
    starts: Vec<i64>,
    ends: Vec<i64>,
    offsets: Vec<i32>,
}

impl TimeWindowsBuilder {
    pub(super) fn with_capacity(rows: usize) -> Self {
        let mut offsets = Vec::with_capacity(rows + 1);
        offsets.push(0);
        Self {
            starts: Vec::with_capacity(rows),
            ends: Vec::with_capacity(rows),
            offsets,
        }
    }

    pub(super) fn append_window(&mut self, start: i64, end: i64) {
        self.starts.push(start);
        self.ends.push(end);
    }

    pub(super) fn finish_row(&mut self) {
        self.offsets.push(self.starts.len() as i32);
    }

    /// The lists, of a type that [`time_windows_type`] returned.
    pub(super) fn build(self, data_type: &DataType) -> Result<ArrayRef> {
        let DataType::List(item) = data_type else {
            return exec_err!("time windows are not of type {data_type}");
        };
        let DataType::Struct(fields) = item.data_type() else {
            return exec_err!("time windows are not of type {data_type}");
        };
        let Some(DataType::Timestamp(TimeUnit::Microsecond, zone)) =
            fields.first().map(|field| field.data_type())
        else {
            return exec_err!("time windows are not of type {data_type}");
        };
        let times = |values: Vec<i64>| -> ArrayRef {
            Arc::new(TimestampMicrosecondArray::from(values).with_timezone_opt(zone.clone()))
        };
        let windows = StructArray::try_new(
            fields.clone(),
            vec![times(self.starts), times(self.ends)],
            None,
        )?;
        Ok(Arc::new(ListArray::try_new(
            Arc::clone(item),
            OffsetBuffer::new(self.offsets.into()),
            Arc::new(windows),
            None,
        )?))
    }
}
