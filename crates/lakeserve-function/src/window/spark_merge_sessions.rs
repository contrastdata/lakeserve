use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, StructArray, TimestampMicrosecondArray};
use datafusion::arrow::datatypes::{DataType, FieldRef, TimeUnit};
use datafusion::common::cast::as_timestamp_microsecond_array;
use datafusion::common::{exec_err, internal_err};
use datafusion::error::Result;
use datafusion::logical_expr::function::{PartitionEvaluatorArgs, WindowUDFFieldArgs};
use datafusion::logical_expr::{
    PartitionEvaluator, Signature, Volatility, WindowUDF, WindowUDFImpl,
};

pub fn spark_merge_sessions_udwf() -> Arc<WindowUDF> {
    Arc::new(WindowUDF::from(SparkMergeSessions::new()))
}

/// The session of each row of a partition that is ordered by the start of the windows of the rows.
/// A window that starts by the end of the session before it extends that session.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkMergeSessions {
    signature: Signature,
}

impl Default for SparkMergeSessions {
    fn default() -> Self {
        Self::new()
    }
}

impl SparkMergeSessions {
    pub fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl WindowUDFImpl for SparkMergeSessions {
    fn name(&self) -> &str {
        "merge_sessions"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn partition_evaluator(
        &self,
        _partition_evaluator_args: PartitionEvaluatorArgs,
    ) -> Result<Box<dyn PartitionEvaluator>> {
        Ok(Box::new(MergeSessionsEvaluator))
    }

    fn field(&self, field_args: WindowUDFFieldArgs) -> Result<FieldRef> {
        match field_args.input_fields().first() {
            Some(field) => Ok(Arc::new(
                field.as_ref().clone().with_name(field_args.name()),
            )),
            None => internal_err!("merge_sessions without the windows of the rows"),
        }
    }
}

#[derive(Debug)]
struct MergeSessionsEvaluator;

impl PartitionEvaluator for MergeSessionsEvaluator {
    fn evaluate_all(&mut self, values: &[ArrayRef], num_rows: usize) -> Result<ArrayRef> {
        let Some(windows) = values.first().and_then(|windows| windows.as_struct_opt()) else {
            return exec_err!("merge_sessions expects windows");
        };
        let (starts, ends) = merge(
            as_timestamp_microsecond_array(windows.column(0))?.values(),
            as_timestamp_microsecond_array(windows.column(1))?.values(),
        );
        debug_assert_eq!(starts.len(), num_rows);
        let zone = match windows.column(0).data_type() {
            DataType::Timestamp(TimeUnit::Microsecond, zone) => zone.clone(),
            other => return exec_err!("merge_sessions expects timestamps, got {other}"),
        };
        let times = |values: Vec<i64>| -> ArrayRef {
            Arc::new(TimestampMicrosecondArray::from(values).with_timezone_opt(zone.clone()))
        };
        Ok(Arc::new(StructArray::try_new(
            windows.fields().clone(),
            vec![times(starts), times(ends)],
            windows.nulls().cloned(),
        )?))
    }
}

/// The start and the end of the session of each window.
fn merge(starts: &[i64], ends: &[i64]) -> (Vec<i64>, Vec<i64>) {
    let mut merged = (
        Vec::with_capacity(starts.len()),
        Vec::with_capacity(starts.len()),
    );
    let mut rows = starts.iter().zip(ends).peekable();
    while let Some((&start, &end)) = rows.next() {
        let (mut end, mut count) = (end, 1);
        while let Some((_, &next)) = rows.next_if(|(start, _)| **start <= end) {
            end = end.max(next);
            count += 1;
        }
        merged.0.extend(std::iter::repeat_n(start, count));
        merged.1.extend(std::iter::repeat_n(end, count));
    }
    merged
}

#[cfg(test)]
mod tests {
    use super::merge;

    #[test]
    fn windows_that_touch_are_one_session() {
        // The second window ends before the first, and the third starts at the end of the first.
        let (starts, ends) = merge(&[0, 2, 10, 16, 16, 40], &[10, 3, 15, 17, 30, 41]);
        assert_eq!(starts, [0, 0, 0, 16, 16, 40]);
        assert_eq!(ends, [15, 15, 15, 30, 30, 41]);
        assert_eq!(merge(&[], &[]), (vec![], vec![]));
    }
}
