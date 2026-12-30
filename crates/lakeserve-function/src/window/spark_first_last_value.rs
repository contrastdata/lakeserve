use std::fmt::Debug;
use std::ops::Range;
use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray};
use datafusion::arrow::buffer::BooleanBuffer;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::exec_err;
use datafusion::error::Result;
use datafusion::logical_expr::function::{PartitionEvaluatorArgs, WindowUDFFieldArgs};
use datafusion::logical_expr::{
    LimitEffect, PartitionEvaluator, ReversedUDWF, Signature, TypeSignature, Volatility, WindowUDF,
    WindowUDFImpl,
};
use datafusion::scalar::ScalarValue;

pub fn spark_first_value_udwf(ignore_nulls: bool) -> Arc<WindowUDF> {
    Arc::new(WindowUDF::from(SparkFirstLastValue::first(ignore_nulls)))
}

pub fn spark_last_value_udwf(ignore_nulls: bool) -> Arc<WindowUDF> {
    Arc::new(WindowUDF::from(SparkFirstLastValue::last(ignore_nulls)))
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash)]
pub enum SparkFirstLastValueKind {
    First,
    Last,
}

/// The first or last value of a frame, of the rows that match the second argument if there is one.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkFirstLastValue {
    kind: SparkFirstLastValueKind,
    ignore_nulls: bool,
    signature: Signature,
}

impl SparkFirstLastValue {
    pub fn first(ignore_nulls: bool) -> Self {
        Self::new(SparkFirstLastValueKind::First, ignore_nulls)
    }

    pub fn last(ignore_nulls: bool) -> Self {
        Self::new(SparkFirstLastValueKind::Last, ignore_nulls)
    }

    pub fn kind(&self) -> SparkFirstLastValueKind {
        self.kind
    }

    pub fn ignore_nulls(&self) -> bool {
        self.ignore_nulls
    }

    fn new(kind: SparkFirstLastValueKind, ignore_nulls: bool) -> Self {
        Self {
            kind,
            ignore_nulls,
            signature: Signature::one_of(
                vec![
                    TypeSignature::Nullary,
                    TypeSignature::Any(1),
                    TypeSignature::Any(2),
                ],
                Volatility::Immutable,
            ),
        }
    }
}

impl WindowUDFImpl for SparkFirstLastValue {
    fn name(&self) -> &str {
        match self.kind {
            SparkFirstLastValueKind::First => "first_value",
            SparkFirstLastValueKind::Last => "last_value",
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn partition_evaluator(
        &self,
        partition_evaluator_args: PartitionEvaluatorArgs,
    ) -> Result<Box<dyn PartitionEvaluator>> {
        Ok(Box::new(SparkFirstLastValueEvaluator {
            kind: self.kind,
            ignore_nulls: self.ignore_nulls,
            has_condition: partition_evaluator_args.input_exprs().len() == 2,
        }))
    }

    fn field(&self, field_args: WindowUDFFieldArgs) -> Result<FieldRef> {
        let input_field = field_args
            .input_fields()
            .first()
            .cloned()
            .unwrap_or_else(|| Arc::new(Field::new(field_args.name(), DataType::Null, true)));
        Ok(input_field
            .as_ref()
            .clone()
            .with_name(field_args.name())
            .with_nullable(true)
            .into())
    }

    fn reverse_expr(&self) -> ReversedUDWF {
        match self.kind {
            SparkFirstLastValueKind::First => {
                ReversedUDWF::Reversed(spark_last_value_udwf(self.ignore_nulls))
            }
            SparkFirstLastValueKind::Last => {
                ReversedUDWF::Reversed(spark_first_value_udwf(self.ignore_nulls))
            }
        }
    }

    fn limit_effect(
        &self,
        _args: &[Arc<dyn datafusion_physical_expr::PhysicalExpr>],
    ) -> LimitEffect {
        LimitEffect::None
    }
}

#[derive(Debug)]
struct SparkFirstLastValueEvaluator {
    kind: SparkFirstLastValueKind,
    ignore_nulls: bool,
    /// Whether the second value is the condition, as the columns of `ORDER BY` follow the
    /// arguments.
    has_condition: bool,
}

impl PartitionEvaluator for SparkFirstLastValueEvaluator {
    fn evaluate(&mut self, values: &[ArrayRef], range: &Range<usize>) -> Result<ScalarValue> {
        let array = &values[0];
        let nulls = array
            .nulls()
            .filter(|x| self.ignore_nulls && x.null_count() > 0);
        let matching = match values.get(1).filter(|_| self.has_condition) {
            Some(condition) => match condition.as_boolean_opt() {
                Some(condition) if condition.null_count() == 0 => Some(condition.values()),
                _ => return exec_err!("the condition of a FILTER is not a BOOLEAN without NULLs"),
            },
            None => None,
        };
        let index = match (nulls, matching) {
            (Some(nulls), Some(matching)) => {
                let slice = |x: &BooleanBuffer| x.slice(range.start, range.len());
                let rows = &slice(nulls.inner()) & &slice(matching);
                self.find(&rows, 0..range.len()).map(|x| x + range.start)
            }
            (Some(nulls), None) => self.find(nulls.inner(), range.clone()),
            (None, Some(matching)) => self.find(matching, range.clone()),
            (None, None) if range.is_empty() => None,
            (None, None) => Some(match self.kind {
                SparkFirstLastValueKind::First => range.start,
                SparkFirstLastValueKind::Last => range.end - 1,
            }),
        };
        match index {
            Some(index) => ScalarValue::try_from_array(array, index),
            None => ScalarValue::try_from(array.data_type()),
        }
    }

    fn supports_bounded_execution(&self) -> bool {
        true
    }

    fn uses_window_frame(&self) -> bool {
        true
    }
}

impl SparkFirstLastValueEvaluator {
    /// The first or last row of a range that is set. It is looked for from that end of the range,
    /// as a frame that grows with each row would otherwise be read again for each.
    fn find(&self, rows: &BooleanBuffer, range: Range<usize>) -> Option<usize> {
        const STEP: usize = 1024;
        let find = |start: usize, end: usize| {
            let part = rows.slice(start, end - start);
            let index = match self.kind {
                SparkFirstLastValueKind::First => part.set_indices().next(),
                SparkFirstLastValueKind::Last => part.set_indices().last(),
            };
            index.map(|index| start + index)
        };
        match self.kind {
            SparkFirstLastValueKind::First => find(range.start, range.end),
            SparkFirstLastValueKind::Last => {
                let mut end = range.end;
                while end > range.start {
                    // Most often one of the last rows is set.
                    let step = if end == range.end { 64 } else { STEP };
                    let start = end.saturating_sub(step).max(range.start);
                    if let Some(index) = find(start, end) {
                        return Some(index);
                    }
                    end = start;
                }
                None
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{BooleanArray, Int32Array};

    use super::*;

    /// All ranges, with rare and with frequent matches, against a search row by row.
    #[test]
    fn finds_the_first_and_last_row() -> Result<()> {
        for (nth_null, nth_match) in [(1, 1), (2, 3), (5, 97), (3, 1100), (1500, 7)] {
            let length = 2600;
            let values: ArrayRef = Arc::new(Int32Array::from_iter(
                (0..length).map(|i| (i % nth_null != 0).then_some(i)),
            ));
            let condition = BooleanArray::from_iter((0..length).map(|i| Some(i % nth_match == 1)));
            let arguments = [Arc::clone(&values), Arc::new(condition.clone()) as ArrayRef];
            for (start, end) in (0..length as usize).step_by(123).flat_map(|start| {
                (start..=length as usize)
                    .step_by(89)
                    .map(move |x| (start, x))
            }) {
                for (ignore_nulls, filtered) in
                    [(false, false), (false, true), (true, false), (true, true)]
                {
                    let is_match = |i: &usize| {
                        (!filtered || condition.value(*i)) && !(ignore_nulls && values.is_null(*i))
                    };
                    let mut rows = (start..end).filter(is_match);
                    let expected = [rows.next(), (start..end).rev().find(is_match)];
                    let kinds = [
                        SparkFirstLastValueKind::First,
                        SparkFirstLastValueKind::Last,
                    ];
                    for (kind, expected) in kinds.into_iter().zip(expected) {
                        let mut evaluator = SparkFirstLastValueEvaluator {
                            kind,
                            ignore_nulls,
                            has_condition: filtered,
                        };
                        let expected = expected.filter(|i| values.is_valid(*i)).map(|i| i as i32);
                        assert_eq!(
                            evaluator.evaluate(&arguments, &(start..end))?,
                            ScalarValue::Int32(expected),
                            "{kind:?} {start}..{end} {ignore_nulls} {filtered}"
                        );
                    }
                }
            }
        }
        Ok(())
    }
}
