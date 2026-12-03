use std::collections::HashSet;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, BooleanArray, Int64Array};
use arrow::datatypes::{DataType, Field, FieldRef, Int64Type};
use datafusion_common::{Result, ScalarValue};
use datafusion_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion_expr::utils::format_state_name;
use datafusion_expr::{
    Accumulator, AggregateUDFImpl, EmitTo, GroupsAccumulator, Signature, Volatility,
};
use indexmap::IndexSet;

use crate::error::arithmetic_overflow_err;

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct CheckedSum(Signature);

impl CheckedSum {
    pub fn udaf() -> Arc<datafusion_expr::AggregateUDF> {
        Arc::new(
            datafusion_expr::AggregateUDF::from(Self::default())
                .with_reuse_registration("lakeserve.spark_checked_sum"),
        )
    }
}

impl Default for CheckedSum {
    fn default() -> Self {
        Self(Signature::exact(
            vec![DataType::Int64],
            Volatility::Immutable,
        ))
    }
}

impl AggregateUDFImpl for CheckedSum {
    fn name(&self) -> &str {
        "spark_checked_sum"
    }
    fn signature(&self) -> &Signature {
        &self.0
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Int64)
    }
    // A successful checked integer sum has exactly one possible value. An
    // overflowing prefix fails the query and produces no rows to reuse.
    fn follows_from_rows(&self) -> bool {
        true
    }
    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        Ok(Box::new(Sum {
            total: None,
            seen: args.is_distinct.then(IndexSet::new),
        }))
    }
    fn create_sliding_accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        Ok(Box::new(Window {
            distinct: args.is_distinct,
            ..Default::default()
        }))
    }
    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        let name = format_state_name(args.name, "sum");
        let field = if args.is_distinct {
            Field::new_list(name, Field::new_list_field(DataType::Int64, true), false)
        } else {
            Field::new(name, DataType::Int64, true)
        };
        Ok(vec![Arc::new(field)])
    }
    fn groups_accumulator_supported(&self, args: AccumulatorArgs) -> bool {
        !args.is_distinct
    }
    fn create_groups_accumulator(&self, _: AccumulatorArgs) -> Result<Box<dyn GroupsAccumulator>> {
        Ok(Box::new(Groups(Vec::new())))
    }
}

fn add(total: &mut Option<i64>, value: i64) -> Result<()> {
    *total = Some(
        total
            .unwrap_or(0)
            .checked_add(value)
            .ok_or_else(|| arithmetic_overflow_err(&DataType::Int64, Some("try_add")))?,
    );
    Ok(())
}

#[derive(Debug)]
struct Sum {
    total: Option<i64>,
    seen: Option<IndexSet<i64>>,
}
impl Accumulator for Sum {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let input = values[0].as_primitive::<Int64Type>();
        if self.seen.is_none() && input.null_count() == 0 && !input.is_empty() {
            let mut sum = self.total.unwrap_or(0);
            for &value in input.values() {
                sum = sum
                    .checked_add(value)
                    .ok_or_else(|| arithmetic_overflow_err(&DataType::Int64, Some("try_add")))?;
            }
            self.total = Some(sum);
            return Ok(());
        }
        for v in input.iter().flatten() {
            if self.seen.as_mut().is_none_or(|s| s.insert(v)) {
                add(&mut self.total, v)?;
            }
        }
        Ok(())
    }
    fn evaluate(&mut self) -> Result<ScalarValue> {
        Ok(ScalarValue::Int64(self.total))
    }
    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        if let Some(seen) = &self.seen {
            let values: Vec<_> = seen
                .iter()
                .copied()
                .map(|v| ScalarValue::Int64(Some(v)))
                .collect();
            Ok(vec![ScalarValue::List(ScalarValue::new_list_nullable(
                &values,
                &DataType::Int64,
            ))])
        } else {
            Ok(vec![self.evaluate()?])
        }
    }
    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        if self.seen.is_some() {
            for values in states[0].as_list::<i32>().iter().flatten() {
                self.update_batch(&[values])?;
            }
            Ok(())
        } else {
            self.update_batch(states)
        }
    }
    fn size(&self) -> usize {
        size_of_val(self)
            + self
                .seen
                .as_ref()
                .map_or(0, |s| s.capacity() * size_of::<i64>())
    }
}

struct Groups(Vec<Option<i64>>);
impl GroupsAccumulator for Groups {
    fn update_batch(
        &mut self,
        values: &[ArrayRef],
        indices: &[usize],
        filter: Option<&BooleanArray>,
        count: usize,
    ) -> Result<()> {
        self.0.resize(count, None);
        let values = values[0].as_primitive::<Int64Type>();
        for (i, &group) in indices.iter().enumerate() {
            if values.is_valid(i) && filter.is_none_or(|f| f.is_valid(i) && f.value(i)) {
                add(&mut self.0[group], values.value(i))?;
            }
        }
        Ok(())
    }
    fn evaluate(&mut self, emit: EmitTo) -> Result<ArrayRef> {
        Ok(Arc::new(Int64Array::from(emit.take_needed(&mut self.0))))
    }
    fn state(&mut self, emit: EmitTo) -> Result<Vec<ArrayRef>> {
        Ok(vec![self.evaluate(emit)?])
    }
    fn merge_batch(&mut self, states: &[ArrayRef], indices: &[usize], count: usize) -> Result<()> {
        self.update_batch(states, indices, None, count)
    }
    fn convert_to_state(
        &self,
        values: &[ArrayRef],
        filter: Option<&BooleanArray>,
    ) -> Result<Vec<ArrayRef>> {
        let Some(filter) = filter else {
            return Ok(values.to_vec());
        };
        let input = values[0].as_primitive::<Int64Type>();
        Ok(vec![Arc::new(Int64Array::from_iter(
            input
                .iter()
                .zip(filter.iter())
                .map(|(v, ok)| v.filter(|_| ok == Some(true))),
        ))])
    }
    fn size(&self) -> usize {
        size_of_val(self) + self.0.capacity() * size_of::<Option<i64>>()
    }
}

/// DataFusion extends a moving frame before retracting its old rows. Check only
/// the finished frame. Separate positive and negative totals bound all prefixes.
#[derive(Debug, Default)]
struct Window {
    values: std::collections::VecDeque<i64>,
    positive: i128,
    negative: i128,
    distinct: bool,
}
impl Accumulator for Window {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        for v in values[0].as_primitive::<Int64Type>().iter().flatten() {
            self.values.push_back(v);
            self.positive += i128::from(v.max(0));
            self.negative += i128::from(v.min(0));
        }
        Ok(())
    }
    fn supports_retract_batch(&self) -> bool {
        true
    }
    fn retract_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        for v in values[0].as_primitive::<Int64Type>().iter().flatten() {
            self.values.pop_front();
            self.positive -= i128::from(v.max(0));
            self.negative -= i128::from(v.min(0));
        }
        Ok(())
    }
    fn evaluate(&mut self) -> Result<ScalarValue> {
        if self.values.is_empty() {
            return Ok(ScalarValue::Int64(None));
        }
        if !self.distinct
            && self.positive <= i128::from(i64::MAX)
            && self.negative >= i128::from(i64::MIN)
        {
            return Ok(ScalarValue::Int64(Some(
                (self.positive + self.negative) as i64,
            )));
        }
        let mut seen = HashSet::new();
        let mut total = None;
        for &v in &self.values {
            if !self.distinct || seen.insert(v) {
                add(&mut total, v)?;
            }
        }
        Ok(ScalarValue::Int64(total))
    }
    fn size(&self) -> usize {
        size_of_val(self) + self.values.capacity() * size_of::<i64>()
    }
    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        datafusion_common::internal_err!("sliding SUM has no partial state")
    }
    fn merge_batch(&mut self, _: &[ArrayRef]) -> Result<()> {
        datafusion_common::internal_err!("sliding SUM has no partial state")
    }
}
