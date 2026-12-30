use std::collections::HashSet;
use std::ops::Range;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, BooleanArray, Int64Array};
use arrow::buffer::NullBuffer;
use arrow::datatypes::{DataType, Field, FieldRef, Int64Type};
use datafusion_common::{Result, ScalarValue};
use datafusion_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion_expr::utils::format_state_name;
use datafusion_expr::{
    Accumulator, AggregateUDFImpl, EmitTo, GroupsAccumulator, Signature, Volatility,
};
use datafusion_functions_aggregate_common::running::running_primitive;
use datafusion_functions_aggregate_common::sliding::slide;
use indexmap::IndexSet;

use super::utils::filtered_null_mask;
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
        Ok(Box::new(Groups::default()))
    }
}

fn checked_add(total: i64, value: i64) -> Result<i64> {
    total
        .checked_add(value)
        .ok_or_else(|| arithmetic_overflow_err(&DataType::Int64, Some("try_add")))
}

fn add(total: &mut Option<i64>, value: i64) -> Result<()> {
    *total = Some(checked_add(total.unwrap_or(0), value)?);
    Ok(())
}

/// Visit non-empty runs in input order. Even when the final sum fits, an
/// overflowing prefix must still fail.
#[inline(always)]
fn valid_runs(
    len: usize,
    mask: Option<&NullBuffer>,
    mut visit: impl FnMut(std::ops::Range<usize>) -> Result<()>,
) -> Result<()> {
    if let Some(mask) = mask.filter(|m| m.null_count() > 0) {
        for (start, end) in mask.valid_slices() {
            visit(start..end)?;
        }
    } else if len != 0 {
        visit(0..len)?;
    }
    Ok(())
}

#[inline(always)]
fn sum_values(
    values: &[i64],
    mask: Option<&NullBuffer>,
    total: Option<i64>,
) -> Result<Option<i64>> {
    if values.is_empty() || mask.is_some_and(|nulls| nulls.null_count() == values.len()) {
        return Ok(total);
    }
    let mut sum = total.unwrap_or(0);
    valid_runs(values.len(), mask, |range| {
        for &value in &values[range] {
            sum = checked_add(sum, value)?;
        }
        Ok(())
    })?;
    Ok(Some(sum))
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
                sum = checked_add(sum, value)?;
            }
            self.total = Some(sum);
        } else if let Some(seen) = &mut self.seen {
            for v in input.iter().flatten() {
                if seen.insert(v) {
                    add(&mut self.total, v)?;
                }
            }
        } else {
            self.total = sum_values(input.values(), input.nulls(), self.total)?;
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
    fn supports_running_update(&self) -> bool {
        self.seen.is_none()
    }
    fn update_running(&mut self, values: &[ArrayRef], starts: &[usize]) -> Result<ArrayRef> {
        let sums = running_primitive::<Int64Type, Int64Type, _>(
            values[0].as_primitive(),
            starts,
            &mut self.total,
            Ok,
            checked_add,
            Ok,
        )?;
        Ok(Arc::new(sums))
    }
}

/// Add into zero even on the first row. Presence is separate so the
/// addition never needs to load or branch on a previous validity flag.
#[derive(Default)]
struct Groups(Vec<Group>);

#[derive(Default, Clone)]
struct Group {
    sum: i64,
    valid: bool,
}

impl Groups {
    fn accumulate<const MARK_VALID: bool>(
        &mut self,
        indices: &[usize],
        input: &Int64Array,
        mask: Option<&NullBuffer>,
    ) -> Result<()> {
        valid_runs(input.len(), mask, |range| {
            for (&group, &value) in indices[range.clone()].iter().zip(&input.values()[range]) {
                let entry = &mut self.0[group];
                entry.sum = checked_add(entry.sum, value)?;
                if MARK_VALID {
                    entry.valid = true;
                }
            }
            Ok(())
        })
    }
}

impl GroupsAccumulator for Groups {
    fn update_batch(
        &mut self,
        values: &[ArrayRef],
        indices: &[usize],
        filter: Option<&BooleanArray>,
        count: usize,
    ) -> Result<()> {
        self.0.resize(count, Group::default());
        let input = values[0].as_primitive::<Int64Type>();
        let mask = filtered_null_mask(filter, input);
        if count == 1 {
            // All indices refer to the same group. Keep its running sum in a register.
            let group = &mut self.0[0];
            let prior = group.valid.then_some(group.sum);
            if let Some(sum) = sum_values(input.values(), mask.as_ref(), prior)? {
                group.sum = sum;
                group.valid = true;
            }
            return Ok(());
        }

        // Repeated batches often hit the same few groups. Only scan for
        // missing groups if it costs much less than marking every row.
        if count <= indices.len() / 8 && self.0.iter().all(|g| g.valid) {
            self.accumulate::<false>(indices, input, mask.as_ref())
        } else {
            self.accumulate::<true>(indices, input, mask.as_ref())
        }
    }
    fn evaluate(&mut self, emit: EmitTo) -> Result<ArrayRef> {
        Ok(Arc::new(Int64Array::from_iter(
            emit.take_needed(&mut self.0)
                .into_iter()
                .map(|g| g.valid.then_some(g.sum)),
        )))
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
        let mask = filtered_null_mask(Some(filter), input);
        Ok(vec![Arc::new(Int64Array::new(
            input.values().clone(),
            mask,
        ))])
    }
    fn size(&self) -> usize {
        size_of_val(self) + self.0.capacity() * size_of::<Group>()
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
impl Window {
    #[inline]
    fn add(&mut self, value: i64) {
        self.values.push_back(value);
        self.positive += i128::from(value.max(0));
        self.negative += i128::from(value.min(0));
    }

    /// Takes out `value`, the oldest one.
    #[inline]
    fn remove(&mut self, value: i64) {
        self.values.pop_front();
        self.positive -= i128::from(value.max(0));
        self.negative -= i128::from(value.min(0));
    }

    fn total(&self) -> Result<Option<i64>> {
        if self.values.is_empty() {
            return Ok(None);
        }
        if !self.distinct
            && self.positive <= i128::from(i64::MAX)
            && self.negative >= i128::from(i64::MIN)
        {
            return Ok(Some((self.positive + self.negative) as i64));
        }
        let mut seen = HashSet::new();
        let mut total = None;
        for &v in &self.values {
            if !self.distinct || seen.insert(v) {
                add(&mut total, v)?;
            }
        }
        Ok(total)
    }
}
impl Accumulator for Window {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        for v in values[0].as_primitive::<Int64Type>().iter().flatten() {
            self.add(v);
        }
        Ok(())
    }
    fn supports_retract_batch(&self) -> bool {
        true
    }
    fn retract_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        for v in values[0].as_primitive::<Int64Type>().iter().flatten() {
            self.remove(v);
        }
        Ok(())
    }
    fn evaluate(&mut self) -> Result<ScalarValue> {
        Ok(ScalarValue::Int64(self.total()?))
    }
    fn supports_sliding_update(&self) -> bool {
        true
    }
    fn update_sliding(
        &mut self,
        values: &[ArrayRef],
        held: &Range<usize>,
        frames: &[Range<usize>],
    ) -> Result<ArrayRef> {
        let values = values[0].as_primitive::<Int64Type>();
        let sums = slide::<Int64Type, _>(
            values.nulls(),
            held,
            frames,
            self,
            |window| {
                window.values.clear();
                (window.positive, window.negative) = (0, 0);
            },
            |window, row| window.add(values.value(row)),
            |window, row| window.remove(values.value(row)),
            |window, _| window.total(),
        )?;
        Ok(Arc::new(sums))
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

#[cfg(test)]
mod tests {
    use super::*;

    fn input(values: &[Option<i64>]) -> ArrayRef {
        Arc::new(Int64Array::from_iter(values.iter().copied()))
    }

    #[test]
    fn scalar_keeps_null_and_zero_distinct_across_batches() -> Result<()> {
        let mut sum = Sum {
            total: None,
            seen: None,
        };
        sum.update_batch(&[input(&[])])?;
        sum.update_batch(&[input(&[None, None])])?;
        assert_eq!(sum.evaluate()?, ScalarValue::Int64(None));
        sum.update_batch(&[input(&[None, Some(-7), Some(2), None, Some(5)])])?;
        sum.merge_batch(&[input(&[None])])?;
        assert_eq!(sum.evaluate()?, ScalarValue::Int64(Some(0)));
        Ok(())
    }

    #[test]
    fn running_sums_fail_where_a_prefix_overflows() -> Result<()> {
        let sum = || Sum {
            total: None,
            seen: None,
        };
        let values = [input(&[Some(i64::MAX), None, Some(-1), Some(1), Some(7)])];
        assert_eq!(
            sum().update_running(&values, &[0, 4])?.as_ref(),
            input(&[
                Some(i64::MAX),
                Some(i64::MAX),
                Some(i64::MAX - 1),
                Some(i64::MAX),
                Some(7)
            ])
            .as_ref()
        );
        assert!(sum().update_running(&values, &[]).is_err());
        Ok(())
    }

    #[test]
    fn sliding_sums_fail_only_for_a_frame_that_overflows() -> Result<()> {
        let values = [input(&[Some(i64::MAX), Some(-1), None, Some(1), Some(5)])];
        // The third frame would overflow with the first row, which has left it.
        let frames = [0..1, 0..2, 1..4, 2..5, 5..5];
        let sums = Window::default().update_sliding(&values, &(0..0), &frames)?;
        assert_eq!(
            sums.as_ref(),
            input(&[Some(i64::MAX), Some(i64::MAX - 1), Some(0), Some(6), None]).as_ref()
        );
        let values = [input(&[Some(i64::MAX), Some(1), Some(-1)])];
        // The sum fits, but not that of its first two rows.
        let frame = [0..3];
        assert!(
            Window::default()
                .update_sliding(&values, &(0..0), &frame)
                .is_err()
        );
        Ok(())
    }

    #[test]
    fn filtered_slices_survive_partial_emission_and_merge() -> Result<()> {
        let mut g = Groups::default();
        let all = input(&[Some(1), None, Some(0), Some(2), Some(3), Some(4), Some(7)]);
        let filter = BooleanArray::from(vec![
            Some(true),
            Some(true),
            Some(true),
            Some(false),
            None,
            Some(true),
            Some(true),
        ]);
        g.update_batch(
            &[all.slice(1, 6)],
            &[0, 1, 2, 2, 3, 3],
            Some(&filter.slice(1, 6)),
            5,
        )?;
        let emitted = g.state(EmitTo::First(2))?;
        assert_eq!(emitted, vec![input(&[None, Some(0)])]);
        g.merge_batch(&[input(&[Some(-11), Some(6), None])], &[1, 3, 2], 4)?;
        assert_eq!(
            g.evaluate(EmitTo::All)?.as_ref(),
            input(&[None, Some(0), None, Some(6)]).as_ref()
        );
        g.update_batch(&[input(&[Some(8)])], &[0], None, 2)?;
        assert_eq!(
            g.evaluate(EmitTo::All)?.as_ref(),
            input(&[Some(8), None]).as_ref()
        );
        Ok(())
    }

    #[test]
    fn new_groups_after_dense_batches_still_start_null() -> Result<()> {
        let mut g = Groups::default();
        let indices: Vec<_> = (0..128).map(|i| i % 2).collect();
        let values = input(&[Some(1); 128]);
        g.update_batch(&[Arc::clone(&values)], &indices, None, 2)?;
        g.update_batch(&[values], &indices, None, 2)?;

        // Cross a bitmap word with different offsets for the filter and input.
        let values = input(&[Some(-2); 131]).slice(3, 128);
        let mut keep = vec![Some(false); 129];
        keep[1] = Some(true);
        keep[64] = None;
        keep[65] = Some(true);
        keep[128] = Some(true);
        let filter = BooleanArray::from(keep).slice(1, 128);
        let states = g.convert_to_state(&[Arc::clone(&values)], Some(&filter))?;
        let mut merged = Groups::default();
        merged.merge_batch(&states, &indices, 3)?;
        assert_eq!(
            merged.evaluate(EmitTo::All)?.as_ref(),
            input(&[Some(-4), Some(-2), None]).as_ref()
        );

        g.update_batch(&[values], &indices, Some(&filter), 3)?;
        assert_eq!(
            g.evaluate(EmitTo::All)?.as_ref(),
            input(&[Some(124), Some(126), None]).as_ref()
        );
        Ok(())
    }

    #[test]
    fn distinct_merges_skip_duplicates_and_nulls() -> Result<()> {
        let mut sum = Sum {
            total: None,
            seen: Some(IndexSet::new()),
        };
        sum.update_batch(&[input(&[None, Some(4), Some(4), Some(-2)])])?;
        let state = sum.state()?[0].to_array_of_size(1)?;
        sum.merge_batch(&[state])?;
        assert_eq!(sum.evaluate()?, ScalarValue::Int64(Some(2)));
        Ok(())
    }

    #[test]
    fn a_later_value_cannot_cancel_an_overflowing_prefix() -> Result<()> {
        for (limit, step) in [(i64::MAX, 1), (i64::MIN, -1)] {
            let mut sum = Sum {
                total: None,
                seen: None,
            };
            sum.update_batch(&[input(&[Some(limit)])])?;
            let tail = input(&[None, Some(step), Some(-step)]);
            assert!(sum.update_batch(&[Arc::clone(&tail)]).is_err());
            let mut g = Groups::default();
            g.update_batch(&[input(&[Some(limit)])], &[1], None, 2)?;
            assert!(g.merge_batch(&[tail], &[0, 1, 1], 2).is_err());
            let mut g = Groups::default();
            g.update_batch(
                &[input(&[Some(limit), Some(step), Some(-step)])],
                &[0, 0, 0],
                Some(&BooleanArray::from(vec![true, false, true])),
                1,
            )?;
            assert_eq!(
                g.evaluate(EmitTo::All)?.as_ref(),
                input(&[Some(limit - step)]).as_ref()
            );
        }
        Ok(())
    }
}
