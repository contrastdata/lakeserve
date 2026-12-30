use std::collections::HashSet;
use std::ops::Range;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, BooleanArray, Int64Array, NullBufferBuilder};
use arrow::buffer::NullBuffer;
use arrow::datatypes::{DataType, Field, FieldRef, Int64Type};
use datafusion_common::{Result, ScalarValue};
use datafusion_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion_expr::utils::format_state_name;
use datafusion_expr::{
    Accumulator, AggregateUDFImpl, EmitTo, GroupsAccumulator, Signature, Volatility,
};
use datafusion_functions_aggregate_common::frames::{FrameState, primitive_frames, walk_frames};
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

impl FrameState for Sum {
    type Value = i64;
    type Output = Int64Type;

    fn clear(&mut self) {
        self.total = None;
    }

    fn add(&mut self, value: i64) -> Result<()> {
        add(&mut self.total, value)
    }

    fn result(&self) -> Result<Option<i64>> {
        Ok(self.total)
    }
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
    fn evaluate_frames(
        &mut self,
        values: &[ArrayRef],
        last: &Range<usize>,
        frames: &[Range<usize>],
    ) -> Result<Option<ArrayRef>> {
        if self.seen.is_some() {
            return Ok(None);
        }
        let values = values[0].as_primitive::<Int64Type>();
        primitive_frames(self, values, last, frames, &DataType::Int64).map(Some)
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
    bounds: Bounds,
    distinct: bool,
}

#[derive(Debug, Default)]
struct Bounds {
    count: usize,
    positive: i128,
    negative: i128,
}

impl Bounds {
    fn add(&mut self, value: i64) {
        self.count += 1;
        self.positive += i128::from(value.max(0));
        self.negative += i128::from(value.min(0));
    }

    fn remove(&mut self, value: i64) {
        self.count -= 1;
        self.positive -= i128::from(value.max(0));
        self.negative -= i128::from(value.min(0));
    }

    /// The sum if no prefix can overflow.
    fn safe_sum(&self) -> Option<i64> {
        (self.positive <= i128::from(i64::MAX) && self.negative >= i128::from(i64::MIN))
            .then_some((self.positive + self.negative) as i64)
    }
}

impl Accumulator for Window {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        for v in values[0].as_primitive::<Int64Type>().iter().flatten() {
            self.values.push_back(v);
            self.bounds.add(v);
        }
        Ok(())
    }
    fn evaluate_frames(
        &mut self,
        values: &[ArrayRef],
        last: &Range<usize>,
        frames: &[Range<usize>],
    ) -> Result<Option<ArrayRef>> {
        if self.distinct {
            return Ok(None);
        }
        // The rows are at hand, so `self.values` does not have to keep them.
        let input = values[0].as_primitive::<Int64Type>();
        let nulls = input.nulls().filter(|nulls| nulls.null_count() > 0);
        let is_valid = |row| nulls.is_none_or(|nulls| nulls.is_valid(row));
        let input = input.values();
        let mut sums = Vec::with_capacity(frames.len());
        let mut sum_nulls = NullBufferBuilder::new(frames.len());
        walk_frames(
            &mut self.bounds,
            last,
            frames,
            |bounds| *bounds = Bounds::default(),
            |bounds, row| {
                if is_valid(row) {
                    bounds.add(input[row]);
                }
                Ok(())
            },
            |bounds, row| {
                if is_valid(row) {
                    bounds.remove(input[row]);
                }
                Ok(())
            },
            |bounds| {
                let sum = match bounds.safe_sum() {
                    Some(sum) => sum,
                    None => {
                        let mut rows = frames[sums.len()].clone().filter(|row| is_valid(*row));
                        rows.try_fold(0, |sum, row| checked_add(sum, input[row]))?
                    }
                };
                sums.push(sum);
                sum_nulls.append(bounds.count > 0);
                Ok(())
            },
        )?;
        let sums = Int64Array::new(sums.into(), sum_nulls.finish());
        Ok(Some(Arc::new(sums)))
    }
    fn supports_retract_batch(&self) -> bool {
        true
    }
    fn retract_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        for v in values[0].as_primitive::<Int64Type>().iter().flatten() {
            self.values.pop_front();
            self.bounds.remove(v);
        }
        Ok(())
    }
    fn evaluate(&mut self) -> Result<ScalarValue> {
        if self.values.is_empty() {
            return Ok(ScalarValue::Int64(None));
        }
        if !self.distinct
            && let Some(sum) = self.bounds.safe_sum()
        {
            return Ok(ScalarValue::Int64(Some(sum)));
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

    #[test]
    fn evaluates_frames_like_each_on_its_own() -> Result<()> {
        let values = input(
            &(0..300_i64)
                .map(|x| (x % 7 > 1).then_some((x * x * 7919 % 1009 - 500) * (i64::MAX / 100_000)))
                .collect::<Vec<_>>(),
        );
        let sum = || Sum {
            total: None,
            seen: None,
        };
        crate::aggregate::frame_tests::check_frames(
            || Ok(Box::new(sum())),
            || Ok(Box::new(Window::default())),
            &[values],
        )?;

        // A frame fails only if its own rows overflow, not those of two frames together.
        let values = [input(&[Some(i64::MAX), Some(-1), Some(1), Some(i64::MAX)])];
        let sums = Window::default().evaluate_frames(&values, &(0..0), &[0..1, 0..2, 1..3])?;
        assert_eq!(
            sums.as_deref(),
            Some(input(&[Some(i64::MAX), Some(i64::MAX - 1), Some(0)]).as_ref())
        );
        let overflow = Window::default().evaluate_frames(&values, &(0..0), &[0..1, 2..4]);
        assert!(overflow.is_err());
        let overflow = sum().evaluate_frames(&values, &(0..0), &[0..3, 0..4]);
        assert!(overflow.is_err());
        Ok(())
    }
}
