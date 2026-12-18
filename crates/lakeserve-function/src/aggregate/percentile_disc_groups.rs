use std::fmt::Debug;
use std::mem::size_of_val;
use std::sync::Arc;

use datafusion::arrow::array::{
    ArrayRef, ArrowNumericType, AsArray, BooleanArray, ListArray, PrimitiveArray, PrimitiveBuilder,
};
use datafusion::arrow::buffer::{OffsetBuffer, ScalarBuffer};
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{DataFusionError, Result};
use datafusion::logical_expr::{EmitTo, GroupsAccumulator};
use datafusion_common::utils::proxy::VecAllocExt;
use datafusion_functions_aggregate_common::aggregate::groups_accumulator::accumulate::accumulate;

use crate::aggregate::utils::{
    calculate_percentile_disc, cast_to_type_with_safe, filtered_null_mask,
};

/// [Credit]: <https://github.com/apache/datafusion/blob/55.2.0/datafusion/functions-aggregate/src/median.rs>
/// (the grouped accumulator of `median`)
#[derive(Debug)]
pub struct PercentileDiscGroupsAccumulator<T: ArrowNumericType + Send> {
    data_type: DataType,
    group_values: Vec<Vec<T::Native>>,
    /// Total allocation of the inner vectors, including spare capacity.
    values_bytes: usize,
    percentile: f64,
    descending: bool,
    /// When `true`, casts of the ORDER BY input to the storage type are strict
    /// (invalid values raise an error). When `false`, casts are safe (invalid
    /// values become NULL and are ignored). Mirrors `spark.sql.ansi.enabled`.
    ansi_mode: bool,
}

impl<T: ArrowNumericType + Send> PercentileDiscGroupsAccumulator<T> {
    pub fn new(data_type: DataType, percentile: f64, descending: bool, ansi_mode: bool) -> Self {
        Self {
            data_type,
            values_bytes: 0,
            group_values: Vec::new(),
            percentile,
            descending,
            ansi_mode,
        }
    }

    fn resize_groups(&mut self, total: usize) {
        if total < self.group_values.len() {
            for group in &self.group_values[total..] {
                self.values_bytes -= group.allocated_size();
            }
        }
        self.group_values.resize(total, Vec::new());
    }

    fn take_groups(&mut self, emit_to: EmitTo) -> Vec<Vec<T::Native>> {
        let groups = emit_to.take_needed(&mut self.group_values);
        if self.group_values.is_empty() {
            self.values_bytes = 0;
        } else {
            for group in &groups {
                self.values_bytes -= group.allocated_size();
            }
        }
        groups
    }
}

impl<T: ArrowNumericType + Send> GroupsAccumulator for PercentileDiscGroupsAccumulator<T> {
    fn update_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        opt_filter: Option<&BooleanArray>,
        total_num_groups: usize,
    ) -> Result<()> {
        let values_array = cast_to_type_with_safe(&values[0], &self.data_type, !self.ansi_mode)?;
        let values = values_array.as_primitive::<T>();

        self.resize_groups(total_num_groups);

        accumulate(group_indices, values, opt_filter, |group, value| {
            // Keep the common case as cheap as Vec::push. Only a full buffer can grow.
            let buffer = &mut self.group_values[group];
            if buffer.len() == buffer.capacity() {
                buffer.push_accounted(value, &mut self.values_bytes);
            } else {
                buffer.push(value);
            }
        });

        Ok(())
    }

    fn merge_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        total_num_groups: usize,
    ) -> Result<()> {
        let input_group_values = values[0].as_list::<i32>();

        self.resize_groups(total_num_groups);

        group_indices
            .iter()
            .zip(input_group_values.iter())
            .for_each(|(&group_index, values_opt)| {
                if let Some(values) = values_opt {
                    let values = values.as_primitive::<T>();
                    let group = &mut self.group_values[group_index];
                    let before = group.allocated_size();
                    group.extend(values.values().iter());
                    self.values_bytes += group.allocated_size() - before;
                }
            });

        Ok(())
    }

    fn state(&mut self, emit_to: EmitTo) -> Result<Vec<ArrayRef>> {
        let emit_group_values = self.take_groups(emit_to);

        let mut offsets = Vec::with_capacity(self.group_values.len() + 1);
        offsets.push(0);
        let mut cur_len = 0_i32;
        for group_value in &emit_group_values {
            cur_len += group_value.len() as i32;
            offsets.push(cur_len);
        }
        let offsets = OffsetBuffer::new(ScalarBuffer::from(offsets));

        let flatten_group_values = emit_group_values.into_iter().flatten().collect::<Vec<_>>();
        let group_values_array =
            PrimitiveArray::<T>::new(ScalarBuffer::from(flatten_group_values), None)
                .with_data_type(self.data_type.clone());

        let result_list_array = ListArray::new(
            Arc::new(Field::new_list_field(self.data_type.clone(), true)),
            offsets,
            Arc::new(group_values_array),
            None,
        );

        Ok(vec![Arc::new(result_list_array)])
    }

    fn evaluate(&mut self, emit_to: EmitTo) -> Result<ArrayRef> {
        let emit_group_values = self.take_groups(emit_to);

        let mut evaluate_result_builder =
            PrimitiveBuilder::<T>::new().with_data_type(self.data_type.clone());
        for values in emit_group_values {
            let value = calculate_percentile_disc::<T>(values, self.percentile, self.descending);
            evaluate_result_builder.append_option(value);
        }

        Ok(Arc::new(evaluate_result_builder.finish()))
    }

    fn convert_to_state(
        &self,
        values: &[ArrayRef],
        opt_filter: Option<&BooleanArray>,
    ) -> Result<Vec<ArrayRef>> {
        let values_array = cast_to_type_with_safe(&values[0], &self.data_type, !self.ansi_mode)?;
        let input_array = values_array.as_primitive::<T>();

        let values = PrimitiveArray::<T>::new(input_array.values().clone(), None)
            .with_data_type(self.data_type.clone());

        let offset_end = i32::try_from(input_array.len()).map_err(|e| {
            DataFusionError::Internal(format!(
                "cast array_len to i32 failed in convert_to_state of group percentile_disc, err:{e:?}"
            ))
        })?;
        let offsets = (0..=offset_end).collect::<Vec<_>>();
        let offsets = unsafe { OffsetBuffer::new_unchecked(ScalarBuffer::from(offsets)) };

        let nulls = filtered_null_mask(opt_filter, input_array);

        let converted_list_array = ListArray::new(
            Arc::new(Field::new_list_field(self.data_type.clone(), true)),
            offsets,
            Arc::new(values),
            nulls,
        );

        Ok(vec![Arc::new(converted_list_array)])
    }

    fn size(&self) -> usize {
        size_of_val(self) + self.values_bytes + self.group_values.allocated_size()
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::Float64Array;
    use datafusion::arrow::datatypes::Float64Type;

    use super::*;

    #[test]
    fn size_tracks_buffers_across_merge_and_emission() -> Result<()> {
        fn check(acc: &PercentileDiscGroupsAccumulator<Float64Type>) {
            let buffers: usize = acc
                .group_values
                .iter()
                .map(|v| v.capacity() * size_of::<f64>())
                .sum();
            assert_eq!(
                acc.size(),
                size_of_val(acc) + acc.group_values.capacity() * size_of::<Vec<f64>>() + buffers
            );
        }
        let mut acc = PercentileDiscGroupsAccumulator::<Float64Type>::new(
            DataType::Float64,
            0.5,
            false,
            true,
        );
        let groups: Vec<_> = (0..131).map(|i| i % 5).collect();
        let filter = BooleanArray::from_iter((0..131).map(|i| (i % 7 != 0).then_some(i % 3 != 0)));
        let mut expected = vec![vec![]; 6];
        for nullable in [false, true] {
            let values: ArrayRef = Arc::new(Float64Array::from_iter(
                (0..131).map(|i| (!nullable || i % 11 != 0).then_some(i as f64)),
            ));
            for mask in [None, Some(&filter)] {
                acc.update_batch(std::slice::from_ref(&values), &groups, mask, 6)?;
                for (i, &group) in groups.iter().enumerate() {
                    if (!nullable || i % 11 != 0) && (mask.is_none() || (i % 7 != 0 && i % 3 != 0))
                    {
                        expected[group].push(i as f64);
                    }
                }
                assert_eq!(acc.group_values, expected);
                check(&acc);
            }
        }
        let partial = acc.state(EmitTo::First(2))?;
        check(&acc);
        acc.merge_batch(&partial, &[0, 4], 5)?;
        check(&acc);
        acc.evaluate(EmitTo::First(3))?;
        check(&acc);
        acc.state(EmitTo::All)?;
        check(&acc);
        acc.merge_batch(&partial, &[1, 0], 2)?;
        check(&acc);
        acc.evaluate(EmitTo::All)?;
        check(&acc);
        Ok(())
    }
}
