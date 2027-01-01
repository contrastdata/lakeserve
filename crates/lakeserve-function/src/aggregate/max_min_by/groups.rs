use arrow::array::{Array, ArrayRef, BooleanArray, UInt64Array, make_comparator, new_null_array};
use arrow::datatypes::DataType;
use arrow::row::{OwnedRow, RowConverter, SortField};
use datafusion_common::Result;
use datafusion_common::utils::memory::estimate_peak_capacity;
use datafusion_expr::{EmitTo, GroupsAccumulator};
use datafusion_functions_aggregate_common::aggregate::groups_accumulator::nulls::apply_filter_as_nulls;

use crate::scalar::normalize_float_keys::normalize;

// Each converter owns its row format. Partial states are decoded to Arrow
// values before exchange and encoded by the receiving accumulator on merge.
struct Column {
    converter: RowConverter,
    null: OwnedRow,
}

impl Column {
    fn new(data_type: &DataType) -> Result<Self> {
        let converter = RowConverter::new(vec![SortField::new(data_type.clone())])?;
        let null = converter
            .convert_columns(&[new_null_array(data_type, 1)])?
            .row(0)
            .owned();
        Ok(Self { converter, null })
    }

    fn decode<'a>(&'a self, rows: impl Iterator<Item = Option<&'a OwnedRow>>) -> Result<ArrayRef> {
        Ok(self
            .converter
            .convert_rows(rows.map(|row| row.unwrap_or(&self.null).row()))?
            .remove(0))
    }
}

struct Winner {
    key: OwnedRow,
    value: OwnedRow,
}

impl Winner {
    fn bytes(&self) -> usize {
        self.key.row().data().len() + self.value.row().data().len()
    }
}

pub(super) struct GroupedExtrema {
    key: Column,
    value: Column,
    is_max: bool,
    winners: Vec<Option<Winner>>,
    bytes: usize,
}

impl GroupedExtrema {
    pub(super) fn new(value: &DataType, key: &DataType, is_max: bool) -> Result<Self> {
        Ok(Self {
            key: Column::new(key)?,
            value: Column::new(value)?,
            is_max,
            winners: vec![],
            bytes: 0,
        })
    }

    fn update_winners(
        &mut self,
        key: &ArrayRef,
        value: &ArrayRef,
        rows: impl Iterator<Item = (usize, usize)>,
    ) -> Result<()> {
        let keys = self
            .key
            .converter
            .convert_columns(std::slice::from_ref(key))?;
        let payloads = self
            .value
            .converter
            .convert_columns(std::slice::from_ref(value))?;
        for (i, group) in rows {
            let candidate = keys.row(i);
            let slot = &mut self.winners[group];
            if let Some(current) = slot {
                let cmp = candidate.cmp(&current.key.row());
                if !(if self.is_max {
                    cmp.is_gt()
                } else {
                    cmp.is_lt()
                }) {
                    continue;
                }
                self.bytes -= current.bytes();
            }
            let winner = Winner {
                key: candidate.owned(),
                value: payloads.row(i).owned(),
            };
            self.bytes += winner.bytes();
            *slot = Some(winner);
        }
        Ok(())
    }

    fn take(&mut self, emit: EmitTo) -> Vec<Option<Winner>> {
        let rows = emit.take_needed(&mut self.winners);
        if matches!(emit, EmitTo::All) {
            self.bytes = 0;
        } else {
            self.bytes -= rows.iter().flatten().map(Winner::bytes).sum::<usize>();
        }
        rows
    }
}

impl GroupsAccumulator for GroupedExtrema {
    fn update_batch(
        &mut self,
        values: &[ArrayRef],
        groups: &[usize],
        filter: Option<&BooleanArray>,
        total: usize,
    ) -> Result<()> {
        let key = normalize(&values[1])?;
        self.winners.resize_with(total, || None);
        // Logical nulls, so that a key of the NULL type counts as NULL too.
        let nulls = key.logical_nulls();
        let rows = groups.iter().copied().enumerate().filter(|&(i, _)| {
            nulls.as_ref().is_none_or(|n| n.is_valid(i))
                && filter.is_none_or(|f| f.is_valid(i) && f.value(i))
        });
        // With many rows per group, compare within the input batch first so
        // row encoding and payload copies are bounded by the batch's winners.
        if total > 0 && total <= groups.len() / 8 {
            let cmp = make_comparator(key.as_ref(), key.as_ref(), Default::default())?;
            let mut best = vec![None; total];
            for (row, group) in rows {
                if best[group].is_none_or(|previous| {
                    let order = cmp(row, previous);
                    if self.is_max {
                        order.is_gt()
                    } else {
                        order.is_lt()
                    }
                }) {
                    best[group] = Some(row);
                }
            }
            let (groups, indices): (Vec<_>, Vec<u64>) = best
                .into_iter()
                .enumerate()
                .filter_map(|(group, row)| row.map(|row| (group, row as u64)))
                .unzip();
            let indices = UInt64Array::from(indices);
            let key = arrow::compute::take(&key, &indices, None)?;
            let value = arrow::compute::take(&values[0], &indices, None)?;
            return self.update_winners(&key, &value, groups.into_iter().enumerate());
        }
        self.update_winners(&key, &values[0], rows)
    }

    fn evaluate(&mut self, emit: EmitTo) -> Result<ArrayRef> {
        let rows = self.take(emit);
        self.value
            .decode(rows.iter().map(|w| w.as_ref().map(|w| &w.value)))
    }

    fn state(&mut self, emit: EmitTo) -> Result<Vec<ArrayRef>> {
        let rows = self.take(emit);
        Ok(vec![
            self.value
                .decode(rows.iter().map(|w| w.as_ref().map(|w| &w.value)))?,
            self.key
                .decode(rows.iter().map(|w| w.as_ref().map(|w| &w.key)))?,
        ])
    }

    fn merge_batch(&mut self, values: &[ArrayRef], groups: &[usize], total: usize) -> Result<()> {
        self.update_batch(values, groups, None, total)
    }

    fn convert_to_state(
        &self,
        values: &[ArrayRef],
        filter: Option<&BooleanArray>,
    ) -> Result<Vec<ArrayRef>> {
        if filter.is_none() {
            return Ok(values.to_vec());
        }
        // A null key marks a row that contributes no winner during merge.
        Ok(vec![
            values[0].clone(),
            apply_filter_as_nulls(&values[1], filter)?,
        ])
    }

    fn size(&self) -> usize {
        self.bytes
            + self.winners.capacity() * size_of::<Option<Winner>>()
            + self.key.converter.size()
            + self.value.converter.size()
            + self.key.null.row().data().len()
            + self.value.null.row().data().len()
    }

    fn size_for_groups(&self, total: usize) -> usize {
        let capacity = self.winners.capacity();
        self.size()
            + (estimate_peak_capacity(capacity, total) - capacity) * size_of::<Option<Winner>>()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{AsArray, Int32Array, StructArray};
    use arrow::datatypes::{Field, Int32Type};

    use super::*;

    #[test]
    fn repeated_groups_encode_only_eligible_batch_winners() -> Result<()> {
        let child: ArrayRef = Arc::new(Int32Array::from_iter_values((0..32).rev()));
        let key: ArrayRef = Arc::new(StructArray::from(vec![(
            Arc::new(Field::new("key", DataType::Int32, false)),
            child,
        )]));
        let value: ArrayRef = Arc::new(Int32Array::from_iter_values(0..32));
        let mut agg = GroupedExtrema::new(value.data_type(), key.data_type(), false)?;
        let groups: Vec<_> = (0..32).map(|i| i % 2).collect();
        let filter: BooleanArray = (0..32).map(|i| (i != 31).then_some(i % 2 == 1)).collect();
        agg.update_batch(&[value, key], &groups, Some(&filter), 2)?;
        let result = agg.evaluate(EmitTo::All)?;
        assert_eq!(
            result.as_primitive::<Int32Type>(),
            &Int32Array::from(vec![None, Some(29)])
        );
        Ok(())
    }

    #[test]
    fn nested_null_decides_before_later_field_across_partial_states() -> Result<()> {
        let keys: ArrayRef = Arc::new(StructArray::from(vec![
            (
                Arc::new(Field::new("first", DataType::Int32, true)),
                Arc::new(Int32Array::from(vec![Some(1), None, None])) as ArrayRef,
            ),
            (
                Arc::new(Field::new("second", DataType::Int32, false)),
                Arc::new(Int32Array::from(vec![0, 99, 100])) as ArrayRef,
            ),
        ]));
        let payload: ArrayRef = Arc::new(Int32Array::from(vec![11, 22, 33]));
        for (is_max, expected) in [(false, 22), (true, 11)] {
            let mut merged = GroupedExtrema::new(payload.data_type(), keys.data_type(), is_max)?;
            for i in [1, 0, 2] {
                let mut part = GroupedExtrema::new(payload.data_type(), keys.data_type(), is_max)?;
                part.update_batch(
                    &[payload.slice(i, 1), keys.slice(i, 1)],
                    &[0],
                    Some(&BooleanArray::from(vec![i != 2])),
                    1,
                )?;
                merged.merge_batch(&part.state(EmitTo::All)?, &[0], 2)?;
            }
            let first = merged.evaluate(EmitTo::First(1))?;
            assert_eq!(first.as_primitive::<Int32Type>().value(0), expected);
            assert!(merged.evaluate(EmitTo::All)?.is_null(0));
        }
        Ok(())
    }
}
