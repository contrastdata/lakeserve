//! Grouped MIN_BY/MAX_BY with k winners. Encode the input columns once per batch.
//! Keep only owned key and payload bytes in groups, including across a partial emit.

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, BooleanArray, ListArray};
use arrow::buffer::{NullBuffer, OffsetBuffer};
use arrow::datatypes::{DataType, Field};
use arrow::row::{RowConverter, SortField};
use datafusion_common::utils::memory::estimate_peak_capacity;
use datafusion_common::{Result, exec_err};
use datafusion_expr::{EmitTo, GroupsAccumulator};
use smallvec::SmallVec;

use crate::scalar::normalize_float_keys::canonical_ordering_floats;

struct Entry {
    bytes: Box<[u8]>,
    key_len: usize,
}

impl Entry {
    fn key(&self) -> &[u8] {
        &self.bytes[..self.key_len]
    }

    fn value(&self) -> &[u8] {
        &self.bytes[self.key_len..]
    }
}

// A singleton group needs only one allocation, for its actual bytes.
type Group = SmallVec<[Entry; 1]>;

pub(super) struct GroupedTopK {
    key: RowConverter,
    value: RowConverter,
    k: usize,
    is_max: bool,
    groups: Vec<Group>,
    heap_bytes: usize,
}

fn rank(group: &mut Group, is_max: bool) {
    // Stable order preserves the first arrivals when ordering keys are equal.
    group.sort_by(|a, b| {
        if is_max {
            b.key().cmp(a.key())
        } else {
            a.key().cmp(b.key())
        }
    });
}

fn allocation(group: &Group) -> usize {
    if group.spilled() {
        group.capacity() * size_of::<Entry>()
    } else {
        0
    }
}

impl GroupedTopK {
    pub(super) fn new(value: &DataType, key: &DataType, k: usize, is_max: bool) -> Result<Self> {
        Ok(Self {
            key: RowConverter::new(vec![SortField::new(key.clone())])?,
            value: RowConverter::new(vec![SortField::new(value.clone())])?,
            k,
            is_max,
            groups: Vec::new(),
            heap_bytes: 0,
        })
    }

    fn push(&mut self, group: usize, key: &[u8], value: &[u8]) {
        let rows = &mut self.groups[group];
        // The first k were sorted when we last reached k or pruned to k. Their
        // worst key remains a safe cutoff while better candidates accumulate.
        if rows.len() >= self.k {
            let cmp = key.cmp(rows[self.k - 1].key());
            if !(if self.is_max {
                cmp.is_gt()
            } else {
                cmp.is_lt()
            }) {
                return;
            }
        }
        self.heap_bytes -= allocation(rows);
        self.heap_bytes += key.len() + value.len();
        rows.push(Entry {
            bytes: [key, value].concat().into_boxed_slice(),
            key_len: key.len(),
        });
        self.heap_bytes += allocation(rows);
        if rows.len() == self.k || rows.len() >= self.k.saturating_mul(2) {
            rank(rows, self.is_max);
            self.heap_bytes -= rows.drain(self.k..).map(|e| e.bytes.len()).sum::<usize>();
        }
    }

    fn emit(&mut self, emit: EmitTo, state: bool) -> Result<Vec<ArrayRef>> {
        let mut groups = emit.take_needed(&mut self.groups);
        let mut offsets = Vec::with_capacity(groups.len() + 1);
        offsets.push(0_i32);
        let mut len = 0_usize;
        for group in &mut groups {
            if !matches!(emit, EmitTo::All) {
                self.heap_bytes -=
                    allocation(group) + group.iter().map(|e| e.bytes.len()).sum::<usize>();
            }
            if group.len() != self.k {
                rank(group, self.is_max);
                group.truncate(self.k);
            }
            len += group.len();
            offsets.push(i32::try_from(len).map_err(|_| {
                datafusion_common::DataFusionError::Execution(
                    "top-k list offsets exceed i32".into(),
                )
            })?);
        }
        if matches!(emit, EmitTo::All) {
            self.heap_bytes = 0;
        }
        let offsets = OffsetBuffer::new(offsets.into());
        let nulls = (!state && groups.iter().any(Group::is_empty))
            .then(|| NullBuffer::from_iter(groups.iter().map(|g| !g.is_empty())));
        let decode = |converter: &RowConverter, field: fn(&Entry) -> &[u8]| -> Result<ArrayRef> {
            let parser = converter.parser();
            let values = converter
                .convert_rows(groups.iter().flatten().map(|e| parser.parse(field(e))))?
                .remove(0);
            Ok(list(values, offsets.clone(), nulls.clone()))
        };
        let values = decode(&self.value, Entry::value)?;
        Ok(if state {
            vec![values, decode(&self.key, Entry::key)?]
        } else {
            vec![values]
        })
    }
}

fn list(values: ArrayRef, offsets: OffsetBuffer<i32>, nulls: Option<NullBuffer>) -> ArrayRef {
    let field = Arc::new(Field::new_list_field(values.data_type().clone(), true));
    Arc::new(ListArray::new(field, offsets, values, nulls))
}

impl GroupsAccumulator for GroupedTopK {
    fn update_batch(
        &mut self,
        values: &[ArrayRef],
        groups: &[usize],
        filter: Option<&BooleanArray>,
        total: usize,
    ) -> Result<()> {
        self.groups.resize_with(total, Group::new);
        let key = canonical_ordering_floats(&values[1])?;
        let keys = self.key.convert_columns(std::slice::from_ref(&key))?;
        let payloads = self.value.convert_columns(&values[..1])?;
        for (row, &group) in groups.iter().enumerate() {
            if key.is_valid(row) && filter.is_none_or(|f| f.is_valid(row) && f.value(row)) {
                self.push(group, keys.row(row).data(), payloads.row(row).data());
            }
        }
        Ok(())
    }

    fn evaluate(&mut self, emit: EmitTo) -> Result<ArrayRef> {
        Ok(self.emit(emit, false)?.remove(0))
    }

    fn state(&mut self, emit: EmitTo) -> Result<Vec<ArrayRef>> {
        self.emit(emit, true)
    }

    fn merge_batch(&mut self, states: &[ArrayRef], groups: &[usize], total: usize) -> Result<()> {
        self.groups.resize_with(total, Group::new);
        let values = states[0].as_list::<i32>();
        let keys = states[1].as_list::<i32>();
        // List slices may start at different offsets in their respective children.
        let encode = |converter: &RowConverter, lists: &ListArray| {
            let offsets = lists.value_offsets();
            let start = offsets[0] as usize;
            let end = offsets[lists.len()] as usize;
            converter.convert_columns(&[lists.values().slice(start, end - start)])
        };
        let payloads = encode(&self.value, values)?;
        let orderings = encode(&self.key, keys)?;
        let vo = values.value_offsets();
        let ko = keys.value_offsets();
        for (row, &group) in groups.iter().enumerate() {
            if values.is_null(row) || keys.is_null(row) {
                continue;
            }
            let n = ko[row + 1] - ko[row];
            if n != vo[row + 1] - vo[row] {
                return exec_err!("top-k partial key and payload lengths differ");
            }
            let key_start = (ko[row] - ko[0]) as usize;
            let val_start = (vo[row] - vo[0]) as usize;
            for i in 0..n as usize {
                self.push(
                    group,
                    orderings.row(key_start + i).data(),
                    payloads.row(val_start + i).data(),
                );
            }
        }
        Ok(())
    }

    fn convert_to_state(
        &self,
        values: &[ArrayRef],
        filter: Option<&BooleanArray>,
    ) -> Result<Vec<ArrayRef>> {
        let key = canonical_ordering_floats(&values[1])?;
        let offsets = OffsetBuffer::from_lengths(std::iter::repeat_n(1, key.len()));
        let nulls = if filter.is_none() {
            key.nulls().cloned()
        } else {
            Some(NullBuffer::from_iter((0..key.len()).map(|i| {
                key.is_valid(i) && filter.is_none_or(|f| f.is_valid(i) && f.value(i))
            })))
        };
        Ok(vec![
            list(values[0].clone(), offsets.clone(), nulls.clone()),
            list(key, offsets, nulls),
        ])
    }

    fn size(&self) -> usize {
        self.groups.capacity() * size_of::<Group>()
            + self.heap_bytes
            + self.key.size()
            + self.value.size()
    }

    fn size_for_groups(&self, total: usize) -> usize {
        let cap = self.groups.capacity();
        self.size() + (estimate_peak_capacity(cap, total) - cap) * size_of::<Group>()
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::{Int32Array, StringViewArray, StructArray};

    use super::*;

    #[test]
    fn partial_merge_and_emit_preserve_stable_winners() -> Result<()> {
        // Ties span the two partials. One group has only filtered/null keys;
        // a null payload is still an eligible winner. Some groups never fill k.
        let raw = (0..120)
            .map(|i| ((i % 4) != 3).then_some((i / 4) % 7))
            .collect::<Vec<_>>();
        let key: ArrayRef = Arc::new(StructArray::new(
            vec![Arc::new(Field::new("rank", DataType::Int32, true))].into(),
            vec![Arc::new(Int32Array::from(raw.clone()))],
            Some(NullBuffer::from_iter(raw.iter().map(Option::is_some))),
        ));
        let labels = (0..120)
            .map(|i| (i % 13 != 0).then(|| format!("row-{i:030}")))
            .collect::<Vec<_>>();
        let value: ArrayRef = Arc::new(StringViewArray::from_iter(
            labels.iter().map(Option::as_deref),
        ));
        let filter = BooleanArray::from_iter((0..120).map(|i| (i % 11 != 0).then_some(i % 5 != 0)));
        let groups = (0..120).map(|i| i % 4).collect::<Vec<_>>();
        for k in [1, 3, 22, 100] {
            for is_max in [false, true] {
                let new = || GroupedTopK::new(value.data_type(), key.data_type(), k, is_max);
                let mut part = new()?;
                part.update_batch(
                    &[value.slice(0, 63), key.slice(0, 63)],
                    &groups[..63],
                    Some(&filter.slice(0, 63)),
                    4,
                )?;
                let mut merged = new()?;
                merged.merge_batch(&part.state(EmitTo::All)?, &[0, 1, 2, 3], 4)?;
                // Slice singleton states at a nonzero offset, as a repartition can do.
                let states = part.convert_to_state(&[value.clone(), key.clone()], Some(&filter))?;
                merged.merge_batch(
                    &states.iter().map(|s| s.slice(63, 57)).collect::<Vec<_>>(),
                    &groups[63..],
                    4,
                )?;
                let first = merged.evaluate(EmitTo::First(2))?;
                let last = merged.evaluate(EmitTo::All)?;
                assert_eq!(merged.heap_bytes, 0);
                for group in 0..4 {
                    let mut expected = (0..120)
                        .filter(|&i| {
                            groups[i] == group
                                && filter.is_valid(i)
                                && filter.value(i)
                                && raw[i].is_some()
                        })
                        .collect::<Vec<_>>();
                    expected.sort_by_key(|&i| if is_max { raw[i].map(|x| -x) } else { raw[i] });
                    expected.truncate(k);
                    let out = if group < 2 { &first } else { &last };
                    let out = out.as_list::<i32>();
                    assert_eq!(out.is_null(group % 2), expected.is_empty());
                    let actual = out.value(group % 2);
                    assert_eq!(
                        actual.as_string_view().iter().collect::<Vec<_>>(),
                        expected
                            .iter()
                            .map(|&i| labels[i].as_deref())
                            .collect::<Vec<_>>()
                    );
                }
            }
        }
        Ok(())
    }
}
