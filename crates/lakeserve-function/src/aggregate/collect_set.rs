//! Spark's `collect_set`: the distinct non-NULL values of each group, as an array.
//!
//! Every group's values share one table: each batch is converted once to Arrow's row format, and
//! a value is stored once per group, the first time the group sees it. Values compare by their
//! rows, except that DOUBLE and FLOAT values compare as in Spark's set, with Scala's `==`: -0.0
//! equals 0.0 (the first one seen is kept) and NaN equals nothing (every NaN is kept).
//! <https://github.com/apache/spark/blob/v4.1.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/aggregate/collect.scala>

use std::collections::VecDeque;
use std::hash::{BuildHasher, Hasher};
use std::ops::Range;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, BooleanArray, ListArray, UInt32Array};
use arrow::buffer::{OffsetBuffer, ScalarBuffer};
use arrow::compute::{concat, take};
use arrow::datatypes::{DataType, Field, FieldRef, Float32Type, Float64Type};
use arrow::row::{Row, RowConverter, Rows, SortField};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::utils::format_state_name;
use datafusion::logical_expr::{
    Accumulator, AggregateUDFImpl, EmitTo, GroupsAccumulator, Signature, Volatility,
};
use datafusion_common::{Result, ScalarValue, exec_err, internal_err};
use datafusion_functions_aggregate_common::frames::walk_frames;
use hashbrown::{DefaultHashBuilder, HashTable};

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkCollectSet {
    signature: Signature,
}

impl Default for SparkCollectSet {
    fn default() -> Self {
        Self::new()
    }
}

impl SparkCollectSet {
    pub fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

fn list_type(data_type: &DataType) -> DataType {
    DataType::List(Arc::new(Field::new_list_field(data_type.clone(), true)))
}

impl AggregateUDFImpl for SparkCollectSet {
    fn name(&self) -> &str {
        "spark_collect_set"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        match arg_types {
            [data_type] => Ok(list_type(data_type)),
            _ => exec_err!("collect_set takes one argument"),
        }
    }

    fn is_nullable(&self) -> bool {
        false
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let groups = CollectSetGroups::try_new(args.exprs[0].data_type(args.schema)?)?;
        Ok(Box::new(SingleGroup(groups, FrameSet::default())))
    }

    fn create_sliding_accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let groups = CollectSetGroups::try_new(args.exprs[0].data_type(args.schema)?)?;
        let frame = FrameSet {
            rows: Some(VecDeque::new()),
            ..Default::default()
        };
        Ok(Box::new(SingleGroup(groups, frame)))
    }

    fn groups_accumulator_supported(&self, _args: AccumulatorArgs) -> bool {
        true
    }

    fn create_groups_accumulator(
        &self,
        args: AccumulatorArgs,
    ) -> Result<Box<dyn GroupsAccumulator>> {
        Ok(Box::new(CollectSetGroups::try_new(
            args.exprs[0].data_type(args.schema)?,
        )?))
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        Ok(vec![
            Field::new(
                format_state_name(args.name, "collect_set"),
                list_type(args.input_fields[0].data_type()),
                true,
            )
            .into(),
        ])
    }
}

/// The distinct values of every group.
#[derive(Debug)]
struct CollectSetGroups {
    data_type: DataType,
    converter: RowConverter,
    /// The values that are compared: for DOUBLE and FLOAT, with -0.0 as 0.0.
    keys: Rows,
    /// The values as first seen, when they differ from the keys (DOUBLE and FLOAT).
    originals: Option<Rows>,
    /// The group and hash of each value, and how many times it was added and not retracted
    /// (a window's frame retracts the values it leaves).
    groups: Vec<u32>,
    hashes: Vec<u64>,
    counts: Vec<u64>,
    /// The values by hash.
    table: HashTable<u32>,
    hasher: DefaultHashBuilder,
    num_groups: usize,
}

/// The keys of values: for DOUBLE and FLOAT, with -0.0 as 0.0.
fn keys_of(values: &ArrayRef) -> ArrayRef {
    match values.data_type() {
        DataType::Float64 => {
            let values = values.as_primitive::<Float64Type>();
            Arc::new(values.unary::<_, Float64Type>(|x| x + 0.0))
        }
        DataType::Float32 => {
            let values = values.as_primitive::<Float32Type>();
            Arc::new(values.unary::<_, Float32Type>(|x| x + 0.0))
        }
        _ => Arc::clone(values),
    }
}

/// Which values are NaN, for DOUBLE and FLOAT.
fn nans_of(values: &ArrayRef) -> Option<Vec<bool>> {
    match values.data_type() {
        DataType::Float64 => {
            let values = values.as_primitive::<Float64Type>().values();
            Some(values.iter().map(|x| x.is_nan()).collect())
        }
        DataType::Float32 => {
            let values = values.as_primitive::<Float32Type>().values();
            Some(values.iter().map(|x| x.is_nan()).collect())
        }
        _ => None,
    }
}

/// Whether a value of `data_type` compares as a Scala floating-point number.
fn is_float(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Float32 | DataType::Float64)
}

impl CollectSetGroups {
    fn try_new(data_type: DataType) -> Result<Self> {
        let converter = RowConverter::new(vec![SortField::new(data_type.clone())])?;
        let keys = converter.empty_rows(0, 0);
        let originals = is_float(&data_type).then(|| converter.empty_rows(0, 0));
        Ok(Self {
            data_type,
            converter,
            keys,
            originals,
            groups: vec![],
            hashes: vec![],
            counts: vec![],
            table: HashTable::new(),
            hasher: DefaultHashBuilder::default(),
            num_groups: 0,
        })
    }

    fn hash(&self, group: u32, key: &[u8]) -> u64 {
        let mut hasher = self.hasher.build_hasher();
        hasher.write_u32(group);
        hasher.write(key);
        hasher.finish()
    }

    /// Adds `values[i]` to group `groups(i)` for the selected non-NULL values.
    fn add(
        &mut self,
        values: &ArrayRef,
        groups: impl Fn(usize) -> usize,
        filter: Option<&BooleanArray>,
    ) -> Result<()> {
        // Its array does not mark its values as NULL.
        if self.data_type.is_null() {
            return Ok(());
        }
        let nans = nans_of(values);
        let key_rows = self.converter.convert_columns(&[keys_of(values)])?;
        let original_rows = match self.originals {
            Some(_) => Some(self.converter.convert_columns(&[Arc::clone(values)])?),
            None => None,
        };
        for i in 0..values.len() {
            if values.is_null(i) || filter.is_some_and(|f| !(f.is_valid(i) && f.value(i))) {
                continue;
            }
            let is_nan = nans.as_ref().is_some_and(|n| n[i]);
            let original = original_rows.as_ref().map(|rows| rows.row(i));
            let index = self.index_of(groups(i) as u32, key_rows.row(i), original, is_nan);
            self.counts[index] += 1;
        }
        Ok(())
    }

    /// The index of a value of `group`, which is added with a count of 0 if it is new, as each NaN
    /// is.
    fn index_of(
        &mut self,
        group: u32,
        key: Row<'_>,
        original: Option<Row<'_>>,
        is_nan: bool,
    ) -> usize {
        let hash = self.hash(group, key.data());
        if !is_nan {
            let (stored, groups_of) = (&self.keys, &self.groups);
            let found = self.table.find(hash, |&j| {
                groups_of[j as usize] == group && stored.row(j as usize) == key
            });
            if let Some(&j) = found {
                return j as usize;
            }
        }
        let index = self.groups.len();
        self.keys.push(key);
        if let (Some(originals), Some(original)) = (&mut self.originals, original) {
            originals.push(original);
        }
        self.groups.push(group);
        self.hashes.push(hash);
        self.counts.push(0);
        let hashes = &self.hashes;
        self.table
            .insert_unique(hash, index as u32, |&j| hashes[j as usize]);
        index
    }

    /// Retracts the non-NULL values of group 0, which a window's frame left.
    fn retract(&mut self, values: &ArrayRef) -> Result<()> {
        if self.data_type.is_null() {
            return Ok(());
        }
        let key_rows = self.converter.convert_columns(&[keys_of(values)])?;
        for i in 0..values.len() {
            if values.is_null(i) {
                continue;
            }
            let key = key_rows.row(i);
            let hash = self.hash(0, key.data());
            let stored = &self.keys;
            let counts = &self.counts;
            // Each NaN is its own value: any NaN still in the frame is one to retract.
            let found = self.table.find(hash, |&j| {
                counts[j as usize] > 0 && stored.row(j as usize) == key
            });
            if let Some(&j) = found {
                self.counts[j as usize] -= 1;
            }
        }
        Ok(())
    }

    /// The lists of the groups in `range`, each value in the order it was first seen.
    fn lists(&self, range: Range<usize>) -> Result<ArrayRef> {
        let groups = range.len();
        let present = |index: usize| self.counts[index] > 0;
        let mut counts = vec![0_usize; groups + 1];
        for (index, &g) in self.groups.iter().enumerate() {
            if range.contains(&(g as usize)) && present(index) {
                counts[g as usize - range.start + 1] += 1;
            }
        }
        for i in 1..counts.len() {
            counts[i] += counts[i - 1];
        }
        let offsets = counts.clone();
        let mut order = vec![0_usize; counts[groups]];
        for (index, &g) in self.groups.iter().enumerate() {
            if range.contains(&(g as usize)) && present(index) {
                let slot = &mut counts[g as usize - range.start];
                order[*slot] = index;
                *slot += 1;
            }
        }
        let rows = self.originals.as_ref().unwrap_or(&self.keys);
        let values = self
            .converter
            .convert_rows(order.iter().map(|&i| rows.row(i)))?
            .remove(0);
        let offsets = offsets.into_iter().map(|o| o as i32).collect::<Vec<_>>();
        Ok(Arc::new(ListArray::try_new(
            Arc::new(Field::new_list_field(self.data_type.clone(), true)),
            OffsetBuffer::new(ScalarBuffer::from(offsets)),
            values,
            None,
        )?))
    }

    /// Removes the groups `emit_to` takes, renumbering the others.
    fn remove(&mut self, emit_to: EmitTo) -> Result<()> {
        let taken = match emit_to {
            EmitTo::All => self.num_groups,
            EmitTo::First(n) => n,
        };
        self.num_groups -= taken;
        if self.num_groups == 0 {
            self.keys = self.converter.empty_rows(0, 0);
            if self.originals.is_some() {
                self.originals = Some(self.converter.empty_rows(0, 0));
            }
            self.groups.clear();
            self.hashes.clear();
            self.counts.clear();
            self.table.clear();
            return Ok(());
        }
        self.retain(
            |groups, index| groups.groups[index] as usize >= taken,
            taken,
        );
        Ok(())
    }

    /// Keeps the values whose index `is_kept`, with their groups renumbered from `first_group` on.
    /// Returns the new index of each value that was kept.
    fn retain(&mut self, is_kept: impl Fn(&Self, usize) -> bool, first_group: usize) -> Vec<u32> {
        let mut new_indices = vec![u32::MAX; self.groups.len()];
        let mut keys = self.converter.empty_rows(0, 0);
        let mut originals = self
            .originals
            .as_ref()
            .map(|_| self.converter.empty_rows(0, 0));
        let (mut groups, mut hashes, mut counts) = (vec![], vec![], vec![]);
        let mut table = HashTable::new();
        for (index, &group) in self.groups.iter().enumerate() {
            if !is_kept(self, index) {
                continue;
            }
            let group = group - first_group as u32;
            let key = self.keys.row(index);
            let hash = self.hash(group, key.data());
            keys.push(key);
            if let (Some(kept), Some(rows)) = (&mut originals, &self.originals) {
                kept.push(rows.row(index));
            }
            let new_index = groups.len() as u32;
            new_indices[index] = new_index;
            groups.push(group);
            hashes.push(hash);
            counts.push(self.counts[index]);
            table.insert_unique(hash, new_index, |&j: &u32| hashes[j as usize]);
        }
        (
            self.keys,
            self.originals,
            self.groups,
            self.hashes,
            self.counts,
        ) = (keys, originals, groups, hashes, counts);
        self.table = table;
        new_indices
    }
}

impl GroupsAccumulator for CollectSetGroups {
    fn update_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        opt_filter: Option<&BooleanArray>,
        total_num_groups: usize,
    ) -> Result<()> {
        self.num_groups = self.num_groups.max(total_num_groups);
        self.add(&values[0], |i| group_indices[i], opt_filter)
    }

    fn merge_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        total_num_groups: usize,
    ) -> Result<()> {
        self.num_groups = self.num_groups.max(total_num_groups);
        let lists = values[0].as_list::<i32>();
        let offsets = lists.value_offsets();
        let mut groups = Vec::with_capacity(lists.values().len());
        for (row, &group) in group_indices.iter().enumerate() {
            if lists.is_valid(row) {
                let length = (offsets[row + 1] - offsets[row]) as usize;
                groups.extend(std::iter::repeat_n(group, length));
            }
        }
        let start = offsets[0] as usize;
        let end = offsets[lists.len()] as usize;
        let mut values = lists.values().slice(start, end - start);
        // Elements of NULL lists, if any, are not added.
        if lists.null_count() > 0 {
            let keep: BooleanArray = group_indices
                .iter()
                .enumerate()
                .flat_map(|(row, _)| {
                    let length = (offsets[row + 1] - offsets[row]) as usize;
                    std::iter::repeat_n(lists.is_valid(row), length)
                })
                .collect();
            values = arrow::compute::filter(&values, &keep)?;
        }
        self.add(&values, |i| groups[i], None)
    }

    fn evaluate(&mut self, emit_to: EmitTo) -> Result<ArrayRef> {
        let taken = match emit_to {
            EmitTo::All => self.num_groups,
            EmitTo::First(n) => n,
        };
        let lists = self.lists(0..taken)?;
        self.remove(emit_to)?;
        Ok(lists)
    }

    fn state(&mut self, emit_to: EmitTo) -> Result<Vec<ArrayRef>> {
        Ok(vec![self.evaluate(emit_to)?])
    }

    fn convert_to_state(
        &self,
        values: &[ArrayRef],
        opt_filter: Option<&BooleanArray>,
    ) -> Result<Vec<ArrayRef>> {
        let values = &values[0];
        let mut offsets = Vec::with_capacity(values.len() + 1);
        offsets.push(0_i32);
        let mut keep = Vec::with_capacity(values.len());
        for i in 0..values.len() {
            let kept = values.is_valid(i) && opt_filter.is_none_or(|f| f.is_valid(i) && f.value(i));
            keep.push(kept);
            offsets.push(offsets[i] + i32::from(kept));
        }
        let values = arrow::compute::filter(values, &BooleanArray::from(keep))?;
        Ok(vec![Arc::new(ListArray::try_new(
            Arc::new(Field::new_list_field(self.data_type.clone(), true)),
            OffsetBuffer::new(ScalarBuffer::from(offsets)),
            values,
            None,
        )?)])
    }

    fn size(&self) -> usize {
        size_of::<Self>()
            + self.keys.size()
            + self.originals.as_ref().map_or(0, Rows::size)
            + self.groups.capacity() * size_of::<u32>()
            + (self.hashes.capacity() + self.counts.capacity()) * size_of::<u64>()
            + self.table.capacity() * (size_of::<u32>() + 1)
    }
}

/// `collect_set` without groups, or over a window: one group, which evaluating leaves as it was.
#[derive(Debug)]
struct SingleGroup(CollectSetGroups, FrameSet);

/// The values in a window frame, in the order they came. Their counts are in the
/// [`CollectSetGroups`].
#[derive(Debug, Default)]
struct FrameSet {
    /// The index of each value that is in the frame. Those that leave are mostly at the front.
    present: VecDeque<u32>,
    /// `present` as an array. `None` before the first frame.
    values: Option<ArrayRef>,
    /// The index of the value in each row of the frame, or [`FrameSet::NULL`], if rows can leave
    /// it.
    rows: Option<VecDeque<u32>>,
}

impl FrameSet {
    const NULL: u32 = u32::MAX;

    /// [`Accumulator::evaluate_frames`]. A row costs no more than its result is long.
    fn evaluate_frames(
        &mut self,
        groups: &mut CollectSetGroups,
        values: &ArrayRef,
        last: &Range<usize>,
        frames: &[Range<usize>],
    ) -> Result<ArrayRef> {
        // The rows that enter a frame, whose values follow those that are present
        let end = frames
            .last()
            .map_or(last.end, |frame| frame.end.max(last.end));
        let entering = values.slice(last.end, end - last.end);
        let held = self.present.len();
        let source = match &self.values {
            Some(present) => concat(&[present.as_ref(), entering.as_ref()])?,
            None => Arc::clone(&entering),
        };
        let nans = nans_of(&entering);
        let key_rows = groups.converter.convert_columns(&[keys_of(&entering)])?;
        let original_rows = match groups.originals {
            Some(_) => Some(groups.converter.convert_columns(&[Arc::clone(&entering)])?),
            None => None,
        };
        let indices = (0..entering.len())
            .map(|row| {
                if entering.is_null(row) {
                    return Self::NULL;
                }
                let is_nan = nans.as_ref().is_some_and(|nans| nans[row]);
                let original = original_rows.as_ref().map(|rows| rows.row(row));
                groups.index_of(0, key_rows.row(row), original, is_nan) as u32
            })
            .collect::<Vec<_>>();
        // Where in `source` each value is that is present
        let mut places = vec![0_u32; groups.counts.len()];
        for (place, &index) in self.present.iter().enumerate() {
            places[index as usize] = place as u32;
        }

        let mut taken: Vec<u32> = vec![];
        let mut offsets = Vec::with_capacity(frames.len() + 1);
        offsets.push(0);
        walk_frames(
            &mut (&mut *self, &mut groups.counts, &mut places),
            last,
            frames,
            |(set, counts, _)| {
                for index in set.present.drain(..) {
                    counts[index as usize] = 0;
                }
                if let Some(rows) = &mut set.rows {
                    rows.clear();
                }
            },
            |(set, counts, places), row| {
                let index = indices[row - last.end];
                if let Some(rows) = &mut set.rows {
                    rows.push_back(index);
                }
                if index != Self::NULL {
                    let count = &mut counts[index as usize];
                    *count += 1;
                    if *count == 1 {
                        places[index as usize] = (held + row - last.end) as u32;
                        set.present.push_back(index);
                    }
                }
                Ok(())
            },
            |(set, counts, _), _| {
                let Some(index) = set.rows.as_mut().and_then(VecDeque::pop_front) else {
                    return internal_err!("a row left a window frame that it was not in");
                };
                if index != Self::NULL {
                    let count = &mut counts[index as usize];
                    *count -= 1;
                    if *count == 0
                        && let Some(place) = set.present.iter().position(|&other| other == index)
                    {
                        set.present.remove(place);
                    }
                }
                Ok(())
            },
            |(set, _, places)| {
                taken.extend(set.present.iter().map(|&index| places[index as usize]));
                let Ok(offset) = i32::try_from(taken.len()) else {
                    return exec_err!("collect_set returns more than {} values", i32::MAX);
                };
                offsets.push(offset);
                Ok(())
            },
        )?;
        let items = take(&source, &UInt32Array::from(taken), None)?;

        let present = self.present.iter().map(|&index| places[index as usize]);
        let present = UInt32Array::from_iter_values(present);
        self.values = Some(take(&source, &present, None)?);
        // Forget the values that left.
        if groups.counts.len() > 2 * self.present.len() + 1024 {
            let new_indices = groups.retain(|groups, index| groups.counts[index] > 0, 0);
            let rows = self.rows.iter_mut().flatten();
            for index in self.present.iter_mut().chain(rows) {
                if *index != Self::NULL {
                    *index = new_indices[*index as usize];
                }
            }
        }
        Ok(Arc::new(ListArray::try_new(
            Arc::new(Field::new_list_field(groups.data_type.clone(), true)),
            OffsetBuffer::new(ScalarBuffer::from(offsets)),
            items,
            None,
        )?))
    }

    fn size(&self) -> usize {
        self.present.capacity() * size_of::<u32>()
            + self.rows.as_ref().map_or(0, VecDeque::capacity) * size_of::<u32>()
            + (self.values.as_ref()).map_or(0, |values| values.get_array_memory_size())
    }
}

impl Accumulator for SingleGroup {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        self.0.num_groups = 1;
        self.0.add(&values[0], |_| 0, None)
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let rows = states[0].len();
        GroupsAccumulator::merge_batch(&mut self.0, states, &vec![0; rows], 1)
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        ScalarValue::try_from_array(&self.0.lists(0..1)?, 0)
    }

    fn evaluate_frames(
        &mut self,
        values: &[ArrayRef],
        last: &Range<usize>,
        frames: &[Range<usize>],
    ) -> Result<Option<ArrayRef>> {
        self.1
            .evaluate_frames(&mut self.0, &values[0], last, frames)
            .map(Some)
    }

    fn retract_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        self.0.retract(&values[0])
    }

    fn supports_retract_batch(&self) -> bool {
        true
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![self.evaluate()?])
    }

    fn size(&self) -> usize {
        GroupsAccumulator::size(&self.0) + self.1.size()
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::{Float64Array, Int64Array, StringArray};

    use super::*;

    fn lists(array: &ArrayRef) -> Vec<String> {
        let lists = array.as_list::<i32>();
        (0..lists.len())
            .map(|i| format!("{:?}", lists.value(i)).replace('\n', ""))
            .collect()
    }

    /// Frames of many rows at once against a new accumulator for each, in some order
    #[test]
    fn evaluates_frames_like_each_on_its_own() -> Result<()> {
        let rows = 4000;
        let ints: ArrayRef = Arc::new(Int64Array::from_iter(
            (0..rows as i64).map(|x| (x % 5 != 0).then_some(x * x % 37 + x / 50 * 10)),
        ));
        let strings: ArrayRef = Arc::new(StringArray::from_iter(
            (0..rows).map(|x| (x % 11 != 0).then(|| format!("{}", x * x % 23))),
        ));
        let floats: ArrayRef =
            Arc::new(Float64Array::from_iter_values((0..rows).map(|x| {
                match x * x % 7 {
                    0 => f64::NAN,
                    1 => -0.0,
                    2 => 0.0,
                    y => y as f64,
                }
            })));
        let frame_of: [&dyn Fn(usize) -> Range<usize>; 5] = [
            &|row| 0..row + 1,
            &|row| row.saturating_sub(6)..row + 1,
            &|row| row.saturating_sub(300)..rows.min(row + 20),
            &|row| {
                if row < 700 {
                    row..700
                } else {
                    700.max(row - 9)..row + 1
                }
            },
            // Frames without rows
            &|row| rows.min(row + 2)..rows.min(row + 2 + row % 2),
        ];
        let sorted = |list: ArrayRef| -> Result<Vec<String>> {
            let mut items = (0..list.len())
                .map(|x| Ok(format!("{}", ScalarValue::try_from_array(&list, x)?)))
                // Of 0.0 and -0.0 the one stays that came first, also once its row left.
                .map(|x| x.map(|x| if x == "-0" { "0".to_string() } else { x }))
                .collect::<Result<Vec<_>>>()?;
            items.sort();
            Ok(items)
        };
        for values in [ints, strings, floats] {
            for (number, frame_of) in frame_of.iter().enumerate() {
                let groups = CollectSetGroups::try_new(values.data_type().clone())?;
                let set = FrameSet {
                    rows: (number > 0).then(VecDeque::new),
                    ..Default::default()
                };
                let mut accumulator = SingleGroup(groups, set);
                let mut last = 0..0;
                for first in (0..rows).step_by(333) {
                    let frames: Vec<_> = (first..rows.min(first + 333)).map(frame_of).collect();
                    let arguments = [Arc::clone(&values)];
                    let Some(results) = accumulator.evaluate_frames(&arguments, &last, &frames)?
                    else {
                        return internal_err!("no results");
                    };
                    for (row, frame) in frames.iter().enumerate().step_by(17) {
                        let groups = CollectSetGroups::try_new(values.data_type().clone())?;
                        let mut expected = SingleGroup(groups, FrameSet::default());
                        expected.update_batch(&[values.slice(frame.start, frame.len())])?;
                        let expected = expected.evaluate()?.to_array()?;
                        assert_eq!(
                            sorted(results.as_list::<i32>().value(row))?,
                            sorted(expected.as_list::<i32>().value(0))?,
                            "{:?} frame {number} {frame:?}",
                            values.data_type()
                        );
                    }
                    last = frames.last().cloned().unwrap_or_default();
                }
                assert!(number == 0 || accumulator.0.counts.len() <= 2 * 320 + 1024 + 333);
            }
        }
        Ok(())
    }

    #[test]
    fn collects_distinct_values_per_group() -> Result<()> {
        let mut groups = CollectSetGroups::try_new(DataType::Utf8)?;
        let values: ArrayRef = Arc::new(StringArray::from(vec![
            Some("a"),
            Some("b"),
            Some("a"),
            None,
            Some("a"),
            Some("c"),
        ]));
        groups.update_batch(&[values], &[0, 0, 0, 1, 1, 1], None, 3)?;
        let state = groups.state(EmitTo::All)?;
        let mut merged = CollectSetGroups::try_new(DataType::Utf8)?;
        merged.merge_batch(&state, &[1, 0, 2], 3)?;
        merged.merge_batch(&state, &[1, 1, 2], 3)?;
        let out = merged.evaluate(EmitTo::All)?;
        let out = out.as_list::<i32>();
        let strings = |i: usize| -> Vec<String> {
            let v = out.value(i);
            let v = v.as_string::<i32>();
            v.iter().map(|s| s.unwrap_or("NULL").to_string()).collect()
        };
        assert_eq!(strings(0), vec!["a", "c"]);
        assert_eq!(strings(1), vec!["a", "b", "c"]);
        assert!(strings(2).is_empty());
        Ok(())
    }

    #[test]
    fn compares_doubles_as_spark() -> Result<()> {
        let mut groups = CollectSetGroups::try_new(DataType::Float64)?;
        let values: ArrayRef = Arc::new(Float64Array::from(vec![
            -0.0,
            0.0,
            f64::NAN,
            f64::NAN,
            1.0,
            1.0,
        ]));
        groups.update_batch(&[values], &[0; 6], None, 1)?;
        let out = groups.evaluate(EmitTo::All)?;
        let out = out.as_list::<i32>().value(0);
        let out: Vec<String> = out
            .as_primitive::<Float64Type>()
            .values()
            .iter()
            .map(|v| v.to_string())
            .collect();
        assert_eq!(out, vec!["-0", "NaN", "NaN", "1"]);
        Ok(())
    }

    #[test]
    fn emits_the_first_groups_and_keeps_the_rest() -> Result<()> {
        let mut groups = CollectSetGroups::try_new(DataType::Int64)?;
        let values: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 1, 3, 3]));
        groups.update_batch(&[values], &[0, 1, 2, 2, 1], None, 3)?;
        assert_eq!(lists(&groups.evaluate(EmitTo::First(1))?).len(), 1);
        let values: ArrayRef = Arc::new(Int64Array::from(vec![2, 4]));
        groups.update_batch(&[values], &[0, 1], None, 2)?;
        let out = groups.evaluate(EmitTo::All)?;
        let out = out.as_list::<i32>();
        let ints = |i: usize| -> Vec<i64> {
            out.value(i)
                .as_primitive::<arrow::datatypes::Int64Type>()
                .values()
                .to_vec()
        };
        assert_eq!(ints(0), vec![2, 3]);
        assert_eq!(ints(1), vec![1, 3, 4]);
        Ok(())
    }

    #[test]
    fn retracts_what_a_window_frame_leaves() -> Result<()> {
        let groups = CollectSetGroups::try_new(DataType::Float64)?;
        let mut window = SingleGroup(groups, FrameSet::default());
        let values = |v: Vec<f64>| -> ArrayRef { Arc::new(Float64Array::from(v)) };
        window.update_batch(&[values(vec![1.0, 2.0, 2.0, f64::NAN, f64::NAN])])?;
        window.retract_batch(&[values(vec![2.0, f64::NAN])])?;
        let listed = |window: &mut SingleGroup| -> Result<Vec<String>> {
            let ScalarValue::List(list) = window.evaluate()? else {
                return Ok(vec![]);
            };
            let list = list.value(0);
            Ok(list
                .as_primitive::<Float64Type>()
                .values()
                .iter()
                .map(|v| v.to_string())
                .collect())
        };
        assert_eq!(listed(&mut window)?, vec!["1", "2", "NaN"]);
        window.retract_batch(&[values(vec![2.0, 1.0])])?;
        window.update_batch(&[values(vec![1.0])])?;
        assert_eq!(listed(&mut window)?, vec!["1", "NaN"]);
        Ok(())
    }

    #[test]
    fn converts_rows_to_states() -> Result<()> {
        let groups = CollectSetGroups::try_new(DataType::Int64)?;
        let values: ArrayRef = Arc::new(Int64Array::from(vec![Some(1), None, Some(2)]));
        let filter = BooleanArray::from(vec![true, true, false]);
        let state = groups.convert_to_state(&[values], Some(&filter))?;
        let lists = state[0].as_list::<i32>();
        assert_eq!(lists.value_offsets(), &[0, 1, 1, 1]);
        Ok(())
    }
}
