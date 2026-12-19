//! Sketches of the values of the columns that a write writes, for the statistics of the snapshot
//! it commits: the theta sketch of `iceberg_theta_sketch` and the frequent items sketch of
//! `iceberg_frequent_items`, which merge with each other's partial states and with those of the
//! statistics file of an earlier snapshot, as Trino's Iceberg connector merges the sketches of
//! the rows an INSERT writes into the table's.

use arrow::array::{Array, ArrayRef, AsArray, GenericByteViewArray, UInt32Array};
use arrow::compute::take;
use arrow::datatypes::{
    ByteViewType, DataType, Date32Type, Decimal128Type, Float32Type, Float64Type, Int8Type,
    Int16Type, Int32Type, Int64Type, Time64MicrosecondType, TimeUnit, TimestampMicrosecondType,
    TimestampNanosecondType,
};
use datafusion::logical_expr::Accumulator;
use datafusion_common::{Result, ScalarValue, exec_err};
use hashbrown::{HashMap, HashSet};
use serde::{Deserialize, Serialize};

use super::iceberg_frequent_items::{IcebergFrequentItemsAccumulator, MAX_VALUE_BYTES, decode};
use super::iceberg_theta_sketch::{IcebergThetaSketchAccumulator, LG_NOM_ENTRIES, theta_hash};
use super::iceberg_value::{for_each_single_value, supported};
use crate::theta_sketch::{deserialize_sketch, union_sketches};

const NAME: &str = "iceberg_column_statistics";

/// The most distinct values of a column that a sketcher remembers, the theta sketch's nominal
/// entries: up to as many, the sketch holds each value exactly.
const NOMINAL_ENTRIES: usize = 1 << LG_NOM_ENTRIES;

/// A writer only needs an ordered theta sketch at finish. Keep a bounded
/// buffer of hashes and use the same nominal-entry trim as partial sketches.
/// Sorting and deduplicating before lowering theta is essential when a value
/// recurs across batches. A rejected hash cannot become eligible later.
#[derive(Debug)]
struct ColumnHashes {
    hashes: Vec<u64>,
    theta: u64,
    empty: bool,
}

impl ColumnHashes {
    fn new() -> Self {
        Self {
            hashes: Vec::new(),
            theta: i64::MAX as u64,
            empty: true,
        }
    }

    fn update_value(&mut self, bytes: &[u8]) {
        if bytes.is_empty() {
            return;
        }
        self.empty = false;
        let hash = theta_hash(bytes);
        if hash != 0 && hash < self.theta {
            self.hashes.push(hash);
            if self.hashes.len() == 2 * NOMINAL_ENTRIES {
                self.trim();
            }
        }
    }

    fn extend(&mut self, values: &ArrayRef, scratch: &mut Vec<u8>) -> Result<()> {
        for_each_single_value(values, scratch, |bytes| self.update_value(bytes))
    }

    fn trim(&mut self) {
        crate::theta_sketch::trim_entries(&mut self.hashes, &mut self.theta, LG_NOM_ENTRIES);
    }

    fn size(&self) -> usize {
        size_of::<Self>() + self.hashes.capacity() * size_of::<u64>()
    }

    fn finish(mut self) -> Result<Vec<u8>> {
        self.trim();
        crate::theta_sketch::serialize_compact_sketch(
            self.hashes,
            self.theta,
            crate::theta_sketch::default_seed_hash()?,
            self.empty,
        )
    }
}

/// Sketches the values of one column.
#[derive(Debug)]
pub struct ColumnSketcher {
    theta: ColumnHashes,
    frequent: Option<IcebergFrequentItemsAccumulator>,
    /// The values met, while they are few. A value met before would not change the theta sketch,
    /// so it skips the sketch's hash and probe: a column of few distinct values, as most columns
    /// of flags, codes, dates and amounts are, costs a lookup per value. A column with more
    /// distinct values forgets them, and its sketch soon rejects most hashes by theta.
    seen: Option<Seen>,
    /// The last value of a column of fixed width that forgot its values: a value equal to the
    /// one before it skips the sketch, which costs nothing for a sorted or clustered column.
    previous: Option<i128>,
    scratch: Vec<u8>,
}

impl ColumnSketcher {
    /// Whether the values of `data_type` can be sketched.
    pub fn supports(data_type: &DataType) -> bool {
        supported(data_type) && !matches!(data_type, DataType::Null)
    }

    /// A sketcher that counts every `stride`-th value's frequency, if given.
    pub fn new(data_type: &DataType, stride: Option<u64>) -> Result<Self> {
        Ok(Self {
            theta: ColumnHashes::new(),
            frequent: stride
                .map(IcebergFrequentItemsAccumulator::new)
                .transpose()?,
            seen: Some(Seen::new(data_type)),
            previous: None,
            scratch: Vec::with_capacity(16),
        })
    }

    pub fn update(&mut self, values: &ArrayRef) -> Result<()> {
        if let Some(frequent) = &mut self.frequent
            && frequent.counts_all()
            && sketch_and_count(values, &mut self.theta, frequent)?
        {
            return Ok(());
        }
        match &mut self.seen {
            Some(Seen::Values(seen)) => {
                // The values met for the first time, which are all the theta sketch needs.
                let mut unseen = vec![];
                for_each_native_value(values, |index, value| {
                    if seen.insert(value) {
                        unseen.push(index as u32);
                    }
                });
                if !unseen.is_empty() {
                    let unseen = take(values.as_ref(), &UInt32Array::from(unseen), None)?;
                    self.theta.extend(&unseen, &mut self.scratch)?;
                }
                if seen.len() > NOMINAL_ENTRIES {
                    self.seen = None;
                }
            }
            Some(Seen::Bytes {
                views,
                values: seen,
            }) => {
                let theta = &mut self.theta;
                let unseen = match values.data_type() {
                    DataType::Utf8View => update_views(values.as_string_view(), views, seen, theta),
                    DataType::BinaryView => {
                        update_views(values.as_binary_view(), views, seen, theta)
                    }
                    _ => {
                        for_each_single_value(values, &mut self.scratch, |bytes| {
                            if !seen.contains(bytes) {
                                theta.update_value(bytes);
                                if seen.len() <= NOMINAL_ENTRIES {
                                    seen.insert(bytes.into());
                                }
                            }
                        })?;
                        vec![]
                    }
                };
                if !unseen.is_empty() {
                    let unseen = take(values.as_ref(), &UInt32Array::from(unseen), None)?;
                    self.theta.extend(&unseen, &mut self.scratch)?;
                }
                if views.len() + seen.len() > NOMINAL_ENTRIES {
                    self.seen = None;
                }
            }
            None if has_native_values(values.data_type()) && has_runs(values) => {
                let mut changes = Vec::with_capacity(values.len());
                let previous = &mut self.previous;
                for_each_native_value(values, |index, value| {
                    if *previous != Some(value) {
                        changes.push(index as u32);
                        *previous = Some(value);
                    }
                });
                if changes.len() == values.len() - values.null_count() {
                    self.theta.extend(values, &mut self.scratch)?;
                } else if !changes.is_empty() {
                    let changes = take(values.as_ref(), &UInt32Array::from(changes), None)?;
                    self.theta.extend(&changes, &mut self.scratch)?;
                }
            }
            None => self.theta.extend(values, &mut self.scratch)?,
        }
        if let Some(frequent) = &mut self.frequent {
            frequent.update_batch(std::slice::from_ref(values))?;
        }
        Ok(())
    }

    /// The memory the sketches hold, as estimated.
    pub fn size(&self) -> usize {
        self.theta.size()
            + self.scratch.capacity()
            + self.frequent.as_ref().map_or(0, Accumulator::size)
            + self.seen.as_ref().map_or(0, Seen::size)
    }

    pub fn finish(mut self) -> Result<ColumnSketch> {
        let binary = |state: Vec<ScalarValue>| match state.into_iter().next() {
            Some(ScalarValue::Binary(Some(bytes))) => Ok(bytes),
            _ => exec_err!("{NAME}: a sketch state must be binary"),
        };
        Ok(ColumnSketch {
            theta: self.theta.finish()?,
            frequent: self
                .frequent
                .as_mut()
                .map(|frequent| frequent.state().and_then(binary))
                .transpose()?,
        })
    }
}

/// A full frequency sample already identifies every distinct key. Feed
/// theta on first sight, borrowing bytes from Arrow or using inline numbers.
/// Sampled columns and other serializations still use the separate passes.
fn sketch_and_count(
    values: &ArrayRef,
    theta: &mut ColumnHashes,
    frequent: &mut IcebergFrequentItemsAccumulator,
) -> Result<bool> {
    macro_rules! bytes {
        ($array:expr) => {
            count_column(
                $array
                    .iter()
                    .flatten()
                    .map(|value| -> &[u8] { value.as_ref() }),
                theta,
                frequent,
            )?
        };
    }
    macro_rules! native {
        ($type:ty) => {
            count_column(
                values
                    .as_primitive::<$type>()
                    .iter()
                    .flatten()
                    .map(|value| value.to_le_bytes()),
                theta,
                frequent,
            )?
        };
    }

    match values.data_type() {
        DataType::Int32 => native!(Int32Type),
        DataType::Int64 => native!(Int64Type),
        DataType::Float32 => native!(Float32Type),
        DataType::Float64 => native!(Float64Type),
        DataType::Date32 => native!(Date32Type),
        DataType::Time64(TimeUnit::Microsecond) => native!(Time64MicrosecondType),
        DataType::Timestamp(TimeUnit::Microsecond, _) => native!(TimestampMicrosecondType),
        DataType::Timestamp(TimeUnit::Nanosecond, _) => native!(TimestampNanosecondType),
        DataType::Utf8 => bytes!(values.as_string::<i32>()),
        DataType::LargeUtf8 => bytes!(values.as_string::<i64>()),
        DataType::Utf8View => bytes!(values.as_string_view()),
        DataType::Binary => bytes!(values.as_binary::<i32>()),
        DataType::LargeBinary => bytes!(values.as_binary::<i64>()),
        DataType::BinaryView => bytes!(values.as_binary_view()),
        DataType::FixedSizeBinary(_) => bytes!(values.as_fixed_size_binary()),
        _ => return Ok(false),
    }
    Ok(true)
}

fn count_column<K: Eq + std::hash::Hash + AsRef<[u8]> + Into<Vec<u8>>>(
    mut values: impl Iterator<Item = K>,
    theta: &mut ColumnHashes,
    frequent: &mut IcebergFrequentItemsAccumulator,
) -> Result<()> {
    // Bound the temporary table even for an arbitrarily large input batch.
    // Only reserve for a full chunk after observing many different values.
    const CHUNK: usize = 8192;
    loop {
        let mut counts = HashMap::<K, u64>::new();
        let upper = values.size_hint().1.unwrap_or(CHUNK).min(CHUNK);
        for key in values.by_ref().take(CHUNK) {
            if counts.len() == 512 && counts.capacity() < upper {
                counts.reserve(upper - counts.len());
            }
            // Wide values still contribute to theta. Leave their weight at
            // zero so they cannot displace a frequency counter.
            let eligible = key.as_ref().len() <= MAX_VALUE_BYTES;
            let count = counts.entry(key).or_insert_with_key(|key| {
                theta.update_value(key.as_ref());
                0
            });
            *count += u64::from(eligible);
        }
        if counts.is_empty() {
            return Ok(());
        }
        frequent.add_counts(counts)?;
    }
}

/// Sketches the combinations of the values of a group of columns, as `iceberg_theta_sketch` of
/// the columns counts them, nulls counted as values.
#[derive(Debug)]
pub struct ColumnGroupSketcher {
    theta: IcebergThetaSketchAccumulator,
}

impl ColumnGroupSketcher {
    pub fn new() -> Result<Self> {
        Ok(Self {
            theta: IcebergThetaSketchAccumulator::new()?,
        })
    }

    /// Adds the combinations of the rows of `values`, one array of each of the group's columns.
    pub fn update(&mut self, values: &[ArrayRef]) -> Result<()> {
        self.theta.update_combinations(values)
    }

    /// The memory the sketch holds, as estimated.
    pub fn size(&self) -> usize {
        self.theta.size()
    }

    pub fn finish(mut self) -> Result<ColumnSketch> {
        match self.theta.state()?.into_iter().next() {
            Some(ScalarValue::Binary(Some(theta))) => Ok(ColumnSketch {
                theta,
                frequent: None,
            }),
            _ => exec_err!("{NAME}: a sketch state must be binary"),
        }
    }
}

/// The distinct values a sketcher met: by their native value for the types of fixed width,
/// which then skip their serialization too, and by their serialization for the others.
#[derive(Debug)]
enum Seen {
    Values(HashSet<i128>),
    Bytes {
        /// The views of the values of a view array short enough to be inlined in them, which
        /// then are their length and bytes.
        views: HashSet<u128>,
        values: HashSet<Box<[u8]>>,
    },
}

impl Seen {
    fn new(data_type: &DataType) -> Self {
        if has_native_values(data_type) {
            Self::Values(HashSet::new())
        } else {
            Self::Bytes {
                views: HashSet::new(),
                values: HashSet::new(),
            }
        }
    }

    fn size(&self) -> usize {
        match self {
            Self::Values(seen) => seen.allocation_size(),
            Self::Bytes { views, values } => {
                views.allocation_size()
                    + values.allocation_size()
                    + values.iter().map(|value| value.len()).sum::<usize>()
            }
        }
    }
}

/// The longest value that a view inlines.
const MAX_INLINE_VIEW_BYTES: u32 = 12;

/// Adds the values of `array` met for the first time to `theta`: the values that its views
/// inline by their view, which the indices returned are of, for the caller to sketch, and the
/// longer ones by their bytes, which are sketched here.
fn update_views<T: ByteViewType + ?Sized>(
    array: &GenericByteViewArray<T>,
    views: &mut HashSet<u128>,
    seen: &mut HashSet<Box<[u8]>>,
    theta: &mut ColumnHashes,
) -> Vec<u32> {
    let mut unseen = vec![];
    for (index, view) in array.views().iter().enumerate() {
        if array.is_null(index) {
            continue;
        }
        if (*view as u32) <= MAX_INLINE_VIEW_BYTES {
            if views.insert(*view) {
                unseen.push(index as u32);
            }
        } else {
            let bytes: &[u8] = array.value(index).as_ref();
            if !seen.contains(bytes) {
                theta.update_value(bytes);
                if seen.len() <= NOMINAL_ENTRIES {
                    seen.insert(bytes.into());
                }
            }
        }
    }
    unseen
}

fn has_native_values(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Date32
            | DataType::Time64(TimeUnit::Microsecond)
            | DataType::Timestamp(TimeUnit::Microsecond | TimeUnit::Nanosecond, _)
            | DataType::Decimal128(_, _)
    )
}

/// The leading values of a batch that tell whether its values come in runs.
const RUN_PROBE: usize = 64;

/// Whether the values of `values`, whose type [`has_native_values`], come in runs of equal
/// values, as those of a sorted or clustered column do, by how many of its leading values equal
/// the one before: a quarter, when a value repeats twice on average.
fn has_runs(values: &ArrayRef) -> bool {
    let mut repeats = 0;
    let mut previous = None;
    let mut probed = 0;
    for_each_native_value(&values.slice(0, values.len().min(RUN_PROBE)), |_, value| {
        repeats += usize::from(previous == Some(value));
        previous = Some(value);
        probed += 1;
    });
    probed > 1 && repeats * 4 >= probed
}

/// Visits the index and native value of each non-null value of `values`, whose type
/// [`has_native_values`]: equal native values have equal serializations.
fn for_each_native_value(values: &ArrayRef, mut visit: impl FnMut(usize, i128)) {
    macro_rules! native {
        ($type:ty) => {{
            let array = values.as_primitive::<$type>();
            if array.null_count() == 0 {
                for (index, value) in array.values().iter().enumerate() {
                    visit(index, i128::from(*value));
                }
            } else {
                for (index, value) in array.values().iter().enumerate() {
                    if array.is_valid(index) {
                        visit(index, i128::from(*value));
                    }
                }
            }
        }};
    }
    match values.data_type() {
        DataType::Int8 => native!(Int8Type),
        DataType::Int16 => native!(Int16Type),
        DataType::Int32 => native!(Int32Type),
        DataType::Int64 => native!(Int64Type),
        DataType::Date32 => native!(Date32Type),
        DataType::Time64(TimeUnit::Microsecond) => native!(Time64MicrosecondType),
        DataType::Timestamp(TimeUnit::Microsecond, _) => native!(TimestampMicrosecondType),
        DataType::Timestamp(TimeUnit::Nanosecond, _) => native!(TimestampNanosecondType),
        DataType::Decimal128(_, _) => native!(Decimal128Type),
        _ => {}
    }
}

/// The sketches of a column's values: a serialized theta sketch and, if its frequencies were
/// counted, a serialized frequent items sketch.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColumnSketch {
    pub theta: Vec<u8>,
    pub frequent: Option<Vec<u8>>,
}

impl ColumnSketch {
    /// Merge the sorted samples from two writers or from a parent and an append.
    /// A hash is eligible only below both input thresholds. The next distinct
    /// hash after the nominal entries is the new (exclusive) threshold, as in
    /// DataSketches' ThetaUnion. Keep the result in Puffin's compact v3 form.
    fn union_theta(&self, other: &Self) -> Result<Vec<u8>> {
        let left = deserialize_sketch(&self.theta, NAME)?;
        let right = deserialize_sketch(&other.theta, NAME)?;
        let mut theta = left.theta64().min(right.theta64());
        // A file from another writer may be unordered. Check the hashes too,
        // since deserializing a v3 sketch validates the range but trusts the flag.
        let ordered = |sketch: &datasketches::theta::CompactThetaSketch| {
            sketch.is_ordered() && sketch.iter().is_sorted_by(|a, b| a.hash() < b.hash())
        };
        if !ordered(&left) || !ordered(&right) || left.seed_hash() != right.seed_hash() {
            return union_sketches(
                [self.theta.as_slice(), other.theta.as_slice()],
                LG_NOM_ENTRIES,
                NAME,
            );
        }
        let mut a = left.iter().map(|item| item.hash()).peekable();
        let mut b = right.iter().map(|item| item.hash()).peekable();
        let mut entries =
            Vec::with_capacity((left.num_retained() + right.num_retained()).min(NOMINAL_ENTRIES));
        while let Some(&hash) = a.peek().into_iter().chain(b.peek()).min() {
            if hash >= theta || entries.len() == NOMINAL_ENTRIES {
                theta = theta.min(hash);
                break;
            }
            entries.push(hash);
            if a.peek() == Some(&hash) {
                a.next();
            }
            if b.peek() == Some(&hash) {
                b.next();
            }
        }
        Ok(crate::theta_sketch::ordered_sketch_bytes(
            &entries,
            theta,
            left.seed_hash(),
            left.is_empty() && right.is_empty(),
        ))
    }

    /// Adds the values that `other` sketched. Frequencies stay counted only if both counted them,
    /// with the same stride.
    pub fn merge(&mut self, other: &ColumnSketch) -> Result<()> {
        self.theta = self.union_theta(other)?;
        self.frequent = match (&self.frequent, &other.frequent) {
            (Some(left), Some(right)) => {
                let mut sketch = decode(left)?;
                sketch.merge(&decode(right)?);
                Some(sketch.serialize())
            }
            _ => None,
        };
        Ok(())
    }

    /// The theta sketch as Iceberg Java writes it to a statistics file, and its estimate of the
    /// distinct values, truncated as Iceberg Java truncates it.
    pub fn theta_blob(&self) -> Result<(Vec<u8>, i64)> {
        let sketch = deserialize_sketch(&self.theta, NAME)?;
        Ok((sketch.serialize(), sketch.estimate() as i64))
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{Decimal128Array, Int32Array, Int64Array, StringViewArray};

    use super::super::iceberg_frequent_items::ValueBytes;
    use super::super::iceberg_theta_sketch::estimate;
    use super::*;

    fn sketch(values: std::ops::Range<i32>) -> ColumnSketch {
        let mut sketcher = ColumnSketcher::new(&DataType::Int32, Some(1)).unwrap();
        sketcher
            .update(&(Arc::new(Int32Array::from_iter_values(values)) as ArrayRef))
            .unwrap();
        sketcher.finish().unwrap()
    }

    #[test]
    fn full_counts_match_sample_bounds_across_batches_and_partitions() {
        for cardinality in [1_i64, 192, 193, 256, 4096, 32000] {
            let mut expected = HashMap::<i64, u64>::new();
            let mut direct = IcebergThetaSketchAccumulator::new().unwrap();
            let mut column = |start: i64| {
                let mut writer = ColumnSketcher::new(&DataType::Int64, Some(1)).unwrap();
                let values: ArrayRef =
                    Arc::new(Int64Array::from_iter((start..start + 34000).map(|i| {
                        if i % 17 == 5 {
                            return None;
                        }
                        let value = if i >= 20000 && i % 5 == 0 {
                            0
                        } else {
                            i % cardinality
                        };
                        *expected.entry(value).or_default() += 1;
                        Some(value)
                    })));
                writer.update(&values.slice(0, 31233)).unwrap();
                writer.update(&values.slice(31233, 2767)).unwrap();
                direct.update_batch(&[values]).unwrap();
                writer.finish().unwrap()
            };
            let mut result = column(0);
            result.merge(&column(34000)).unwrap();
            assert_eq!(
                ScalarValue::Binary(Some(result.theta_blob().unwrap().0)),
                direct.evaluate().unwrap()
            );
            let frequencies = decode(result.frequent.as_deref().unwrap()).unwrap();
            assert_eq!(frequencies.total_weight(), expected.values().sum::<u64>());
            assert!(
                frequencies.maximum_error() as f64
                    <= frequencies.epsilon() * frequencies.total_weight() as f64
            );
            if cardinality <= 192 {
                assert_eq!(frequencies.maximum_error(), 0);
            }
            for (key, n) in expected {
                let key = ValueBytes(key.to_le_bytes().to_vec());
                assert!(frequencies.lower_bound(&key) <= n && n <= frequencies.upper_bound(&key));
                if n > frequencies.maximum_error() {
                    assert!(frequencies.estimate(&key) >= n);
                }
            }
        }
    }

    #[test]
    fn shared_counts_use_iceberg_single_value_bytes() {
        use arrow::array::{
            BinaryViewArray, FixedSizeBinaryArray, Float32Array, Float64Array,
            TimestampNanosecondArray,
        };

        let arrays: Vec<ArrayRef> = vec![
            Arc::new(Float32Array::from(vec![
                Some(-0.0),
                None,
                Some(0.0),
                Some(f32::NAN),
            ])),
            Arc::new(Float64Array::from(vec![
                f64::INFINITY,
                f64::from_bits(0x7ff8_0000_0000_0001),
                -1.25,
            ])),
            Arc::new(
                TimestampNanosecondArray::from(vec![Some(-1), None, Some(0)]).with_timezone("UTC"),
            ),
            Arc::new(BinaryViewArray::from(vec![
                Some(&b""[..]),
                None,
                Some(&b"\xff"[..]),
            ])),
            Arc::new(
                FixedSizeBinaryArray::try_from_iter([b"AB", b"CD", b"AB"].into_iter()).unwrap(),
            ),
        ];
        for values in arrays {
            let mut writer = ColumnSketcher::new(values.data_type(), Some(1)).unwrap();
            writer.update(&values).unwrap();
            let result = writer.finish().unwrap();
            let mut theta = IcebergThetaSketchAccumulator::new().unwrap();
            theta.update_batch(std::slice::from_ref(&values)).unwrap();
            assert_eq!(
                ScalarValue::Binary(Some(result.theta_blob().unwrap().0)),
                theta.evaluate().unwrap()
            );
            let frequencies = decode(result.frequent.as_deref().unwrap()).unwrap();
            let mut expected = HashMap::new();
            for_each_single_value(&values, &mut vec![], |bytes| {
                *expected.entry(bytes.to_vec()).or_insert(0_u64) += 1;
            })
            .unwrap();
            assert_eq!(frequencies.total_weight(), expected.values().sum::<u64>());
            for (bytes, weight) in expected {
                assert_eq!(frequencies.estimate(&ValueBytes(bytes)), weight);
            }
        }
    }

    #[test]
    fn view_frequencies_distinguish_null_empty_and_long_values() {
        let long = "x".repeat(MAX_VALUE_BYTES);
        let wider = "x".repeat(MAX_VALUE_BYTES + 1);
        let values: ArrayRef = Arc::new(StringViewArray::from(vec![
            None,
            Some(""),
            Some(long.as_str()),
            Some(wider.as_str()),
            Some(""),
        ]));
        for (stride, weight, empty) in [(1, 3, 2), (2, 1, 1)] {
            let mut sketcher = ColumnSketcher::new(values.data_type(), Some(stride)).unwrap();
            sketcher.update(&values.slice(0, 2)).unwrap();
            sketcher.update(&values.slice(2, 3)).unwrap();
            let value = sketcher.finish().unwrap();
            assert_eq!(value.theta_blob().unwrap().1, 2);
            let f = decode(value.frequent.as_deref().unwrap()).unwrap();
            assert_eq!(f.total_weight(), weight);
            assert_eq!(f.estimate(&ValueBytes(vec![])), empty);
            assert_eq!(f.estimate(&ValueBytes(wider.as_bytes().to_vec())), 0);
        }
    }

    #[test]
    fn column_union_matches_datasketches_for_both_wire_formats() {
        for (left, right) in [
            (0..0, 0..0),
            (1..2, 1..2),
            (0..0, 1..5000),
            (0..2048, 2048..4096),
            (0..2048, 2048..4097),
            (5..12000, 5000..18000),
            (0..65000, 4000..4100),
        ] {
            let a = sketch(left);
            let b = sketch(right);
            let reference = union_sketches(
                [a.theta.as_slice(), b.theta.as_slice()],
                LG_NOM_ENTRIES,
                NAME,
            )
            .unwrap();
            let expected = deserialize_sketch(&reference, NAME).unwrap().serialize();
            for (left, right) in [(&a, &b), (&b, &a)] {
                let mut merged = left.clone();
                merged.theta = left.theta_blob().unwrap().0;
                merged.merge(right).unwrap();
                assert_eq!(merged.theta_blob().unwrap().0, expected);
            }
        }
    }

    #[test]
    fn unordered_and_invalid_inputs_do_not_use_ordered_union() {
        let mut left = sketch(0..500);
        let right = sketch(200..2000);
        let reference = left.union_theta(&right).unwrap();
        left.theta = left.theta_blob().unwrap().0;
        // Some readers trust the v3 ordering flag. Shuffle the first two hashes.
        let (first, rest) = left.theta[16..].split_at_mut(8);
        first.swap_with_slice(&mut rest[..8]);
        for ordered in [true, false] {
            if !ordered {
                left.theta[5] &= !(1 << 4);
            }
            let mut merged = left.clone();
            merged.merge(&right).unwrap();
            assert_eq!(merged.theta_blob().unwrap().0, reference);
        }
        left.theta[6] ^= 1;
        assert!(left.merge(&right).is_err());
        left.theta.truncate(6);
        assert!(left.merge(&right).is_err());
    }

    #[test]
    fn partial_sketches_merge_into_the_sketch_of_all_values() {
        let mut merged = sketch(0..1000);
        merged.merge(&sketch(500..1500)).unwrap();
        let (blob, ndv) = merged.theta_blob().unwrap();
        assert_eq!(ndv, 1500);
        assert_eq!(estimate(&blob).unwrap(), 1500.0);
        let frequent = decode(merged.frequent.as_ref().unwrap()).unwrap();
        assert_eq!(frequent.total_weight(), 2000);
    }

    #[test]
    fn values_met_before_leave_the_sketch_as_it_was() {
        // Few values, repeated, then more than the sketcher remembers.
        let mut sketcher = ColumnSketcher::new(&DataType::Int32, None).unwrap();
        for _ in 0..3 {
            sketcher
                .update(
                    &(Arc::new(Int32Array::from_iter_values((0..10).cycle().take(1000)))
                        as ArrayRef),
                )
                .unwrap();
        }
        assert!(sketcher.seen.is_some());
        sketcher
            .update(&(Arc::new(Int32Array::from_iter_values(0..10_000)) as ArrayRef))
            .unwrap();
        assert!(sketcher.seen.is_none());
        let mut direct = IcebergThetaSketchAccumulator::new().unwrap();
        direct
            .update_batch(&[Arc::new(Int32Array::from_iter_values(0..10_000)) as ArrayRef])
            .unwrap();
        let (blob, _) = sketcher.finish().unwrap().theta_blob().unwrap();
        assert_eq!(ScalarValue::Binary(Some(blob)), direct.evaluate().unwrap());
    }

    #[test]
    fn decimals_with_nulls_sketch_as_their_serializations() {
        let values: ArrayRef = Arc::new(
            Decimal128Array::from_iter(
                (0..3000).map(|i| (i % 7 != 0).then_some(i128::from(i % 50) - 25)),
            )
            .with_precision_and_scale(10, 2)
            .unwrap(),
        );
        let mut sketcher = ColumnSketcher::new(values.data_type(), None).unwrap();
        sketcher.update(&values).unwrap();
        sketcher.update(&values).unwrap();
        let mut direct = IcebergThetaSketchAccumulator::new().unwrap();
        direct.update_batch(&[values]).unwrap();
        let (blob, ndv) = sketcher.finish().unwrap().theta_blob().unwrap();
        assert_eq!(ndv, 50);
        assert_eq!(ScalarValue::Binary(Some(blob)), direct.evaluate().unwrap());
    }

    /// The theta blob of `batches` sketched by a sketcher, and as each value's sketch.
    fn sketched_and_direct(batches: &[ArrayRef]) -> (ScalarValue, ScalarValue) {
        let mut sketcher = ColumnSketcher::new(batches[0].data_type(), None).unwrap();
        let mut direct = IcebergThetaSketchAccumulator::new().unwrap();
        for values in batches {
            sketcher.update(values).unwrap();
            direct.update_batch(std::slice::from_ref(values)).unwrap();
        }
        let (blob, _) = sketcher.finish().unwrap().theta_blob().unwrap();
        (ScalarValue::Binary(Some(blob)), direct.evaluate().unwrap())
    }

    #[test]
    fn short_and_long_strings_of_views_sketch_as_their_bytes() {
        let values: ArrayRef = Arc::new(StringViewArray::from_iter((0..3000).map(|i| {
            (i % 11 != 0).then(|| match i % 3 {
                0 => format!("v{}", i % 20),
                1 => format!("a value longer than twelve bytes {}", i % 30),
                _ => String::new(),
            })
        })));
        let (sketched, direct) = sketched_and_direct(&[Arc::clone(&values), values]);
        assert_eq!(sketched, direct);
    }

    #[test]
    fn sorted_values_skip_their_repeats() {
        // More values than the sketcher remembers, each repeated, in order.
        let batches = (0..3)
            .map(|batch| {
                Arc::new(Int64Array::from_iter_values(
                    (batch * 10_000..(batch + 1) * 10_000).map(|i| i / 4),
                )) as ArrayRef
            })
            .collect::<Vec<_>>();
        let (sketched, direct) = sketched_and_direct(&batches);
        assert_eq!(sketched, direct);
    }

    #[test]
    fn groups_sketch_the_combinations_that_the_function_counts() {
        let a: ArrayRef = Arc::new(Int32Array::from_iter((0..3000).map(|i| Some(i % 40))));
        let b: ArrayRef = Arc::new(StringViewArray::from_iter(
            (0..3000).map(|i| (i % 7 != 0).then(|| format!("v{}", i % 60))),
        ));
        let mut first = ColumnGroupSketcher::new().unwrap();
        first.update(&[a.slice(0, 1000), b.slice(0, 1000)]).unwrap();
        let mut second = ColumnGroupSketcher::new().unwrap();
        second
            .update(&[a.slice(1000, 2000), b.slice(1000, 2000)])
            .unwrap();
        let mut merged = first.finish().unwrap();
        merged.merge(&second.finish().unwrap()).unwrap();
        let mut direct = IcebergThetaSketchAccumulator::new().unwrap();
        direct.update_batch(&[a, b]).unwrap();
        let (blob, ndv) = merged.theta_blob().unwrap();
        // i % 40 and i % 60 pair as i % 120, and a null of b pairs with each i % 40.
        assert_eq!(ndv, 160);
        assert_eq!(ScalarValue::Binary(Some(blob)), direct.evaluate().unwrap());
    }

    #[test]
    fn frequencies_stay_only_if_both_sides_counted_them() {
        let mut merged = sketch(0..10);
        let mut sketcher = ColumnSketcher::new(&DataType::Int32, None).unwrap();
        sketcher
            .update(&(Arc::new(Int32Array::from_iter_values(0..10)) as ArrayRef))
            .unwrap();
        merged.merge(&sketcher.finish().unwrap()).unwrap();
        assert!(merged.frequent.is_none());
    }
}
