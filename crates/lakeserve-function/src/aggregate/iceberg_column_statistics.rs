//! Sketches of the values of the columns that a write writes, for the statistics of the snapshot
//! it commits: the theta sketch of `iceberg_theta_sketch` and the frequent items sketch of
//! `iceberg_frequent_items`, which merge with each other's partial states and with those of the
//! statistics file of an earlier snapshot, as Trino's Iceberg connector merges the sketches of
//! the rows an INSERT writes into the table's.

use arrow::array::{Array, ArrayRef, AsArray, GenericByteViewArray, UInt32Array};
use arrow::compute::take;
use arrow::datatypes::{
    ByteViewType, DataType, Date32Type, Decimal128Type, Int8Type, Int16Type, Int32Type, Int64Type,
    Time64MicrosecondType, TimeUnit, TimestampMicrosecondType, TimestampNanosecondType,
};
use datafusion::logical_expr::Accumulator;
use datafusion_common::{Result, ScalarValue, exec_err};
use hashbrown::HashSet;
use serde::{Deserialize, Serialize};

use super::iceberg_frequent_items::{IcebergFrequentItemsAccumulator, decode};
use super::iceberg_theta_sketch::{IcebergThetaSketchAccumulator, LG_NOM_ENTRIES, estimate};
use super::iceberg_value::{for_each_single_value, supported};
use crate::theta_sketch::{uncompressed_sketch, union_sketches};

const NAME: &str = "iceberg_column_statistics";

/// The most distinct values of a column that a sketcher remembers, the theta sketch's nominal
/// entries: up to as many, the sketch holds each value exactly.
const MAX_SEEN_VALUES: usize = 1 << LG_NOM_ENTRIES;

/// Sketches the values of one column.
#[derive(Debug)]
pub struct ColumnSketcher {
    theta: IcebergThetaSketchAccumulator,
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
            theta: IcebergThetaSketchAccumulator::new()?,
            frequent: stride
                .map(IcebergFrequentItemsAccumulator::new)
                .transpose()?,
            seen: Some(Seen::new(data_type)),
            previous: None,
            scratch: Vec::with_capacity(16),
        })
    }

    pub fn update(&mut self, values: &ArrayRef) -> Result<()> {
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
                    self.theta.update_batch(&[unseen])?;
                }
                if seen.len() > MAX_SEEN_VALUES {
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
                                if seen.len() <= MAX_SEEN_VALUES {
                                    seen.insert(bytes.into());
                                }
                            }
                        })?;
                        vec![]
                    }
                };
                if !unseen.is_empty() {
                    let unseen = take(values.as_ref(), &UInt32Array::from(unseen), None)?;
                    self.theta.update_batch(&[unseen])?;
                }
                if views.len() + seen.len() > MAX_SEEN_VALUES {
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
                    self.theta.update_batch(std::slice::from_ref(values))?;
                } else if !changes.is_empty() {
                    let changes = take(values.as_ref(), &UInt32Array::from(changes), None)?;
                    self.theta.update_batch(&[changes])?;
                }
            }
            None => self.theta.update_batch(std::slice::from_ref(values))?,
        }
        if let Some(frequent) = &mut self.frequent {
            frequent.update_batch(std::slice::from_ref(values))?;
        }
        Ok(())
    }

    /// The memory the sketches hold, as estimated.
    pub fn size(&self) -> usize {
        self.theta.size()
            + self.frequent.as_ref().map_or(0, Accumulator::size)
            + self.seen.as_ref().map_or(0, Seen::size)
    }

    pub fn finish(mut self) -> Result<ColumnSketch> {
        let binary = |state: Vec<ScalarValue>| match state.into_iter().next() {
            Some(ScalarValue::Binary(Some(bytes))) => Ok(bytes),
            _ => exec_err!("{NAME}: a sketch state must be binary"),
        };
        Ok(ColumnSketch {
            theta: binary(self.theta.state()?)?,
            frequent: self
                .frequent
                .as_mut()
                .map(|frequent| frequent.state().and_then(binary))
                .transpose()?,
        })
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
    theta: &mut IcebergThetaSketchAccumulator,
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
                if seen.len() <= MAX_SEEN_VALUES {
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
    /// Adds the values that `other` sketched. Frequencies stay counted only if both counted them,
    /// with the same stride.
    pub fn merge(&mut self, other: &ColumnSketch) -> Result<()> {
        self.theta = union_sketches(
            [self.theta.as_slice(), other.theta.as_slice()],
            LG_NOM_ENTRIES,
            NAME,
        )?;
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
        Ok((
            uncompressed_sketch(&self.theta, NAME)?,
            estimate(&self.theta)? as i64,
        ))
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{Decimal128Array, Int32Array, Int64Array, StringViewArray};

    use super::*;

    fn sketch(values: std::ops::Range<i32>) -> ColumnSketch {
        let mut sketcher = ColumnSketcher::new(&DataType::Int32, Some(1)).unwrap();
        sketcher
            .update(&(Arc::new(Int32Array::from_iter_values(values)) as ArrayRef))
            .unwrap();
        sketcher.finish().unwrap()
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
