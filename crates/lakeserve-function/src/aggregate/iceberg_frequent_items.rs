//! The frequent values of a column and their counts, as PostgreSQL's `ANALYZE` keeps a column's
//! most common values for the selectivity of equalities: a frequent items sketch of Apache
//! DataSketches (a Misra-Gries summary with deterministic error bounds) over each value's Iceberg
//! single-value serialization, the values that the theta sketches of Iceberg's statistics files
//! hash. As `ANALYZE` counts the values of a sample of the rows, the sketch counts every
//! `stride`-th value, its second argument: frequent values stand out of a sample of a million
//! values as they do of all of them, at a fraction of the cost.

use std::fmt::Debug;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, BinaryArray, UInt32Array};
use arrow::compute::take;
use arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::utils::format_state_name;
use datafusion::logical_expr::{Accumulator, AggregateUDFImpl, Signature, Volatility};
use datafusion::physical_expr::expressions::Literal;
use datafusion_common::{DataFusionError, Result, ScalarValue, exec_err};
use datasketches::codec::{SketchBytes, SketchSlice};
use datasketches::error::{Error, ErrorKind};
use datasketches::frequencies::{FrequentItemValue, FrequentItemsSketch};
use hashbrown::HashMap;

use super::iceberg_value::{for_each_single_value, supported};

const NAME: &str = "iceberg_frequent_items";

/// The size of the sketch's map: it tracks up to 192 values, and counts them exactly while the
/// column holds no more distinct values than that, and otherwise to within 3.5/256 of the
/// column's values.
const MAX_MAP_SIZE: usize = 256;

/// Values longer than this many bytes are not counted, as PostgreSQL's `ANALYZE` leaves values
/// wider than 1 KiB out of its statistics.
pub const MAX_VALUE_BYTES: usize = 1024;

/// A value's single-value serialization, as the sketch keeps it.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ValueBytes(pub Vec<u8>);

impl FrequentItemValue for ValueBytes {
    fn serialize_size(item: &Self) -> usize {
        size_of::<u32>() + item.0.len()
    }

    fn serialize_value(&self, bytes: &mut SketchBytes) {
        bytes.write_u32_le(self.0.len() as u32);
        bytes.write(&self.0);
    }

    fn deserialize_value(cursor: &mut SketchSlice<'_>) -> Result<Self, Error> {
        let length = cursor
            .read_u32_le()
            .map_err(|_| Error::new(ErrorKind::InvalidData, "missing value length"))?
            as usize;
        if length > cursor.remaining().len() {
            return Err(Error::new(ErrorKind::InvalidData, "truncated value"));
        }
        let mut value = vec![0; length];
        cursor
            .read_exact(&mut value)
            .map_err(|_| Error::new(ErrorKind::InvalidData, "truncated value"))?;
        Ok(Self(value))
    }
}

/// The sketch of `bytes`, as this function returns it.
pub fn decode(bytes: &[u8]) -> Result<FrequentItemsSketch<ValueBytes>> {
    FrequentItemsSketch::deserialize(bytes)
        .map_err(|error| DataFusionError::Execution(format!("invalid {NAME} sketch: {error}")))
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct IcebergFrequentItemsFunction {
    signature: Signature,
}

impl Default for IcebergFrequentItemsFunction {
    fn default() -> Self {
        Self::new()
    }
}

impl IcebergFrequentItemsFunction {
    pub fn new() -> Self {
        Self {
            signature: Signature::any(2, Volatility::Immutable),
        }
    }
}

impl AggregateUDFImpl for IcebergFrequentItemsFunction {
    fn name(&self) -> &str {
        NAME
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        match arg_types {
            [data_type, stride] if supported(data_type) && stride.is_integer() => {
                Ok(DataType::Binary)
            }
            [data_type, _] => exec_err!("{NAME} does not support input type {data_type}"),
            _ => exec_err!("{NAME} takes a column and a stride"),
        }
    }

    fn accumulator(&self, acc_args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let stride = acc_args
            .exprs
            .get(1)
            .and_then(|expr| expr.downcast_ref::<Literal>())
            .and_then(|stride| stride.value().cast_to(&DataType::UInt64).ok())
            .and_then(|stride| match stride {
                ScalarValue::UInt64(Some(stride)) if stride > 0 => Some(stride),
                _ => None,
            })
            .ok_or_else(|| {
                DataFusionError::Plan(format!("{NAME} takes a positive literal stride"))
            })?;
        Ok(Box::new(IcebergFrequentItemsAccumulator::new(stride)?))
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        Ok(vec![
            Field::new(
                format_state_name(args.name, "sketch"),
                DataType::Binary,
                true,
            )
            .into(),
        ])
    }
}

#[derive(Debug)]
pub(super) struct IcebergFrequentItemsAccumulator {
    sketch: FrequentItemsSketch<ValueBytes>,
    /// Every how many values one is counted.
    stride: u64,
    /// The values met since the last one counted.
    skipped: u64,
    scratch: Vec<u8>,
}

impl IcebergFrequentItemsAccumulator {
    pub(super) fn new(stride: u64) -> Result<Self> {
        Ok(Self {
            sketch: FrequentItemsSketch::new(MAX_MAP_SIZE)
                .map_err(|error| DataFusionError::Internal(format!("{NAME}: {error}")))?,
            stride,
            // The first value is counted.
            skipped: stride - 1,
            scratch: Vec::with_capacity(16),
        })
    }

    pub(super) fn counts_all(&self) -> bool {
        self.stride == 1
    }

    /// Reduce an exact histogram to at most k counters before copying any keys.
    /// This is the mergeable Misra-Gries reduction (Anderson et al., section
    /// 3.1, <https://arxiv.org/abs/1705.07001>). Subtract the (k+1)st largest
    /// weight t, saturating at zero. No key loses more than t and at least
    /// (k+1)*t weight is removed. Thus t bounds the error, even for discarded
    /// keys. Offsets add when sketches merge.
    pub(super) fn add_counts<K: Into<Vec<u8>>>(&mut self, counts: HashMap<K, u64>) -> Result<()> {
        let capacity = self.sketch.maximum_map_capacity();
        let threshold = if counts.len() > capacity {
            let mut weights: Vec<_> = counts.values().copied().collect();
            *weights.select_nth_unstable_by(capacity, |a, b| b.cmp(a)).1
        } else {
            0
        };
        let mut removed = 0;
        for (key, count) in counts {
            removed += count.min(threshold);
            if count > threshold {
                self.sketch
                    .update_with_count(ValueBytes(key.into()), count - threshold);
            }
        }
        if removed > 0 {
            self.merge_purged(removed, threshold)?;
        }
        Ok(())
    }

    fn merge_purged(&mut self, removed: u64, threshold: u64) -> Result<()> {
        // DataSketches exposes offsets through merge, not through update.
        // A fully purged sketch is a nonempty v1 preamble with zero active
        // items, the removed weight and its error (Java PreambleUtil).
        // Read it with the same checked decoder used for writer states.
        let mut bytes = [0; 32];
        // Header words, version, frequency family, max and current lg map size.
        bytes[..5].copy_from_slice(&[
            4,
            1,
            10,
            self.sketch.lg_max_map_size(),
            self.sketch.lg_cur_map_size(),
        ]);
        bytes[16..24].copy_from_slice(&removed.to_le_bytes());
        bytes[24..].copy_from_slice(&threshold.to_le_bytes());
        self.sketch.merge(&decode(&bytes)?);
        Ok(())
    }

    /// The values of `values` that the sketch counts: every `stride`-th non-null value, counting
    /// on from the values of earlier batches. Only those are serialized.
    fn sample(&mut self, values: &ArrayRef) -> Result<ArrayRef> {
        let present = (values.len() - values.null_count()) as u64;
        if self.stride == 1 {
            return Ok(Arc::clone(values));
        }
        // The first value counted is the one that makes `stride` values since the last.
        let first = self.stride - 1 - self.skipped;
        self.skipped = (self.skipped + present) % self.stride;
        if first >= present {
            return Ok(values.slice(0, 0));
        }
        let wanted = (first..present).step_by(self.stride as usize);
        let indices: UInt32Array = match values.nulls() {
            None => wanted.map(|index| index as u32).collect(),
            Some(nulls) => {
                let mut wanted = wanted.peekable();
                nulls
                    .valid_indices()
                    .enumerate()
                    .filter_map(|(nth, index)| {
                        (wanted.next_if_eq(&(nth as u64)).is_some()).then_some(index as u32)
                    })
                    .collect()
            }
        };
        Ok(take(values.as_ref(), &indices, None)?)
    }
}

impl Accumulator for IcebergFrequentItemsAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let values = self.sample(&values[0])?;
        // Counting a batch's values first spares the sketch an owned value per row.
        let mut counts: HashMap<Box<[u8]>, u64> = HashMap::default();
        let mut scratch = std::mem::take(&mut self.scratch);
        let result = for_each_single_value(&values, &mut scratch, |bytes| {
            if bytes.len() > MAX_VALUE_BYTES {
                return;
            }
            match counts.get_mut(bytes) {
                Some(count) => *count += 1,
                None => {
                    counts.insert(bytes.into(), 1);
                }
            }
        });
        self.scratch = scratch;
        result.map_err(|error| DataFusionError::Execution(format!("{NAME}: {error}")))?;
        self.add_counts(counts)
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        Ok(ScalarValue::Binary(Some(self.sketch.serialize())))
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self) + self.sketch.estimated_size() + self.scratch.capacity()
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![self.evaluate()?])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        if matches!(states[0].data_type(), DataType::Null) {
            return Ok(());
        }
        let states = states[0]
            .as_any()
            .downcast_ref::<BinaryArray>()
            .ok_or_else(|| DataFusionError::Internal(format!("{NAME} state must be binary")))?;
        for state in states.iter().flatten() {
            self.sketch.merge(&decode(state)?);
        }
        Ok(())
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{Int32Array, StringArray};
    use datasketches::frequencies::ErrorType;

    use super::*;

    fn sketch(batches: &[ArrayRef]) -> FrequentItemsSketch<ValueBytes> {
        let mut accumulator = IcebergFrequentItemsAccumulator::new(1).unwrap();
        for batch in batches {
            accumulator.update_batch(&[Arc::clone(batch)]).unwrap();
        }
        let ScalarValue::Binary(Some(bytes)) = accumulator.evaluate().unwrap() else {
            unreachable!("the sketch is binary");
        };
        decode(&bytes).unwrap()
    }

    #[test]
    fn bulk_purge_matches_a_real_datasketches_purge() {
        // One more equally weighted key than fits removes every counter.
        let mut direct = FrequentItemsSketch::new(MAX_MAP_SIZE).unwrap();
        let mut counts = HashMap::new();
        for i in 0..=direct.maximum_map_capacity() {
            counts.insert(i.to_le_bytes(), 17);
            direct.update_with_count(ValueBytes(i.to_le_bytes().to_vec()), 17);
        }
        let mut accumulator = IcebergFrequentItemsAccumulator::new(1).unwrap();
        accumulator.add_counts(counts).unwrap();
        let purged = decode(&accumulator.sketch.serialize()).unwrap();
        assert_eq!(purged.num_active_items(), 0);
        assert_eq!(purged.total_weight(), direct.total_weight());
        assert_eq!(purged.maximum_error(), direct.maximum_error());
        assert_eq!(purged.maximum_error(), 17);
    }

    #[test]
    fn counts_values_exactly_below_the_map_capacity() {
        let flags: ArrayRef = Arc::new(StringArray::from(vec![
            Some("R"),
            Some("A"),
            None,
            Some("R"),
            Some(""),
        ]));
        let sketch = sketch(&[Arc::clone(&flags), flags]);
        assert_eq!(sketch.estimate(&ValueBytes(b"R".to_vec())), 4);
        assert_eq!(sketch.estimate(&ValueBytes(b"A".to_vec())), 2);
        // Empty strings are values; nulls are not.
        assert_eq!(sketch.estimate(&ValueBytes(vec![])), 2);
        assert_eq!(sketch.total_weight(), 8);
        assert_eq!(sketch.maximum_error(), 0);
    }

    #[test]
    fn counts_every_stride_th_non_null_value() {
        let mut accumulator = IcebergFrequentItemsAccumulator::new(2).unwrap();
        let values: ArrayRef = Arc::new(Int32Array::from(vec![
            Some(0),
            None,
            Some(1),
            None,
            Some(2),
            Some(3),
        ]));
        accumulator.update_batch(&[values]).unwrap();
        // The 1st and 3rd of the values 0, 1, 2, 3.
        assert_eq!(accumulator.sketch.total_weight(), 2);
        assert_eq!(
            accumulator
                .sketch
                .estimate(&ValueBytes(2_i32.to_le_bytes().to_vec())),
            1
        );
    }

    #[test]
    fn counts_every_stride_th_value() {
        let mut accumulator = IcebergFrequentItemsAccumulator::new(3).unwrap();
        for _ in 0..2 {
            let values: ArrayRef = Arc::new(Int32Array::from_iter_values(0..10));
            accumulator.update_batch(&[values]).unwrap();
        }
        // The 1st, 4th, 7th... of 0..10 twice over: 0, 3, 6, 9, 2, 5, 8.
        assert_eq!(accumulator.sketch.total_weight(), 7);
        assert_eq!(
            accumulator
                .sketch
                .estimate(&ValueBytes(9_i32.to_le_bytes().to_vec())),
            1
        );
    }

    #[test]
    fn keeps_heavy_hitters_of_many_values_and_merges_partial_sketches() {
        let partial = |offset: i32| {
            let mut accumulator = IcebergFrequentItemsAccumulator::new(1).unwrap();
            // A tenth of the rows are 7; the rest are distinct.
            let values: ArrayRef = Arc::new(Int32Array::from_iter_values(
                (0..10_000).map(|i| if i % 10 == 0 { 7 } else { offset + i }),
            ));
            accumulator.update_batch(&[values]).unwrap();
            accumulator.state().unwrap().remove(0).to_array().unwrap()
        };
        let mut total = IcebergFrequentItemsAccumulator::new(1).unwrap();
        total.merge_batch(&[partial(100_000)]).unwrap();
        total.merge_batch(&[partial(200_000)]).unwrap();
        let rows = total.sketch.frequent_items(ErrorType::NoFalsePositives);
        let seven = ValueBytes(7_i32.to_le_bytes().to_vec());
        let row = rows.iter().find(|row| row.item() == &seven).unwrap();
        assert!(row.lower_bound() <= 2000 && 2000 <= row.upper_bound());
        assert_eq!(total.sketch.total_weight(), 20_000);
    }
}
