use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, BinaryArray, ListArray, UInt64Array};
use arrow::compute::take_arrays;
use arrow::datatypes::{DataType, Field, FieldRef, Float64Type};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::utils::format_state_name;
use datafusion::logical_expr::{Accumulator, AggregateUDFImpl, Signature, Volatility};
use datafusion_common::cast::{as_binary_array, as_list_array};
use datafusion_common::{Result, ScalarValue, exec_err};
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};

use crate::range_keys::range_keys;

/// How many keys an accumulator samples for each partition. Spark samples 100 for each, and three
/// times as many from each of its inputs, in case they differ in size.
const SAMPLES_PER_PARTITION: usize = 300;

/// `range_bounds(partitions, orders, key, ...)`: the upper bounds of all but the last of as many
/// ranges of the keys with about as many rows each, found from a sample of the rows. The bounds are
/// the bytes of [`crate::range_keys`]. There are fewer if the keys have fewer values.
///
/// The ranges are those of Spark's `RangePartitioner`.
/// <https://github.com/apache/spark/blob/v4.1.1/core/src/main/scala/org/apache/spark/Partitioner.scala>
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct RangeBounds {
    signature: Signature,
}

impl Default for RangeBounds {
    fn default() -> Self {
        Self::new()
    }
}

impl RangeBounds {
    pub fn new() -> Self {
        Self {
            signature: Signature::variadic_any(Volatility::Immutable),
        }
    }
}

fn list_of(data_type: DataType) -> DataType {
    DataType::List(Arc::new(Field::new_list_field(data_type, true)))
}

impl AggregateUDFImpl for RangeBounds {
    fn name(&self) -> &str {
        "range_bounds"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(list_of(DataType::Binary))
    }

    fn is_nullable(&self) -> bool {
        false
    }

    fn accumulator(&self, _args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        Ok(Box::new(RangeBoundsAccumulator::default()))
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        let field = |name, data_type| {
            let name = format_state_name(args.name, name);
            Arc::new(Field::new(name, data_type, true))
        };
        Ok(vec![
            field("partitions", DataType::UInt64),
            field("keys", list_of(DataType::Binary)),
            field("weights", list_of(DataType::Float64)),
        ])
    }
}

#[derive(Debug, Default)]
struct RangeBoundsAccumulator {
    /// How many ranges there are to be, once a row has said it.
    partitions: usize,
    /// How many rows were seen.
    rows: u64,
    /// The keys of some of the rows, each row being as likely to be among them.
    sample: Vec<Box<[u8]>>,
    /// The samples of other accumulators, and how many rows each key stands for.
    merged: Vec<(Box<[u8]>, f64)>,
}

impl RangeBoundsAccumulator {
    /// The keys of both samples, and how many rows each stands for.
    fn weighted(&self) -> impl Iterator<Item = (&[u8], f64)> {
        let weight = self.rows as f64 / self.sample.len().max(1) as f64;
        let sample = self.sample.iter().map(move |key| (key.as_ref(), weight));
        let merged = self
            .merged
            .iter()
            .map(|(key, weight)| (key.as_ref(), *weight));
        sample.chain(merged)
    }

    fn bounds(&self) -> Vec<&[u8]> {
        let mut keys: Vec<_> = self.weighted().collect();
        keys.sort_unstable_by_key(|(key, _)| *key);
        let total: f64 = keys.iter().map(|(_, weight)| weight).sum();
        let step = total / self.partitions.max(1) as f64;
        let mut target = step;
        let mut passed = 0.0;
        let mut bounds: Vec<&[u8]> = vec![];
        for (key, weight) in keys {
            if bounds.len() + 1 >= self.partitions {
                break;
            }
            passed += weight;
            if passed >= target && bounds.last().is_none_or(|last| *last < key) {
                bounds.push(key);
                target += step;
            }
        }
        bounds
    }
}

impl Accumulator for RangeBoundsAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let [partitions, orders, keys @ ..] = values else {
            return exec_err!("range_bounds takes a number of partitions, sort orders and keys");
        };
        let rows = partitions.len();
        if rows == 0 {
            return Ok(());
        }
        let count = ScalarValue::try_from_array(partitions, 0)?;
        let ScalarValue::UInt64(Some(count)) = count.cast_to(&DataType::UInt64)? else {
            return exec_err!("range_bounds takes a number of partitions");
        };
        self.partitions = usize::try_from(count).unwrap_or(usize::MAX);
        let size = self.partitions.saturating_mul(SAMPLES_PER_PARTITION);
        // The same rows give the same bounds. The places that later rows take in a full sample are
        // those of the algorithm R.
        let mut random = StdRng::seed_from_u64(self.rows);
        let mut rows_taken = vec![];
        let mut places = vec![];
        for row in 0..rows {
            let seen = self.rows + row as u64;
            let place = match usize::try_from(seen) {
                Ok(seen) if seen < size => seen,
                _ => match usize::try_from(random.random_range(0..=seen)) {
                    Ok(place) if place < size => place,
                    _ => continue,
                },
            };
            rows_taken.push(row as u64);
            places.push(place);
        }
        self.rows += rows as u64;
        if rows_taken.is_empty() {
            return Ok(());
        }
        let keys = take_arrays(keys, &UInt64Array::from(rows_taken), None)?;
        let keys = range_keys(&ScalarValue::try_from_array(orders, 0)?, &keys)?;
        for (place, key) in places.into_iter().zip(keys.iter().flatten()) {
            match self.sample.get_mut(place) {
                Some(old) => *old = key.into(),
                None => self.sample.push(key.into()),
            }
        }
        Ok(())
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let [partitions, keys, weights] = states else {
            return exec_err!("the state of range_bounds has three columns");
        };
        let partitions = partitions.as_primitive::<arrow::datatypes::UInt64Type>();
        let (keys, weights) = (as_list_array(keys)?, as_list_array(weights)?);
        for row in 0..partitions.len() {
            if keys.is_null(row) {
                continue;
            }
            let count = usize::try_from(partitions.value(row)).unwrap_or(usize::MAX);
            self.partitions = self.partitions.max(count);
            let (keys, weights) = (keys.value(row), weights.value(row));
            let keys = as_binary_array(&keys)?.iter().flatten();
            let weights = weights.as_primitive::<Float64Type>().values();
            let sample = keys.zip(weights).map(|(key, weight)| (key.into(), *weight));
            self.merged.extend(sample);
        }
        Ok(())
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let (keys, weights): (Vec<_>, Vec<_>) = self.weighted().unzip();
        let weights = weights.into_iter().map(Some);
        let weights = ListArray::from_iter_primitive::<Float64Type, _, _>([Some(weights)]);
        Ok(vec![
            ScalarValue::UInt64(Some(self.partitions as u64)),
            list_scalar(keys),
            ScalarValue::List(Arc::new(weights)),
        ])
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        Ok(list_scalar(self.bounds()))
    }

    fn size(&self) -> usize {
        let sample = self.sample.capacity() * size_of::<Box<[u8]>>();
        let merged = self.merged.capacity() * size_of::<(Box<[u8]>, f64)>();
        let keys: usize = self.weighted().map(|(key, _)| key.len()).sum();
        size_of_val(self) + sample + merged + keys
    }
}

fn list_scalar(keys: Vec<&[u8]>) -> ScalarValue {
    let keys = Arc::new(BinaryArray::from_vec(keys));
    let offsets = arrow::buffer::OffsetBuffer::from_lengths([keys.len()]);
    let item = Arc::new(Field::new_list_field(DataType::Binary, true));
    ScalarValue::List(Arc::new(ListArray::new(item, offsets, keys, None)))
}

#[cfg(test)]
mod tests {
    use arrow::array::{Int32Array, StringArray};

    use super::*;

    fn accumulated(partitions: i32, keys: Vec<Option<i32>>) -> Result<RangeBoundsAccumulator> {
        let rows = keys.len();
        let mut accumulator = RangeBoundsAccumulator::default();
        accumulator.update_batch(&[
            Arc::new(Int32Array::from(vec![partitions; rows])),
            Arc::new(StringArray::from(vec!["af"; rows])),
            Arc::new(Int32Array::from(keys)),
        ])?;
        Ok(accumulator)
    }

    fn bounds_of(keys: Vec<Option<i32>>) -> Result<Vec<Vec<u8>>> {
        let keys: ArrayRef = Arc::new(Int32Array::from(keys));
        let keys = range_keys(&ScalarValue::from("af"), &[keys])?;
        Ok(keys.iter().flatten().map(<[u8]>::to_vec).collect())
    }

    #[test]
    fn ranges_have_as_many_rows() -> Result<()> {
        for (partitions, keys, expected) in [
            (2, (0..6).map(Some).collect(), vec![Some(2)]),
            (
                3,
                vec![Some(3), None, Some(1), Some(2)],
                vec![Some(1), Some(2)],
            ),
            (5, vec![Some(1), Some(2), Some(1)], vec![Some(1), Some(2)]),
            (1, vec![Some(1), Some(2)], vec![]),
            (4, vec![], vec![]),
        ] {
            let accumulator = accumulated(partitions, keys)?;
            assert_eq!(accumulator.bounds(), bounds_of(expected)?);
        }
        Ok(())
    }

    /// An accumulator with many rows counts for more than one with few, though their samples are
    /// as large.
    #[test]
    fn samples_are_weighted_as_they_are_merged() -> Result<()> {
        let mut many = accumulated(2, (0..90_000).map(|x| Some(x % 1000)).collect())?;
        let mut few = accumulated(2, (0..1000).map(|x| Some(1000 + x)).collect())?;
        assert_eq!(many.sample.len(), 2 * SAMPLES_PER_PARTITION);
        let mut merged = RangeBoundsAccumulator::default();
        for state in [many.state()?, few.state()?] {
            let state = state.iter().map(ScalarValue::to_array);
            merged.merge_batch(&state.collect::<Result<Vec<_>>>()?)?;
        }
        let bounds = merged.bounds();
        assert_eq!(bounds.len(), 1);
        let around = bounds_of(vec![Some(430), Some(580)])?;
        assert!(around[0].as_slice() < bounds[0] && bounds[0] < around[1].as_slice());
        Ok(())
    }
}
