//! Reusable inputs to coordinator join pruning. Each probe tests its own files.
use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, AsArray, RecordBatch};
use datafusion::arrow::datatypes::{
    DataType, Date32Type, Decimal128Type, Int32Type, Int64Type, TimeUnit, TimestampMicrosecondType,
};
use datafusion::common::key_summary::{KeyKind, KeySummary};
use datafusion::common::{Result, ScalarValue};
use lakeserve_iceberg::utils::transform::{bucket_bytes, bucket_decimal, bucket_int, bucket_long};

/// The pruning set of one join key: the summary of the build side's non-null values, which the
/// bounds of units are tested against (the same summary a hash join's dynamic filter carries,
/// here with room for the exact set of up to [`KeySet::MAX_INTERVALS`] runs of keys), and the
/// values themselves, which buckets are found by.
#[derive(Debug)]
pub struct KeySet {
    data_type: DataType,
    summary: Arc<KeySummary>,
    /// The keys themselves, which buckets are found by; `None` for a build past the caps, whose
    /// keys only its summary holds.
    arrays: Option<Vec<ArrayRef>>,
}

impl KeySet {
    /// The most intervals of the summary: the exact set of a build of the most rows the pass
    /// evaluates.
    pub const MAX_INTERVALS: usize = 1 << 20;

    /// The set of the non-null values of `arrays`, all of `data_type`; `None` for types without
    /// a summary: floating point (NaN and signed zero), booleans, nested types.
    pub fn try_new(data_type: &DataType, arrays: &[ArrayRef]) -> Result<Option<Self>> {
        if arrays.iter().any(|array| array.data_type() != data_type) {
            return Ok(None);
        }
        let Some(summary) = KeySummary::try_new(arrays, Self::MAX_INTERVALS)? else {
            return Ok(None);
        };
        Ok(Some(Self {
            data_type: data_type.clone(),
            summary: Arc::new(summary),
            arrays: Some(arrays.to_vec()),
        }))
    }

    /// The set of a build whose keys only `summary` holds: it prunes by bounds, not buckets.
    pub fn of_summary(data_type: &DataType, summary: KeySummary) -> Self {
        Self {
            data_type: data_type.clone(),
            summary: Arc::new(summary),
            arrays: None,
        }
    }

    /// The summary of the keys.
    pub fn summary(&self) -> &Arc<KeySummary> {
        &self.summary
    }

    /// The number of distinct keys if the summary is exact, else of its intervals.
    pub fn key_count(&self) -> usize {
        self.summary
            .num_keys()
            .map_or(self.summary.num_intervals(), |keys| keys as usize)
    }

    /// Whether a key may lie within `[lo, hi]`, bounds of every value of a unit: true unless the
    /// bounds are known, compare with the keys, and hold no key.
    pub fn may_contain(&self, lo: &ScalarValue, hi: &ScalarValue) -> bool {
        self.summary.may_contain_scalars(lo, hi)
    }

    /// Whether the keys are integers or integer-backed, whose Parquet statistics are exact.
    pub fn integer_like(&self) -> bool {
        !matches!(self.summary.kind(), KeyKind::Bytes(_))
    }

    /// The buckets that hold a key, by an Iceberg bucket `function` into `count` buckets, if the
    /// pass knows the function for the keys' type.
    pub fn buckets(&self, function: &str, count: u32) -> Option<Vec<bool>> {
        let argument = function
            .strip_prefix("iceberg.bucket(")?
            .strip_suffix(')')?;
        // Bound the lookup table even when a table declares billions of buckets.
        if count == 0 || count > 1 << 16 {
            return None;
        }
        let arrays = self.arrays.as_ref()?;
        let mut bits = vec![false; count as usize];
        let mut set = |bucket: i32| {
            if let Some(bit) = usize::try_from(bucket).ok().and_then(|b| bits.get_mut(b)) {
                *bit = true;
            }
        };
        for array in arrays {
            match (argument, &self.data_type) {
                ("long", DataType::Int64) => array
                    .as_primitive::<Int64Type>()
                    .iter()
                    .flatten()
                    .for_each(|key| set(bucket_long(key, count))),
                ("timestamp" | "timestamptz", DataType::Timestamp(TimeUnit::Microsecond, _)) => {
                    array
                        .as_primitive::<TimestampMicrosecondType>()
                        .iter()
                        .flatten()
                        .for_each(|key| set(bucket_long(key, count)))
                }
                ("int", DataType::Int32) => array
                    .as_primitive::<Int32Type>()
                    .iter()
                    .flatten()
                    .for_each(|key| set(bucket_int(key, count))),
                ("date", DataType::Date32) => array
                    .as_primitive::<Date32Type>()
                    .iter()
                    .flatten()
                    .for_each(|key| set(bucket_int(key, count))),
                (decimal, DataType::Decimal128(_, _)) if decimal.starts_with("decimal") => array
                    .as_primitive::<Decimal128Type>()
                    .iter()
                    .flatten()
                    .for_each(|key| set(bucket_decimal(key, count))),
                ("string", DataType::Utf8) => array
                    .as_string::<i32>()
                    .iter()
                    .flatten()
                    .for_each(|key| set(bucket_bytes(key.as_bytes(), count))),
                ("string", DataType::LargeUtf8) => array
                    .as_string::<i64>()
                    .iter()
                    .flatten()
                    .for_each(|key| set(bucket_bytes(key.as_bytes(), count))),
                ("string", DataType::Utf8View) => array
                    .as_string_view()
                    .iter()
                    .flatten()
                    .for_each(|key| set(bucket_bytes(key.as_bytes(), count))),
                ("binary", DataType::Binary) => array
                    .as_binary::<i32>()
                    .iter()
                    .flatten()
                    .for_each(|key| set(bucket_bytes(key, count))),
                ("binary", DataType::LargeBinary) => array
                    .as_binary::<i64>()
                    .iter()
                    .flatten()
                    .for_each(|key| set(bucket_bytes(key, count))),
                ("binary", DataType::BinaryView) => array
                    .as_binary_view()
                    .iter()
                    .flatten()
                    .for_each(|key| set(bucket_bytes(key, count))),
                _ => return None,
            }
        }
        Some(bits)
    }
}

/// A complete build's pruning keys and, when retained, the compact batches the
/// coordinator would otherwise have to read again to put in the join plan.
#[derive(Debug)]
pub struct PruningBuild {
    pub sets: Vec<Option<Arc<KeySet>>>,
    pub batches: Option<Vec<RecordBatch>>,
    pub rows: usize,
    pub batch_bytes: usize,
}

impl PruningBuild {
    /// Charge both the batches and the key arrays, conservatively counting shared buffers twice.
    pub fn retained_bytes(&self) -> usize {
        let keys = self
            .sets
            .iter()
            .flatten()
            .map(|set| {
                let arrays = set.arrays.as_ref().map_or(0, |arrays| {
                    arrays.capacity() * size_of::<ArrayRef>()
                        + arrays
                            .iter()
                            .map(|a| a.get_array_memory_size())
                            .sum::<usize>()
                });
                size_of::<KeySet>() + set.summary.size() + arrays + 4 * size_of::<usize>()
            })
            .sum::<usize>();
        let batches = self.batches.as_ref().map_or(0, |b| {
            self.batch_bytes + b.capacity() * size_of::<RecordBatch>()
        });
        size_of::<Self>() + self.sets.capacity() * size_of::<Option<Arc<KeySet>>>() + keys + batches
    }
}
