//! Reusable inputs to coordinator join pruning. Each probe tests its own files.
use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, AsArray, RecordBatch};
use datafusion::arrow::datatypes::{
    DataType, Date32Type, Decimal128Type, Int32Type, Int64Type, TimeUnit, TimestampMicrosecondType,
};
use datafusion::common::key_summary::{KeyKind, KeySummary};
use datafusion::common::{Result, ScalarValue};
use datafusion_spark::function::hash::murmur3::spark_compatible_murmur3_hash;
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
    /// Maximum size of a bucket lookup, regardless of the partition specification.
    const MAX_BUCKETS: u32 = 1 << 16;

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
        if count == 0 || count > Self::MAX_BUCKETS {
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
                (decimal, DataType::Decimal128(_, scale)) if decimal_matches(decimal, *scale) => {
                    array
                        .as_primitive::<Decimal128Type>()
                        .iter()
                        .flatten()
                        .for_each(|key| set(bucket_decimal(key, count)))
                }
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

    /// Hash at most `count` distinct values from the complete build. A key seen
    /// only in the last row is included. Colliding keys set the same bit.
    pub fn buckets_from_summary(&self, function: &str, count: u32) -> Option<Vec<bool>> {
        if count == 0 || count > Self::MAX_BUCKETS {
            return None;
        }
        let keys = self.summary.exact_integer_keys(count as usize)?;
        let argument = function
            .strip_prefix("iceberg.bucket(")?
            .strip_suffix(')')?;
        // Match the transform once per layout, including the decimal scale.
        match (argument, &self.data_type) {
            ("long", DataType::Int64)
            | ("timestamp" | "timestamptz", DataType::Timestamp(TimeUnit::Microsecond, _)) => {
                hash_keys(keys, count, |key| {
                    Some(integer_bucket(i64::try_from(key).ok()?, count))
                })
            }
            ("int", DataType::Int32) | ("date", DataType::Date32) => {
                hash_keys(keys, count, |key| {
                    Some(integer_bucket(i32::try_from(key).ok()?.into(), count))
                })
            }
            (decimal, DataType::Decimal128(_, scale)) if decimal_matches(decimal, *scale) => {
                hash_keys(keys, count, |key| Some(bucket_decimal(key, count)))
            }
            _ => None,
        }
    }
}

/// Iceberg hashes integers as eight little-endian bytes, sign extending
/// 32-bit values. With seed zero and two full words the inlined Spark hash
/// matches Murmur3 exactly. Its handling of partial words differs, so this
/// shortcut must never be used for decimals or variable-length keys.
fn integer_bucket(key: i64, count: u32) -> i32 {
    let hash = spark_compatible_murmur3_hash(key.to_le_bytes(), 0);
    ((hash & i32::MAX as u32) % count) as i32
}

fn hash_keys(
    keys: impl Iterator<Item = i128>,
    count: u32,
    bucket: impl Fn(i128) -> Option<i32>,
) -> Option<Vec<bool>> {
    let mut bits = vec![false; count as usize];
    for key in keys {
        bits[bucket(key)? as usize] = true;
    }
    Some(bits)
}

/// Decimal partition values are hashed unscaled. A change of precision
/// preserves their representation, but a change of scale does not.
fn decimal_matches(argument: &str, scale: i8) -> bool {
    let Some((precision, stored)) = argument
        .strip_prefix("decimal(")
        .and_then(|s| s.strip_suffix(')'))
        .and_then(|s| s.split_once(','))
    else {
        return false;
    };
    precision
        .parse::<u8>()
        .is_ok_and(|p| (1..=38).contains(&p) && (0..=p as i8).contains(&scale))
        && stored.parse::<i8>() == Ok(scale)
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn integer_buckets_match_iceberg() {
        let mut state = 17_u64;
        let signed = [
            i64::MIN,
            i64::MAX,
            i32::MIN as i64,
            i32::MAX as i64,
            -1,
            0,
            1,
        ];
        for key in signed.into_iter().chain((0..10_000).map(|_| {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
            state as i64
        })) {
            for count in [1, 3, 32, 127, 4096, 65_535, KeySet::MAX_BUCKETS] {
                assert_eq!(integer_bucket(key, count), bucket_long(key, count));
                let short = key as i32;
                assert_eq!(
                    integer_bucket(short.into(), count),
                    bucket_int(short, count)
                );
            }
        }
    }
}
