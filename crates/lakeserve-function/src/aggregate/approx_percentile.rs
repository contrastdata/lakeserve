//! Spark's `approx_percentile` (`percentile_approx`). The answer is a value of the input's type
//! (or an array of them for an array of percentages), and for groups of up to `1 / (2 * relative
//! error)` values it is Spark's exactly, the value of rank `ceil(p * n)`. Larger groups summarize
//! their values in a t-digest, as most engines do (counting the values exactly while they have
//! few distinct ones, where a digest would blur neighbouring values together), or, with
//! `spark.lakeserve.sql.exactSparkCompatibility`, in Spark's Greenwald-Khanna `QuantileSummaries`
//! with Spark's buffer sizes, compression and merging, whose answers match Spark's where Spark's
//! are exact and stay within its error bound elsewhere.
//! <https://github.com/apache/spark/blob/v4.1.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/util/QuantileSummaries.scala>
//! <https://github.com/apache/spark/blob/v4.1.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/aggregate/ApproximatePercentile.scala>

use std::collections::HashMap;
use std::hash::{BuildHasherDefault, Hasher};
use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BinaryBuilder, BooleanArray, Float64Array, ListArray, PrimitiveArray,
};
use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{
    DataType, Date32Type, Decimal128Type, Decimal256Type, DecimalType, Field, FieldRef,
    Float64Type, Int8Type, Int16Type, Int32Type, Int64Type, IntervalUnit, IntervalYearMonthType,
};
use datafusion_common::utils::proxy::VecAllocExt;
use datafusion_common::{
    Result, ScalarValue, exec_datafusion_err, exec_err, internal_datafusion_err, internal_err,
    plan_err,
};
use datafusion_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, EmitTo, GroupsAccumulator, Signature, Volatility,
};
use datafusion_functions_aggregate_common::tdigest::{Centroid, TDigest};
use ordered_float::OrderedFloat;

use crate::scalar::spark_string_to_decimal::decimal_from_f64;

/// Spark's default `accuracy`, the inverse of the relative error.
pub const DEFAULT_ACCURACY: i64 = 10_000;
/// The number of samples beyond which a summary is compressed.
const COMPRESS_THRESHOLD: usize = 10_000;
/// The number of values buffered before they are inserted into the samples.
const HEAD_SIZE: usize = 50_000;

#[derive(Debug, Clone, Copy, PartialEq)]
struct Stats {
    value: f64,
    /// The minimum rank of this sample minus that of the previous one.
    g: i64,
    /// The maximum rank of this sample minus its minimum rank.
    delta: i64,
}

/// Spark's `QuantileSummaries`.
#[derive(Debug, Clone)]
struct QuantileSummaries {
    relative_error: f64,
    sampled: Vec<Stats>,
    /// The number of values in `sampled`.
    count: i64,
    head: Vec<f64>,
}

impl QuantileSummaries {
    fn new(relative_error: f64) -> Self {
        Self {
            relative_error,
            sampled: vec![],
            count: 0,
            head: vec![],
        }
    }

    fn insert(&mut self, value: f64) {
        self.head.push(value);
        if self.head.len() >= HEAD_SIZE {
            self.insert_head();
            if self.sampled.len() >= COMPRESS_THRESHOLD {
                self.compress();
            }
        }
    }

    fn insert_head(&mut self) {
        if self.head.is_empty() {
            return;
        }
        let mut sorted = std::mem::take(&mut self.head);
        sorted.sort_unstable_by(f64::total_cmp_java);
        let mut samples = Vec::with_capacity(self.sampled.len() + sorted.len());
        let mut sample_index = 0;
        let mut count = self.count;
        for (i, &value) in sorted.iter().enumerate() {
            while sample_index < self.sampled.len() && self.sampled[sample_index].value <= value {
                samples.push(self.sampled[sample_index]);
                sample_index += 1;
            }
            count += 1;
            let delta = if samples.is_empty()
                || (sample_index == self.sampled.len() && i == sorted.len() - 1)
            {
                0
            } else {
                (2.0 * self.relative_error * count as f64).floor() as i64
            };
            samples.push(Stats { value, g: 1, delta });
        }
        samples.extend_from_slice(&self.sampled[sample_index..]);
        self.sampled = samples;
        self.count = count;
    }

    fn compress(&mut self) {
        self.insert_head();
        let threshold = 2.0 * self.relative_error * self.count as f64;
        self.sampled = compress_samples(&self.sampled, threshold);
    }

    fn merge(&mut self, other: &QuantileSummaries) {
        if other.count == 0 {
            return;
        }
        if self.count == 0 {
            self.relative_error = other.relative_error;
            self.sampled = other.sampled.clone();
            self.count = other.count;
            return;
        }
        // Samples of one side that fall between samples of the other are as uncertain as the
        // other side's largest gap.
        let self_delta = (2.0 * other.relative_error * other.count as f64).floor() as i64;
        let other_delta = (2.0 * self.relative_error * self.count as f64).floor() as i64;
        let mut merged = Vec::with_capacity(self.sampled.len() + other.sampled.len());
        let (mut i, mut j) = (0, 0);
        while i < self.sampled.len() && j < other.sampled.len() {
            let (a, b) = (self.sampled[i], other.sampled[j]);
            let (mut next, extra) = if a.value < b.value {
                i += 1;
                (a, if j > 0 { self_delta } else { 0 })
            } else {
                j += 1;
                (b, if i > 0 { other_delta } else { 0 })
            };
            next.delta += extra;
            merged.push(next);
        }
        merged.extend_from_slice(&self.sampled[i..]);
        merged.extend_from_slice(&other.sampled[j..]);
        self.relative_error = self.relative_error.max(other.relative_error);
        self.count += other.count;
        let threshold = 2.0 * self.relative_error * self.count as f64;
        self.sampled = compress_samples(&merged, threshold);
    }

    /// The approximate percentiles of a compressed summary with values, in the order given.
    fn query(&self, percentiles: &[f64]) -> Vec<f64> {
        let target_error = (self
            .sampled
            .iter()
            .map(|s| s.delta + s.g)
            .max()
            .unwrap_or(i64::MIN)
            / 2) as f64;
        let mut order: Vec<usize> = (0..percentiles.len()).collect();
        order.sort_by(|a, b| percentiles[*a].total_cmp_java(&percentiles[*b]));
        let mut results = vec![0.0; percentiles.len()];
        let (mut index, mut min_rank) = (0, self.sampled[0].g);
        let last = self.sampled.len() - 1;
        for i in order {
            let percentile = percentiles[i];
            results[i] = if percentile <= self.relative_error {
                self.sampled[0].value
            } else if percentile >= 1.0 - self.relative_error {
                self.sampled[last].value
            } else {
                let rank = (percentile * self.count as f64).ceil() as i64;
                let mut found = None;
                let mut j = index;
                let mut rank_at = min_rank;
                while j < last {
                    let sample = self.sampled[j];
                    let max_rank = rank_at + sample.delta;
                    if (max_rank as f64) - target_error <= rank as f64
                        && rank as f64 <= rank_at as f64 + target_error
                    {
                        found = Some((j, rank_at, sample.value));
                        break;
                    }
                    j += 1;
                    rank_at += self.sampled[j].g;
                }
                let (j, rank_at, value) = found.unwrap_or((last, 0, self.sampled[last].value));
                index = j;
                min_rank = rank_at;
                value
            };
        }
        results
    }

    fn to_bytes(&self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(16 + self.sampled.len() * 24);
        bytes.extend_from_slice(&self.relative_error.to_le_bytes());
        bytes.extend_from_slice(&self.count.to_le_bytes());
        for s in &self.sampled {
            bytes.extend_from_slice(&s.value.to_le_bytes());
            bytes.extend_from_slice(&s.g.to_le_bytes());
            bytes.extend_from_slice(&s.delta.to_le_bytes());
        }
        bytes
    }

    fn from_bytes(bytes: &[u8]) -> Result<Self> {
        let word = |i: usize| -> Result<[u8; 8]> {
            bytes
                .get(i * 8..i * 8 + 8)
                .and_then(|b| b.try_into().ok())
                .ok_or_else(|| internal_datafusion_err!("truncated quantile summary"))
        };
        if bytes.len() < 16 || !(bytes.len() - 16).is_multiple_of(24) {
            return exec_err!("invalid quantile summary of {} bytes", bytes.len());
        }
        let samples = (bytes.len() - 16) / 24;
        let mut sampled = Vec::with_capacity(samples);
        for k in 0..samples {
            let base = 2 + 3 * k;
            sampled.push(Stats {
                value: f64::from_le_bytes(word(base)?),
                g: i64::from_le_bytes(word(base + 1)?),
                delta: i64::from_le_bytes(word(base + 2)?),
            });
        }
        Ok(Self {
            relative_error: f64::from_le_bytes(word(0)?),
            count: i64::from_le_bytes(word(1)?),
            sampled,
            head: vec![],
        })
    }
}

/// Spark's `compressImmut`: from the largest sample down, merges a sample into the next larger
/// one while their combined uncertainty stays below `threshold`, keeping the smallest and largest.
fn compress_samples(samples: &[Stats], threshold: f64) -> Vec<Stats> {
    let Some(&last) = samples.last() else {
        return vec![];
    };
    let mut reversed = vec![];
    let mut head = last;
    let inner = samples
        .get(1..samples.len().saturating_sub(1))
        .unwrap_or_default();
    for &sample in inner.iter().rev() {
        if ((sample.g + head.g + head.delta) as f64) < threshold {
            head.g += sample.g;
        } else {
            reversed.push(head);
            head = sample;
        }
    }
    reversed.push(head);
    let first = samples[0];
    if first.value <= head.value && samples.len() > 1 {
        reversed.push(first);
    }
    reversed.reverse();
    reversed
}

/// Java's `Double.compare`: -0.0 below 0.0 and NaN above everything, as Scala sorts doubles.
trait JavaDoubleOrder {
    fn total_cmp_java(&self, other: &Self) -> std::cmp::Ordering;
}

impl JavaDoubleOrder for f64 {
    fn total_cmp_java(&self, other: &Self) -> std::cmp::Ordering {
        match (self.is_nan(), other.is_nan()) {
            (true, true) => std::cmp::Ordering::Equal,
            (true, false) => std::cmp::Ordering::Greater,
            (false, true) => std::cmp::Ordering::Less,
            (false, false) => self.total_cmp(other),
        }
    }
}

/// How `approx_percentile` summarizes the values of a group with more of them than it keeps.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PercentileAlgorithm {
    /// A t-digest, as DataFusion, DuckDB and Trino compute approximate percentiles: faster, and
    /// within a comparable error, but not always Spark's value.
    TDigest,
    /// Spark's `QuantileSummaries`, for answers that are Spark's exactly.
    Spark,
}

/// The constant arguments of `approx_percentile`: the percentages, whether they came as an array,
/// and the accuracy. The planner evaluates them, as Spark requires them to be constant, so that
/// the aggregate reads only the values.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct PercentileSpec {
    percentages: Vec<OrderedFloat<f64>>,
    is_array: bool,
    accuracy: i64,
}

impl PercentileSpec {
    pub fn new(percentages: Vec<f64>, is_array: bool, accuracy: i64) -> Self {
        Self {
            percentages: percentages.into_iter().map(OrderedFloat).collect(),
            is_array,
            accuracy,
        }
    }

    pub fn percentages(&self) -> Vec<f64> {
        self.percentages.iter().map(|p| p.0).collect()
    }

    pub fn is_array(&self) -> bool {
        self.is_array
    }

    pub fn accuracy(&self) -> i64 {
        self.accuracy
    }

    /// The spec of the `percentage` and `accuracy` literals, checked as Spark checks them.
    pub fn try_new(percentage: &ScalarValue, accuracy: Option<&ScalarValue>) -> Result<Self> {
        let (percentages, is_array) = percentages(percentage)?;
        Ok(Self {
            percentages: percentages.into_iter().map(OrderedFloat).collect(),
            is_array,
            accuracy: self::accuracy(accuracy)?,
        })
    }
}

pub fn approx_percentile_udaf(
    algorithm: PercentileAlgorithm,
    spec: PercentileSpec,
) -> Arc<AggregateUDF> {
    Arc::new(AggregateUDF::from(SparkApproxPercentile::new(
        algorithm, spec,
    )))
}

/// `approx_percentile(value)` of a [`PercentileSpec`], with Spark's result types and, for groups
/// of up to `1 / (2 * relative error)` values (5,000 by default), Spark's exact answers.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkApproxPercentile {
    signature: Signature,
    algorithm: PercentileAlgorithm,
    spec: PercentileSpec,
}

impl SparkApproxPercentile {
    pub fn new(algorithm: PercentileAlgorithm, spec: PercentileSpec) -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
            algorithm,
            spec,
        }
    }

    pub fn algorithm(&self) -> PercentileAlgorithm {
        self.algorithm
    }

    pub fn spec(&self) -> &PercentileSpec {
        &self.spec
    }

    fn params(&self, args: &AccumulatorArgs) -> Result<Params> {
        let percentages = self.spec.percentages.iter().map(|p| p.0).collect();
        let is_array = self.spec.is_array;
        let accuracy = self.spec.accuracy;
        let relative_error = 1.0 / accuracy as f64;
        // Spark's summary answers exactly while no sample carries an error, up to this count.
        let exact_count = ((1.0 / (2.0 * relative_error)).ceil() as usize).max(1);
        let (buffer, batch, digest_size) = match self.algorithm {
            PercentileAlgorithm::Spark => (HEAD_SIZE, HEAD_SIZE, 0),
            PercentileAlgorithm::TDigest => (
                exact_count.min(FAST_BUFFER),
                FAST_BATCH,
                (accuracy as usize / 50).clamp(MIN_DIGEST_SIZE, MAX_DIGEST_SIZE),
            ),
        };
        Ok(Params {
            algorithm: self.algorithm,
            relative_error,
            exact_count,
            buffer,
            batch,
            digest_size,
            percentages,
            is_array,
            data_type: args.exprs[0].data_type(args.schema)?,
            return_type: args.return_field.data_type().clone(),
        })
    }
}

/// The most values a fast group buffers before it builds its digest: groups up to Spark's exact
/// count (5,000 at the default accuracy) answer as Spark's.
const FAST_BUFFER: usize = 8192;
/// The values a group with a digest sorts and merges into it at once.
const FAST_BATCH: usize = 65_536;
/// Centroids a digest keeps, one per 50 of accuracy: at 200 a digest of a few hundred values
/// still answers within 1% of the true rank, as Spark's accuracy 100 promises.
const MIN_DIGEST_SIZE: usize = 200;
const MAX_DIGEST_SIZE: usize = 1000;

/// What every group of an aggregate shares.
#[derive(Debug, Clone)]
struct Params {
    algorithm: PercentileAlgorithm,
    relative_error: f64,
    /// The largest count for which Spark's answer is the exact order statistic.
    exact_count: usize,
    /// The values a group buffers before it summarizes them.
    buffer: usize,
    /// The values a group with a summary buffers before it adds them to it.
    batch: usize,
    digest_size: usize,
    percentages: Vec<f64>,
    is_array: bool,
    data_type: DataType,
    return_type: DataType,
}

/// The most distinct finite values a fast sketch counts exactly before it builds its digest.
const DISTINCT_LIMIT: usize = 4096;

/// Hashes a double's bits for the distinct value counts.
#[derive(Default)]
struct BitsHasher(u64);

impl Hasher for BitsHasher {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, _bytes: &[u8]) {
        unreachable!("only the bits of doubles are hashed")
    }

    fn write_u64(&mut self, mut v: u64) {
        // MurmurHash3's finalizer, so that bits that differ only high or low spread over both.
        v ^= v >> 33;
        v = v.wrapping_mul(0xff51_afd7_ed55_8ccd);
        v ^= v >> 33;
        v = v.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
        self.0 = v ^ (v >> 33);
    }
}

type Counts = HashMap<u64, u64, BuildHasherDefault<BitsHasher>>;

/// The finite values of a fast sketch: each distinct value's count while there are at most
/// [`DISTINCT_LIMIT`] of them, then a t-digest.
#[derive(Debug, Clone)]
enum Finite {
    Counts(Counts),
    Digest(TDigest),
}

/// The finite values of a group, with the infinities and NaNs counted beside them in the order
/// Spark sorts them: -Infinity, finite values, Infinity, NaN.
#[derive(Debug, Clone)]
struct FastSketch {
    finite: Finite,
    digest_size: usize,
    negative_infinities: u64,
    positive_infinities: u64,
    nans: u64,
}

/// A digest of counted values.
fn digest_of_counts(counts: &Counts, size: usize) -> Result<TDigest> {
    let mut values: Vec<(f64, u64)> = counts
        .iter()
        .map(|(b, c)| (f64::from_bits(*b), *c))
        .collect();
    values.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
    let (Some(min), Some(max)) = (values.first(), values.last()) else {
        return Ok(TDigest::new(size));
    };
    let (min, max) = (min.0, max.0);
    let count = values.iter().map(|(_, c)| *c as f64).sum();
    let sum = values.iter().map(|(v, c)| v * *c as f64).sum();
    let centroids = values
        .into_iter()
        .map(|(v, c)| Centroid::new(v, c as f64))
        .collect();
    let digest = TDigest::try_from_parts(size, sum, count, max, min, centroids)?;
    Ok(TDigest::merge_digests([&digest]))
}

impl FastSketch {
    fn new(digest_size: usize) -> Self {
        Self {
            finite: Finite::Counts(Counts::default()),
            digest_size,
            negative_infinities: 0,
            positive_infinities: 0,
            nans: 0,
        }
    }

    fn finite_count(&self) -> u64 {
        match &self.finite {
            Finite::Counts(counts) => counts.values().sum(),
            Finite::Digest(digest) => digest.count() as u64,
        }
    }

    fn count(&self) -> u64 {
        self.finite_count() + self.negative_infinities + self.positive_infinities + self.nans
    }

    /// The digest of the finite values, built from their counts the first time.
    fn digest(&mut self) -> Result<&mut TDigest> {
        if let Finite::Counts(counts) = &self.finite {
            self.finite = Finite::Digest(digest_of_counts(counts, self.digest_size)?);
        }
        match &mut self.finite {
            Finite::Digest(digest) => Ok(digest),
            Finite::Counts(_) => internal_err!("approx_percentile digest was not built"),
        }
    }

    fn add(&mut self, values: &mut Vec<f64>) -> Result<()> {
        values.retain(|v| {
            if v.is_nan() {
                self.nans += 1;
            } else if *v == f64::INFINITY {
                self.positive_infinities += 1;
            } else if *v == f64::NEG_INFINITY {
                self.negative_infinities += 1;
            } else {
                return true;
            }
            false
        });
        if let Finite::Counts(counts) = &mut self.finite {
            let counted = values.iter().position(|v| {
                *counts.entry(v.to_bits()).or_insert(0) += 1;
                counts.len() > DISTINCT_LIMIT
            });
            match counted {
                None => values.clear(),
                Some(i) => {
                    values.drain(..=i);
                    self.digest()?;
                }
            }
        }
        if !values.is_empty() {
            values.sort_unstable_by(f64::total_cmp);
            let digest = self.digest()?;
            *digest = digest.merge_sorted_f64(values);
        }
        values.clear();
        Ok(())
    }

    fn merge(&mut self, other: &FastSketch) -> Result<()> {
        match (&mut self.finite, &other.finite) {
            (Finite::Counts(counts), Finite::Counts(more)) => {
                for (bits, count) in more {
                    *counts.entry(*bits).or_insert(0) += count;
                }
                if counts.len() > DISTINCT_LIMIT {
                    self.digest()?;
                }
            }
            (_, Finite::Counts(more)) => {
                let more = digest_of_counts(more, self.digest_size)?;
                let digest = self.digest()?;
                *digest = TDigest::merge_digests([&*digest, &more]);
            }
            (_, Finite::Digest(more)) => {
                let digest = self.digest()?;
                *digest = TDigest::merge_digests([&*digest, more]);
            }
        }
        self.negative_infinities += other.negative_infinities;
        self.positive_infinities += other.positive_infinities;
        self.nans += other.nans;
        Ok(())
    }

    /// The value of rank `ceil(p * n)` among the counted values.
    fn counted_quantile(counts: &Counts, rank: u64) -> f64 {
        let mut values: Vec<(f64, u64)> = counts
            .iter()
            .map(|(b, c)| (f64::from_bits(*b), *c))
            .collect();
        values.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
        let mut seen = 0;
        for (value, count) in &values {
            seen += count;
            if seen >= rank {
                return *value;
            }
        }
        values.last().map(|(v, _)| *v).unwrap_or(f64::NAN)
    }

    fn quantile(&self, percentage: f64) -> f64 {
        let n = self.count() as f64;
        let rank = (percentage * n).ceil().max(1.0);
        let finite = self.finite_count() as f64;
        let below = self.negative_infinities as f64;
        if rank <= below {
            f64::NEG_INFINITY
        } else if rank <= below + finite {
            match &self.finite {
                Finite::Counts(counts) => Self::counted_quantile(counts, (rank - below) as u64),
                Finite::Digest(digest) => {
                    let q = ((percentage * n - below) / finite).clamp(0.0, 1.0);
                    digest.estimate_quantile(q)
                }
            }
        } else if rank <= below + finite + self.positive_infinities as f64 {
            f64::INFINITY
        } else {
            f64::NAN
        }
    }

    /// The sketch as bytes: the digest size, the infinities and NaNs, then either the counts
    /// (value and count) or the digest (its sum, count, maximum and minimum, then the mean and
    /// weight of each centroid).
    fn write(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&(self.digest_size as u64).to_le_bytes());
        for v in [
            self.negative_infinities,
            self.positive_infinities,
            self.nans,
        ] {
            out.extend_from_slice(&v.to_le_bytes());
        }
        match &self.finite {
            Finite::Counts(counts) => {
                out.push(0);
                for (bits, count) in counts {
                    out.extend_from_slice(&bits.to_le_bytes());
                    out.extend_from_slice(&count.to_le_bytes());
                }
            }
            Finite::Digest(d) => {
                out.push(1);
                for v in [d.sum(), d.count(), d.max(), d.min()] {
                    out.extend_from_slice(&v.to_le_bytes());
                }
                for c in d.centroids() {
                    out.extend_from_slice(&c.mean().to_le_bytes());
                    out.extend_from_slice(&c.weight().to_le_bytes());
                }
            }
        }
    }

    fn read(bytes: &[u8]) -> Result<Self> {
        let invalid = || exec_datafusion_err!("invalid percentile digest of {} bytes", bytes.len());
        let (header, body) = bytes.split_at_checked(33).ok_or_else(invalid)?;
        let (header, kind) = header.split_at(32);
        let words = |b: &[u8]| -> Result<Vec<[u8; 8]>> {
            let (words, rest) = b.as_chunks::<8>();
            if !rest.is_empty() {
                return Err(invalid());
            }
            Ok(words.to_vec())
        };
        let header = words(header)?;
        let u = |w: &[u8; 8]| u64::from_le_bytes(*w);
        let f = |w: &[u8; 8]| f64::from_le_bytes(*w);
        let digest_size = u(&header[0]) as usize;
        let body = words(body)?;
        let finite = match kind[0] {
            0 => {
                let mut counts = Counts::default();
                for [value, count] in body.as_chunks::<2>().0 {
                    counts.insert(u(value), u(count));
                }
                Finite::Counts(counts)
            }
            1 if body.len() >= 4 && body.len() % 2 == 0 => {
                let centroids = body[4..]
                    .as_chunks::<2>()
                    .0
                    .iter()
                    .map(|[mean, weight]| Centroid::new(f(mean), f(weight)))
                    .collect();
                Finite::Digest(TDigest::try_from_parts(
                    digest_size,
                    f(&body[0]),
                    f(&body[1]),
                    f(&body[2]),
                    f(&body[3]),
                    centroids,
                )?)
            }
            _ => return Err(invalid()),
        };
        Ok(Self {
            finite,
            digest_size,
            negative_infinities: u(&header[1]),
            positive_infinities: u(&header[2]),
            nans: u(&header[3]),
        })
    }

    fn size(&self) -> usize {
        match &self.finite {
            Finite::Counts(counts) => counts.capacity() * (2 * size_of::<u64>() + 1),
            Finite::Digest(digest) => digest.size(),
        }
    }
}

#[derive(Debug, Clone)]
enum Sketch {
    Spark(QuantileSummaries),
    Fast(FastSketch),
}

/// The values of one group: the latest ones as they came, and a summary of the others.
#[derive(Debug, Clone, Default)]
struct GroupState {
    values: Vec<f64>,
    sketch: Option<Box<Sketch>>,
}

const STATE_VALUES: u8 = 0;
const STATE_SPARK: u8 = 1;
const STATE_FAST: u8 = 2;

impl GroupState {
    #[inline]
    fn push(&mut self, value: f64, params: &Params, group_bytes: &mut usize) -> Result<()> {
        // Keep the common case as cheap as Vec::push. Only a full buffer can grow.
        let buffer = &mut self.values;
        if buffer.len() == buffer.capacity() {
            buffer.push_accounted(value, group_bytes);
        } else {
            buffer.push(value);
        }
        let limit = if self.sketch.is_some() {
            params.batch
        } else {
            params.buffer
        };
        if self.values.len() > limit {
            self.update_sketch(group_bytes, |group| group.flush(params))?;
        }
        Ok(())
    }

    /// A flush or merge can replace the sketch and release capacity. Reconcile
    /// the allocation even if the operation fails after changing the group.
    /// Keep sketch accounting out of the per-value push loop.
    #[inline(never)]
    fn update_sketch(
        &mut self,
        group_bytes: &mut usize,
        update: impl FnOnce(&mut Self) -> Result<()>,
    ) -> Result<()> {
        let before = self.size();
        let result = update(self);
        *group_bytes = *group_bytes - before + self.size();
        result
    }

    /// Moves the buffered values into the summary.
    fn flush(&mut self, params: &Params) -> Result<()> {
        let sketch = self.sketch.get_or_insert_with(|| {
            Box::new(match params.algorithm {
                PercentileAlgorithm::Spark => {
                    Sketch::Spark(QuantileSummaries::new(params.relative_error))
                }
                PercentileAlgorithm::TDigest => Sketch::Fast(FastSketch::new(params.digest_size)),
            })
        });
        match sketch.as_mut() {
            Sketch::Spark(summary) => {
                for value in self.values.drain(..) {
                    summary.insert(value);
                }
            }
            Sketch::Fast(fast) => fast.add(&mut self.values)?,
        }
        Ok(())
    }

    fn count(&self) -> u64 {
        self.values.len() as u64
            + match self.sketch.as_deref() {
                Some(Sketch::Spark(s)) => s.count as u64 + s.head.len() as u64,
                Some(Sketch::Fast(f)) => f.count(),
                None => 0,
            }
    }

    /// The group's answers as doubles, or `false` without values.
    fn percentiles(&mut self, params: &Params, out: &mut Vec<f64>) -> Result<bool> {
        let n = self.count();
        if n == 0 {
            return Ok(false);
        }
        if self.sketch.is_none() && (n as usize) <= params.exact_count {
            // No sample of Spark's summary would carry an error: its answer is the value of rank
            // `ceil(p * n)`, the minimum or the maximum within the relative error of the ends.
            self.values.sort_unstable_by(f64::total_cmp_java);
            let last = self.values.len() - 1;
            for p in &params.percentages {
                let index = if *p <= params.relative_error {
                    0
                } else if *p >= 1.0 - params.relative_error {
                    last
                } else {
                    ((p * n as f64).ceil() as usize).clamp(1, last + 1) - 1
                };
                out.push(self.values[index]);
            }
            return Ok(true);
        }
        self.flush(params)?;
        match self.sketch.as_deref_mut() {
            Some(Sketch::Spark(summary)) => {
                summary.compress();
                out.extend(summary.query(&params.percentages));
            }
            Some(Sketch::Fast(fast)) => {
                out.extend(params.percentages.iter().map(|p| fast.quantile(*p)));
            }
            None => return Ok(false),
        }
        Ok(true)
    }

    /// The group's partial state: its values while it has few, else its summary.
    fn write(&mut self, params: &Params, out: &mut Vec<u8>) -> Result<()> {
        if self.sketch.is_none() {
            out.push(STATE_VALUES);
            for v in &self.values {
                out.extend_from_slice(&v.to_le_bytes());
            }
            return Ok(());
        }
        self.flush(params)?;
        match self.sketch.as_deref_mut() {
            Some(Sketch::Spark(summary)) => {
                summary.compress();
                out.push(STATE_SPARK);
                out.extend_from_slice(&summary.to_bytes());
            }
            Some(Sketch::Fast(fast)) => {
                out.push(STATE_FAST);
                fast.write(out);
            }
            None => out.push(STATE_VALUES),
        }
        Ok(())
    }

    fn merge(&mut self, bytes: &[u8], params: &Params, group_bytes: &mut usize) -> Result<()> {
        let Some((tag, body)) = bytes.split_first() else {
            return Ok(());
        };
        match *tag {
            STATE_VALUES => {
                for chunk in body.as_chunks::<8>().0 {
                    self.push(f64::from_le_bytes(*chunk), params, group_bytes)?;
                }
            }
            STATE_SPARK => {
                let other = QuantileSummaries::from_bytes(body)?;
                self.update_sketch(group_bytes, |group| {
                    group.flush(params)?;
                    if let Some(Sketch::Spark(summary)) = group.sketch.as_deref_mut() {
                        summary.compress();
                        summary.merge(&other);
                    }
                    Ok(())
                })?;
            }
            STATE_FAST => {
                let other = FastSketch::read(body)?;
                self.update_sketch(group_bytes, |group| {
                    group.flush(params)?;
                    if let Some(Sketch::Fast(fast)) = group.sketch.as_deref_mut() {
                        fast.merge(&other)?;
                    }
                    Ok(())
                })?;
            }
            other => return exec_err!("unknown approx_percentile state {other}"),
        }
        Ok(())
    }

    fn size(&self) -> usize {
        self.values.capacity() * size_of::<f64>()
            + match self.sketch.as_deref() {
                Some(Sketch::Spark(s)) => {
                    s.sampled.capacity() * size_of::<Stats>() + s.head.capacity() * size_of::<f64>()
                }
                Some(Sketch::Fast(f)) => f.size(),
                None => 0,
            }
    }
}

/// The percentages of the `percentage` literal, and whether it is an array.
fn percentages(value: &ScalarValue) -> Result<(Vec<f64>, bool)> {
    let (array, is_array) = match value {
        ScalarValue::List(list) => (list.value(0), true),
        ScalarValue::LargeList(list) => (list.value(0), true),
        ScalarValue::FixedSizeList(list) => (list.value(0), true),
        value => (value.to_array()?, false),
    };
    let array = cast(&array, &DataType::Float64)?;
    let array = array.as_primitive::<Float64Type>();
    if array.null_count() > 0 || (!is_array && array.is_empty()) {
        return plan_err!("approx_percentile: the percentage must not be null");
    }
    let values: Vec<f64> = array.values().to_vec();
    if let Some(p) = values.iter().find(|p| !(0.0..=1.0).contains(*p)) {
        return plan_err!(
            "approx_percentile: all percentage values must be between 0.0 and 1.0 (current = {p})"
        );
    }
    Ok((values, is_array))
}

fn accuracy(value: Option<&ScalarValue>) -> Result<i64> {
    let Some(value) = value else {
        return Ok(DEFAULT_ACCURACY);
    };
    let value = value.cast_to(&DataType::Int64)?;
    match value {
        ScalarValue::Int64(Some(accuracy)) if accuracy > 0 && accuracy <= i64::from(i32::MAX) => {
            Ok(accuracy)
        }
        _ => plan_err!(
            "approx_percentile: the accuracy must be a positive integer literal no larger than {} (current = {value})",
            i32::MAX
        ),
    }
}

impl AggregateUDFImpl for SparkApproxPercentile {
    fn name(&self) -> &str {
        match self.algorithm {
            PercentileAlgorithm::Spark => "spark_approx_percentile",
            PercentileAlgorithm::TDigest => "approx_percentile",
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!("return_field is used for approx_percentile")
    }

    fn return_field(&self, arg_fields: &[FieldRef]) -> Result<FieldRef> {
        let [value] = arg_fields else {
            return plan_err!("approx_percentile takes the values to summarize");
        };
        // The value's metadata carries Spark's interval qualifiers, which the result keeps.
        let item = Field::new("item", value.data_type().clone(), false)
            .with_metadata(value.metadata().clone());
        Ok(if self.spec.is_array {
            Arc::new(Field::new(
                self.name(),
                DataType::List(Arc::new(item)),
                true,
            ))
        } else {
            Arc::new(item.with_name(self.name()).with_nullable(true))
        })
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let [value] = arg_types else {
            return plan_err!("approx_percentile takes the values to summarize");
        };
        let value = match value {
            t if t.is_numeric() => t.clone(),
            t @ (DataType::Date32
            | DataType::Timestamp(..)
            | DataType::Duration(_)
            | DataType::Interval(IntervalUnit::YearMonth)) => t.clone(),
            DataType::Null => DataType::Float64,
            t => {
                return plan_err!(
                    "approx_percentile: the value must be a number, date, timestamp or ANSI interval, not {t}"
                );
            }
        };
        Ok(vec![value])
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        Ok(Box::new(PercentileAccumulator {
            groups: PercentileGroups::new(self.params(&args)?),
        }))
    }

    fn groups_accumulator_supported(&self, _args: AccumulatorArgs) -> bool {
        true
    }

    fn create_groups_accumulator(
        &self,
        args: AccumulatorArgs,
    ) -> Result<Box<dyn GroupsAccumulator>> {
        Ok(Box::new(PercentileGroups::new(self.params(&args)?)))
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        Ok(vec![Arc::new(Field::new(
            format!("{}[summary]", args.name),
            DataType::Binary,
            true,
        ))])
    }
}

/// The values as Spark's doubles: dates as days, timestamps and day-time intervals as their
/// units, year-month intervals as months.
fn as_doubles(values: &ArrayRef) -> Result<Float64Array> {
    let values = match values.data_type() {
        DataType::Interval(IntervalUnit::YearMonth) => {
            let months = values.as_primitive::<IntervalYearMonthType>();
            return Ok(months.unary(f64::from));
        }
        DataType::Date32 => cast(values, &DataType::Int32)?,
        DataType::Timestamp(..) | DataType::Duration(_) => cast(values, &DataType::Int64)?,
        _ => Arc::clone(values),
    };
    let doubles = cast(&values, &DataType::Float64)?;
    Ok(doubles.as_primitive::<Float64Type>().clone())
}

/// The percentiles, doubles, as values of `data_type`, converted as Spark's `ApproximatePercentile`
/// converts them: Scala's `toInt` and `toLong` (truncated, saturated, NaN as 0), with bytes and
/// shorts narrowed from `toInt`. NULLs stay NULL.
/// Doubles as decimals, as Spark's `Decimal(double)` takes them.
fn decimals<T: DecimalType>(doubles: &Float64Array, precision: u8, scale: i8) -> Result<ArrayRef> {
    let (mut text, mut digits) = (String::new(), vec![]);
    let values: PrimitiveArray<T> = doubles
        .iter()
        .map(|v| v.and_then(|v| decimal_from_f64::<T>(v, precision, scale, &mut text, &mut digits)))
        .collect();
    Ok(Arc::new(values.with_precision_and_scale(precision, scale)?))
}

fn from_doubles(doubles: Float64Array, data_type: &DataType) -> Result<ArrayRef> {
    Ok(match data_type {
        DataType::Decimal128(p, s) => decimals::<Decimal128Type>(&doubles, *p, *s)?,
        DataType::Decimal256(p, s) => decimals::<Decimal256Type>(&doubles, *p, *s)?,
        DataType::Int8 => Arc::new(doubles.unary::<_, Int8Type>(|v| v as i32 as i8)),
        DataType::Int16 => Arc::new(doubles.unary::<_, Int16Type>(|v| v as i32 as i16)),
        DataType::Int32 => Arc::new(doubles.unary::<_, Int32Type>(|v| v as i32)),
        DataType::Int64 => Arc::new(doubles.unary::<_, Int64Type>(|v| v as i64)),
        DataType::Date32 => Arc::new(doubles.unary::<_, Date32Type>(|v| v as i32)),
        DataType::Interval(IntervalUnit::YearMonth) => {
            Arc::new(doubles.unary::<_, IntervalYearMonthType>(|v| v as i32))
        }
        DataType::Timestamp(..) | DataType::Duration(_) => {
            let units: ArrayRef = Arc::new(doubles.unary::<_, Int64Type>(|v| v as i64));
            cast(&units, data_type)?
        }
        _ => cast(&(Arc::new(doubles) as ArrayRef), data_type)?,
    })
}

/// The states of an aggregate's groups.
#[derive(Debug)]
struct PercentileGroups {
    params: Params,
    groups: Vec<GroupState>,
    /// Sum of GroupState::size across retained groups.
    group_bytes: usize,
}

impl PercentileGroups {
    fn new(params: Params) -> Self {
        Self {
            params,
            groups: vec![],
            group_bytes: 0,
        }
    }

    fn resize(&mut self, total_num_groups: usize) {
        if self.groups.len() < total_num_groups {
            self.groups
                .resize_with(total_num_groups, GroupState::default);
        }
    }

    fn take_groups(&mut self, emit_to: EmitTo) -> Vec<GroupState> {
        let groups = emit_to.take_needed(&mut self.groups);
        if self.groups.is_empty() {
            self.group_bytes = 0;
        } else {
            self.group_bytes -= groups.iter().map(GroupState::size).sum::<usize>();
        }
        groups
    }

    /// The answers of `groups`, one row each.
    fn answers(&self, groups: &mut [GroupState]) -> Result<ArrayRef> {
        let per_group = self.params.percentages.len();
        let mut values = Vec::with_capacity(groups.len() * per_group);
        let mut valid = Vec::with_capacity(groups.len());
        for group in groups.iter_mut() {
            let answered = group.percentiles(&self.params, &mut values)?;
            valid.push(answered);
        }
        if !self.params.is_array {
            let mut values = values.into_iter();
            let doubles: Float64Array = valid
                .iter()
                .map(|v| if *v { values.next() } else { None })
                .collect();
            return from_doubles(doubles, &self.params.data_type);
        }
        let DataType::List(item) = &self.params.return_type else {
            return internal_err!("approx_percentile of an array expected a list type");
        };
        let lengths = valid.iter().map(|v| if *v { per_group } else { 0 });
        let items = from_doubles(Float64Array::from(values), &self.params.data_type)?;
        Ok(Arc::new(ListArray::try_new(
            Arc::clone(item),
            OffsetBuffer::from_lengths(lengths),
            items,
            Some(NullBuffer::from(valid)),
        )?))
    }

    fn states(&self, groups: &mut [GroupState]) -> Result<ArrayRef> {
        let mut builder = BinaryBuilder::with_capacity(groups.len(), groups.len() * 16);
        let mut bytes = vec![];
        for group in groups.iter_mut() {
            bytes.clear();
            group.write(&self.params, &mut bytes)?;
            builder.append_value(&bytes);
        }
        Ok(Arc::new(builder.finish()))
    }
}

/// Whether row `i` passes the aggregate's `FILTER`.
fn selected(filter: Option<&BooleanArray>, i: usize) -> bool {
    filter.is_none_or(|f| f.is_valid(i) && f.value(i))
}

impl GroupsAccumulator for PercentileGroups {
    fn update_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        opt_filter: Option<&BooleanArray>,
        total_num_groups: usize,
    ) -> Result<()> {
        self.resize(total_num_groups);
        let doubles = as_doubles(&values[0])?;
        for (i, (group, value)) in group_indices.iter().zip(doubles.iter()).enumerate() {
            if let Some(value) = value
                && selected(opt_filter, i)
            {
                self.groups[*group].push(value, &self.params, &mut self.group_bytes)?;
            }
        }
        Ok(())
    }

    fn merge_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        total_num_groups: usize,
    ) -> Result<()> {
        self.resize(total_num_groups);
        let states = values[0].as_binary::<i32>();
        for (i, group) in group_indices.iter().enumerate() {
            if states.is_valid(i) {
                self.groups[*group].merge(states.value(i), &self.params, &mut self.group_bytes)?;
            }
        }
        Ok(())
    }

    /// Each row as the state of a group of its one value (none if NULL or filtered out).
    fn convert_to_state(
        &self,
        values: &[ArrayRef],
        opt_filter: Option<&BooleanArray>,
    ) -> Result<Vec<ArrayRef>> {
        let doubles = as_doubles(&values[0])?;
        let mut builder = BinaryBuilder::with_capacity(doubles.len(), doubles.len() * 9);
        let mut bytes = Vec::with_capacity(9);
        for (i, value) in doubles.iter().enumerate() {
            bytes.clear();
            bytes.push(STATE_VALUES);
            if let Some(value) = value
                && selected(opt_filter, i)
            {
                bytes.extend_from_slice(&value.to_le_bytes());
            }
            builder.append_value(&bytes);
        }
        Ok(vec![Arc::new(builder.finish())])
    }

    fn evaluate(&mut self, emit_to: EmitTo) -> Result<ArrayRef> {
        let mut groups = self.take_groups(emit_to);
        self.answers(&mut groups)
    }

    fn state(&mut self, emit_to: EmitTo) -> Result<Vec<ArrayRef>> {
        let mut groups = self.take_groups(emit_to);
        Ok(vec![self.states(&mut groups)?])
    }

    fn size(&self) -> usize {
        size_of_val(self) + self.groups.capacity() * size_of::<GroupState>() + self.group_bytes
    }
}

/// The accumulator of an aggregate without groups (and of windows): one group.
#[derive(Debug)]
struct PercentileAccumulator {
    groups: PercentileGroups,
}

impl PercentileAccumulator {
    /// Scalar reads retain the group, and both writing and evaluating it can flush the sketch.
    fn read(
        &mut self,
        read: fn(&PercentileGroups, &mut [GroupState]) -> Result<ArrayRef>,
    ) -> Result<ScalarValue> {
        self.groups.resize(1);
        let mut groups = std::mem::take(&mut self.groups.groups);
        let array = read(&self.groups, &mut groups);
        self.groups.group_bytes = groups[0].size();
        self.groups.groups = groups;
        ScalarValue::try_from_array(&array?, 0)
    }
}

impl Accumulator for PercentileAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let rows = values[0].len();
        self.groups.update_batch(values, &vec![0; rows], None, 1)
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let rows = states[0].len();
        self.groups.merge_batch(states, &vec![0; rows], 1)
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![self.read(PercentileGroups::states)?])
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        self.read(PercentileGroups::answers)
    }

    fn size(&self) -> usize {
        size_of_val(self) + self.groups.size()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn summary_of(values: impl IntoIterator<Item = f64>, accuracy: f64) -> QuantileSummaries {
        let mut summary = QuantileSummaries::new(1.0 / accuracy);
        for v in values {
            summary.insert(v);
        }
        summary.compress();
        summary
    }

    #[test]
    fn small_inputs_are_exact_as_in_spark() {
        let summary = summary_of([0.0, 6.0, 7.0, 9.0, 10.0], 100.0);
        assert_eq!(summary.query(&[0.5]), vec![7.0]);
        let summary = summary_of([0.0, 1.0, 2.0, 10.0], 100.0);
        assert_eq!(summary.query(&[0.5, 0.4, 0.1]), vec![1.0, 1.0, 0.0]);
        assert_eq!(summary.query(&[0.0, 1.0]), vec![0.0, 10.0]);
        let summary = summary_of([5.0], 100.0);
        assert_eq!(summary.query(&[0.5]), vec![5.0]);
        let mut merged = QuantileSummaries::new(0.01);
        merged.merge(&summary_of([1.0], 100.0));
        merged.merge(&summary_of([5.0], 100.0));
        assert_eq!(merged.query(&[0.5]), vec![1.0]);
    }

    #[test]
    fn large_inputs_stay_within_the_error() {
        let n: i64 = 1_000_000;
        // A permutation of 0..n, so that values arrive out of order.
        let values = (0..n).map(|i| ((i * 7_919) % n) as f64);
        let accuracy = 100.0;
        let summary = summary_of(values, accuracy);
        assert!(summary.sampled.len() < COMPRESS_THRESHOLD);
        for p in [0.01, 0.25, 0.5, 0.9, 0.99] {
            let got = summary.query(&[p])[0];
            let exact = (p * n as f64).ceil() - 1.0;
            assert!(
                (got - exact).abs() <= n as f64 / accuracy,
                "{p}: {got} vs {exact}"
            );
        }
    }

    #[test]
    fn merged_summaries_stay_within_the_error() -> Result<()> {
        let n = 200_000_i64;
        let accuracy = 1_000.0;
        let mut merged = QuantileSummaries::new(1.0 / accuracy);
        for part in 0..4 {
            let other = summary_of((0..n / 4).map(|i| (i * 4 + part) as f64), accuracy);
            merged.merge(&QuantileSummaries::from_bytes(&other.to_bytes())?);
        }
        assert_eq!(merged.count, n);
        let got = merged.query(&[0.5])[0];
        assert!((got - n as f64 / 2.0).abs() <= n as f64 / accuracy, "{got}");
        Ok(())
    }

    #[test]
    fn converts_as_spark_does() -> Result<()> {
        let ints = from_doubles(
            Float64Array::from(vec![7.9, -7.9, f64::NAN]),
            &DataType::Int32,
        )?;
        let ints = ints.as_primitive::<Int32Type>();
        assert_eq!(ints.values().to_vec(), vec![7, -7, 0]);
        Ok(())
    }

    fn params(algorithm: PercentileAlgorithm, percentages: &[f64]) -> Params {
        let relative_error = 1.0 / DEFAULT_ACCURACY as f64;
        let exact_count = 5_000;
        Params {
            algorithm,
            relative_error,
            exact_count,
            buffer: match algorithm {
                PercentileAlgorithm::Spark => HEAD_SIZE,
                PercentileAlgorithm::TDigest => exact_count.min(FAST_BUFFER),
            },
            batch: match algorithm {
                PercentileAlgorithm::Spark => HEAD_SIZE,
                PercentileAlgorithm::TDigest => FAST_BATCH,
            },
            digest_size: 200,
            percentages: percentages.to_vec(),
            is_array: true,
            data_type: DataType::Float64,
            return_type: DataType::Float64,
        }
    }

    fn answers(group: &mut GroupState, params: &Params) -> Result<Vec<f64>> {
        let mut out = vec![];
        group.percentiles(params, &mut out)?;
        Ok(out)
    }

    fn group_of(values: impl IntoIterator<Item = f64>, params: &Params) -> Result<GroupState> {
        let mut group = GroupState::default();
        let mut bytes = 0;
        for v in values {
            group.push(v, params, &mut bytes)?;
        }
        assert_eq!(bytes, group.size());
        Ok(group)
    }

    #[test]
    fn small_groups_answer_as_spark_with_either_algorithm() -> Result<()> {
        for algorithm in [PercentileAlgorithm::Spark, PercentileAlgorithm::TDigest] {
            let p = params(algorithm, &[0.5, 0.0, 1.0, 0.1]);
            let mut group = group_of([10.0, 0.0, 7.0, 9.0, 6.0], &p)?;
            assert_eq!(
                answers(&mut group, &p)?,
                vec![7.0, 0.0, 10.0, 0.0],
                "{algorithm:?}"
            );
            // 3,000 values (above the fast buffer) still answer exactly while the summary would.
            // Up to Spark's exact count, even beyond a thousand values.
            let p = params(algorithm, &[0.5]);
            let mut group = group_of((0..3000).rev().map(f64::from), &p)?;
            assert_eq!(answers(&mut group, &p)?, vec![1499.0], "{algorithm:?}");
        }
        Ok(())
    }

    #[test]
    fn few_distinct_values_answer_exactly() -> Result<()> {
        // A million values of 50 distinct quantities, and of 11 discounts that are not exact in
        // binary: the answers are values of the data, at their exact ranks.
        let p = params(PercentileAlgorithm::TDigest, &[0.0, 0.25, 0.5, 0.75, 1.0]);
        let n = 1_000_000_u64;
        let mut group = group_of((0..n).map(|i| ((i * 7_919) % 50 + 1) as f64), &p)?;
        assert_eq!(answers(&mut group, &p)?, vec![1.0, 13.0, 25.0, 38.0, 50.0]);
        let discounts = (0..n).map(|i| ((i * 7_919) % 11) as f64 / 100.0);
        let mut group = group_of(discounts, &p)?;
        assert_eq!(answers(&mut group, &p)?, vec![0.0, 0.02, 0.05, 0.08, 0.1]);
        // Counts survive a partial state, and more distinct values than are counted build a
        // digest, which stays close.
        let mut bytes = vec![];
        group.write(&p, &mut bytes)?;
        let mut merged = group_of((0..n).map(|i| ((i * 7_919) % n) as f64 / n as f64), &p)?;
        let mut group_bytes = merged.size();
        merged.merge(&bytes, &p, &mut group_bytes)?;
        assert_eq!(group_bytes, merged.size());
        // Half the values are the discounts, up to 0.1, so the median is about 0.1.
        let got = answers(&mut merged, &p)?;
        assert!((got[2] - 0.1).abs() < 0.01, "{got:?}");
        Ok(())
    }

    #[test]
    fn digests_stay_close_and_order_infinities_and_nans_as_spark() -> Result<()> {
        let p = params(PercentileAlgorithm::TDigest, &[0.01, 0.5, 0.99]);
        let n = 1_000_000_u64;
        let mut group = group_of((0..n).map(|i| ((i * 7_919) % n) as f64), &p)?;
        let got = answers(&mut group, &p)?;
        for (q, v) in [0.01, 0.5, 0.99].iter().zip(got) {
            let exact = q * n as f64;
            assert!((v - exact).abs() <= 0.005 * n as f64, "{q}: {v}");
        }
        let p = params(PercentileAlgorithm::TDigest, &[0.0, 0.5, 1.0]);
        let mut values: Vec<f64> = (0..10_000).map(f64::from).collect();
        values.extend([f64::NEG_INFINITY, f64::INFINITY, f64::NAN]);
        let mut group = group_of(values, &p)?;
        let got = answers(&mut group, &p)?;
        assert_eq!(got[0], f64::NEG_INFINITY);
        assert!(got[2].is_nan());
        assert!((got[1] - 5000.0).abs() < 100.0, "{}", got[1]);
        Ok(())
    }

    #[test]
    fn size_tracks_retained_groups_and_sketches() -> Result<()> {
        fn check(acc: &PercentileGroups) {
            let bytes: usize = acc.groups.iter().map(GroupState::size).sum();
            assert_eq!(
                acc.size(),
                size_of_val(acc) + acc.groups.capacity() * size_of::<GroupState>() + bytes
            );
        }
        for algorithm in [PercentileAlgorithm::Spark, PercentileAlgorithm::TDigest] {
            let mut p = params(algorithm, &[0.5]);
            p.is_array = false;
            let mut acc = PercentileGroups::new(p);
            // One group crosses the sketch threshold, one stays buffered, one is empty.
            let mut ids = vec![0; 100_010];
            ids.extend([1, 1, 1]);
            let values: ArrayRef = Arc::new(Float64Array::from_iter_values(
                (0..ids.len()).map(|i| i as f64),
            ));
            acc.update_batch(&[values], &ids, None, 3)?;
            check(&acc);
            let states = acc.state(EmitTo::First(2))?;
            check(&acc);
            acc.merge_batch(&states, &[1, 2], 3)?;
            check(&acc);
            acc.merge_batch(&states, &[1, 1], 3)?;
            check(&acc);
            acc.evaluate(EmitTo::First(2))?;
            check(&acc);
            acc.state(EmitTo::All)?;
            check(&acc);
            acc.merge_batch(&states, &[0, 0], 1)?;
            check(&acc);
            acc.evaluate(EmitTo::All)?;
            check(&acc);

            // Scalar and window reads can flush a sketch but retain the group.
            let mut scalar = PercentileAccumulator { groups: acc };
            scalar.merge_batch(&states)?;
            scalar.state()?;
            check(&scalar.groups);
            scalar.merge_batch(&states)?;
            scalar.evaluate()?;
            check(&scalar.groups);
        }
        Ok(())
    }

    #[test]
    fn states_round_trip() -> Result<()> {
        for algorithm in [PercentileAlgorithm::Spark, PercentileAlgorithm::TDigest] {
            let p = params(algorithm, &[0.25, 0.5, 0.75]);
            for n in [7_u32, 100_000] {
                let mut group = group_of((0..n).map(f64::from), &p)?;
                let mut bytes = vec![];
                group.write(&p, &mut bytes)?;
                let mut merged = GroupState::default();
                let mut group_bytes = 0;
                merged.merge(&bytes, &p, &mut group_bytes)?;
                assert_eq!(group_bytes, merged.size());
                assert_eq!(
                    answers(&mut merged, &p)?,
                    answers(&mut group, &p)?,
                    "{algorithm:?} {n}"
                );
            }
        }
        Ok(())
    }
}
