//! Spark's tuple sketches (Spark 4.2): theta sketches that keep a summary, a DOUBLE or an INT, with
//! each retained key. Sketches are exchanged in the compact format of the Apache DataSketches Java
//! library (serial version 3), with `DoubleSummary` and `IntegerSummary` summaries.
//!
//! A sketch keeps the keys whose hashes are below theta. An aggregate or union keeps at most `k`
//! of them, the smallest hashes, and theta becomes the next smallest hash, which is what the Java
//! library's quick-select sketches and unions arrive at whatever the order of their inputs. A key
//! seen in one input keeps its summary as it was; summaries of a key seen in several inputs are
//! combined in the mode of the operation.
//! <https://github.com/apache/datasketches-java/tree/6.2.0/src/main/java/org/apache/datasketches/tuple>

use std::collections::HashMap;
use std::hash::{BuildHasherDefault, Hasher};
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, Float64Array, Int64Array, PrimitiveArray};
use arrow::datatypes::{
    ArrowPrimitiveType, DataType, Float32Type, Float64Type, Int32Type, Int64Type,
};
use datafusion_common::{Result, exec_datafusion_err, exec_err};

use crate::theta_sketch::family_name;

/// The largest theta, a sketch that keeps every key.
pub(crate) const MAX_THETA: u64 = i64::MAX as u64;
/// The seed of the hash of every key.
const UPDATE_SEED: u64 = 9001;
/// The 16-bit hash of [`UPDATE_SEED`], which sketches carry.
const SEED_HASH: u16 = 0x93CC;
const SERIAL_VERSION: u8 = 3;
const FAMILY_TUPLE: u8 = 9;
const SKETCH_TYPE_COMPACT: u8 = 1;
const FLAG_READ_ONLY: u8 = 1 << 1;
const FLAG_EMPTY: u8 = 1 << 2;
const FLAG_COMPACT: u8 = 1 << 3;

/// How summaries combine.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Mode {
    Sum,
    Min,
    Max,
    AlwaysOne,
}

impl Mode {
    pub const NAMES: [&'static str; 4] = ["sum", "min", "max", "alwaysone"];

    /// The mode named `name`, in any case.
    pub fn try_from_name(name: &str) -> Option<Self> {
        match name.to_ascii_lowercase().as_str() {
            "sum" => Some(Self::Sum),
            "min" => Some(Self::Min),
            "max" => Some(Self::Max),
            "alwaysone" => Some(Self::AlwaysOne),
            _ => None,
        }
    }

    pub fn name(self) -> &'static str {
        Self::NAMES[self as usize]
    }

    fn from_byte(byte: u8) -> Option<Self> {
        [Self::Sum, Self::Min, Self::Max, Self::AlwaysOne]
            .get(usize::from(byte))
            .copied()
    }
}

/// The type of the summaries.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SummaryKind {
    Double,
    Integer,
}

impl SummaryKind {
    pub fn name(self) -> &'static str {
        match self {
            Self::Double => "double",
            Self::Integer => "integer",
        }
    }
}

/// A summary value: `f64` as `DoubleSummary`, `i32` as `IntegerSummary` (which wraps on overflow).
pub(crate) trait Value: Copy + std::fmt::Debug + Send + Sync + 'static {
    /// The bytes of a serialized value.
    const SIZE: usize;
    /// The type of [`Value::total`].
    type Total;
    /// The Arrow type of summaries in a column.
    type Arrow: ArrowPrimitiveType<Native = Self>;

    /// A column of summaries.
    fn column<'a>(array: &'a ArrayRef, function: &str) -> Result<&'a PrimitiveArray<Self::Arrow>> {
        if array.data_type() != &Self::Arrow::DATA_TYPE {
            return exec_err!(
                "{function} requires {} summaries, got {}",
                Self::Arrow::DATA_TYPE,
                array.data_type()
            );
        }
        Ok(array.as_primitive::<Self::Arrow>())
    }

    /// The summary of a key before any update.
    fn initial(mode: Mode) -> Self;
    fn update(&mut self, value: Self, mode: Mode);
    fn put(self, out: &mut Vec<u8>);
    fn get(bytes: &[u8]) -> Self;
    /// The summaries aggregated as `tuple_sketch_summary_*` does: zero for no summaries, and the
    /// number of summaries in `AlwaysOne` mode.
    fn total(values: impl Iterator<Item = Self>, mode: Mode) -> Self::Total;
    /// A column of totals: DOUBLE, or BIGINT for INT summaries.
    fn totals(totals: Vec<Option<Self::Total>>) -> ArrayRef;
}

impl Value for f64 {
    const SIZE: usize = 8;
    type Total = f64;
    type Arrow = Float64Type;

    fn initial(mode: Mode) -> Self {
        match mode {
            Mode::Sum => 0.0,
            Mode::Min => f64::INFINITY,
            Mode::Max => f64::NEG_INFINITY,
            Mode::AlwaysOne => 1.0,
        }
    }

    fn update(&mut self, value: Self, mode: Mode) {
        match mode {
            Mode::Sum => *self += value,
            Mode::Min if value < *self => *self = value,
            Mode::Max if value > *self => *self = value,
            Mode::Min | Mode::Max => {}
            Mode::AlwaysOne => *self = 1.0,
        }
    }

    fn put(self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.to_le_bytes());
    }

    fn get(bytes: &[u8]) -> Self {
        let mut value = [0; 8];
        value.copy_from_slice(&bytes[..8]);
        f64::from_le_bytes(value)
    }

    fn total(values: impl Iterator<Item = Self>, mode: Mode) -> f64 {
        // Scala's `Numeric[Double]` takes the minimum and maximum as `java.lang.Math` does.
        let java_min = |a: f64, b: f64| {
            if a.is_nan() || b.is_nan() {
                f64::NAN
            } else if a == b && a == 0.0 {
                if a.is_sign_negative() { a } else { b }
            } else {
                a.min(b)
            }
        };
        let java_max = |a: f64, b: f64| {
            if a.is_nan() || b.is_nan() {
                f64::NAN
            } else if a == b && a == 0.0 {
                if a.is_sign_positive() { a } else { b }
            } else {
                a.max(b)
            }
        };
        match mode {
            Mode::Sum => values.fold(0.0, |total, v| total + v),
            Mode::Min => values.reduce(java_min).unwrap_or(0.0),
            Mode::Max => values.reduce(java_max).unwrap_or(0.0),
            Mode::AlwaysOne => values.count() as f64,
        }
    }

    fn totals(totals: Vec<Option<f64>>) -> ArrayRef {
        Arc::new(Float64Array::from(totals))
    }
}

impl Value for i32 {
    const SIZE: usize = 4;
    type Total = i64;
    type Arrow = Int32Type;

    fn initial(mode: Mode) -> Self {
        match mode {
            Mode::Sum => 0,
            Mode::Min => i32::MAX,
            Mode::Max => i32::MIN,
            Mode::AlwaysOne => 1,
        }
    }

    fn update(&mut self, value: Self, mode: Mode) {
        match mode {
            Mode::Sum => *self = self.wrapping_add(value),
            Mode::Min => *self = (*self).min(value),
            Mode::Max => *self = (*self).max(value),
            Mode::AlwaysOne => *self = 1,
        }
    }

    fn put(self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.to_le_bytes());
    }

    fn get(bytes: &[u8]) -> Self {
        let mut value = [0; 4];
        value.copy_from_slice(&bytes[..4]);
        i32::from_le_bytes(value)
    }

    fn total(values: impl Iterator<Item = Self>, mode: Mode) -> i64 {
        let values = values.map(i64::from);
        match mode {
            Mode::Sum => values.sum(),
            Mode::Min => values.min().unwrap_or(0),
            Mode::Max => values.max().unwrap_or(0),
            Mode::AlwaysOne => values.count() as i64,
        }
    }

    fn totals(totals: Vec<Option<i64>>) -> ArrayRef {
        Arc::new(Int64Array::from(totals))
    }
}

/// A retained key's hash and its summary.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct Entry<V> {
    pub hash: u64,
    pub value: V,
    pub mode: Mode,
}

/// The summary of a key in two inputs: a new summary in `mode`, updated with both values.
fn combine<V: Value>(mode: Mode, first: V, second: V) -> V {
    let mut value = V::initial(mode);
    value.update(first, mode);
    value.update(second, mode);
    value
}

/// A compact tuple sketch.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct TupleSketch<V> {
    pub entries: Vec<Entry<V>>,
    pub theta: u64,
    pub empty: bool,
}

impl<V: Value> TupleSketch<V> {
    pub fn empty() -> Self {
        Self {
            entries: vec![],
            theta: MAX_THETA,
            empty: true,
        }
    }

    fn is_estimation_mode(&self) -> bool {
        self.theta < MAX_THETA && !self.empty
    }

    /// The share of hashes the sketch keeps.
    pub fn theta_fraction(&self) -> f64 {
        self.theta as f64 / MAX_THETA as f64
    }

    pub fn estimate(&self) -> f64 {
        if self.is_estimation_mode() {
            self.entries.len() as f64 / self.theta_fraction()
        } else {
            self.entries.len() as f64
        }
    }

    pub fn total(&self, mode: Mode) -> V::Total {
        V::total(self.entries.iter().map(|e| e.value), mode)
    }

    /// The sketch as the Java library's `CompactSketch.toByteArray` writes it, entries in the
    /// order of their hashes.
    pub fn serialize(&self) -> Vec<u8> {
        let mut out = vec![];
        self.clone().write(&mut out);
        out
    }

    /// Appends the sketch to `out`, sorting its entries.
    pub fn write(mut self, out: &mut Vec<u8>) {
        let count = self.entries.len();
        let single = count == 1 && !self.is_estimation_mode();
        let preamble_longs: u8 = if self.empty || single {
            1
        } else if self.is_estimation_mode() {
            3
        } else {
            2
        };
        out.reserve(8 * usize::from(preamble_longs) + count * (9 + V::SIZE));
        let mut flags = FLAG_READ_ONLY | FLAG_COMPACT;
        if self.empty {
            flags |= FLAG_EMPTY;
        }
        out.extend_from_slice(&[
            preamble_longs,
            SERIAL_VERSION,
            FAMILY_TUPLE,
            SKETCH_TYPE_COMPACT,
            0,
            flags,
        ]);
        out.extend_from_slice(&SEED_HASH.to_le_bytes());
        if !self.empty && !single {
            out.extend_from_slice(&(count as u32).to_le_bytes());
            out.extend_from_slice(&[0; 4]);
            if self.is_estimation_mode() {
                out.extend_from_slice(&self.theta.to_le_bytes());
            }
        }
        self.entries.sort_unstable_by_key(|e| e.hash);
        for e in self.entries {
            out.extend_from_slice(&e.hash.to_le_bytes());
            e.value.put(out);
            out.push(e.mode as u8);
        }
    }

    /// Reads a sketch as Spark does, failing as Spark does on other sketches and malformed bytes.
    pub fn deserialize(bytes: &[u8], function: &str) -> Result<Self> {
        let mut sketch = Self::empty();
        sketch.read_from(bytes, function)?;
        Ok(sketch)
    }

    /// Reads a sketch into this one, reusing its entries' memory.
    pub fn read_from(&mut self, bytes: &[u8], function: &str) -> Result<()> {
        let invalid = || {
            exec_datafusion_err!(
                "[TUPLE_INVALID_INPUT_SKETCH_BUFFER] Invalid call to `{function}`; only valid Tuple sketch buffers are supported as inputs (such as those produced by the corresponding `tuple_sketch_agg_*` function)."
            )
        };
        let family = *bytes.get(2).ok_or_else(invalid)?;
        let name = family_name(family).ok_or_else(invalid)?;
        if family != FAMILY_TUPLE {
            return exec_err!(
                "[TUPLE_INVALID_INPUT_SKETCH_BUFFER_FAMILY] Invalid call to `{function}`: expected TUPLE sketch family but received {name}. Only valid Tuple sketch buffers (produced by `tuple_sketch_agg_*` functions) are supported as inputs."
            );
        }
        self.read(bytes).ok_or_else(invalid)
    }

    fn read(&mut self, bytes: &[u8]) -> Option<()> {
        let header = bytes.get(..8)?;
        let (preamble_longs, version, sketch_type, flags) =
            (header[0], header[1], header[3], header[5]);
        if !(1..=3).contains(&preamble_longs)
            || !(2..=SERIAL_VERSION).contains(&version)
            || sketch_type != SKETCH_TYPE_COMPACT
        {
            return None;
        }
        self.empty = flags & FLAG_EMPTY != 0;
        self.theta = MAX_THETA;
        let mut offset: usize = 8;
        let count = if self.empty {
            0
        } else if preamble_longs == 1 {
            1
        } else {
            let count = i32::from_le_bytes(bytes.get(8..12)?.try_into().ok()?);
            offset = 16;
            if preamble_longs > 2 {
                self.theta = u64::from_le_bytes(bytes.get(16..24)?.try_into().ok()?);
                offset = 24;
            }
            usize::try_from(count).ok()?
        };
        let entry_size = 8 + V::SIZE + 1;
        let body = bytes.get(offset..offset.checked_add(count.checked_mul(entry_size)?)?)?;
        self.entries.clear();
        for e in body.chunks_exact(entry_size) {
            self.entries.push(Entry {
                hash: u64::from_le_bytes(e[..8].try_into().ok()?),
                value: V::get(&e[8..]),
                mode: Mode::from_byte(e[8 + V::SIZE])?,
            });
        }
        Some(())
    }
}

/// Keys of a map that are already hashes.
#[derive(Default)]
pub(crate) struct HashIdentity(u64);

impl Hasher for HashIdentity {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, _bytes: &[u8]) {
        unreachable!("only u64 keys are hashed")
    }

    fn write_u64(&mut self, value: u64) {
        self.0 = value;
    }
}

type HashTable<V> = HashMap<u64, Entry<V>, BuildHasherDefault<HashIdentity>>;

/// The union of sketches, which also builds the sketch of `tuple_sketch_agg` from its rows. It keeps
/// at most twice `k` entries, trimming to the smallest `k`.
#[derive(Debug, Clone)]
pub(crate) struct Union<V> {
    /// The entries, with an index of their hashes once there are more than [`INDEXED`].
    entries: Vec<Entry<V>>,
    index: Option<HashMap<u64, usize, BuildHasherDefault<HashIdentity>>>,
    theta: u64,
    empty: bool,
    k: usize,
    mode: Mode,
}

/// The most entries a union searches without an index: most groups of an aggregate have few keys.
const INDEXED: usize = 32;

impl<V: Value> Union<V> {
    pub fn new(lg_nom_entries: u8, mode: Mode) -> Self {
        Self {
            entries: vec![],
            index: None,
            theta: MAX_THETA,
            empty: true,
            k: 1 << lg_nom_entries,
            mode,
        }
    }

    /// The position of the entry of `hash`.
    fn find(&self, hash: u64) -> Option<usize> {
        match &self.index {
            Some(index) => index.get(&hash).copied(),
            None => self.entries.iter().position(|e| e.hash == hash),
        }
    }

    fn insert(&mut self, entry: Entry<V>) {
        self.entries.push(entry);
        match &mut self.index {
            Some(index) => {
                index.insert(entry.hash, self.entries.len() - 1);
            }
            None if self.entries.len() > INDEXED => self.reindex(),
            None => {}
        }
    }

    fn reindex(&mut self) {
        self.index = (self.entries.len() > INDEXED).then(|| {
            self.entries
                .iter()
                .enumerate()
                .map(|(i, e)| (e.hash, i))
                .collect()
        });
    }

    /// Adds a row of `tuple_sketch_agg`.
    pub fn update(&mut self, hash: u64, value: V) {
        self.empty = false;
        if hash >= self.theta {
            return;
        }
        let mode = self.mode;
        match self.find(hash) {
            Some(i) => self.entries[i].value.update(value, mode),
            None => {
                let mut entry = Entry {
                    hash,
                    value: V::initial(mode),
                    mode,
                };
                entry.value.update(value, mode);
                self.insert(entry);
                self.bound();
            }
        }
    }

    pub fn union(&mut self, sketch: &TupleSketch<V>) {
        if sketch.empty {
            return;
        }
        self.empty = false;
        self.theta = self.theta.min(sketch.theta);
        for e in &sketch.entries {
            self.merge(*e);
        }
        self.bound();
    }

    /// Adds a theta sketch, its keys with the summary `value`.
    pub fn union_theta(&mut self, sketch: &ThetaParts, value: V) {
        if sketch.empty {
            return;
        }
        self.empty = false;
        self.theta = self.theta.min(sketch.theta);
        for &hash in &sketch.hashes {
            self.merge(Entry {
                hash,
                value,
                mode: self.mode,
            });
        }
        self.bound();
    }

    fn merge(&mut self, entry: Entry<V>) {
        if entry.hash >= self.theta {
            return;
        }
        match self.find(entry.hash) {
            Some(i) => {
                let existing = &mut self.entries[i];
                existing.value = combine(self.mode, existing.value, entry.value);
                existing.mode = self.mode;
            }
            None => self.insert(entry),
        }
    }

    fn bound(&mut self) {
        if self.entries.len() > 2 * self.k {
            self.trim();
        }
    }

    /// Keeps the `k` smallest hashes below theta, theta becoming the next.
    fn trim(&mut self) {
        let theta = self.theta;
        let count = self.entries.len();
        self.entries.retain(|e| e.hash < theta);
        if self.entries.len() > self.k {
            let k = self.k;
            let (_, next, _) = self.entries.select_nth_unstable_by_key(k, |e| e.hash);
            self.theta = next.hash;
            self.entries.truncate(k);
        }
        if self.entries.len() != count {
            self.reindex();
        }
    }

    pub fn result(&mut self) -> TupleSketch<V> {
        self.trim();
        TupleSketch {
            entries: self.entries.clone(),
            theta: self.theta,
            empty: self.empty,
        }
    }

    pub fn into_result(mut self) -> TupleSketch<V> {
        self.trim();
        TupleSketch {
            entries: self.entries,
            theta: self.theta,
            empty: self.empty,
        }
    }

    /// The bytes of the entries and their index.
    pub fn heap_size(&self) -> usize {
        self.entries.capacity() * size_of::<Entry<V>>()
            + self.index.as_ref().map_or(0, |index| {
                index.capacity() * (size_of::<(u64, usize)>() + 1)
            })
    }
}

/// The intersection of sketches, as the Java library's stateful `Intersection`: the first sketch
/// is copied, and every later one keeps the keys it shares, their summaries combined.
#[derive(Debug, Clone)]
pub(crate) struct Intersection<V> {
    entries: HashTable<V>,
    theta: u64,
    empty: bool,
    first: bool,
    mode: Mode,
}

impl<V: Value> Intersection<V> {
    pub fn new(mode: Mode) -> Self {
        Self {
            entries: HashTable::default(),
            theta: MAX_THETA,
            empty: false,
            first: true,
            mode,
        }
    }

    /// Whether any sketch was intersected.
    pub fn has_result(&self) -> bool {
        !self.first
    }

    /// Intersects with a sketch of the `entries`.
    fn intersect_entries(
        &mut self,
        empty: bool,
        theta: u64,
        entries: impl ExactSizeIterator<Item = Entry<V>>,
    ) {
        let first = std::mem::replace(&mut self.first, false);
        if self.empty || empty {
            self.empty = true;
            self.theta = MAX_THETA;
            self.entries.clear();
            return;
        }
        self.theta = self.theta.min(theta);
        if entries.len() == 0 {
            self.entries.clear();
            return;
        }
        if first {
            self.entries = entries.map(|e| (e.hash, e)).collect();
            return;
        }
        if self.entries.is_empty() {
            return;
        }
        let (theta, mode) = (self.theta, self.mode);
        let mut shared = HashTable::default();
        for e in entries {
            if e.hash >= theta {
                continue;
            }
            if let Some(existing) = self.entries.get(&e.hash) {
                shared.insert(
                    e.hash,
                    Entry {
                        hash: e.hash,
                        value: combine(mode, existing.value, e.value),
                        mode,
                    },
                );
            }
        }
        self.entries = shared;
    }

    pub fn intersect(&mut self, sketch: &TupleSketch<V>) {
        self.intersect_entries(sketch.empty, sketch.theta, sketch.entries.iter().copied());
    }

    pub fn intersect_theta(&mut self, sketch: &ThetaParts, value: V) {
        let mode = self.mode;
        self.intersect_entries(
            sketch.empty,
            sketch.theta,
            sketch
                .hashes
                .iter()
                .map(|&hash| Entry { hash, value, mode }),
        );
    }

    pub fn result(&self) -> TupleSketch<V> {
        let theta = self.theta;
        TupleSketch {
            entries: self
                .entries
                .values()
                .filter(|e| e.hash <= theta)
                .copied()
                .collect(),
            theta,
            empty: self.empty,
        }
    }

    /// The bytes of the entries' table, a key, an entry and a control byte per slot.
    pub fn heap_size(&self) -> usize {
        self.entries.capacity() * (size_of::<(u64, Entry<V>)>() + 1)
    }
}

/// The hashes, theta and emptiness of a theta sketch.
#[derive(Debug, Clone)]
pub(crate) struct ThetaParts {
    pub hashes: Vec<u64>,
    pub theta: u64,
    pub empty: bool,
}

/// The state of a sketch for the set operation corner cases of the Java library.
fn state_id(empty: bool, count: usize, theta: u64) -> u8 {
    (if theta == MAX_THETA || empty { 4 } else { 0 })
        | (if count > 0 { 2 } else { 0 })
        | u8::from(empty)
}

/// The keys of `a` that `b` (`b_hashes`, theta `b_theta`) lacks, as the Java library's stateful
/// `AnotB` finds them.
pub(crate) fn difference<V: Value>(
    a: &TupleSketch<V>,
    b_hashes: &[u64],
    b_theta: u64,
    b_empty: bool,
    function: &str,
) -> Result<TupleSketch<V>> {
    let (mut entries, mut theta) = (a.entries.clone(), a.theta);
    let id =
        (state_id(a.empty, entries.len(), theta) << 3) | state_id(b_empty, b_hashes.len(), b_theta);
    match id {
        // A is empty.
        0o55 | 0o56 | 0o52 | 0o50 => (entries, theta) = (vec![], MAX_THETA),
        // B is empty: A as it is.
        0o65 | 0o25 => {}
        // Both have keys.
        0o66 | 0o62 | 0o26 | 0o22 => {
            theta = theta.min(b_theta);
            let b: std::collections::HashSet<u64> =
                b_hashes.iter().copied().filter(|&h| h < theta).collect();
            entries.retain(|e| e.hash != 0 && e.hash < theta && !b.contains(&e.hash));
        }
        // B keeps no keys below its theta.
        0o60 | 0o20 => {
            theta = theta.min(b_theta);
            entries.retain(|e| e.hash < theta);
        }
        // A keeps no keys below its theta.
        0o05 | 0o06 => entries.clear(),
        0o02 | 0o00 => (entries, theta) = (vec![], theta.min(b_theta)),
        _ => {
            return exec_err!("{function}: Possible Corruption: Illegal CornerCase ID: {id:o}");
        }
    }
    // As the Java library's result: without keys, empty unless theta is below its maximum.
    let empty = entries.is_empty() && theta == MAX_THETA;
    Ok(TupleSketch {
        entries,
        theta,
        empty,
    })
}

/// The first half of MurmurHash3 (x64, 128 bits) of `data`.
fn murmur3_h1(data: &[u8], seed: u64) -> u64 {
    const C1: u64 = 0x87c3_7b91_1142_53d5;
    const C2: u64 = 0x4cf5_ad43_2745_937f;
    fn mix1(k: u64) -> u64 {
        k.wrapping_mul(C1).rotate_left(31).wrapping_mul(C2)
    }
    fn mix2(k: u64) -> u64 {
        k.wrapping_mul(C2).rotate_left(33).wrapping_mul(C1)
    }
    fn fmix(mut k: u64) -> u64 {
        k ^= k >> 33;
        k = k.wrapping_mul(0xff51_afd7_ed55_8ccd);
        k ^= k >> 33;
        k = k.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
        k ^ (k >> 33)
    }
    fn word(bytes: &[u8]) -> u64 {
        let mut word = [0; 8];
        word[..bytes.len()].copy_from_slice(bytes);
        u64::from_le_bytes(word)
    }
    let (mut h1, mut h2) = (seed, seed);
    let (blocks, tail) = data.as_chunks::<16>();
    for block in blocks {
        h1 ^= mix1(word(&block[..8]));
        h1 = h1
            .rotate_left(27)
            .wrapping_add(h2)
            .wrapping_mul(5)
            .wrapping_add(0x52dc_e729);
        h2 ^= mix2(word(&block[8..]));
        h2 = h2
            .rotate_left(31)
            .wrapping_add(h1)
            .wrapping_mul(5)
            .wrapping_add(0x3849_5ab5);
    }
    if tail.len() > 8 {
        h2 ^= mix2(word(&tail[8..]));
    }
    if !tail.is_empty() {
        h1 ^= mix1(word(&tail[..tail.len().min(8)]));
    }
    let length = data.len() as u64;
    h1 ^= length;
    h2 ^= length;
    h1 = h1.wrapping_add(h2);
    h2 = h2.wrapping_add(h1);
    h1 = fmix(h1);
    h2 = fmix(h2);
    h1.wrapping_add(h2)
}

/// The hash of a key's bytes, as the Java library's sketches compute it.
fn hash_bytes(bytes: &[u8]) -> u64 {
    murmur3_h1(bytes, UPDATE_SEED) >> 1
}

fn hash_i64(value: i64) -> u64 {
    hash_bytes(&value.to_le_bytes())
}

/// A DOUBLE key as Java's `Double.doubleToLongBits`, with -0.0 as 0.0.
fn hash_f64(value: f64) -> u64 {
    let bits = if value.is_nan() {
        0x7ff8_0000_0000_0000
    } else {
        (value + 0.0).to_bits()
    };
    hash_bytes(&bits.to_le_bytes())
}

/// Calls `f` with the row and hash of every key of `keys` a sketch counts, as Spark's
/// `tuple_sketch_agg_*` updates its sketch: INT keys as BIGINT, FLOAT as DOUBLE, strings by their
/// UTF-8 bytes, arrays by their elements' bytes (NULL elements as zero), NULL and empty keys
/// skipped.
pub(crate) fn for_each_key_hash(
    keys: &ArrayRef,
    function: &str,
    mut f: impl FnMut(usize, u64),
) -> Result<()> {
    fn each<T>(
        values: impl Iterator<Item = Option<T>>,
        mut hash: impl FnMut(T) -> Option<u64>,
        f: &mut impl FnMut(usize, u64),
    ) {
        for (row, value) in values.enumerate() {
            if let Some(h) = value.and_then(&mut hash) {
                f(row, h);
            }
        }
    }
    let bytes = |v: &[u8]| (!v.is_empty()).then(|| hash_bytes(v));
    let mut scratch = Vec::new();
    match keys.data_type() {
        DataType::Int32 => each(
            keys.as_primitive::<Int32Type>().iter(),
            |v| Some(hash_i64(i64::from(v))),
            &mut f,
        ),
        DataType::Int64 => each(
            keys.as_primitive::<Int64Type>().iter(),
            |v| Some(hash_i64(v)),
            &mut f,
        ),
        DataType::Float32 => each(
            keys.as_primitive::<Float32Type>().iter(),
            |v| Some(hash_f64(f64::from(v))),
            &mut f,
        ),
        DataType::Float64 => each(
            keys.as_primitive::<Float64Type>().iter(),
            |v| Some(hash_f64(v)),
            &mut f,
        ),
        DataType::Utf8 => each(
            keys.as_string::<i32>().iter(),
            |v| bytes(v.as_bytes()),
            &mut f,
        ),
        DataType::LargeUtf8 => each(
            keys.as_string::<i64>().iter(),
            |v| bytes(v.as_bytes()),
            &mut f,
        ),
        DataType::Utf8View => each(
            keys.as_string_view().iter(),
            |v| bytes(v.as_bytes()),
            &mut f,
        ),
        DataType::Binary => each(keys.as_binary::<i32>().iter(), bytes, &mut f),
        DataType::LargeBinary => each(keys.as_binary::<i64>().iter(), bytes, &mut f),
        DataType::BinaryView => each(keys.as_binary_view().iter(), bytes, &mut f),
        DataType::List(_) => each(
            keys.as_list::<i32>().iter(),
            |v| array_hash(&v, &mut scratch),
            &mut f,
        ),
        DataType::LargeList(_) => each(
            keys.as_list::<i64>().iter(),
            |v| array_hash(&v, &mut scratch),
            &mut f,
        ),
        DataType::Null => {}
        other => return exec_err!("{function} does not support keys of type {other}"),
    }
    Ok(())
}

/// The hash of an ARRAY<INT> or ARRAY<BIGINT> key, `None` for an empty array.
fn array_hash(values: &ArrayRef, scratch: &mut Vec<u8>) -> Option<u64> {
    if values.is_empty() {
        return None;
    }
    scratch.clear();
    match values.data_type() {
        DataType::Int32 => {
            let values = values.as_primitive::<Int32Type>();
            for row in 0..values.len() {
                let v = if values.is_null(row) {
                    0
                } else {
                    values.value(row)
                };
                scratch.extend_from_slice(&v.to_le_bytes());
            }
        }
        DataType::Int64 => {
            let values = values.as_primitive::<Int64Type>();
            for row in 0..values.len() {
                let v = if values.is_null(row) {
                    0
                } else {
                    values.value(row)
                };
                scratch.extend_from_slice(&v.to_le_bytes());
            }
        }
        _ => return None,
    }
    Some(hash_bytes(scratch))
}

#[cfg(test)]
mod tests {
    use arrow::array::{Int32Array, ListArray, StringArray};
    use arrow::datatypes::Int32Type as I32;

    use super::*;

    fn hex(bytes: &[u8]) -> String {
        bytes.iter().map(|b| format!("{b:02X}")).collect()
    }

    fn sketch_of(keys: &[i64], values: &[f64], lg: u8, mode: Mode) -> TupleSketch<f64> {
        let mut union = Union::new(lg, mode);
        for (k, v) in keys.iter().zip(values) {
            union.update(hash_i64(*k), *v);
        }
        union.result()
    }

    // Hashes of Spark 4.2.1's `tuple_sketch_agg_double` sketches.
    #[test]
    fn hashes_keys_as_spark() -> Result<()> {
        assert_eq!(hash_i64(1), 0x05A1_86BD_CB7D_F915);
        assert_eq!(hash_i64(2), 0x1E9D_7081_12FC_97C3);
        assert_eq!(hash_i64(3), 0x5D69_06DA_C1B3_40BA);
        assert_eq!(hash_f64(1.0), 0x7CA3_D7CA_E5CE_D285);
        assert_eq!(hash_f64(-0.0), 0x2044_80C8_EE61_6BE5);
        assert_eq!(hash_f64(f64::NAN), 0x0A88_4444_D65E_98F5);
        assert_eq!(hash_f64(1.5), 0x0F79_638E_3615_4111);
        assert_eq!(hash_bytes(b"a"), 0x7B01_0785_521D_C117);
        assert_eq!(hash_bytes(b"b"), 0x34E5_C789_B640_7F85);
        assert_eq!(hash_bytes(&[1]), 0x03E8_401E_3300_9F64);
        // DATE and BOOLEAN keys are cast to strings.
        assert_eq!(hash_bytes(b"2024-01-01"), 0x1C27_1D39_8442_B5EC);
        assert_eq!(hash_bytes(b"true"), 0x3C02_D75E_AC7F_E7A1);

        let arrays: ArrayRef = Arc::new(ListArray::from_iter_primitive::<I32, _, _>(vec![
            Some(vec![Some(1), Some(2)]),
            Some(vec![Some(1), None]),
            Some(vec![]),
        ]));
        let mut hashes = vec![];
        for_each_key_hash(&arrays, "test", |row, h| hashes.push((row, h)))?;
        assert_eq!(
            hashes,
            vec![(0, 0x26D9_E39B_1C65_E7F9), (1, 0x05A1_86BD_CB7D_F915)]
        );

        let longs: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>(vec![
            Some(vec![Some(1), Some(2)]),
        ]));
        let mut hashes = vec![];
        for_each_key_hash(&longs, "test", |_, h| hashes.push(h))?;
        assert_eq!(hashes, vec![0x2E7D_4107_0F59_6CAB]);

        let strings: ArrayRef = Arc::new(StringArray::from(vec![Some("a"), Some(""), None]));
        let mut hashes = vec![];
        for_each_key_hash(&strings, "test", |row, h| hashes.push((row, h)))?;
        assert_eq!(hashes, vec![(0, 0x7B01_0785_521D_C117)]);
        let ints: ArrayRef = Arc::new(Int32Array::from(vec![1]));
        let longs: ArrayRef = Arc::new(Int64Array::from(vec![1]));
        let (mut a, mut b) = (0, 0);
        for_each_key_hash(&ints, "test", |_, h| a = h)?;
        for_each_key_hash(&longs, "test", |_, h| b = h)?;
        assert_eq!(a, b);
        Ok(())
    }

    // The bytes of Spark 4.2.1's sketches.
    #[test]
    fn serializes_as_spark() -> Result<()> {
        let sketch = sketch_of(&[1, 1, 2], &[5.0, 1.0, 2.0], 12, Mode::Sum);
        assert_eq!(
            hex(&sketch.serialize()),
            "02030901000ACC93020000000000000015F97DCBBD86A105000000000000184000C397FC1281709D1E000000000000004000"
        );
        let sketch = sketch_of(&[1, 1, 2], &[5.0, 1.0, 2.0], 12, Mode::Max);
        assert_eq!(
            hex(&sketch.serialize()),
            "02030901000ACC93020000000000000015F97DCBBD86A105000000000000144002C397FC1281709D1E000000000000004002"
        );
        assert_eq!(
            hex(&sketch_of(&[1], &[5.0], 12, Mode::Sum).serialize()),
            "01030901000ACC9315F97DCBBD86A105000000000000144000"
        );
        assert_eq!(
            hex(&TupleSketch::<f64>::empty().serialize()),
            "01030901000ECC93"
        );

        let mut union = Union::<i32>::new(12, Mode::Sum);
        for (k, v) in [(1, 5), (1, 1), (2, 2)] {
            union.update(hash_i64(k), v);
        }
        assert_eq!(
            hex(&union.result().serialize()),
            "02030901000ACC93020000000000000015F97DCBBD86A1050600000000C397FC1281709D1E0200000000"
        );
        let mut union = Union::<i32>::new(12, Mode::Sum);
        union.update(hash_i64(1), i32::MAX);
        union.update(hash_i64(1), 1);
        assert_eq!(
            hex(&union.result().serialize()),
            "01030901000ACC9315F97DCBBD86A1050000008000"
        );
        Ok(())
    }

    #[test]
    fn keeps_the_smallest_hashes_as_spark() -> Result<()> {
        let keys: Vec<i64> = (0..1000).collect();
        let sketch = sketch_of(&keys, &[1.0; 1000], 4, Mode::Sum);
        let bytes = sketch.serialize();
        assert_eq!(bytes.len(), 296);
        assert_eq!(
            hex(&bytes[..24]),
            "03030901000ACC93100000000000000094DED6C8A0752A02"
        );
        assert_eq!(sketch.estimate(), 945.5839687772802);
        assert_eq!(sketch.theta_fraction(), 0.016920760639258032);
        assert_eq!(sketch.total(Mode::Sum), 16.0);
        let read = TupleSketch::<f64>::deserialize(&bytes, "test")?;
        assert_eq!(read.serialize(), bytes);

        let keys: Vec<i64> = (0..100_000).collect();
        let sketch = sketch_of(&keys, &vec![1.0; keys.len()], 12, Mode::Sum);
        assert_eq!(sketch.estimate(), 98045.91060164096);
        assert_eq!(sketch.serialize().len(), 69656);
        Ok(())
    }

    #[test]
    fn combines_as_spark() -> Result<()> {
        let a = sketch_of(&[1, 2], &[1.0, 1.0], 12, Mode::Sum);
        let b = sketch_of(&[1, 3], &[2.0, 2.0], 12, Mode::Sum);
        let mut union = Union::new(12, Mode::Max);
        union.union(&a);
        union.union(&b);
        // Key 1 is in both, combined in MAX mode; keys 2 and 3 keep their SUM summaries.
        assert_eq!(
            hex(&union.result().serialize()),
            "02030901000ACC93030000000000000015F97DCBBD86A105000000000000004002C397FC1281709D1E000000000000F03F00BA40B3C1DA06695D000000000000004000"
        );
        let mut intersection = Intersection::new(Mode::Min);
        intersection.intersect(&a);
        intersection.intersect(&b);
        assert_eq!(
            hex(&intersection.result().serialize()),
            "01030901000ACC9315F97DCBBD86A105000000000000F03F01"
        );
        let a_max = sketch_of(&[1, 2], &[1.0, 1.0], 12, Mode::Max);
        let b_hashes: Vec<u64> = b.entries.iter().map(|e| e.hash).collect();
        assert_eq!(
            hex(&difference(&a_max, &b_hashes, MAX_THETA, false, "test")?.serialize()),
            "01030901000ACC93C397FC1281709D1E000000000000F03F02"
        );
        let empty = TupleSketch::<f64>::empty();
        assert_eq!(
            hex(&difference(&a, &[], MAX_THETA, true, "test")?.serialize()),
            hex(&a.serialize())
        );
        assert_eq!(
            hex(&difference(&empty, &b_hashes, MAX_THETA, false, "test")?.serialize()),
            "01030901000ECC93"
        );

        // A theta sketch's keys take the mode's initial summary.
        let mut union = Union::new(12, Mode::Min);
        union.union(&a);
        union.union_theta(
            &ThetaParts {
                hashes: b_hashes.clone(),
                theta: MAX_THETA,
                empty: false,
            },
            f64::initial(Mode::Min),
        );
        assert_eq!(
            hex(&union.result().serialize()),
            "02030901000ACC93030000000000000015F97DCBBD86A105000000000000F03F01C397FC1281709D1E000000000000F03F00BA40B3C1DA06695D000000000000F07F01"
        );

        // Estimates of Spark: a union to 32 keys, an intersection of 64-key sketches.
        let first = sketch_of(&(0..1000).collect::<Vec<_>>(), &[1.0; 1000], 4, Mode::Sum);
        let second = sketch_of(&(500..1500).collect::<Vec<_>>(), &[1.0; 1000], 4, Mode::Sum);
        let mut union = Union::new(5, Mode::Sum);
        union.union(&first);
        union.union(&second);
        let result = union.result();
        assert_eq!(result.estimate(), 1925.9719118707546);
        assert_eq!(result.theta_fraction(), 0.01090358580546591);
        let first = sketch_of(&(0..1000).collect::<Vec<_>>(), &[1.0; 1000], 6, Mode::Sum);
        let second = sketch_of(&(500..1500).collect::<Vec<_>>(), &[1.0; 1000], 6, Mode::Sum);
        let mut intersection = Intersection::new(Mode::Sum);
        intersection.intersect(&first);
        intersection.intersect(&second);
        let result = intersection.result();
        assert_eq!(result.estimate(), 465.5441063349747);
        assert_eq!(result.total(Mode::Sum), 60.0);
        Ok(())
    }

    #[test]
    fn totals_as_spark() {
        let sketch = sketch_of(&[1, 2, 2], &[2.0, 5.0, 1.0], 12, Mode::Sum);
        assert_eq!(sketch.total(Mode::Min), 2.0);
        assert_eq!(sketch.total(Mode::Max), 6.0);
        assert_eq!(sketch.total(Mode::AlwaysOne), 2.0);
        assert_eq!(TupleSketch::<f64>::empty().total(Mode::Min), 0.0);
        let mut union = Union::<i32>::new(12, Mode::Sum);
        union.update(hash_i64(1), i32::MAX);
        union.update(hash_i64(2), i32::MAX);
        assert_eq!(union.result().total(Mode::Sum), 4_294_967_294);
    }

    #[test]
    fn rejects_other_buffers_as_spark() {
        let error = |bytes: &[u8]| match TupleSketch::<f64>::deserialize(bytes, "f") {
            Ok(_) => String::new(),
            Err(e) => e.to_string(),
        };
        assert!(error(&[1, 2]).contains("[TUPLE_INVALID_INPUT_SKETCH_BUFFER]"));
        assert!(error(&[1, 3, 3, 0x3D, 1, 0x1A, 0xCC, 0x93]).contains("received COMPACT"));
        assert!(
            error(&[2, 3, 9, 1, 0, 0x0A, 0xCC, 0x93, 2, 0, 0, 0])
                .contains("[TUPLE_INVALID_INPUT_SKETCH_BUFFER]")
        );
    }
}
