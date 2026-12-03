//! The KLL quantiles sketch of Apache DataSketches (`KllLongsSketch`, `KllFloatsSketch` and
//! `KllDoublesSketch` in `datasketches-java` 6, which Spark's `kll_sketch_*` functions use): the
//! same level capacities, compaction, merging, compact serialization and quantile and rank
//! queries, so that sketches are interchangeable with Spark's and answers match where they are
//! exact. As in Java, a compaction keeps the odd or even items of a level at random.
//! <https://github.com/apache/datasketches-java/blob/6.2.0/src/main/java/org/apache/datasketches/kll/KllHelper.java>

use std::fmt::Write;

use datafusion_common::{Result, exec_err};
use rand::{Rng, RngExt};

pub const DEFAULT_K: u16 = 200;
pub const MIN_K: u16 = 8;
pub const MAX_K: u16 = 65535;
const DEFAULT_M: u8 = 8;
const FAMILY_ID: u8 = 15;
const SERIAL_VERSION_EMPTY_FULL: u8 = 1;
const SERIAL_VERSION_SINGLE: u8 = 2;
const PREAMBLE_INTS_EMPTY_SINGLE: u8 = 2;
const PREAMBLE_INTS_FULL: u8 = 5;
const FLAG_EMPTY: u8 = 1;
const FLAG_LEVEL_ZERO_SORTED: u8 = 2;
const FLAG_SINGLE_ITEM: u8 = 4;
/// The offset of the levels in the compact form, and the header of the updatable form.
const DATA_START: usize = 20;
/// Java defines level capacities to a depth of 60 (`KllHelper.intCapAux`), so a sketch has at
/// most 61 levels.
const MAX_NUM_LEVELS: usize = 61;

/// An item type of a KLL sketch.
pub trait KllItem: Copy + PartialOrd + std::fmt::Debug {
    const SIZE: usize;
    /// The name in Java's summary, `KllKll<Name>Sketch`.
    const NAME: &'static str;
    fn write(self, out: &mut Vec<u8>);
    fn read(bytes: &[u8]) -> Self;
    /// Java ignores NaN floats and doubles.
    fn is_nan(self) -> bool;
    /// Java's `toString` of the item.
    fn java_string(self) -> String;
}

impl KllItem for i64 {
    const SIZE: usize = 8;
    const NAME: &'static str = "Longs";
    fn write(self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.to_le_bytes());
    }
    fn read(bytes: &[u8]) -> Self {
        i64::from_le_bytes(
            bytes
                .get(..8)
                .and_then(|b| b.try_into().ok())
                .unwrap_or_default(),
        )
    }
    fn is_nan(self) -> bool {
        false
    }
    fn java_string(self) -> String {
        self.to_string()
    }
}

impl KllItem for f64 {
    const SIZE: usize = 8;
    const NAME: &'static str = "Doubles";
    fn write(self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.to_le_bytes());
    }
    fn read(bytes: &[u8]) -> Self {
        f64::from_le_bytes(
            bytes
                .get(..8)
                .and_then(|b| b.try_into().ok())
                .unwrap_or_default(),
        )
    }
    fn is_nan(self) -> bool {
        f64::is_nan(self)
    }
    fn java_string(self) -> String {
        java_float_string(format!("{self:e}"), self.is_finite(), self)
    }
}

impl KllItem for f32 {
    const SIZE: usize = 4;
    const NAME: &'static str = "Floats";
    fn write(self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.to_le_bytes());
    }
    fn read(bytes: &[u8]) -> Self {
        f32::from_le_bytes(
            bytes
                .get(..4)
                .and_then(|b| b.try_into().ok())
                .unwrap_or_default(),
        )
    }
    fn is_nan(self) -> bool {
        f32::is_nan(self)
    }
    fn java_string(self) -> String {
        java_float_string(format!("{self:e}"), self.is_finite(), f64::from(self))
    }
}

/// Java's `Double.toString` and `Float.toString` from the shortest digits in Rust's `{:e}`:
/// plain notation from 10^-3 to 10^7, else computerized scientific notation.
fn java_float_string(scientific: String, finite: bool, value: f64) -> String {
    if !finite {
        return if value.is_nan() {
            "NaN".to_string()
        } else if value > 0.0 {
            "Infinity".to_string()
        } else {
            "-Infinity".to_string()
        };
    }
    let (mantissa, exponent) = scientific.split_once('e').unwrap_or((&scientific, "0"));
    let exponent: i32 = exponent.parse().unwrap_or(0);
    let (sign, digits) = match mantissa.strip_prefix('-') {
        Some(rest) => ("-", rest.replace('.', "")),
        None => ("", mantissa.replace('.', "")),
    };
    if (-3..7).contains(&exponent) {
        let point = exponent + 1;
        let (whole, fraction) = if point <= 0 {
            (
                "0".to_string(),
                format!("{}{digits}", "0".repeat((-point) as usize)),
            )
        } else if point as usize >= digits.len() {
            (
                format!("{digits}{}", "0".repeat(point as usize - digits.len())),
                String::new(),
            )
        } else {
            (
                digits[..point as usize].to_string(),
                digits[point as usize..].to_string(),
            )
        };
        let fraction = if fraction.is_empty() {
            "0".to_string()
        } else {
            fraction
        };
        format!("{sign}{whole}.{fraction}")
    } else {
        let fraction = if digits.len() > 1 { &digits[1..] } else { "0" };
        format!("{sign}{}.{fraction}E{exponent}", &digits[..1])
    }
}

/// `KllHelper.intCapAuxAux`: `2k (2/3)^depth`, rounded.
fn int_cap_aux_aux(k: u64, depth: u32) -> u64 {
    let twok = k << 1;
    let tmp = (twok << depth) / 3_u64.pow(depth);
    (tmp + 1) >> 1
}

fn int_cap_aux(k: u64, depth: u32) -> u64 {
    // Past a depth of 30 the capacity of any `k` rounds to 0. Java stops at 60; past 40,
    // `3^depth` overflows a `u64`.
    if depth > 60 {
        return 0;
    }
    if depth <= 30 {
        return int_cap_aux_aux(k, depth);
    }
    let half = depth / 2;
    let rest = depth - half;
    int_cap_aux_aux(int_cap_aux_aux(k, half), rest)
}

/// The capacity of a level: `k (2/3)^depth` below the top, but at least `m`.
fn level_capacity(k: u16, num_levels: usize, height: usize, m: u8) -> usize {
    let depth = (num_levels - height - 1) as u32;
    (int_cap_aux(u64::from(k), depth) as usize).max(usize::from(m))
}

/// The weight of an item at `level`: `2^level`, if a `u64` holds it.
fn level_weight(level: usize) -> Option<u64> {
    1_u64.checked_shl(u32::try_from(level).ok()?)
}

/// `len` bytes of `bytes` from `start`, if it holds them.
fn bytes_at(bytes: &[u8], start: usize, len: usize) -> Option<&[u8]> {
    bytes.get(start..start.checked_add(len)?)
}

fn total_capacity(k: u16, m: u8, num_levels: usize) -> usize {
    (0..num_levels)
        .map(|h| level_capacity(k, num_levels, h, m))
        .sum()
}

/// Keeps the odd or even items of `buf[start..start + length]` in its lower half.
fn randomly_halve_down<T: Copy>(buf: &mut [T], start: usize, length: usize, rng: &mut impl Rng) {
    let half = length / 2;
    let mut j = start + usize::from(rng.random::<bool>());
    for i in start..start + half {
        buf[i] = buf[j];
        j += 2;
    }
}

/// Keeps the odd or even items of `buf[start..start + length]` in its upper half.
fn randomly_halve_up<T: Copy>(buf: &mut [T], start: usize, length: usize, rng: &mut impl Rng) {
    let half = length / 2;
    let mut j = start + length - 1 - usize::from(rng.random::<bool>());
    for i in (start + half..start + length).rev() {
        buf[i] = buf[j];
        j = j.wrapping_sub(2);
    }
}

/// Merges two sorted runs into `out`, taking from `b` on ties as Java does. The runs may overlap
/// the output in the ways compaction uses.
fn merge_sorted<T: KllItem>(
    buf_a: &[T],
    run_a: (usize, usize),
    buf_b: &[T],
    run_b: (usize, usize),
) -> Vec<T> {
    let (mut a, lim_a) = (run_a.0, run_a.0 + run_a.1);
    let (mut b, lim_b) = (run_b.0, run_b.0 + run_b.1);
    let mut out = Vec::with_capacity(run_a.1 + run_b.1);
    while a < lim_a || b < lim_b {
        if a == lim_a {
            out.push(buf_b[b]);
            b += 1;
        } else if b == lim_b || buf_a[a] < buf_b[b] {
            out.push(buf_a[a]);
            a += 1;
        } else {
            out.push(buf_b[b]);
            b += 1;
        }
    }
    out
}

fn sort_items<T: KllItem>(items: &mut [T]) {
    items.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
}

/// A KLL sketch in Java's heap layout: `items[levels[0]..]` holds the retained items, level `l`
/// at `items[levels[l]..levels[l + 1]]`, with free space for level 0 below `levels[0]`.
#[derive(Debug, Clone)]
pub struct KllSketch<T: KllItem> {
    k: u16,
    m: u8,
    min_k: u16,
    n: u64,
    levels: Vec<usize>,
    items: Vec<T>,
    min: Option<T>,
    max: Option<T>,
    level_zero_sorted: bool,
}

impl<T: KllItem> KllSketch<T> {
    pub fn new(k: u16) -> Self {
        let k = k.clamp(MIN_K, MAX_K);
        let capacity = usize::from(k);
        Self {
            k,
            m: DEFAULT_M,
            min_k: k,
            n: 0,
            levels: vec![capacity, capacity],
            items: Vec::with_capacity(capacity),
            min: None,
            max: None,
            level_zero_sorted: false,
        }
        .with_items(capacity)
    }

    fn with_items(mut self, capacity: usize) -> Self {
        self.items = vec![T::read(&vec![0; T::SIZE]); capacity];
        self
    }

    pub fn n(&self) -> u64 {
        self.n
    }

    pub fn k(&self) -> u16 {
        self.k
    }

    pub fn is_empty(&self) -> bool {
        self.n == 0
    }

    fn num_levels(&self) -> usize {
        self.levels.len() - 1
    }

    fn num_retained(&self) -> usize {
        self.levels[self.num_levels()] - self.levels[0]
    }

    fn level_size(&self, level: usize) -> usize {
        if level >= self.num_levels() {
            0
        } else {
            self.levels[level + 1] - self.levels[level]
        }
    }

    pub fn update(&mut self, item: T) {
        if item.is_nan() {
            return;
        }
        self.update_min_max(item, item);
        if self.levels[0] == 0 {
            self.compress_while_updating(&mut rand::rng());
        }
        self.n = self.n.saturating_add(1);
        self.level_zero_sorted = false;
        self.levels[0] -= 1;
        self.items[self.levels[0]] = item;
    }

    fn update_min_max(&mut self, min: T, max: T) {
        self.min = Some(match self.min {
            Some(m) if m <= min => m,
            _ => min,
        });
        self.max = Some(match self.max {
            Some(m) if m >= max => m,
            _ => max,
        });
    }

    fn find_level_to_compact(&self) -> usize {
        let num_levels = self.num_levels();
        let mut level = 0;
        loop {
            let size = self.levels[level + 1] - self.levels[level];
            if level + 1 >= num_levels || size >= level_capacity(self.k, num_levels, level, self.m)
            {
                return level;
            }
            level += 1;
        }
    }

    fn add_empty_top_level(&mut self) {
        let num_levels = self.num_levels();
        let delta = level_capacity(self.k, num_levels + 1, 0, self.m);
        let total = self.levels[num_levels] + delta;
        for level in self.levels.iter_mut() {
            *level += delta;
        }
        self.levels.push(total);
        let mut items = vec![T::read(&vec![0; T::SIZE]); delta];
        items.append(&mut self.items);
        self.items = items;
    }

    /// `compressWhileUpdatingSketch`: halves the lowest full level into the one above.
    fn compress_while_updating(&mut self, rng: &mut impl Rng) {
        let level = self.find_level_to_compact();
        if level == self.num_levels() - 1 {
            self.add_empty_top_level();
        }
        let raw_beg = self.levels[level];
        let raw_end = self.levels[level + 1];
        let pop_above = self.levels[level + 2] - raw_end;
        let raw_pop = raw_end - raw_beg;
        let odd = raw_pop % 2 == 1;
        let adj_beg = if odd { raw_beg + 1 } else { raw_beg };
        let adj_pop = if odd { raw_pop - 1 } else { raw_pop };
        let half = adj_pop / 2;
        if level == 0 {
            sort_items(&mut self.items[adj_beg..adj_beg + adj_pop]);
        }
        if pop_above == 0 {
            randomly_halve_up(&mut self.items, adj_beg, adj_pop, rng);
        } else {
            randomly_halve_down(&mut self.items, adj_beg, adj_pop, rng);
            let merged = merge_sorted(
                &self.items,
                (adj_beg, half),
                &self.items,
                (raw_end, pop_above),
            );
            self.items[adj_beg + half..adj_beg + half + merged.len()].copy_from_slice(&merged);
        }
        self.levels[level + 1] -= half;
        if odd {
            self.levels[level] = self.levels[level + 1] - 1;
            self.items[self.levels[level]] = self.items[raw_beg];
        } else {
            self.levels[level] = self.levels[level + 1];
        }
        if level > 0 {
            let amount = raw_beg - self.levels[0];
            self.items.copy_within(
                self.levels[0]..self.levels[0] + amount,
                self.levels[0] + half,
            );
        }
        for l in 0..level {
            self.levels[l] += half;
        }
    }

    /// `KllHelper.mergeImpl`: the other sketch's level 0 as updates, then its higher levels merged
    /// level by level and compressed.
    pub fn merge(&mut self, other: &KllSketch<T>) {
        if other.is_empty() {
            return;
        }
        let rng = &mut rand::rng();
        let final_n = self.n.saturating_add(other.n);
        let my_min_k = self.min_k;
        for i in other.levels[0]..other.levels[1] {
            let item = other.items[i];
            if self.levels[0] == 0 {
                self.compress_while_updating(rng);
            }
            self.level_zero_sorted = false;
            self.levels[0] -= 1;
            self.items[self.levels[0]] = item;
        }
        if other.num_levels() > 1 {
            let my_levels = self.num_levels();
            let provisional = my_levels.max(other.num_levels());
            let mut work: Vec<T> = vec![];
            let mut work_levels = vec![0_usize];
            work.extend_from_slice(&self.items[self.levels[0]..self.levels[1]]);
            work_levels.push(work.len());
            for level in 1..provisional {
                let (mine, theirs) = (self.level_size(level), other.level_size(level));
                if mine > 0 && theirs > 0 {
                    let merged = merge_sorted(
                        &self.items,
                        (self.levels[level], mine),
                        &other.items,
                        (other.levels[level], theirs),
                    );
                    work.extend_from_slice(&merged);
                } else if mine > 0 {
                    work.extend_from_slice(
                        &self.items[self.levels[level]..self.levels[level] + mine],
                    );
                } else if theirs > 0 {
                    work.extend_from_slice(
                        &other.items[other.levels[level]..other.levels[level] + theirs],
                    );
                }
                work_levels.push(work.len());
            }
            let (num_levels, capacity, out, out_levels) = general_compress(
                self.k,
                self.m,
                provisional,
                work,
                work_levels,
                self.level_zero_sorted,
                rng,
            );
            let count = out_levels[num_levels] - out_levels[0];
            // At least the items left, whatever the levels of a sketch read from bytes.
            let capacity = capacity.max(count);
            let shift = capacity - count;
            let mut items = vec![T::read(&vec![0; T::SIZE]); capacity];
            items[shift..].copy_from_slice(&out[out_levels[0]..out_levels[num_levels]]);
            self.items = items;
            self.levels = out_levels[..=num_levels]
                .iter()
                .map(|l| l + shift - out_levels[0])
                .collect();
        }
        self.n = final_n;
        if other.num_levels() > 1 {
            self.min_k = my_min_k.min(other.min_k);
        }
        if let (Some(min), Some(max)) = (other.min, other.max) {
            self.update_min_max(min, max);
        }
    }

    /// The retained items sorted, with their cumulative weights.
    fn sorted_view(&self) -> (Vec<T>, Vec<u64>) {
        let mut weighted: Vec<(T, u64)> = Vec::with_capacity(self.num_retained());
        for level in 0..self.num_levels() {
            let weight = level_weight(level).unwrap_or(u64::MAX);
            for i in self.levels[level]..self.levels[level + 1] {
                weighted.push((self.items[i], weight));
            }
        }
        weighted.sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap_or(std::cmp::Ordering::Equal));
        let mut total = 0;
        weighted
            .into_iter()
            .map(|(item, weight)| {
                total = u64::saturating_add(total, weight);
                (item, total)
            })
            .unzip()
    }

    /// The item at normalized `rank` (`INCLUSIVE`): the first whose cumulative weight reaches
    /// `ceil(rank * n)`; `None` for an empty sketch.
    #[cfg(test)]
    pub fn quantile(&self, rank: f64) -> Option<T> {
        self.quantiles(&[rank]).pop().flatten()
    }

    pub fn quantiles(&self, ranks: &[f64]) -> Vec<Option<T>> {
        if self.is_empty() {
            return vec![None; ranks.len()];
        }
        let (items, weights) = self.sorted_view();
        ranks
            .iter()
            .map(|rank| {
                let natural = (rank * self.n as f64).ceil() as u64;
                let index = weights.partition_point(|w| *w < natural);
                items.get(index).or(items.last()).copied()
            })
            .collect()
    }

    /// The normalized rank of `item` (`INCLUSIVE`): the weight of items at most `item` over `n`.
    pub fn ranks(&self, items: &[T]) -> Vec<Option<f64>> {
        if self.is_empty() {
            return vec![None; items.len()];
        }
        let (sorted, weights) = self.sorted_view();
        items
            .iter()
            .map(|item| {
                let count = sorted.partition_point(|x| x <= item);
                let weight = if count == 0 { 0 } else { weights[count - 1] };
                Some(weight as f64 / self.n as f64)
            })
            .collect()
    }

    /// `toByteArray`: Java's compact form.
    pub fn to_bytes(&self) -> Vec<u8> {
        let k = self.k.to_le_bytes();
        if self.is_empty() {
            return vec![
                PREAMBLE_INTS_EMPTY_SINGLE,
                SERIAL_VERSION_EMPTY_FULL,
                FAMILY_ID,
                FLAG_EMPTY,
                k[0],
                k[1],
                self.m,
                0,
            ];
        }
        if self.n == 1 {
            let mut bytes = vec![
                PREAMBLE_INTS_EMPTY_SINGLE,
                SERIAL_VERSION_SINGLE,
                FAMILY_ID,
                FLAG_SINGLE_ITEM,
                k[0],
                k[1],
                self.m,
                0,
            ];
            self.items[self.levels[0]].write(&mut bytes);
            return bytes;
        }
        let flags = if self.level_zero_sorted {
            FLAG_LEVEL_ZERO_SORTED
        } else {
            0
        };
        let mut bytes = vec![
            PREAMBLE_INTS_FULL,
            SERIAL_VERSION_EMPTY_FULL,
            FAMILY_ID,
            flags,
            k[0],
            k[1],
            self.m,
            0,
        ];
        bytes.extend_from_slice(&self.n.to_le_bytes());
        bytes.extend_from_slice(&self.min_k.to_le_bytes());
        bytes.push(self.num_levels() as u8);
        bytes.push(0);
        for level in &self.levels[..self.num_levels()] {
            bytes.extend_from_slice(&(*level as u32).to_le_bytes());
        }
        if let (Some(min), Some(max)) = (self.min, self.max) {
            min.write(&mut bytes);
            max.write(&mut bytes);
        }
        for item in &self.items[self.levels[0]..] {
            item.write(&mut bytes);
        }
        bytes
    }

    /// `heapify` of the compact form, with the checks of Java's `KllMemoryValidate` and more:
    /// the header, `k`, `m`, at most `MAX_NUM_LEVELS` levels, ascending level offsets within the
    /// capacity, `min_k` from `MIN_K` to `k`, the items present, and `n` equal to the weight of
    /// the retained items, as compaction and merging keep it.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self> {
        let invalid = || exec_err!("not a valid KLL {} sketch", T::NAME.to_lowercase());
        let Some(
            &[
                preamble_ints,
                serial_version,
                family,
                flags,
                k_low,
                k_high,
                m,
                _,
            ],
        ) = bytes.get(..8)
        else {
            return invalid();
        };
        if family != FAMILY_ID
            || (serial_version != SERIAL_VERSION_EMPTY_FULL
                && serial_version != SERIAL_VERSION_SINGLE)
        {
            return invalid();
        }
        let k = u16::from_le_bytes([k_low, k_high]);
        if !(MIN_K..=MAX_K).contains(&k) || m != DEFAULT_M {
            return invalid();
        }
        let mut sketch = Self::new(k);
        if flags & FLAG_EMPTY != 0 {
            return if preamble_ints == PREAMBLE_INTS_EMPTY_SINGLE {
                Ok(sketch)
            } else {
                invalid()
            };
        }
        if flags & FLAG_SINGLE_ITEM != 0 || serial_version == SERIAL_VERSION_SINGLE {
            let Some(item) = bytes_at(bytes, 8, T::SIZE) else {
                return invalid();
            };
            if preamble_ints != PREAMBLE_INTS_EMPTY_SINGLE {
                return invalid();
            }
            sketch.update(T::read(item));
            return Ok(sketch);
        }
        if preamble_ints != PREAMBLE_INTS_FULL {
            return invalid();
        }
        let (Some(n), Some(min_k), Some(&num_levels)) = (
            bytes_at(bytes, 8, 8).and_then(|b| <[u8; 8]>::try_from(b).ok()),
            bytes_at(bytes, 16, 2).and_then(|b| <[u8; 2]>::try_from(b).ok()),
            bytes.get(18),
        ) else {
            return invalid();
        };
        let (n, min_k, num_levels) = (
            u64::from_le_bytes(n),
            u16::from_le_bytes(min_k),
            usize::from(num_levels),
        );
        if !(1..=MAX_NUM_LEVELS).contains(&num_levels) || !(MIN_K..=k).contains(&min_k) {
            return invalid();
        }
        let capacity = total_capacity(k, m, num_levels);
        let Some(offsets) = bytes_at(bytes, DATA_START, 4 * num_levels) else {
            return invalid();
        };
        let mut levels: Vec<usize> = offsets
            .as_chunks::<4>()
            .0
            .iter()
            .map(|b| u32::from_le_bytes(*b) as usize)
            .collect();
        levels.push(capacity);
        if levels.windows(2).any(|w| w[0] > w[1]) {
            return invalid();
        }
        let free = levels[0];
        let retained = capacity - free;
        let min_at = DATA_START + 4 * num_levels;
        let (Some(min), Some(max), Some(payload)) = (
            bytes_at(bytes, min_at, T::SIZE),
            bytes_at(bytes, min_at + T::SIZE, T::SIZE),
            retained
                .checked_mul(T::SIZE)
                .and_then(|length| bytes_at(bytes, min_at + 2 * T::SIZE, length)),
        ) else {
            return invalid();
        };
        let weight = levels
            .windows(2)
            .enumerate()
            .try_fold(0_u64, |total, (level, w)| {
                let size = u64::try_from(w[1] - w[0]).ok()?;
                total.checked_add(size.checked_mul(level_weight(level)?)?)
            });
        if weight != Some(n) {
            return invalid();
        }
        sketch.min = Some(T::read(min));
        sketch.max = Some(T::read(max));
        sketch = sketch.with_items(free);
        sketch
            .items
            .extend(payload.chunks_exact(T::SIZE).map(T::read));
        sketch.levels = levels;
        sketch.n = n;
        sketch.min_k = min_k;
        sketch.level_zero_sorted = flags & FLAG_LEVEL_ZERO_SORTED != 0;
        Ok(sketch)
    }

    /// `toString`: Java's summary.
    pub fn summary(&self) -> String {
        let epsilon = |pmf: bool| {
            let k = f64::from(self.min_k);
            let error = if pmf {
                2.446 / k.powf(0.9433)
            } else {
                2.296 / k.powf(0.9723)
            };
            format!("{:.3}%", error * 100.0)
        };
        let capacity = self.levels[self.num_levels()];
        let updatable_bytes =
            DATA_START + (self.num_levels() + 1) * 4 + 2 * T::SIZE + capacity * T::SIZE;
        let compact_bytes = self.to_bytes().len();
        let item = |v: Option<T>| v.map_or_else(|| "NaN".to_string(), T::java_string);
        let mut s = String::new();
        let _ = write!(s, "\n### KllKll{}Sketch Summary:\n", T::NAME);
        for (name, value) in [
            ("K", self.k.to_string()),
            ("Dynamic min K", self.min_k.to_string()),
            ("M", self.m.to_string()),
            ("N", self.n.to_string()),
            ("Epsilon", epsilon(false)),
            ("Epsilon PMF", epsilon(true)),
            ("Empty", self.is_empty().to_string()),
            ("Estimation Mode", (self.num_levels() > 1).to_string()),
            ("Levels", self.num_levels().to_string()),
            ("Level 0 Sorted", self.level_zero_sorted.to_string()),
            ("Capacity Items", capacity.to_string()),
            ("Retained Items", self.num_retained().to_string()),
            ("Free Space", self.levels[0].to_string()),
            ("ReadOnly", "false".to_string()),
            ("Updatable Storage Bytes", updatable_bytes.to_string()),
            ("Compact Storage Bytes", compact_bytes.to_string()),
            ("Min Item", item(self.min)),
            ("Max Item", item(self.max)),
        ] {
            let _ = writeln!(s, "   {name:<23}: {value}");
        }
        s.push_str("### End sketch summary\n");
        s
    }
}

/// `generalCompress`: compacts the over-full levels of `buf` from the bottom up until the items
/// fit the capacity of the levels; returns the levels, the capacity, the items and their levels.
fn general_compress<T: KllItem>(
    k: u16,
    m: u8,
    num_levels_in: usize,
    mut buf: Vec<T>,
    mut in_levels: Vec<usize>,
    level_zero_sorted: bool,
    rng: &mut impl Rng,
) -> (usize, usize, Vec<T>, Vec<usize>) {
    let mut num_levels = num_levels_in;
    let mut count = in_levels[num_levels] - in_levels[0];
    let mut target = total_capacity(k, m, num_levels);
    let mut out: Vec<T> = Vec::with_capacity(buf.len());
    let mut out_levels = vec![0_usize];
    let mut level = 0;
    loop {
        if level == num_levels - 1 {
            in_levels.push(in_levels[level + 1]);
        }
        let raw_beg = in_levels[level];
        let raw_lim = in_levels[level + 1];
        let raw_pop = raw_lim - raw_beg;
        if count < target || raw_pop < level_capacity(k, num_levels, level, m) {
            out.extend_from_slice(&buf[raw_beg..raw_lim]);
            out_levels.push(out.len());
        } else {
            let pop_above = in_levels[level + 2] - raw_lim;
            let odd = raw_pop % 2 == 1;
            let adj_beg = if odd { raw_beg + 1 } else { raw_beg };
            let adj_pop = if odd { raw_pop - 1 } else { raw_pop };
            let half = adj_pop / 2;
            if odd {
                out.push(buf[raw_beg]);
            }
            out_levels.push(out.len());
            if level == 0 && !level_zero_sorted {
                sort_items(&mut buf[adj_beg..adj_beg + adj_pop]);
            }
            if pop_above == 0 {
                // The kept half is the upper half of this level, which becomes the level above.
                randomly_halve_up(&mut buf, adj_beg, adj_pop, rng);
            } else {
                randomly_halve_down(&mut buf, adj_beg, adj_pop, rng);
                let merged = merge_sorted(&buf, (adj_beg, half), &buf, (raw_lim, pop_above));
                buf[adj_beg + half..adj_beg + half + merged.len()].copy_from_slice(&merged);
            }
            count -= half;
            in_levels[level + 1] -= half;
            if level == num_levels - 1 {
                num_levels += 1;
                target += level_capacity(k, num_levels, 0, m);
            }
        }
        if level == num_levels - 1 {
            break;
        }
        level += 1;
    }
    (num_levels, target, out, out_levels)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hex(bytes: &[u8]) -> String {
        bytes.iter().map(|b| format!("{b:02x}")).collect()
    }

    fn sequence(k: u16, n: i64) -> KllSketch<i64> {
        let mut sketch = KllSketch::new(k);
        for i in 0..n {
            sketch.update(i);
        }
        sketch
    }

    fn layout(sketch: &KllSketch<i64>) -> (usize, usize, Vec<usize>) {
        (
            sketch.num_retained(),
            sketch.to_bytes().len(),
            sketch.levels[..sketch.num_levels()].to_vec(),
        )
    }

    // The bytes and layouts are those of `datasketches-java` 6.2.0.
    #[test]
    fn small_sketches_serialize_as_java() -> Result<()> {
        let sketch = sequence(200, 0);
        assert_eq!(hex(&sketch.to_bytes()), "02010f01c8000800");
        let mut one = KllSketch::<i64>::new(200);
        one.update(42);
        assert_eq!(hex(&one.to_bytes()), "02020f04c80008002a00000000000000");
        let mut three = KllSketch::<i64>::new(200);
        for v in [1, 2, 3] {
            three.update(v);
        }
        assert_eq!(
            hex(&three.to_bytes()),
            "05010f00c80008000300000000000000c8000100c500000001000000000000000300000000000000030000000000000002000000000000000100000000000000"
        );
        assert_eq!(three.quantile(0.5), Some(2));
        assert_eq!(three.ranks(&[2]), vec![Some(2.0 / 3.0)]);
        let mut floats = KllSketch::<f32>::new(200);
        for v in [1.0, 2.0, 3.0] {
            floats.update(v);
        }
        assert_eq!(
            hex(&floats.to_bytes()),
            "05010f00c80008000300000000000000c8000100c50000000000803f0000404000004040000000400000803f"
        );
        assert_eq!(
            floats.quantiles(&[0.1, 0.5, 0.9]),
            vec![Some(1.0), Some(2.0), Some(3.0)]
        );
        let back = KllSketch::<i64>::from_bytes(&three.to_bytes())?;
        assert_eq!(back.to_bytes(), three.to_bytes());
        Ok(())
    }

    #[test]
    fn compaction_keeps_javas_layout() {
        assert_eq!(layout(&sequence(200, 200)), (200, 1640, vec![0]));
        assert_eq!(layout(&sequence(200, 201)), (101, 852, vec![232, 233]));
        assert_eq!(
            layout(&sequence(200, 1000)),
            (324, 2640, vec![98, 196, 197])
        );
        assert_eq!(
            layout(&sequence(200, 100_000)),
            (582, 4728, vec![3, 15, 15, 60, 60, 92, 173, 218, 219])
        );
        assert_eq!(
            layout(&sequence(8, 1000)),
            (52, 480, vec![4, 6, 11, 30, 36, 36, 49])
        );
        assert_eq!(
            layout(&sequence(8, 100_000)),
            (
                98,
                872,
                vec![6, 12, 13, 21, 36, 42, 49, 56, 56, 71, 77, 77, 86]
            )
        );
    }

    #[test]
    fn merges_keep_javas_layout() {
        let mut a = sequence(200, 1000);
        let mut b = KllSketch::<i64>::new(200);
        for i in 0..5000 {
            b.update(i * 3);
        }
        a.merge(&b);
        assert_eq!(a.n(), 6000);
        assert_eq!(layout(&a), (479, 3888, vec![42, 42, 42, 42, 250]));
        let mut small = sequence(100, 50);
        small.merge(&sequence(200, 3000));
        assert_eq!(layout(&small), (219, 1808, vec![42, 42, 43, 43, 98]));
        let summary = small.summary();
        assert!(
            summary.contains("   Epsilon                : 2.608%\n"),
            "{summary}"
        );
        assert!(
            summary.contains("   Updatable Storage Bytes: 2148\n"),
            "{summary}"
        );
        assert!(
            summary.contains("   Max Item               : 2999\n"),
            "{summary}"
        );
    }

    #[test]
    fn sketches_round_trip() -> Result<()> {
        let mut merged = sequence(200, 1000);
        let mut other = KllSketch::<i64>::new(100);
        for i in 0..5000 {
            other.update(i * 3);
        }
        merged.merge(&other);
        for sketch in [
            sequence(200, 2),
            sequence(200, 100_000),
            sequence(8, 100_000),
            merged,
        ] {
            let bytes = sketch.to_bytes();
            let back = KllSketch::<i64>::from_bytes(&bytes)?;
            assert_eq!(back.to_bytes(), bytes);
            assert_eq!(back.n(), sketch.n());
            assert_eq!(
                back.quantiles(&[0.0, 0.25, 0.5, 0.99, 1.0]),
                sketch.quantiles(&[0.0, 0.25, 0.5, 0.99, 1.0])
            );
        }
        Ok(())
    }

    #[test]
    fn forged_sketches_are_errors() {
        let valid = sequence(200, 1000).to_bytes();
        let read = |bytes: &[u8]| KllSketch::<i64>::from_bytes(bytes).is_ok();
        assert!(read(&valid));
        let patched = |at: usize, value: u8| {
            let mut bytes = valid.clone();
            if let Some(byte) = bytes.get_mut(at) {
                *byte = value;
            }
            bytes
        };
        // 255 levels; 62 levels, one more than Java's capacities allow.
        assert!(!read(&patched(18, 255)));
        assert!(!read(&patched(18, 62)));
        // No levels; a serial version of 3 (the updatable form); a `min_k` below 8 or above `k`.
        assert!(!read(&patched(18, 0)));
        assert!(!read(&patched(1, 3)));
        assert!(!read(&patched(16, 7)));
        assert!(!read(&patched(17, 1)));
        // An `n` that is not the weight of the items.
        assert!(!read(&patched(8, valid[8].wrapping_add(1))));
        for length in 0..valid.len() {
            assert!(!read(&valid[..length]), "{length} bytes");
        }
        // 255 levels in a buffer long enough for their offsets and items.
        let mut levels = vec![0; DATA_START + 4 * 255 + 16];
        levels[..8].copy_from_slice(&[5, 1, 15, 0, 200, 0, 8, 0]);
        levels[8] = 2;
        levels[16] = 200;
        levels[18] = 255;
        assert!(!read(&levels));
    }

    #[test]
    fn capacities_do_not_overflow_past_javas_levels() {
        assert_eq!(int_cap_aux(65535, 60), 0);
        assert_eq!(int_cap_aux(65535, 61), 0);
        assert_eq!(int_cap_aux(65535, 255), 0);
        assert_eq!(level_capacity(200, 255, 0, 8), 8);
        assert_eq!(level_weight(63), Some(1 << 63));
        assert_eq!(level_weight(64), None);
    }

    #[test]
    fn summaries_are_javas() {
        let mut three = KllSketch::<i64>::new(200);
        for v in [1, 2, 3] {
            three.update(v);
        }
        assert_eq!(
            three.summary(),
            "\n### KllKllLongsSketch Summary:\n   K                      : 200\n   Dynamic min K          : 200\n   M                      : 8\n   N                      : 3\n   Epsilon                : 1.329%\n   Epsilon PMF            : 1.652%\n   Empty                  : false\n   Estimation Mode        : false\n   Levels                 : 1\n   Level 0 Sorted         : false\n   Capacity Items         : 200\n   Retained Items         : 3\n   Free Space             : 197\n   ReadOnly               : false\n   Updatable Storage Bytes: 1644\n   Compact Storage Bytes  : 64\n   Min Item               : 1\n   Max Item               : 3\n### End sketch summary\n"
        );
        assert_eq!(1.0_f64.java_string(), "1.0");
        assert_eq!(1.0e7_f64.java_string(), "1.0E7");
        assert_eq!(0.001_f64.java_string(), "0.001");
        assert_eq!(1.25e-4_f64.java_string(), "1.25E-4");
        assert_eq!(1234.5_f32.java_string(), "1234.5");
    }
}
