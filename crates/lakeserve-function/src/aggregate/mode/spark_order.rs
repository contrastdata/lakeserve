//! The value that Spark's `mode` returns among equally frequent values when `deterministic` is
//! false.
//!
//! Spark counts the values in an `OpenHashMap` and returns the first most frequent value that the
//! map's iteration visits, which goes slot by slot. A value's slot is the Murmur3 hash of its Java
//! `hashCode`, masked to the map's capacity, probing `+1`, `+2`, `+3`, ... further while slots are
//! taken. The map starts with 64 slots and doubles, re-inserting slot by slot, once more than 70%
//! of them are taken. A group's values pass through three such maps: the partial aggregation
//! counts the rows into one, the final aggregation reads its entries into a second, and merges
//! those into its own buffer, a third. [`visit_order`] replays the three from the order in which
//! the values were first seen, which gives Spark's answer when it reads the rows as one partition.

use datafusion::arrow::datatypes::{DataType, TimeUnit};

const INITIAL_CAPACITY: usize = 64;
const LOAD_FACTOR: f64 = 0.7;

/// The indices of `hash_codes`, distinct values in the order they were first seen, in the order
/// that Spark's map visits them.
pub(super) fn visit_order(hash_codes: &[i32]) -> Vec<usize> {
    let mut table = Table::new();
    for key in 0..hash_codes.len() {
        table.insert(key, hash_codes);
    }
    for _ in 0..2 {
        let mut next = Table::new();
        for key in table.keys() {
            next.insert(key, hash_codes);
        }
        table = next;
    }
    table.keys().collect()
}

/// Spark's `OpenHashSet` of distinct keys, each an index into the hash codes.
struct Table {
    slots: Vec<Option<usize>>,
    size: usize,
}

impl Table {
    fn new() -> Self {
        Self {
            slots: vec![None; INITIAL_CAPACITY],
            size: 0,
        }
    }

    fn insert(&mut self, key: usize, hash_codes: &[i32]) {
        place(&mut self.slots, key, hash_codes);
        self.size += 1;
        if self.size > (LOAD_FACTOR * self.slots.len() as f64) as usize {
            let mut slots = vec![None; self.slots.len() * 2];
            for key in self.keys() {
                place(&mut slots, key, hash_codes);
            }
            self.slots = slots;
        }
    }

    fn keys(&self) -> impl Iterator<Item = usize> + '_ {
        self.slots.iter().flatten().copied()
    }
}

fn place(slots: &mut [Option<usize>], key: usize, hash_codes: &[i32]) {
    let mask = slots.len() - 1;
    let mut position = murmur3_int(hash_codes[key]) as u32 as usize & mask;
    let mut delta = 1;
    while slots[position].is_some() {
        position = (position + delta) & mask;
        delta += 1;
    }
    slots[position] = Some(key);
}

/// The Java `hashCode` of an integer, date, timestamp or time value of `data_type` as Spark keeps
/// it: an `Integer` for `TINYINT`, `SMALLINT`, `INT` and `DATE` (days), a `Long` for `BIGINT`,
/// timestamps (microseconds) and times (nanoseconds of the day).
pub(super) fn integer_hash_code(data_type: &DataType, value: i64) -> i32 {
    match data_type {
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Date32
        | DataType::Interval(_) => value as i32,
        DataType::Date64 => value.div_euclid(86_400_000) as i32,
        DataType::Timestamp(unit, _) => long_hash_code(match unit {
            TimeUnit::Second => value.saturating_mul(1_000_000),
            TimeUnit::Millisecond => value.saturating_mul(1_000),
            TimeUnit::Microsecond => value,
            TimeUnit::Nanosecond => value.div_euclid(1_000),
        }),
        DataType::Time32(TimeUnit::Second) => long_hash_code(value.saturating_mul(1_000_000_000)),
        DataType::Time32(_) => long_hash_code(value.saturating_mul(1_000_000)),
        DataType::Time64(TimeUnit::Microsecond) => long_hash_code(value.saturating_mul(1_000)),
        _ => long_hash_code(value),
    }
}

/// `Long.hashCode`.
fn long_hash_code(value: i64) -> i32 {
    (value ^ ((value as u64) >> 32) as i64) as i32
}

/// `Float.hashCode`, of the value's bits with NaN made canonical.
pub(super) fn float_hash_code(value: f32) -> i32 {
    if value.is_nan() {
        0x7fc0_0000
    } else {
        value.to_bits() as i32
    }
}

/// `Double.hashCode`, of the value's bits with NaN made canonical.
pub(super) fn double_hash_code(value: f64) -> i32 {
    let bits = if value.is_nan() {
        0x7ff8_0000_0000_0000
    } else {
        value.to_bits()
    };
    long_hash_code(bits as i64)
}

/// `UTF8String.hashCode`: Spark's `Murmur3_x86_32.hashUnsafeBytes` of the UTF-8 bytes with seed
/// 42, which hashes the bytes after the last whole four one by one.
pub(super) fn string_hash_code(bytes: &[u8]) -> i32 {
    let (words, rest) = bytes.as_chunks::<4>();
    let mut h1 = 42;
    for word in words {
        h1 = mix_h1(h1, mix_k1(i32::from_le_bytes(*word)));
    }
    for &byte in rest {
        h1 = mix_h1(h1, mix_k1(byte as i8 as i32));
    }
    fmix(h1, bytes.len() as i32)
}

/// `Arrays.hashCode` of a `byte[]`.
pub(super) fn binary_hash_code(bytes: &[u8]) -> i32 {
    bytes.iter().fold(1_i32, |hash, &byte| {
        hash.wrapping_mul(31).wrapping_add(i32::from(byte as i8))
    })
}

/// Murmur3 (x86, 32 bits, seed 0) of a 4-byte integer, as `OpenHashSet` hashes a hash code.
fn murmur3_int(value: i32) -> i32 {
    fmix(mix_h1(0, mix_k1(value)), 4)
}

fn mix_k1(k1: i32) -> i32 {
    k1.wrapping_mul(0xcc9e_2d51_u32 as i32)
        .rotate_left(15)
        .wrapping_mul(0x1b87_3593)
}

fn mix_h1(h1: i32, k1: i32) -> i32 {
    (h1 ^ k1)
        .rotate_left(13)
        .wrapping_mul(5)
        .wrapping_add(0xe654_6b64_u32 as i32)
}

fn fmix(h1: i32, length: i32) -> i32 {
    let mut h = (h1 ^ length) as u32;
    h ^= h >> 16;
    h = h.wrapping_mul(0x85eb_ca6b);
    h ^= h >> 13;
    h = h.wrapping_mul(0xc2b2_ae35);
    h ^= h >> 16;
    h as i32
}
