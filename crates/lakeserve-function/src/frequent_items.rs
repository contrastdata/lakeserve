//! The frequent-items sketch of Apache DataSketches (`ItemsSketch` in `datasketches-java` 6, which
//! Spark's `approx_top_k` uses): the same hash map, purges, iteration order and serialized form,
//! with items hashed by their Java `hashCode`, so that sketches and their ties match Spark's.
//! <https://github.com/apache/datasketches-java/blob/6.2.0/src/main/java/org/apache/datasketches/frequencies/ItemsSketch.java>

use datafusion_common::{DataFusionError, Result, exec_datafusion_err, exec_err};

const LOAD_FACTOR: f64 = 0.75;
const LG_MIN_MAP_SIZE: u8 = 3;
/// The largest map a sketch is read with: Spark's `approx_top_k` functions track at most
/// 1,000,000 items, in a map of 2^21 slots.
const LG_MAX_MAP_SIZE: u8 = 21;
const SAMPLE_SIZE: usize = 1024;
const GOLDEN_RATIO: f64 = 0.618_033_988_749_894_9;
const SERIAL_VERSION: u8 = 1;
const FAMILY_ID: u8 = 10;
const PREAMBLE_LONGS_EMPTY: u8 = 1;
const PREAMBLE_LONGS_FULL: u8 = 4;
/// Written as Java writes it (bits 0 and 2); read by bit 2.
const EMPTY_FLAGS: u8 = 5;
const EMPTY_FLAG: u8 = 4;

/// An item as Spark hands it to the sketch: the Java object of a value.
#[derive(Debug, Clone)]
pub(crate) enum JavaItem {
    Boolean(bool),
    Byte(i8),
    Short(i16),
    Int(i32),
    Long(i64),
    Float(f32),
    Double(f64),
    String(String),
    /// Spark's `Decimal`: an unscaled value and its scale.
    Decimal(i128, i8),
}

impl PartialEq for JavaItem {
    /// Java's `equals`: floating-point numbers by their canonical bits.
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Boolean(a), Self::Boolean(b)) => a == b,
            (Self::Byte(a), Self::Byte(b)) => a == b,
            (Self::Short(a), Self::Short(b)) => a == b,
            (Self::Int(a), Self::Int(b)) => a == b,
            (Self::Long(a), Self::Long(b)) => a == b,
            (Self::Float(a), Self::Float(b)) => float_bits(*a) == float_bits(*b),
            (Self::Double(a), Self::Double(b)) => double_bits(*a) == double_bits(*b),
            (Self::String(a), Self::String(b)) => a == b,
            (Self::Decimal(a, s), Self::Decimal(b, t)) => a == b && s == t,
            _ => false,
        }
    }
}

/// Java's `Float.floatToIntBits`, with one NaN.
fn float_bits(value: f32) -> i32 {
    if value.is_nan() {
        0x7fc0_0000
    } else {
        value.to_bits() as i32
    }
}

/// Java's `Double.doubleToLongBits`, with one NaN.
fn double_bits(value: f64) -> i64 {
    if value.is_nan() {
        0x7ff8_0000_0000_0000
    } else {
        value.to_bits() as i64
    }
}

fn long_hash(value: i64) -> i32 {
    (value ^ ((value as u64) >> 32) as i64) as i32
}

/// Scala's `##` of a double: as the narrowest of int, long and float that holds it exactly.
fn scala_double_hash(value: f64) -> i32 {
    let as_int = value as i32;
    if f64::from(as_int) == value {
        return as_int;
    }
    let as_long = value as i64;
    if as_long as f64 == value {
        return long_hash(as_long);
    }
    let as_float = value as f32;
    if f64::from(as_float) == value {
        return float_bits(as_float);
    }
    long_hash(double_bits(value))
}

impl JavaItem {
    /// Java's `hashCode` of the item's class.
    fn hash_code(&self) -> i32 {
        match self {
            Self::Boolean(true) => 1231,
            Self::Boolean(false) => 1237,
            Self::Byte(v) => i32::from(*v),
            Self::Short(v) => i32::from(*v),
            Self::Int(v) => *v,
            Self::Long(v) => long_hash(*v),
            Self::Float(v) => float_bits(*v),
            Self::Double(v) => long_hash(double_bits(*v)),
            Self::String(s) => s
                .encode_utf16()
                .fold(0_i32, |h, c| h.wrapping_mul(31).wrapping_add(i32::from(c))),
            // Spark's `Decimal` hashes as Scala's `BigDecimal`: a whole value as its integer,
            // others as their double where that is exact.
            Self::Decimal(unscaled, scale) => {
                let divisor = 10_i128.pow(u32::from(scale.unsigned_abs()));
                if *scale <= 0 || unscaled % divisor == 0 {
                    let whole = if *scale <= 0 {
                        unscaled * divisor
                    } else {
                        unscaled / divisor
                    };
                    match i64::try_from(whole) {
                        Ok(v) if i32::try_from(v).is_ok() => v as i32,
                        Ok(v) => long_hash(v),
                        Err(_) => long_hash(whole as i64),
                    }
                } else {
                    scala_double_hash(*unscaled as f64 / divisor as f64)
                }
            }
        }
    }
}

/// `frequencies.Util.hash`: MurmurHash3's 64-bit finalizer.
fn fmix64(mut key: u64) -> u64 {
    key ^= key >> 33;
    key = key.wrapping_mul(0xff51_afd7_ed55_8ccd);
    key ^= key >> 33;
    key = key.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
    key ^= key >> 33;
    key
}

/// `ReversePurgeItemHashMap`: linear probing, with each entry's drift from its hash slot.
#[derive(Debug, Clone)]
struct ItemHashMap {
    keys: Vec<Option<JavaItem>>,
    values: Vec<i64>,
    /// Java keeps drifts in shorts; a `u32` holds the drift of any slot of a map of up to 2^21
    /// slots, however the items' hashes cluster.
    states: Vec<u32>,
    num_active: usize,
}

impl ItemHashMap {
    fn new(length: usize) -> Self {
        Self {
            keys: vec![None; length],
            values: vec![0; length],
            states: vec![0; length],
            num_active: 0,
        }
    }

    fn len(&self) -> usize {
        self.keys.len()
    }

    fn lg_length(&self) -> u8 {
        self.len().trailing_zeros() as u8
    }

    fn capacity(&self) -> usize {
        (self.len() as f64 * LOAD_FACTOR) as usize
    }

    fn slot(&self, item: &JavaItem) -> usize {
        // Java sign-extends the int hash code to a long, and truncates the hash to an int.
        let hash = fmix64(i64::from(item.hash_code()) as u64) as u32 as usize;
        hash & (self.len() - 1)
    }

    #[cfg(test)]
    fn get(&self, item: &JavaItem) -> i64 {
        let mask = self.len() - 1;
        let mut probe = self.slot(item);
        while self.states[probe] > 0 {
            if self.keys[probe].as_ref() == Some(item) {
                return self.values[probe];
            }
            probe = (probe + 1) & mask;
        }
        0
    }

    fn adjust_or_put(&mut self, item: JavaItem, amount: i64) {
        let mask = self.len() - 1;
        let mut probe = self.slot(&item);
        let mut drift: u32 = 1;
        while self.states[probe] != 0 && self.keys[probe].as_ref() != Some(&item) {
            probe = (probe + 1) & mask;
            drift += 1;
        }
        if self.states[probe] == 0 {
            self.keys[probe] = Some(item);
            self.values[probe] = amount;
            self.states[probe] = drift;
            self.num_active += 1;
        } else {
            self.values[probe] = self.values[probe].wrapping_add(amount);
        }
    }

    fn resize(&mut self, length: usize) {
        let old = std::mem::replace(self, Self::new(length));
        for ((key, value), state) in old.keys.into_iter().zip(old.values).zip(old.states) {
            if let (Some(key), true) = (key, state > 0) {
                self.adjust_or_put(key, value);
            }
        }
    }

    /// Subtracts the median of a sample of the counts from all and removes the entries left
    /// without a positive count; returns the median.
    fn purge(&mut self, sample_size: usize) -> i64 {
        let limit = sample_size.min(self.num_active);
        let mut samples: Vec<i64> = (0..self.len())
            .filter(|i| self.states[*i] > 0)
            .take(limit)
            .map(|i| self.values[i])
            .collect();
        let median = *samples.select_nth_unstable(limit / 2).1;
        for value in &mut self.values {
            *value = value.wrapping_sub(median);
        }
        self.keep_only_positive_counts();
        median
    }

    fn keep_only_positive_counts(&mut self) {
        let len = self.len();
        // Start after the last cluster that wraps around to the front.
        let mut first_probe = len - 1;
        while self.states[first_probe] > 0 {
            first_probe -= 1;
        }
        for probe in (0..first_probe).rev().chain((first_probe..len).rev()) {
            if self.states[probe] > 0 && self.values[probe] <= 0 {
                self.hash_delete(probe);
                self.num_active -= 1;
            }
        }
    }

    fn hash_delete(&mut self, mut delete_probe: usize) {
        self.states[delete_probe] = 0;
        self.keys[delete_probe] = None;
        let mask = self.len() - 1;
        let mut drift: u32 = 1;
        let mut probe = (delete_probe + 1) & mask;
        while self.states[probe] != 0 {
            if self.states[probe] > drift {
                self.keys[delete_probe] = self.keys[probe].take();
                self.values[delete_probe] = self.values[probe];
                self.states[delete_probe] = self.states[probe] - drift;
                self.states[probe] = 0;
                drift = 0;
                delete_probe = probe;
            }
            probe = (probe + 1) & mask;
            drift += 1;
        }
    }

    /// The active entries in Java's iterator order: a golden-ratio stride over the slots.
    fn iter(&self) -> impl Iterator<Item = (&JavaItem, i64)> {
        let mask = self.len() - 1;
        let stride = ((self.len() as f64 * GOLDEN_RATIO) as usize) | 1;
        let mut index = mask.wrapping_add(1).wrapping_sub(stride) & mask;
        let mut count = 0;
        std::iter::from_fn(move || {
            if count >= self.num_active {
                return None;
            }
            loop {
                index = (index + stride) & mask;
                if self.states[index] > 0 {
                    count += 1;
                    let key = self.keys[index].as_ref()?;
                    return Some((key, self.values[index]));
                }
            }
        })
    }

    /// The active entries in slot order, as Java serializes them.
    fn active(&self) -> impl Iterator<Item = (&JavaItem, i64)> {
        (0..self.len()).filter_map(|i| {
            (self.states[i] > 0)
                .then(|| self.keys[i].as_ref().map(|k| (k, self.values[i])))
                .flatten()
        })
    }
}

/// `ItemsSketch`.
#[derive(Debug, Clone)]
pub(crate) struct ItemsSketch {
    lg_max_map_size: u8,
    map: ItemHashMap,
    current_capacity: usize,
    offset: i64,
    stream_weight: i64,
    sample_size: usize,
}

/// An item and its estimated count.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct FrequentItem {
    pub item: JavaItem,
    pub estimate: i64,
}

impl ItemsSketch {
    /// A sketch whose map grows to `max_map_size` (a power of 2) slots.
    pub fn new(max_map_size: usize) -> Result<Self> {
        if !max_map_size.is_power_of_two() {
            return exec_err!("the map size of a frequent-items sketch must be a power of 2");
        }
        Ok(Self::with_sizes(
            max_map_size.trailing_zeros() as u8,
            LG_MIN_MAP_SIZE,
        ))
    }

    fn with_sizes(lg_max_map_size: u8, lg_current_map_size: u8) -> Self {
        let lg_max_map_size = lg_max_map_size.max(LG_MIN_MAP_SIZE);
        let map = ItemHashMap::new(1 << lg_current_map_size.max(LG_MIN_MAP_SIZE));
        let max_capacity = map_capacity(lg_max_map_size);
        Self {
            lg_max_map_size,
            current_capacity: map.capacity(),
            map,
            offset: 0,
            stream_weight: 0,
            sample_size: SAMPLE_SIZE.min(max_capacity),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.map.num_active == 0
    }

    pub fn max_map_size(&self) -> usize {
        1 << self.lg_max_map_size
    }

    pub fn update(&mut self, item: JavaItem, count: i64) {
        if count <= 0 {
            return;
        }
        // Counts add as Java's longs do, wrapping on overflow.
        self.stream_weight = self.stream_weight.wrapping_add(count);
        self.map.adjust_or_put(item, count);
        if self.map.num_active > self.current_capacity {
            if self.map.lg_length() < self.lg_max_map_size {
                self.map.resize(2 * self.map.len());
                self.current_capacity = self.map.capacity();
            } else {
                self.offset = self.offset.wrapping_add(self.map.purge(self.sample_size));
            }
        }
    }

    pub fn merge(&mut self, other: &ItemsSketch) {
        if other.is_empty() {
            return;
        }
        let stream_weight = self.stream_weight.wrapping_add(other.stream_weight);
        for (item, count) in other.map.iter() {
            self.update(item.clone(), count);
        }
        self.offset = self.offset.wrapping_add(other.offset);
        self.stream_weight = stream_weight;
    }

    /// The items whose count is certain to exceed the sketch's error (`NO_FALSE_POSITIVES`),
    /// most frequent first, ties in the map's iteration order.
    pub fn frequent_items(&self) -> Vec<FrequentItem> {
        let mut items: Vec<FrequentItem> = self
            .map
            .iter()
            .filter(|(_, count)| *count >= self.offset)
            .map(|(item, count)| FrequentItem {
                item: item.clone(),
                estimate: count.wrapping_add(self.offset),
            })
            .collect();
        // A stable sort, as Java's.
        items.sort_by_key(|item| std::cmp::Reverse(item.estimate));
        items
    }

    #[cfg(test)]
    pub fn estimate(&self, item: &JavaItem) -> i64 {
        let count = self.map.get(item);
        if count > 0 { count + self.offset } else { 0 }
    }

    /// `toByteArray` with the serializer of the items' type.
    pub fn to_bytes(&self, serde: ItemSerde) -> Result<Vec<u8>> {
        let empty = self.is_empty();
        let mut bytes = vec![
            if empty {
                PREAMBLE_LONGS_EMPTY
            } else {
                PREAMBLE_LONGS_FULL
            },
            SERIAL_VERSION,
            FAMILY_ID,
            self.lg_max_map_size,
            self.map.lg_length(),
            if empty { EMPTY_FLAGS } else { 0 },
            0,
            0,
        ];
        if empty {
            return Ok(bytes);
        }
        let active: Vec<(&JavaItem, i64)> = self.map.active().collect();
        bytes.extend_from_slice(&(active.len() as u64).to_le_bytes());
        bytes.extend_from_slice(&self.stream_weight.to_le_bytes());
        bytes.extend_from_slice(&self.offset.to_le_bytes());
        for (_, count) in &active {
            bytes.extend_from_slice(&count.to_le_bytes());
        }
        serde.serialize(active.iter().map(|(item, _)| *item), &mut bytes)?;
        Ok(bytes)
    }

    /// `getInstance`: a sketch from its serialized form; returns it and the bytes it used.
    ///
    /// It checks the header as Java does (preamble, serial version, family, empty flag, map
    /// sizes from 2^3 to 2^`LG_MAX_MAP_SIZE` with the current size at most the maximum, active
    /// items within the current map's capacity and within the bytes, positive counts). The map is
    /// built at the size the sketch declares, as Java builds it, so that later ties and purges
    /// match: a sketch that purged can hold a few items in a map of far more slots than it has
    /// bytes. The cap on the maximum size bounds that map to 2^`LG_MAX_MAP_SIZE` slots.
    pub fn from_bytes(bytes: &[u8], serde: ItemSerde) -> Result<(Self, usize)> {
        let preamble_longs = read_u8(bytes, 0)? & 0x3f;
        let serial_version = read_u8(bytes, 1)?;
        if serial_version != SERIAL_VERSION {
            return exec_err!(
                "the serial version of a frequent-items sketch is {SERIAL_VERSION}, not {serial_version}"
            );
        }
        let family = read_u8(bytes, 2)?;
        if family != FAMILY_ID {
            return exec_err!("the family of a frequent-items sketch is {FAMILY_ID}, not {family}");
        }
        let (lg_max, lg_current, flags) =
            (read_u8(bytes, 3)?, read_u8(bytes, 4)?, read_u8(bytes, 5)?);
        let empty = flags & EMPTY_FLAG != 0;
        let expected_preamble = if empty {
            PREAMBLE_LONGS_EMPTY
        } else {
            PREAMBLE_LONGS_FULL
        };
        if preamble_longs != expected_preamble {
            return exec_err!(
                "the preamble of a frequent-items sketch whose empty flag is {empty} is {expected_preamble} longs, not {preamble_longs}"
            );
        }
        if !(LG_MIN_MAP_SIZE..=LG_MAX_MAP_SIZE).contains(&lg_max) {
            return exec_err!(
                "the log2 of the maximum map size of a frequent-items sketch is from {LG_MIN_MAP_SIZE} to {LG_MAX_MAP_SIZE}, not {lg_max}"
            );
        }
        if !(LG_MIN_MAP_SIZE..=lg_max).contains(&lg_current) {
            return exec_err!(
                "the log2 of the current map size of a frequent-items sketch is from {LG_MIN_MAP_SIZE} to its maximum {lg_max}, not {lg_current}"
            );
        }
        if empty {
            return Ok((Self::with_sizes(lg_max, LG_MIN_MAP_SIZE), 8));
        }
        let active = usize::try_from(read_u32(bytes, 8)?).unwrap_or(usize::MAX);
        let current_capacity = map_capacity(lg_current);
        if active > current_capacity {
            return exec_err!(
                "a frequent-items sketch holds {active} items, more than the {current_capacity} its map of 2^{lg_current} slots holds"
            );
        }
        let stream_weight = read_i64(bytes, 16)?;
        let offset = read_i64(bytes, 24)?;
        if stream_weight < 0 || offset < 0 {
            return exec_err!(
                "the stream weight {stream_weight} and offset {offset} of a frequent-items sketch cannot be negative"
            );
        }
        let items_start = active
            .checked_mul(8)
            .and_then(|counts| counts.checked_add(PREAMBLE_BYTES))
            .filter(|end| *end <= bytes.len())
            .ok_or_else(|| truncated(bytes))?;
        let counts = bytes
            .get(PREAMBLE_BYTES..items_start)
            .ok_or_else(|| truncated(bytes))?
            .as_chunks::<8>()
            .0
            .iter()
            .map(|chunk| {
                let count = i64::from_le_bytes(*chunk);
                if count > 0 {
                    Ok(count)
                } else {
                    exec_err!("a count of a frequent-items sketch is {count}, not positive")
                }
            })
            .collect::<Result<Vec<_>>>()?;
        let rest = bytes.get(items_start..).ok_or_else(|| truncated(bytes))?;
        let (items, used) = serde.deserialize(rest, active)?;
        let mut sketch = Self::with_sizes(lg_max, lg_current);
        for (item, count) in items.into_iter().zip(counts) {
            sketch.update(item, count);
        }
        sketch.stream_weight = stream_weight;
        sketch.offset = offset;
        let used = items_start
            .checked_add(used)
            .ok_or_else(|| truncated(bytes))?;
        Ok((sketch, used))
    }
}

/// The bytes of a full preamble: 4 longs.
const PREAMBLE_BYTES: usize = 32;

/// The items a map of 2^`lg_size` slots holds before it grows or purges.
fn map_capacity(lg_size: u8) -> usize {
    ((1_usize << lg_size) as f64 * LOAD_FACTOR) as usize
}

fn truncated(bytes: &[u8]) -> DataFusionError {
    exec_datafusion_err!(
        "a frequent-items sketch of {} bytes is truncated",
        bytes.len()
    )
}

fn read_u8(bytes: &[u8], at: usize) -> Result<u8> {
    bytes.get(at).copied().ok_or_else(|| truncated(bytes))
}

fn read_u32(bytes: &[u8], at: usize) -> Result<u32> {
    at.checked_add(4)
        .and_then(|end| bytes.get(at..end))
        .and_then(|b| <[u8; 4]>::try_from(b).ok())
        .map(u32::from_le_bytes)
        .ok_or_else(|| truncated(bytes))
}

fn read_i64(bytes: &[u8], at: usize) -> Result<i64> {
    at.checked_add(8)
        .and_then(|end| bytes.get(at..end))
        .and_then(|b| <[u8; 8]>::try_from(b).ok())
        .map(i64::from_le_bytes)
        .ok_or_else(|| truncated(bytes))
}

/// The `ArrayOfItemsSerDe` Spark picks for an item type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ItemSerde {
    Booleans,
    /// `ArrayOfNumbersSerDe`: a type byte before each number.
    Numbers,
    Longs,
    Doubles,
    Strings,
    /// Spark's `ArrayOfDecimalsSerDe`, for decimals of this precision and scale: unscaled values
    /// as numbers up to 9 digits, as longs up to 18, and as two's complement bytes beyond.
    Decimals(u8, i8),
}

const NUMBER_BYTE: u8 = 2;
const NUMBER_SHORT: u8 = 3;
const NUMBER_DOUBLE: u8 = 4;
const NUMBER_FLOAT: u8 = 6;
const NUMBER_INT: u8 = 9;
const NUMBER_LONG: u8 = 12;

impl ItemSerde {
    fn serialize<'a>(
        self,
        items: impl Iterator<Item = &'a JavaItem>,
        out: &mut Vec<u8>,
    ) -> Result<()> {
        let items: Vec<&JavaItem> = items.collect();
        if self == Self::Booleans {
            let mut packed = vec![0_u8; items.len().div_ceil(8)];
            for (i, item) in items.iter().enumerate() {
                if matches!(item, JavaItem::Boolean(true)) {
                    packed[i / 8] |= 1 << (i % 8);
                }
            }
            out.extend_from_slice(&packed);
            return Ok(());
        }
        for item in items {
            match (self, item) {
                (Self::Numbers, JavaItem::Byte(v)) => {
                    out.push(NUMBER_BYTE);
                    out.extend_from_slice(&v.to_le_bytes());
                }
                (Self::Numbers, JavaItem::Short(v)) => {
                    out.push(NUMBER_SHORT);
                    out.extend_from_slice(&v.to_le_bytes());
                }
                (Self::Numbers, JavaItem::Int(v)) => {
                    out.push(NUMBER_INT);
                    out.extend_from_slice(&v.to_le_bytes());
                }
                (Self::Numbers, JavaItem::Long(v)) => {
                    out.push(NUMBER_LONG);
                    out.extend_from_slice(&v.to_le_bytes());
                }
                (Self::Numbers, JavaItem::Float(v)) => {
                    out.push(NUMBER_FLOAT);
                    out.extend_from_slice(&v.to_le_bytes());
                }
                (Self::Numbers, JavaItem::Double(v)) => {
                    out.push(NUMBER_DOUBLE);
                    out.extend_from_slice(&v.to_le_bytes());
                }
                (Self::Longs, JavaItem::Long(v)) => out.extend_from_slice(&v.to_le_bytes()),
                (Self::Doubles, JavaItem::Double(v)) => out.extend_from_slice(&v.to_le_bytes()),
                (Self::Strings, JavaItem::String(s)) => {
                    out.extend_from_slice(&(s.len() as i32).to_le_bytes());
                    out.extend_from_slice(s.as_bytes());
                }
                (Self::Decimals(precision, _), JavaItem::Decimal(unscaled, _)) => {
                    if precision <= 9 {
                        out.push(NUMBER_INT);
                        out.extend_from_slice(&(*unscaled as i32).to_le_bytes());
                    } else if precision <= 18 {
                        out.extend_from_slice(&(*unscaled as i64).to_le_bytes());
                    } else {
                        let bytes = big_endian_twos_complement(*unscaled);
                        out.extend_from_slice(&(bytes.len() as i32).to_le_bytes());
                        out.extend_from_slice(&bytes);
                    }
                }
                (serde, item) => {
                    return exec_err!("cannot serialize {item:?} with the {serde:?} serializer");
                }
            }
        }
        Ok(())
    }

    /// `count` items; returns them and the bytes they took.
    fn deserialize(self, bytes: &[u8], count: usize) -> Result<(Vec<JavaItem>, usize)> {
        let mut position = 0_usize;
        let mut take = |n: usize| -> Result<&[u8]> {
            let slice = position
                .checked_add(n)
                .and_then(|end| bytes.get(position..end).map(|slice| (end, slice)));
            match slice {
                Some((end, slice)) => {
                    position = end;
                    Ok(slice)
                }
                None => exec_err!("the items of a frequent-items sketch are truncated"),
            }
        };
        // Every item but a boolean takes a byte or more, so the input bounds the items.
        let mut items = Vec::with_capacity(count.min(bytes.len()));
        if self == Self::Booleans {
            let packed = take(count.div_ceil(8))?;
            for i in 0..count {
                let bits = packed.get(i / 8).copied().unwrap_or(0);
                items.push(JavaItem::Boolean(bits & (1 << (i % 8)) != 0));
            }
            return Ok((items, position));
        }
        for _ in 0..count {
            let item = match self {
                Self::Numbers => {
                    let [kind] = array::<1>(take(1)?);
                    match kind {
                        NUMBER_BYTE => JavaItem::Byte(i8::from_le_bytes(array(take(1)?))),
                        NUMBER_SHORT => JavaItem::Short(i16::from_le_bytes(array(take(2)?))),
                        NUMBER_INT => JavaItem::Int(i32::from_le_bytes(array(take(4)?))),
                        NUMBER_LONG => JavaItem::Long(i64::from_le_bytes(array(take(8)?))),
                        NUMBER_FLOAT => JavaItem::Float(f32::from_le_bytes(array(take(4)?))),
                        NUMBER_DOUBLE => JavaItem::Double(f64::from_le_bytes(array(take(8)?))),
                        other => return exec_err!("unknown number type {other} in a sketch"),
                    }
                }
                Self::Longs => JavaItem::Long(i64::from_le_bytes(array(take(8)?))),
                Self::Doubles => JavaItem::Double(f64::from_le_bytes(array(take(8)?))),
                Self::Strings => {
                    let length = usize::try_from(i32::from_le_bytes(array(take(4)?))).unwrap_or(0);
                    match String::from_utf8(take(length)?.to_vec()) {
                        Ok(s) => JavaItem::String(s),
                        Err(_) => return exec_err!("a string in a sketch is not UTF-8"),
                    }
                }
                Self::Decimals(precision, scale) => {
                    let unscaled = if precision <= 9 {
                        take(1)?;
                        i128::from(i32::from_le_bytes(array(take(4)?)))
                    } else if precision <= 18 {
                        i128::from(i64::from_le_bytes(array(take(8)?)))
                    } else {
                        let length =
                            usize::try_from(i32::from_le_bytes(array(take(4)?))).unwrap_or(0);
                        from_big_endian_twos_complement(take(length)?)
                    };
                    JavaItem::Decimal(unscaled, scale)
                }
                Self::Booleans => return exec_err!("booleans in a sketch are read packed"),
            };
            items.push(item);
        }
        Ok((items, position))
    }
}

/// The `N` bytes `take` returned, which are `N` long.
fn array<const N: usize>(bytes: &[u8]) -> [u8; N] {
    <[u8; N]>::try_from(bytes).unwrap_or([0; N])
}

/// Java's `BigInteger.toByteArray`: the shortest big-endian two's complement.
fn big_endian_twos_complement(value: i128) -> Vec<u8> {
    let bytes = value.to_be_bytes();
    let mut start = 0;
    while start < 15 {
        let (b, next) = (bytes[start], bytes[start + 1]);
        let redundant = (b == 0 && next & 0x80 == 0) || (b == 0xff && next & 0x80 != 0);
        if !redundant {
            break;
        }
        start += 1;
    }
    bytes[start..].to_vec()
}

fn from_big_endian_twos_complement(bytes: &[u8]) -> i128 {
    let fill = if bytes.first().is_some_and(|b| b & 0x80 != 0) {
        0xff
    } else {
        0
    };
    let mut full = [fill; 16];
    let n = bytes.len().min(16);
    full[16 - n..].copy_from_slice(&bytes[bytes.len() - n..]);
    i128::from_be_bytes(full)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hex(bytes: &[u8]) -> String {
        bytes.iter().map(|b| format!("{b:02x}")).collect()
    }

    fn sketch_of(items: Vec<JavaItem>, max_map_size: usize) -> Result<ItemsSketch> {
        let mut sketch = ItemsSketch::new(max_map_size)?;
        for item in items {
            sketch.update(item, 1);
        }
        Ok(sketch)
    }

    fn rows(sketch: &ItemsSketch) -> Vec<(JavaItem, i64)> {
        sketch
            .frequent_items()
            .into_iter()
            .map(|r| (r.item, r.estimate))
            .collect()
    }

    // The expected rows and bytes are those of `datasketches-java` 6.2.0.
    #[test]
    fn matches_java_for_ints() -> Result<()> {
        let items = [0, 0, 1, 1, 2, 3, 4, 4].map(JavaItem::Int).to_vec();
        let sketch = sketch_of(items, 16384)?;
        assert_eq!(
            rows(&sketch),
            [(0, 2), (4, 2), (1, 2), (2, 1), (3, 1)].map(|(i, c)| (JavaItem::Int(i), c))
        );
        assert_eq!(
            hex(&sketch.to_bytes(ItemSerde::Numbers)?),
            "04010a0e030000000500000000000000080000000000000000000000000000000200000000000000020000000000000002000000000000000100000000000000010000000000000009000000000901000000090400000009030000000902000000"
        );
        Ok(())
    }

    #[test]
    fn matches_java_for_strings_doubles_and_booleans() -> Result<()> {
        let strings = ["a", "b", "b", "été", "", "a", "zz"]
            .map(|s| JavaItem::String(s.to_string()))
            .to_vec();
        let sketch = sketch_of(strings, 16384)?;
        let names: Vec<String> = rows(&sketch)
            .into_iter()
            .map(|(i, c)| format!("{i:?}:{c}"))
            .collect();
        assert_eq!(
            names,
            [
                "String(\"a\"):2",
                "String(\"b\"):2",
                "String(\"été\"):1",
                "String(\"zz\"):1",
                "String(\"\"):1"
            ]
        );
        assert_eq!(
            hex(&sketch.to_bytes(ItemSerde::Strings)?),
            "04010a0e030000000500000000000000070000000000000000000000000000000100000000000000010000000000000002000000000000000100000000000000020000000000000005000000c3a974c3a9000000000100000062020000007a7a0100000061"
        );
        let doubles = [1.5, 2.5, 1.5, -0.0, 0.0, f64::NAN]
            .map(JavaItem::Double)
            .to_vec();
        let sketch = sketch_of(doubles, 16384)?;
        assert_eq!(
            hex(&sketch.to_bytes(ItemSerde::Doubles)?),
            "04010a0e03000000050000000000000006000000000000000000000000000000010000000000000001000000000000000100000000000000020000000000000001000000000000000000000000000000000000000000f87f0000000000000440000000000000f83f0000000000000080"
        );
        let booleans = [true, false, true].map(JavaItem::Boolean).to_vec();
        let sketch = sketch_of(booleans, 16384)?;
        assert_eq!(
            hex(&sketch.to_bytes(ItemSerde::Booleans)?),
            "04010a0e030000000200000000000000030000000000000000000000000000000200000000000000010000000000000001"
        );
        Ok(())
    }

    #[test]
    fn round_trips_and_merges() -> Result<()> {
        let items = [5, 7, 5, -1, 1 << 40].map(JavaItem::Long).to_vec();
        let sketch = sketch_of(items, 16384)?;
        let bytes = sketch.to_bytes(ItemSerde::Longs)?;
        assert_eq!(
            hex(&bytes),
            "04010a0e030000000400000000000000050000000000000000000000000000000100000000000000010000000000000002000000000000000100000000000000ffffffffffffffff000000000001000005000000000000000700000000000000"
        );
        let (copy, used) = ItemsSketch::from_bytes(&bytes, ItemSerde::Longs)?;
        assert_eq!(used, bytes.len());
        assert_eq!(rows(&copy), rows(&sketch));
        let mut merged = copy;
        merged.merge(&sketch);
        assert_eq!(merged.estimate(&JavaItem::Long(5)), 4);
        Ok(())
    }

    #[test]
    fn purges_as_java() -> Result<()> {
        // 40 items in a map of 16 slots: the sketch purges, and no count is certain.
        let items: Vec<JavaItem> = (0..5000).map(|i| JavaItem::Int((i * 7) % 40)).collect();
        let sketch = sketch_of(items, 16)?;
        assert_eq!(rows(&sketch), vec![]);
        assert_eq!(
            hex(&sketch.to_bytes(ItemSerde::Numbers)?),
            "04010a04040000000800000000000000881300000000000080010000000000000100000000000000010000000000000001000000000000000100000000000000010000000000000001000000000000000100000000000000010000000000000009210000000905000000090c0000000918000000091f00000009130000000926000000091a000000"
        );
        assert_eq!(
            hex(&ItemsSketch::new(16384)?.to_bytes(ItemSerde::Numbers)?),
            "01010a0e03050000"
        );
        Ok(())
    }

    /// `bytes` with the header bytes at the given offsets replaced.
    fn patched(bytes: &[u8], patches: &[(usize, u8)]) -> Vec<u8> {
        let mut bytes = bytes.to_vec();
        for (at, value) in patches {
            if let Some(byte) = bytes.get_mut(*at) {
                *byte = *value;
            }
        }
        bytes
    }

    fn error(bytes: &[u8]) -> String {
        match ItemsSketch::from_bytes(bytes, ItemSerde::Longs) {
            Ok(_) => String::new(),
            Err(error) => error.to_string(),
        }
    }

    #[test]
    fn forged_headers_are_errors() -> Result<()> {
        // 32 bytes that claim a current map of 2^40 slots, below or at the maximum.
        let mut claim = vec![4, 1, 10, 14, 40, 0, 0, 0];
        claim.extend_from_slice(&1_u64.to_le_bytes());
        claim.extend_from_slice(&1_i64.to_le_bytes());
        claim.extend_from_slice(&0_i64.to_le_bytes());
        assert_eq!(claim.len(), 32);
        assert!(
            error(&claim).contains("current map size"),
            "{}",
            error(&claim)
        );
        let claim = patched(&claim, &[(3, 40)]);
        assert!(
            error(&claim).contains("maximum map size"),
            "{}",
            error(&claim)
        );

        let valid =
            sketch_of([5, 7, 5].map(JavaItem::Long).to_vec(), 16384)?.to_bytes(ItemSerde::Longs)?;
        let cases: &[(&[(usize, u8)], &str)] = &[
            (&[(4, 15)], "current map size"),
            (&[(3, 4), (4, 5)], "current map size"),
            (&[(3, 22), (4, 3)], "maximum map size"),
            (&[(3, 2), (4, 2)], "maximum map size"),
            (&[(0, 1)], "preamble"),
            (&[(5, EMPTY_FLAGS)], "preamble"),
            (&[(1, 2)], "serial version"),
            (&[(2, 11)], "family"),
            // 7 items, more than a map of 8 slots holds.
            (&[(8, 7)], "more than the 6"),
            // A count of 0, and of -1.
            (&[(32, 0)], "not positive"),
            (
                &[
                    (32, 0xff),
                    (33, 0xff),
                    (34, 0xff),
                    (35, 0xff),
                    (36, 0xff),
                    (37, 0xff),
                    (38, 0xff),
                    (39, 0xff),
                ],
                "not positive",
            ),
            // A negative offset.
            (&[(31, 0x80)], "cannot be negative"),
        ];
        for (patches, message) in cases {
            let forged = patched(&valid, patches);
            assert!(
                error(&forged).contains(message),
                "{patches:?}: {}",
                error(&forged)
            );
        }
        // Every truncation, at the header boundaries and within the counts and items.
        for length in 0..valid.len() {
            assert!(!error(&valid[..length]).is_empty(), "{length} bytes");
        }
        Ok(())
    }

    #[test]
    fn a_purged_sketch_keeps_its_map_size() -> Result<()> {
        // One item seen 100 times among 13,000 seen once, in a map of 2^14 slots: the purge at
        // 12,289 items leaves the one and the 712 after it, fewer bytes than slots.
        let items: Vec<JavaItem> = (0..100)
            .map(|_| JavaItem::Long(-1))
            .chain((0..13_000).map(JavaItem::Long))
            .collect();
        let sketch = sketch_of(items, 16384)?;
        let bytes = sketch.to_bytes(ItemSerde::Longs)?;
        assert!(sketch.offset > 0);
        assert!(bytes.len() < sketch.map.len(), "{} bytes", bytes.len());
        let (copy, used) = ItemsSketch::from_bytes(&bytes, ItemSerde::Longs)?;
        assert_eq!(used, bytes.len());
        assert_eq!(copy.map.len(), sketch.map.len());
        assert_eq!(copy.offset, sketch.offset);
        assert_eq!(copy.to_bytes(ItemSerde::Longs)?.len(), bytes.len());
        let heavy = JavaItem::Long(-1);
        assert_eq!(copy.estimate(&heavy), sketch.estimate(&heavy));
        Ok(())
    }

    #[test]
    fn purged_sketches_round_trip() -> Result<()> {
        let items: Vec<JavaItem> = (0..5000).map(|i| JavaItem::Int((i * 7) % 40)).collect();
        let sketch = sketch_of(items, 16)?;
        let bytes = sketch.to_bytes(ItemSerde::Numbers)?;
        let (copy, used) = ItemsSketch::from_bytes(&bytes, ItemSerde::Numbers)?;
        assert_eq!(used, bytes.len());
        assert_eq!(copy.map.len(), sketch.map.len());
        assert_eq!(
            (copy.offset, copy.stream_weight),
            (sketch.offset, sketch.stream_weight)
        );
        for i in 0..40 {
            let item = JavaItem::Int(i);
            assert_eq!(copy.estimate(&item), sketch.estimate(&item), "{i}");
        }
        Ok(())
    }

    #[test]
    fn decimals_hash_and_serialize_as_spark() -> Result<()> {
        // Spark's `Decimal("1.25").hashCode` and `Decimal("-300.50").hashCode`.
        assert_eq!(JavaItem::Decimal(125, 2).hash_code(), 1_067_450_368);
        assert_eq!(JavaItem::Decimal(-30050, 2).hash_code(), -1_013_563_392);
        let items = [JavaItem::Decimal(125, 2), JavaItem::Decimal(-30050, 2)];
        let mut bytes = vec![];
        ItemSerde::Decimals(10, 2).serialize(items.iter(), &mut bytes)?;
        assert_eq!(hex(&bytes), "7d000000000000009e8affffffffffff");
        let mut bytes = vec![];
        ItemSerde::Decimals(38, 2).serialize(items.iter(), &mut bytes)?;
        assert_eq!(hex(&bytes), "010000007d020000008a9e");
        let (back, used) = ItemSerde::Decimals(38, 2).deserialize(&bytes, 2)?;
        assert_eq!((back, used), (items.to_vec(), bytes.len()));
        Ok(())
    }

    #[test]
    fn decimals_serialize_as_spark() {
        assert_eq!(big_endian_twos_complement(255), vec![0x00, 0xff]);
        assert_eq!(big_endian_twos_complement(-1), vec![0xff]);
        assert_eq!(from_big_endian_twos_complement(&[0x00, 0xff]), 255);
        assert_eq!(from_big_endian_twos_complement(&[0xff]), -1);
    }
}
