//! Blocked Bloom filters of key hashes: one 64-bit word per key, three bits in it.

use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use datafusion::arrow::array::{BooleanArray, RecordBatch};
use datafusion::arrow::buffer::BooleanBuffer;
use datafusion::arrow::compute::filter_record_batch;
use datafusion::common::{DataFusionError, Result, internal_err};
use datafusion::physical_expr::PhysicalExprRef;
use lakeserve_mesh::proto::RuntimeFilterPart;

use super::{BITS_PER_KEY, key_hashes};

const MIN_BITS_LOG2: u32 = 9;
/// The largest filter one worker sends (256 MiB).
pub(super) const MAX_BITS_LOG2: u32 = 31;
/// The largest chunk of a filter's words that one frame carries (32 MiB), well within the
/// payload of a frame: a larger filter goes in several.
const CHUNK_BITS_LOG2: u32 = 28;
/// A filter larger than this misses the core's caches, so checks prefetch the words of the rows
/// ahead and their misses overlap.
const PREFETCH_ABOVE_BYTES: usize = 1 << 20;
/// How many rows ahead a check prefetches, enough to cover a memory access.
const PREFETCH_ROWS: usize = 32;

/// The word of a filter of `2^bits_log2` bits from the high bits of `hash`, and the three bits in
/// it from the low bits; a filter of half the size takes the same bits in word `word / 2`.
fn probe(bits_log2: u32, hash: u64) -> (usize, u64) {
    let word = (hash >> (64 - (bits_log2 - 6))) as usize;
    let mask = (1u64 << (hash & 63)) | (1u64 << ((hash >> 6) & 63)) | (1u64 << ((hash >> 12) & 63));
    (word, mask)
}

/// The size of a filter of `keys` keys, as a power of two of bits.
fn bits_log2_for(keys: usize) -> u32 {
    let bits = keys
        .max(1)
        .saturating_mul(BITS_PER_KEY)
        .min(1 << MAX_BITS_LOG2)
        .next_power_of_two();
    bits.trailing_zeros().clamp(MIN_BITS_LOG2, MAX_BITS_LOG2)
}

/// The bytes of a filter of `keys` keys.
pub(super) fn filter_bytes(keys: usize) -> usize {
    1 << (bits_log2_for(keys) - 3)
}

/// A Bloom filter of key hashes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Bloom {
    bits_log2: u32,
    words: Vec<u64>,
}

impl Bloom {
    pub(super) fn for_keys(keys: usize) -> Self {
        let bits_log2 = bits_log2_for(keys);
        Self {
            bits_log2,
            words: vec![0; 1 << (bits_log2 - 6)],
        }
    }

    pub(super) fn bits_log2(&self) -> u32 {
        self.bits_log2
    }

    fn probe(&self, hash: u64) -> (usize, u64) {
        probe(self.bits_log2, hash)
    }

    pub(super) fn insert(&mut self, hash: u64) {
        let (word, mask) = self.probe(hash);
        self.words[word] |= mask;
    }

    pub(super) fn contains(&self, hash: u64) -> bool {
        let (word, mask) = self.probe(hash);
        self.words[word] & mask == mask
    }

    /// Whether each of `hashes` may be in the filter.
    pub(super) fn contains_each(&self, hashes: &[u64]) -> BooleanBuffer {
        if self.bytes() <= PREFETCH_ABOVE_BYTES {
            return BooleanBuffer::collect_bool(hashes.len(), |i| self.contains(hashes[i]));
        }
        BooleanBuffer::collect_bool(hashes.len(), |i| {
            if let Some(&ahead) = hashes.get(i + PREFETCH_ROWS) {
                prefetch(&self.words[self.probe(ahead).0]);
            }
            self.contains(hashes[i])
        })
    }

    pub(super) fn bytes(&self) -> usize {
        self.words.len() * size_of::<u64>()
    }

    /// The filter's words as little-endian bytes, as a [`RuntimeFilterPart`] carries them.
    pub(super) fn to_bytes(&self) -> Bytes {
        let mut bytes = Vec::with_capacity(self.bytes());
        for word in &self.words {
            bytes.extend_from_slice(&word.to_le_bytes());
        }
        bytes.into()
    }

    /// [`Self::to_bytes`] in the equal chunks, in order, that one frame each carries.
    pub(super) fn to_chunks(&self) -> Vec<Bytes> {
        let bytes = self.to_bytes();
        let chunk = bytes.len().min(1 << (CHUNK_BITS_LOG2 - 3));
        (0..bytes.len())
            .step_by(chunk)
            .map(|start| bytes.slice(start..start + chunk))
            .collect()
    }
}

/// Chunk `index` of the `chunks` equal chunks of the words of a filter of `2^bits_log2` bits, as
/// a [`RuntimeFilterPart`] carries it.
pub(super) struct Chunk {
    bits_log2: u32,
    index: usize,
    chunks: usize,
    words: Bytes,
}

impl TryFrom<&RuntimeFilterPart> for Chunk {
    type Error = DataFusionError;

    fn try_from(part: &RuntimeFilterPart) -> Result<Self> {
        let bits_log2 = part.bits_log2;
        let chunks = (part.chunks as usize).max(1);
        if !(MIN_BITS_LOG2..=MAX_BITS_LOG2).contains(&bits_log2)
            || !chunks.is_power_of_two()
            || part.chunk as usize >= chunks
            || part.words.len().saturating_mul(chunks) != (1usize << (bits_log2 - 6)) * 8
        {
            return internal_err!(
                "a runtime filter chunk of {} bytes is malformed",
                part.words.len()
            );
        }
        Ok(Self {
            bits_log2,
            index: part.chunk as usize,
            chunks,
            words: part.words.clone(),
        })
    }
}

/// An owner's part of a filter, whose chunks arrive one by one.
pub(super) struct Arriving {
    bloom: Bloom,
    /// Whether each chunk has arrived.
    arrived: Vec<bool>,
}

impl Arriving {
    /// A part that arrived whole.
    pub(super) fn whole(bloom: Bloom) -> Self {
        Self {
            bloom,
            arrived: vec![true],
        }
    }

    /// The part that `chunk` is of, before any of its words arrived.
    pub(super) fn of(chunk: &Chunk) -> Self {
        Self {
            bloom: Bloom {
                bits_log2: chunk.bits_log2,
                words: vec![0; 1 << (chunk.bits_log2 - 6)],
            },
            arrived: vec![false; chunk.chunks],
        }
    }

    /// Takes the words of `chunk`, unless they arrived already or are of a filter of another size.
    pub(super) fn add(&mut self, chunk: &Chunk) {
        if chunk.bits_log2 != self.bloom.bits_log2
            || chunk.chunks != self.arrived.len()
            || self.arrived[chunk.index]
        {
            return;
        }
        let len = self.bloom.words.len() / chunk.chunks;
        let words = &mut self.bloom.words[chunk.index * len..][..len];
        let (bytes, _) = chunk.words.as_chunks::<8>();
        for (word, bytes) in words.iter_mut().zip(bytes) {
            *word = u64::from_le_bytes(*bytes);
        }
        self.arrived[chunk.index] = true;
    }

    pub(super) fn bytes(&self) -> usize {
        self.bloom.bytes()
    }

    /// The part, once every chunk has arrived.
    pub(super) fn complete(&self) -> bool {
        self.arrived.iter().all(|&arrived| arrived)
    }

    pub(super) fn into_bloom(self) -> Bloom {
        self.bloom
    }
}

/// Asks the core to load the cache line holding `value` without waiting for it.
#[inline(always)]
fn prefetch<T>(value: &T) {
    let address = std::ptr::from_ref(value);
    // SAFETY: a prefetch is a hint: it loads no register and cannot fault.
    #[cfg(target_arch = "aarch64")]
    unsafe {
        std::arch::asm!(
            "prfm pldl1keep, [{0}]",
            in(reg) address,
            options(nostack, preserves_flags, readonly)
        );
    }
    // SAFETY: as above.
    #[cfg(target_arch = "x86_64")]
    unsafe {
        std::arch::asm!(
            "prefetcht0 [{0}]",
            in(reg) address,
            options(nostack, preserves_flags, readonly)
        );
    }
    #[cfg(not(any(target_arch = "aarch64", target_arch = "x86_64")))]
    let _ = address;
}

/// Whether the keys of each row may be in the filter of the worker that owns the row's exchange
/// partition, given the rows' key `hashes`: `owners[owner_of[partition]]`, or with no `owner_of`,
/// `owners[partition % owners.len()]`. `owner_of` holds every partition of `partition_ids`.
pub(crate) fn contains_by_owner(
    owners: &[Bloom],
    owner_of: Option<&[u32]>,
    partition_ids: &[u32],
    hashes: &[u64],
) -> BooleanBuffer {
    match owner_of {
        Some(owner_of) => contains_by(owners, partition_ids, hashes, |partition| {
            owner_of[partition as usize] as usize
        }),
        None => contains_by(owners, partition_ids, hashes, |partition| {
            partition as usize % owners.len()
        }),
    }
}

/// [`contains_by_owner`], with the owner of each partition by `owner_of`.
fn contains_by(
    owners: &[Bloom],
    partition_ids: &[u32],
    hashes: &[u64],
    owner_of: impl Fn(u32) -> usize,
) -> BooleanBuffer {
    let owner = |row: usize| &owners[owner_of(partition_ids[row])];
    // The rows of one batch reach every owner's filter, which together decide whether checks miss
    // the caches.
    if owners.iter().map(Bloom::bytes).sum::<usize>() <= PREFETCH_ABOVE_BYTES {
        return BooleanBuffer::collect_bool(hashes.len(), |row| owner(row).contains(hashes[row]));
    }
    BooleanBuffer::collect_bool(hashes.len(), |row| {
        if let Some(&ahead) = hashes.get(row + PREFETCH_ROWS) {
            let bloom = owner(row + PREFETCH_ROWS);
            prefetch(&bloom.words[bloom.probe(ahead).0]);
        }
        owner(row).contains(hashes[row])
    })
}

/// The rows of `batch` whose keys may be in `bloom`.
pub(crate) fn drop_unmatched(
    batch: RecordBatch,
    exprs: &[PhysicalExprRef],
    bloom: &Bloom,
    hashes: &mut Vec<u64>,
) -> Result<RecordBatch> {
    key_hashes(exprs, &batch, hashes)?;
    let keep = bloom.contains_each(hashes);
    match keep.count_set_bits() {
        kept if kept == batch.num_rows() => Ok(batch),
        0 => Ok(batch.slice(0, 0)),
        _ => Ok(filter_record_batch(&batch, &BooleanArray::new(keep, None))?),
    }
}

/// A filter that several build partitions fill at once, counting the bits they set to tell how
/// many distinct keys it holds.
pub(super) struct AtomicBloom {
    bits_log2: u32,
    words: Vec<AtomicU64>,
    set_bits: AtomicU64,
}

impl AtomicBloom {
    pub(super) fn for_keys(keys: usize) -> Self {
        let bits_log2 = bits_log2_for(keys);
        Self {
            bits_log2,
            words: (0..1usize << (bits_log2 - 6))
                .map(|_| AtomicU64::new(0))
                .collect(),
            set_bits: AtomicU64::new(0),
        }
    }

    pub(super) fn bytes(&self) -> usize {
        self.words.len() * size_of::<u64>()
    }

    pub(super) fn insert_each(&self, hashes: &[u64]) {
        let large = self.bytes() > PREFETCH_ABOVE_BYTES;
        let mut set = 0;
        for (row, &hash) in hashes.iter().enumerate() {
            if large && let Some(&ahead) = hashes.get(row + PREFETCH_ROWS) {
                prefetch(&self.words[probe(self.bits_log2, ahead).0]);
            }
            let (word, mask) = probe(self.bits_log2, hash);
            let before = self.words[word].fetch_or(mask, Ordering::Relaxed);
            set += u64::from((mask & !before).count_ones());
        }
        self.set_bits.fetch_add(set, Ordering::Relaxed);
    }

    /// About how many distinct keys it holds: `k` keys of three nearly random bits each leave a
    /// share `exp(-3k / bits)` of the bits unset.
    pub(super) fn keys(&self) -> usize {
        let bits = (1u64 << self.bits_log2) as f64;
        let unset = 1.0 - self.set_bits.load(Ordering::Relaxed) as f64 / bits;
        if unset <= 0.0 {
            return usize::MAX;
        }
        (-bits / 3.0 * unset.ln()).round() as usize
    }

    /// The filter, folded to the size for `keys` keys: the filter that inserting the same hashes
    /// into one of that size gives. A word of it is the union of the adjacent words here that
    /// halving the filter down to it merges.
    pub(super) fn to_bloom(&self, keys: usize) -> Bloom {
        let bits_log2 = bits_log2_for(keys).min(self.bits_log2);
        let words = self
            .words
            .chunks_exact(1 << (self.bits_log2 - bits_log2))
            .map(|merged| {
                merged
                    .iter()
                    .fold(0, |union, word| union | word.load(Ordering::Relaxed))
            })
            .collect();
        Bloom { bits_log2, words }
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::Int64Array;
    use datafusion::physical_expr::expressions::Column;

    use super::*;
    use crate::runtime_filter::max_filter_keys;
    use crate::test::batch;

    /// The part that arrives in `parts`, in any order.
    fn arrived(parts: &[RuntimeFilterPart]) -> Bloom {
        let chunks: Vec<Chunk> = parts.iter().map(|p| Chunk::try_from(p).unwrap()).collect();
        let mut arriving = Arriving::of(&chunks[0]);
        for chunk in &chunks {
            assert!(!arriving.complete());
            arriving.add(chunk);
        }
        assert!(arriving.complete());
        arriving.into_bloom()
    }

    /// The parts that carry `bloom`, a chunk each.
    fn parts(bloom: &Bloom) -> Vec<RuntimeFilterPart> {
        let chunks = bloom.to_chunks();
        let count = chunks.len() as u32;
        chunks
            .into_iter()
            .enumerate()
            .map(|(chunk, words)| RuntimeFilterPart {
                bits_log2: bloom.bits_log2,
                words,
                chunk: chunk as u32,
                chunks: count,
                ..Default::default()
            })
            .collect()
    }

    #[test]
    fn a_filter_keeps_every_key_it_holds_and_drops_most_others() {
        let keys: Vec<PhysicalExprRef> = vec![Arc::new(Column::new("k", 0))];
        let mut hashes = vec![];
        key_hashes(
            &keys,
            &batch((0..10_000).map(|i| i * 3).collect()),
            &mut hashes,
        )
        .unwrap();
        let mut bloom = Bloom::for_keys(hashes.len());
        hashes.iter().for_each(|&h| bloom.insert(h));
        let part = RuntimeFilterPart {
            bits_log2: bloom.bits_log2,
            words: bloom.to_bytes(),
            ..Default::default()
        };
        let bloom = arrived(&[part]);

        let kept =
            drop_unmatched(batch((0..30_000).collect()), &keys, &bloom, &mut hashes).unwrap();
        let kept: Vec<i64> = kept
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .values()
            .to_vec();
        // No false negatives, and few false positives.
        assert!((0..10_000).all(|i| kept.contains(&(i * 3))));
        assert!(
            kept.len() < 10_000 + 20_000 / 10,
            "{} rows kept",
            kept.len()
        );
    }

    #[test]
    fn each_row_is_checked_against_the_filter_of_its_partition_owner() {
        let owners = 3;
        let partition_ids: Vec<u32> = (0..12_000u32).map(|row| row % 16).collect();
        let hashes: Vec<u64> = (0..12_000u64)
            .map(|row| row.wrapping_mul(0x9e37_79b9_7f4a_7c15))
            .collect();
        // Each owner holds the keys of the even rows of its partitions; the small filters are
        // checked directly, the large ones with rows ahead prefetched.
        for keys in [1_000, 1_000_000] {
            let mut blooms = vec![Bloom::for_keys(keys); owners];
            for (row, hash) in hashes.iter().enumerate().step_by(2) {
                blooms[partition_ids[row] as usize % owners].insert(*hash);
            }
            let kept = contains_by_owner(&blooms, None, &partition_ids, &hashes);
            for (row, hash) in hashes.iter().enumerate() {
                let owner = &blooms[partition_ids[row] as usize % owners];
                assert_eq!(kept.value(row), owner.contains(*hash));
                if row % 2 == 0 {
                    assert!(kept.value(row));
                }
            }
            let odd_kept = (1..hashes.len())
                .step_by(2)
                .filter(|&r| kept.value(r))
                .count();
            assert!(
                odd_kept < hashes.len() / 20,
                "kept {odd_kept} unmatched rows"
            );
        }
    }

    #[test]
    fn a_filter_beyond_the_caches_checks_a_batch_as_it_checks_each_row() {
        let keys = 1 << 20;
        let mut bloom = Bloom::for_keys(keys);
        assert!(bloom.bytes() > PREFETCH_ABOVE_BYTES);
        let hash = |i: u64| i.wrapping_mul(0x9e37_79b9_7f4a_7c15);
        (0..keys as u64).for_each(|i| bloom.insert(hash(i)));
        let hashes: Vec<u64> = (0..3 * keys as u64).map(hash).collect();
        let each = bloom.contains_each(&hashes);
        assert!((0..hashes.len()).all(|i| each.value(i) == bloom.contains(hashes[i])));
        assert!((0..keys).all(|i| each.value(i)));
    }

    #[test]
    fn filters_are_sized_by_their_keys_within_bounds() {
        assert_eq!(Bloom::for_keys(0).words.len(), 1 << (MIN_BITS_LOG2 - 6));
        assert_eq!(Bloom::for_keys(1000).words.len(), (16 << 10) / 64);
        let max_bytes = 64 << 20;
        assert_eq!(
            Bloom::for_keys(max_filter_keys(1, usize::MAX)).words.len(),
            1 << (MAX_BITS_LOG2 - 6)
        );
        // Eight owners' filters together stay within what a producer holds.
        assert_eq!(
            Bloom::for_keys(max_filter_keys(8, max_bytes)).bytes() * 8,
            max_bytes
        );
        assert_eq!(
            Bloom::for_keys(max_filter_keys(3, max_bytes)).words.len(),
            1 << (27 - 6)
        );
        assert_eq!(max_filter_keys(4, 0), 0);
        assert_eq!(
            Bloom::for_keys(usize::MAX).words.len(),
            1 << (MAX_BITS_LOG2 - 6)
        );
    }

    #[test]
    fn owners_of_unequal_shares_hold_their_parts_within_what_a_producer_holds() {
        let max_bytes = 64 << 20;
        // Each owner's part gets its share of the bytes, as a build sizes it: the parts together
        // stay within `max_bytes` however the shares round.
        for shares in [
            &[1.5, 1.5, 0.5, 0.5][..],
            &[2.4, 0.3, 0.3],
            &[3.25, 0.25, 0.25, 0.25],
            &[1.0, 1.0, 1.0],
        ] {
            let owners = shares.len();
            let bytes: usize = shares
                .iter()
                .map(|share| {
                    let owned = (max_bytes as f64 * share) as usize;
                    Bloom::for_keys(max_filter_keys(owners, owned)).bytes()
                })
                .sum();
            assert!(bytes <= max_bytes, "{shares:?}: {bytes} bytes");
        }
        // A larger share holds more keys.
        assert!(
            max_filter_keys(4, (max_bytes as f64 * 3.25) as usize) > max_filter_keys(4, max_bytes)
        );
    }

    #[test]
    fn a_filter_beyond_a_frame_arrives_in_chunks() {
        let keys = 30_000_000;
        let mut bloom = Bloom::for_keys(keys);
        assert_eq!(bloom.bits_log2, CHUNK_BITS_LOG2 + 1);
        (0..keys as u64).for_each(|i| bloom.insert(i.wrapping_mul(0x9e37_79b9_7f4a_7c15)));
        let mut parts = parts(&bloom);
        assert_eq!(parts.len(), 2);
        assert!(
            parts
                .iter()
                .all(|p| p.words.len() == 1 << (CHUNK_BITS_LOG2 - 3))
        );
        // Chunks arrive in any order, and one that arrives twice changes nothing.
        parts.reverse();
        parts.push(parts[0].clone());
        let mut chunks = parts.iter().map(|p| Chunk::try_from(p).unwrap());
        let mut arriving = Arriving::of(&chunks.next().unwrap());
        for chunk in chunks {
            arriving.add(&chunk);
        }
        assert!(arriving.complete());
        assert_eq!(arriving.into_bloom(), bloom);
        // A small filter is one chunk.
        assert_eq!(parts_of_keys(1_000), 1);
        assert_eq!(
            parts_of_keys(usize::MAX),
            1 << (MAX_BITS_LOG2 - CHUNK_BITS_LOG2)
        );
    }

    fn parts_of_keys(keys: usize) -> usize {
        Bloom::for_keys(keys).to_chunks().len()
    }

    #[test]
    fn malformed_chunks_are_refused() {
        let bloom = Bloom::for_keys(1_000);
        let mut part = parts(&bloom).remove(0);
        assert!(Chunk::try_from(&part).is_ok());
        part.chunks = 2;
        assert!(Chunk::try_from(&part).is_err());
        part.words = part.words.slice(0..part.words.len() / 2);
        assert!(Chunk::try_from(&part).is_ok());
        part.chunk = 2;
        assert!(Chunk::try_from(&part).is_err());
        part.chunk = 1;
        part.chunks = 3;
        assert!(Chunk::try_from(&part).is_err());
        part.chunks = 2;
        part.bits_log2 = MAX_BITS_LOG2 + 1;
        assert!(Chunk::try_from(&part).is_err());
    }

    #[test]
    fn a_folded_filter_is_the_filter_of_its_size() {
        let hashes: Vec<u64> = (0..5_000u64)
            .map(|key| key.wrapping_mul(0x9e37_79b9_7f4a_7c15))
            .collect();
        let large = AtomicBloom::for_keys(1 << 20);
        large.insert_each(&hashes);
        // Folded far, a little and not at all: a filter never grows.
        for keys in [5_000, 1 << 19, 1 << 20, 1 << 22] {
            let mut sized = Bloom::for_keys(keys.min(1 << 20));
            hashes.iter().for_each(|hash| sized.insert(*hash));
            assert_eq!(large.to_bloom(keys), sized);
        }
    }

    #[test]
    fn an_atomic_filter_tells_about_how_many_distinct_keys_it_holds() {
        assert_eq!(AtomicBloom::for_keys(1 << 20).keys(), 0);
        for keys in [1_000u64, 100_000, 1_000_000] {
            let filling = AtomicBloom::for_keys(1 << 20);
            let hashes: Vec<u64> = (0..keys)
                .map(|key| key.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ 0x5555)
                .collect();
            filling.insert_each(&hashes);
            // Inserting the same keys again sets no more bits.
            filling.insert_each(&hashes);
            let estimate = filling.keys() as f64;
            assert!(
                (estimate / keys as f64 - 1.0).abs() < 0.05,
                "{keys} keys estimated as {estimate}"
            );
        }
    }
}
