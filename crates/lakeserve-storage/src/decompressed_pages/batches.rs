//! Decoded batches of the flat columns of local Parquet files kept in memory, so that a scan
//! that reads them again neither reads, decompresses nor decodes them.
//!
//! A batch is kept at its second recent read, so data read once costs no memory. A read of part
//! of a batch then decodes all of it, unless it needs only few rows: that costs the query far
//! more than it reads, so it waits for more reads.
//!
//! The memory governor bounds what queries leave for batches ([`DecodedBatches::resize`]), and
//! the batches give way while they cost the OS page cache more file rereads than they save
//! ([`DecodedBatches::retune`]).
//!
//! The strings of a batch of views stay in the buffers of their pages, which the cache of
//! decompressed pages and other batches can share. Each batch counts the strings it points to,
//! so shared buffers count more than once, and a buffer lives until the last batch that points
//! into it goes. The governor measures the process, so it sees either error and corrects it.

use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use datafusion::arrow::array::{Array, ArrayRef, AsArray, make_array};
use datafusion::arrow::buffer::{BooleanBuffer, Buffer, NullBuffer};
use datafusion::arrow::datatypes::DataType;
use datafusion::parquet::file::page_cache::{ArrayCache, BatchKey};
use lakeserve_memory::{Shared, detached};
use quick_cache::sync::Cache;
use quick_cache::{OptionsBuilder, Weighter};

use super::sizing::{Signals, Sizer};
use super::sketch::FrequencySketch;
use super::{FLOOR, lock};

/// The size of a batch, for estimates of how many the cache holds.
const TYPICAL_BATCH_BYTES: u64 = 256 << 10;
/// The least a batch takes, a byte or two a row, for how many the sketch must tell apart: those
/// of all columns that are read, kept or not. With too few counters every batch looks read
/// before.
const SMALLEST_BATCH_BYTES: u64 = 16 << 10;
/// A batch read this often recently is kept.
const KEEP_AT: u64 = 2;
/// Likewise a batch of which each read needs less than a [`SPARSE`]th of the rows, as when a
/// top-k picks single rows of every column.
const KEEP_SPARSE_AT: u64 = 4;
const SPARSE: usize = 16;
/// What a hit saves per byte of the batch: about the time to decompress and decode it.
const SAVED_NANOS_PER_BYTE: f64 = 1.0;

/// A batch of the file of an identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct FileBatch {
    file: u128,
    batch: BatchKey,
}

impl FileBatch {
    fn hash64(&self) -> u64 {
        let BatchKey {
            row_group,
            column,
            batch_size,
            batch,
        } = self.batch;
        let hash = [row_group, column, batch_size, batch].into_iter().fold(
            (self.file as u64) ^ (self.file >> 64) as u64,
            |hash, part| (hash.rotate_left(23) ^ part as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15),
        );
        // The sketch steps from hash to hash by the same factor: without this, the counters of a
        // batch would be those of the next ones.
        hash ^ (hash >> 32)
    }
}

#[derive(Clone)]
struct BatchBytes;

impl Weighter<FileBatch, Kept> for BatchBytes {
    fn weight(&self, _: &FileBatch, batch: &Kept) -> u64 {
        batch.bytes
    }
}

/// A batch in the cache, and its [`weight`], which walks every string: a hit must not.
#[derive(Clone)]
struct Kept {
    array: ArrayRef,
    bytes: u64,
}

/// The bytes of a batch. The strings of views lie in the buffers of their pages, which other
/// batches can share: each counts its own strings, at most.
fn weight(batch: &dyn Array) -> u64 {
    let strings = match batch.data_type() {
        DataType::Utf8View => batch.as_string_view().total_buffer_bytes_used(),
        DataType::BinaryView => batch.as_binary_view().total_buffer_bytes_used(),
        _ => return batch.get_array_memory_size() as u64,
    };
    (strings + 16 * batch.len() + batch.len() / 8 + 128) as u64
}

/// The server's shared cache of decoded batches.
pub struct DecodedBatches {
    batches: Cache<FileBatch, Kept, BatchBytes>,
    sketch: FrequencySketch,
    limit: u64,
    /// What the memory governor lets the batches hold.
    allowed: AtomicU64,
    /// The lower of that and the sizer's target.
    capacity: AtomicU64,
    sizer: Mutex<Sizer>,
    counters: BatchCounters,
}

/// What reads of batches found and did, since the cache started.
#[derive(Default)]
struct BatchCounters {
    hits: AtomicU64,
    hit_bytes: AtomicU64,
    /// `hit_bytes` when the cache was last retuned.
    tuned_bytes: AtomicU64,
    misses: AtomicU64,
    admitted: AtomicU64,
}

/// A snapshot of the cache, for metrics.
#[derive(Debug, Clone, Copy, Default)]
pub struct DecodedBatchesStats {
    pub held_bytes: u64,
    pub capacity_bytes: u64,
    pub hits: u64,
    pub hit_bytes: u64,
    pub misses: u64,
    pub admitted: u64,
}

impl fmt::Debug for DecodedBatches {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DecodedBatches")
            .field("limit", &self.limit)
            .finish_non_exhaustive()
    }
}

impl DecodedBatches {
    /// An empty cache of at most `limit` bytes; `None` if `limit` is zero.
    pub fn new(limit: u64) -> Option<Arc<Self>> {
        if limit == 0 {
            return None;
        }
        let mut sizer = Sizer::new(FLOOR, limit);
        // Only batches read again are kept, so there is no first tick to wait for.
        sizer.allow_reuse(limit);
        let capacity = sizer.target();
        let batches = (limit / TYPICAL_BATCH_BYTES).max(1) as usize;
        let options = OptionsBuilder::new()
            .estimated_items_capacity(batches)
            .weight_capacity(capacity)
            .build()
            .ok()?;
        Some(Arc::new(Self {
            batches: Cache::with_options(
                options,
                BatchBytes,
                Default::default(),
                Default::default(),
            ),
            sketch: FrequencySketch::new((limit / SMALLEST_BATCH_BYTES).max(1) as usize),
            limit,
            allowed: AtomicU64::new(limit),
            capacity: AtomicU64::new(capacity),
            sizer: Mutex::new(sizer),
            counters: BatchCounters::default(),
        }))
    }

    pub(super) fn file(self: &Arc<Self>, file: u128) -> Arc<dyn ArrayCache> {
        Arc::new(FileBatches {
            batches: Arc::clone(self),
            file,
        })
    }

    /// The bytes the batches hold.
    pub fn memory_used(&self) -> u64 {
        self.batches.weight()
    }

    /// The most the batches may ever hold.
    pub fn limit(&self) -> u64 {
        self.limit
    }

    /// The most the memory governor lets the batches hold.
    pub fn allowed(&self) -> u64 {
        self.allowed.load(Ordering::Relaxed)
    }

    /// Lets the batches hold at most `allowed` bytes of memory, evicting those beyond it; returns
    /// the bytes evicted.
    pub fn resize(&self, allowed: u64) -> u64 {
        self.allowed
            .store(allowed.min(self.limit), Ordering::Relaxed);
        let before = self.batches.weight();
        self.apply_capacity(&lock(&self.sizer));
        before.saturating_sub(self.batches.weight())
    }

    /// Lets the batches grow to their limit, unless in the last `interval` rereading
    /// `refault_bytes` of files that the OS page cache drops for want of memory cost more than
    /// the batches saved.
    pub fn retune(&self, interval: Duration, refault_bytes: u64) {
        let hit_bytes = self.counters.hit_bytes.load(Ordering::Relaxed);
        let tuned_bytes = self.counters.tuned_bytes.swap(hit_bytes, Ordering::Relaxed);
        let mut sizer = lock(&self.sizer);
        sizer.update(&Signals {
            interval,
            saved: hit_bytes.saturating_sub(tuned_bytes) as f64 * SAVED_NANOS_PER_BYTE,
            knee: self.limit,
            refault_bytes,
            capacity: self.capacity.load(Ordering::Relaxed),
        });
        self.apply_capacity(&sizer);
    }

    pub fn stats(&self) -> DecodedBatchesStats {
        let c = &self.counters;
        let load = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        DecodedBatchesStats {
            held_bytes: self.batches.weight(),
            capacity_bytes: load(&self.capacity),
            hits: load(&c.hits),
            hit_bytes: load(&c.hit_bytes),
            misses: load(&c.misses),
            admitted: load(&c.admitted),
        }
    }

    /// Changes the capacity under the sizer's lock, so that a tick cannot undo what a query has
    /// just reclaimed.
    fn apply_capacity(&self, sizer: &Sizer) {
        let capacity = self.allowed().min(sizer.target());
        if self.capacity.swap(capacity, Ordering::Relaxed) != capacity {
            detached(|| self.batches.set_capacity(capacity));
        }
    }

    /// Counts a read of the batch under `key`, which the cache does not have; returns whether it
    /// is the `keep_at`th recent one, or a later one.
    fn admits(&self, key: &FileBatch, keep_at: u64) -> bool {
        self.sketch.increment(key.hash64()) >= keep_at && self.capacity.load(Ordering::Relaxed) > 0
    }
}

/// The batches of one file, at one version.
#[derive(Debug)]
struct FileBatches {
    batches: Arc<DecodedBatches>,
    file: u128,
}

impl FileBatches {
    fn key(&self, batch: &BatchKey) -> FileBatch {
        FileBatch {
            file: self.file,
            batch: *batch,
        }
    }
}

impl ArrayCache for FileBatches {
    fn get(&self, key: &BatchKey) -> Option<ArrayRef> {
        let found = self.batches.batches.get(&self.key(key));
        let c = &self.batches.counters;
        if let Some(batch) = &found {
            c.hits.fetch_add(1, Ordering::Relaxed);
            c.hit_bytes.fetch_add(batch.bytes, Ordering::Relaxed);
        } else {
            c.misses.fetch_add(1, Ordering::Relaxed);
        }
        found.map(|batch| batch.array)
    }

    fn wants(&self, key: &BatchKey, rows: usize) -> bool {
        let keep_at = if rows < key.batch_size / SPARSE {
            KEEP_SPARSE_AT
        } else {
            KEEP_AT
        };
        self.batches.admits(&self.key(key), keep_at)
    }

    fn offer(&self, key: &BatchKey, batch: &ArrayRef) {
        let key = self.key(key);
        if self.batches.admits(&key, KEEP_AT) {
            let counters = &self.batches.counters;
            counters.admitted.fetch_add(1, Ordering::Relaxed);
            detached(|| {
                let array = server_owned(batch.as_ref());
                let bytes = weight(array.as_ref());
                self.batches.batches.insert(key, Kept { array, bytes });
            });
        }
    }
}

/// A copy of `batch` that counts toward no query, whichever drops it. Views keep pointing at the
/// strings in their pages.
fn server_owned(batch: &dyn Array) -> ArrayRef {
    let data = batch.to_data();
    let buffers = data
        .buffers()
        .iter()
        .enumerate()
        .map(|(index, buffer)| match index {
            0 => copy(buffer),
            _ => buffer.clone(),
        })
        .collect();
    let nulls = data.nulls().map(|nulls| {
        let bits = BooleanBuffer::new(copy(nulls.buffer()), nulls.offset(), nulls.len());
        NullBuffer::new(bits)
    });
    let builder = data.into_builder().buffers(buffers).nulls(nulls);
    // SAFETY: the buffers have the bytes of those of a valid array, aligned for any type.
    make_array(unsafe { builder.build_unchecked() })
}

fn copy(buffer: &Buffer) -> Buffer {
    struct Aligned {
        words: Vec<u128>,
        bytes: usize,
    }

    impl AsRef<[u8]> for Aligned {
        fn as_ref(&self) -> &[u8] {
            // SAFETY: the words are initialized, any byte is a `u8`, and there are at least
            // `bytes` of them.
            unsafe { std::slice::from_raw_parts(self.words.as_ptr().cast(), self.bytes) }
        }
    }

    let words = buffer
        .chunks(16)
        .map(|chunk| {
            let mut word = [0; 16];
            word[..chunk.len()].copy_from_slice(chunk);
            u128::from_ne_bytes(word)
        })
        .collect();
    let bytes = buffer.len();
    Buffer::from(Bytes::from_owner(Shared::new(Aligned { words, bytes })))
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::arrow::array::{BooleanArray, Int64Array, StringViewArray};
    use lakeserve_memory::{QueryMemory, in_scope};

    use super::*;

    fn key(batch: usize) -> BatchKey {
        BatchKey {
            row_group: 0,
            column: 0,
            batch_size: 8192,
            batch,
        }
    }

    #[test]
    fn a_batch_is_kept_from_its_second_read_on_for_its_file_alone() {
        let batches = DecodedBatches::new(64 << 20).unwrap();
        let arrays: [ArrayRef; 3] = [
            Arc::new(Int64Array::from_iter(
                (0..8192).map(|i| (i % 3 != 0).then_some(i)),
            )),
            Arc::new(StringViewArray::from_iter((0..8192).map(|i| {
                (i % 5 != 0).then(|| format!("{i} is too long to be inlined"))
            }))),
            Arc::new(BooleanArray::from_iter((0..8191).map(|i| Some(i % 2 == 0)))),
        ];
        let query = QueryMemory::new();
        for (index, array) in arrays.iter().enumerate() {
            in_scope(&query, || {
                let file = batches.file(1);
                for read in 0..2 {
                    assert!(file.get(&key(index)).is_none(), "read {read}");
                    file.offer(&key(index), array);
                }
                assert_eq!(&file.get(&key(index)).unwrap(), array);
                assert!(batches.file(2).get(&key(index)).is_none());
            });
        }
        assert!(query.allocated().signed().unsigned_abs() < 16 << 10);
    }

    #[test]
    fn a_batch_read_in_part_is_wanted_whole_from_its_second_read_on() {
        let file = DecodedBatches::new(64 << 20).unwrap().file(1);
        assert!(!file.wants(&key(0), 4096));
        assert!(!file.wants(&key(1), 4096));
        assert!(file.wants(&key(0), 4096));
        // The read that wanted it offers it, and it is kept.
        let batch: ArrayRef = Arc::new(Int64Array::from_iter_values(0..8192));
        file.offer(&key(0), &batch);
        assert_eq!(&file.get(&key(0)).unwrap(), &batch);
    }

    #[test]
    fn batches_yield_to_queries_and_to_the_os_page_cache() {
        let batches = DecodedBatches::new(4 * FLOOR).unwrap();
        let file = batches.file(1);
        let array: ArrayRef = Arc::new(Int64Array::from_iter_values(0..8192));
        let second = Duration::from_secs(1);
        assert_eq!(batches.stats().capacity_bytes, 4 * FLOOR);
        batches.retune(second, 0);
        assert_eq!(batches.stats().capacity_bytes, 4 * FLOOR);
        for _ in 0..KEEP_AT {
            file.offer(&key(0), &array);
        }
        assert!(batches.memory_used() >= 64 << 10);
        // Files reread for want of memory, and no batch read meanwhile.
        batches.retune(second, 1 << 30);
        assert_eq!(batches.stats().capacity_bytes, 2 * FLOOR);
        assert!(file.get(&key(0)).is_some());
        // A query takes all of it back, and nothing is kept or decoded for the cache until the
        // governor lets it grow again.
        assert!(batches.resize(0) >= 64 << 10);
        assert_eq!(batches.memory_used(), 0);
        batches.retune(second, 0);
        assert_eq!(batches.stats().capacity_bytes, 0);
        assert!(!file.wants(&key(0), 8192));
        file.offer(&key(0), &array);
        assert!(file.get(&key(0)).is_none());
        batches.resize(u64::MAX);
        assert_eq!(batches.allowed(), 4 * FLOOR);
        file.offer(&key(0), &array);
        assert!(file.get(&key(0)).is_some());
    }

    #[test]
    fn a_batch_read_for_few_rows_waits_for_more_reads() {
        let file = DecodedBatches::new(64 << 20).unwrap().file(1);
        let wanted = (0..KEEP_SPARSE_AT).map(|_| file.wants(&key(0), 1));
        assert_eq!(wanted.collect::<Vec<_>>(), [false, false, false, true]);
    }

    #[test]
    fn the_first_reads_of_a_wide_table_keep_nothing() {
        let batches = DecodedBatches::new(6 << 30).unwrap();
        let file = batches.file(1);
        // 105 columns of 10 million rows, as of the ClickBench table.
        let mut wanted = 0;
        for column in 0..105 {
            for batch in 0..1221 {
                let key = BatchKey {
                    column,
                    ..key(batch)
                };
                wanted += u64::from(file.wants(&key, 8192));
            }
        }
        assert!(
            wanted < 105 * 1221 / 50,
            "{wanted} batches look read before"
        );
    }
}
