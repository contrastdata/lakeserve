//! Decoded batches of the flat columns of local Parquet files kept in memory, so that a scan
//! that reads them again neither reads, decompresses nor decodes them.
//!
//! While the cache is less than a quarter full, a batch is kept at its first read, so that a new
//! server's second run of a query need not decode it once more. From then on it is kept at its
//! second recent read, so data read once takes no more memory. A read of part of a batch that is
//! to be kept decodes all of it. For one that needs only few rows, and reads only their pages,
//! that costs far more than it reads: once the cache is three quarters full, it waits for more
//! reads. When the cache is full, a batch is kept only in place of one that is worth less (see
//! [`super::store`] and [`super::duel`]); if there is none, the query decodes just what it reads,
//! as without the cache.
//!
//! The memory governor bounds what queries leave for batches ([`DecodedBatches::resize`]), and
//! the batches give way while they cost the OS page cache more file rereads than they save
//! ([`DecodedBatches::retune`]).
//!
//! A batch is kept as a copy that shares no buffer with its pages. Those can belong to the query
//! that decoded it, which would look as if it held all it leaves in the cache, and one string can
//! hold on to the bytes of a whole column chunk. The copy holds each string once if enough of them
//! repeat, which takes less memory, and equal views tell operators to work on each string once.
//!
//! A batch of strings with few distinct ones is kept as a byte per row and those strings, a
//! sixteenth of the memory. That takes less time to write, and to read again, than the views do.
//!
//! Bytes that are strings are kept as strings, whichever a query reads them as.

use std::cell::RefCell;
use std::fmt;
use std::hash::BuildHasher;
use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use datafusion::arrow::array::{
    Array, ArrayData, ArrayRef, AsArray, BinaryViewArray, ByteView, DictionaryArray,
    MAX_INLINE_VIEW_LEN, UInt8Array, make_array,
};
use datafusion::arrow::buffer::{BooleanBuffer, Buffer, NullBuffer, ScalarBuffer};
use datafusion::arrow::datatypes::{ArrowNativeType, DataType, ToByteSlice, UInt8Type};
use datafusion::parquet::file::page_cache::{ArrayCache, BatchKey};
use hashbrown::DefaultHashBuilder;
use lakeserve_memory::{Shared, detached};

use super::duel::{Duel, Read};
use super::sizing::Ceiling;
use super::store::{History, Reads, Rule, Store};
use super::{FLOOR, lock};

/// The least a batch takes, a byte or two a row, for how many the history must remember: those
/// of all columns that are read, kept or not.
const SMALLEST_BATCH_BYTES: u64 = 16 << 10;
/// The fewest it remembers, so that a small cache recognizes the batches of a long scan, too.
const LEAST_REMEMBERED: u64 = 64 << 10;
/// Of such a batch a read needs at least this share of the rows, or it does not decode the others.
const FIRST_READ_ROWS: usize = 2;
/// A batch read this often recently is kept, however much the others take.
const KEEP_AT: u64 = 2;
/// Likewise a batch of which each read needs less than a [`SPARSE`]th of the rows, as when a
/// top-k picks single rows of every column. It is kept from its second read, too, while there is
/// ample room (see [`Store::has_ample_room`]), as a query that is repeated needs the same rows
/// again, or if the file has no offset index: such a read has to fetch the column's whole chunk,
/// at least once, next to which decoding the batch costs little. A scan that skips the parts of a
/// file in which its filter matched no row reads at least 256 rows of a batch.
const KEEP_SPARSE_AT: u64 = 4;
const SPARSE: usize = 64;
/// The strings after which a batch is given up if less than one in [`SAMPLE_REPEATS`] of them
/// repeats another. Fewer of these repeat than of the whole batch, unless repeats lie together.
const SAMPLE_STRINGS: usize = 1024;
const SAMPLE_REPEATS: usize = 16;
/// A batch is decoded whole for the cache only if it has at least this share of its capacity
/// free, or if another yields to it: the size of the batch is not known before.
const FREE_SHARE: u64 = 16;
/// About the bytes of a row of a batch that is not decoded whole, for the simulations.
const TYPICAL_VALUE_BYTES: u64 = 8;
/// What a hit saves per byte of the decoded batch: about the time to decompress and decode it.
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
        // The low bits of a product depend on the low bits of its factors alone.
        hash ^ (hash >> 32)
    }
}

/// The server's shared cache of decoded batches.
pub struct DecodedBatches {
    batches: Store<FileBatch, ArrayRef>,
    history: History,
    duel: Duel,
    /// The reads of batches so far.
    clock: AtomicU64,
    limit: u64,
    /// What the memory governor lets the batches hold.
    allowed: AtomicU64,
    ceiling: Mutex<Ceiling>,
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
        let history = History::new((limit / SMALLEST_BATCH_BYTES).max(LEAST_REMEMBERED) as usize);
        let half_life = history.half_life();
        Some(Arc::new(Self {
            batches: Store::new(limit, Rule::Gap, half_life),
            history,
            duel: Duel::new(limit, half_life),
            clock: AtomicU64::new(0),
            limit,
            allowed: AtomicU64::new(limit),
            ceiling: Mutex::new(Ceiling::new(FLOOR, limit)),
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
        self.batches.held()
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
        let before = self.batches.held();
        let mut ceiling = lock(&self.ceiling);
        if allowed < before {
            ceiling.give(allowed);
        }
        self.apply_capacity(&ceiling);
        drop(ceiling);
        before.saturating_sub(self.batches.held())
    }

    /// Lets the batches grow to their limit, unless in the last `interval` rereading
    /// `refault_bytes` of files that the OS page cache drops for want of memory cost more than
    /// the batches saved.
    pub fn retune(&self, interval: Duration, refault_bytes: u64) {
        let hit_bytes = self.counters.hit_bytes.load(Ordering::Relaxed);
        let tuned_bytes = self.counters.tuned_bytes.swap(hit_bytes, Ordering::Relaxed);
        let saved = hit_bytes.saturating_sub(tuned_bytes) as f64 * SAVED_NANOS_PER_BYTE;
        let mut ceiling = lock(&self.ceiling);
        ceiling.update(interval, saved, refault_bytes, self.batches.held());
        self.apply_capacity(&ceiling);
    }

    pub fn stats(&self) -> DecodedBatchesStats {
        let c = &self.counters;
        let load = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        DecodedBatchesStats {
            held_bytes: self.batches.held(),
            capacity_bytes: self.batches.capacity(),
            hits: load(&c.hits),
            hit_bytes: load(&c.hit_bytes),
            misses: load(&c.misses),
            admitted: load(&c.admitted),
        }
    }

    /// Changes the capacity under the ceiling's lock, so that a tick cannot undo what a query has
    /// just reclaimed.
    fn apply_capacity(&self, ceiling: &Ceiling) {
        let capacity = self.allowed().min(ceiling.capacity());
        if self.batches.capacity() != capacity {
            detached(|| {
                self.batches.set_capacity(capacity, self.now());
                self.duel.set_capacity(capacity, self.now());
            });
        }
    }

    fn now(&self) -> u64 {
        self.clock.load(Ordering::Relaxed)
    }

    /// Counts a read of the batch with `hash`, which takes about `bytes` if it is kept, and
    /// `decoded` as the query reads it; returns the earlier ones that are remembered, and the
    /// time. `keep` tells of those whether they and this one are enough for the batch to be kept
    /// if there is room.
    fn count(
        &self,
        hash: u64,
        bytes: u64,
        decoded: u64,
        keep: impl FnOnce(Option<Reads>) -> bool,
    ) -> (Option<Reads>, u64) {
        let now = self.clock.fetch_add(1, Ordering::Relaxed) + 1;
        let earlier = self.history.reads(hash, now);
        self.history.record(hash, now);
        if Duel::samples(hash) {
            let read = Read {
                hash,
                bytes,
                decoded,
                earlier,
                keep: keep(earlier),
                now,
            };
            self.batches.set_rule(detached(|| self.duel.read(&read)));
        }
        (earlier, now)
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

/// The recent reads after which a batch is kept of which a read needs `rows` rows.
fn keep_at(key: &BatchKey, rows: usize, whole_chunk: bool) -> u64 {
    if rows < key.batch_size / SPARSE && !whole_chunk {
        KEEP_SPARSE_AT
    } else {
        KEEP_AT
    }
}

impl FileBatches {
    /// Whether the batch under `key`, whose hash is `hash`, is to be kept at the next read of
    /// `rows` of its rows.
    fn keeps_next(&self, key: &BatchKey, hash: u64, rows: usize, keep_at: u64) -> bool {
        let Self { batches, .. } = self;
        let now = batches.now();
        let capacity = batches.batches.capacity();
        let free = capacity / FREE_SHARE;
        capacity > 0
            && match batches.history.reads(hash, now) {
                Some(reads) => match reads.count + 1 {
                    count if count >= keep_at => batches.batches.has_room(free, reads, now),
                    count => count >= KEEP_AT && batches.batches.has_ample_room(free),
                },
                None => {
                    rows >= key.batch_size / FIRST_READ_ROWS
                        && batches.batches.has_room_for_first(free)
                }
            }
    }
}

impl ArrayCache for FileBatches {
    fn get(&self, key: &BatchKey) -> Option<ArrayRef> {
        let Self { batches, .. } = self;
        let key = self.key(key);
        let hash = key.hash64();
        let c = &batches.counters;
        let Some((batch, bytes)) = batches.batches.get(&key, hash, batches.now()) else {
            c.misses.fetch_add(1, Ordering::Relaxed);
            return None;
        };
        c.hits.fetch_add(1, Ordering::Relaxed);
        // What it saves is to decode the views, not the keys.
        let decoded = match batch.data_type() {
            DataType::Dictionary(..) => (16 * batch.len()) as u64,
            _ => bytes,
        };
        c.hit_bytes.fetch_add(decoded, Ordering::Relaxed);
        batches.count(hash, bytes, decoded, is_read_again);
        Some(batch)
    }

    fn get_all(&self, keys: &[BatchKey]) -> Option<Vec<ArrayRef>> {
        // If one is missing, the scan asks for the others again as it decodes that one. They count
        // as read then, not here.
        let held = |key: &BatchKey| {
            let key = self.key(key);
            self.batches.batches.contains(&key, key.hash64())
        };
        if !keys.iter().all(held) {
            return None;
        }
        keys.iter().map(|key| self.get(key)).collect()
    }

    fn wants(&self, key: &BatchKey, rows: usize, whole_chunk: bool) -> bool {
        let Self { batches, .. } = self;
        let keep_at = keep_at(key, rows, whole_chunk);
        let hash = self.key(key).hash64();
        let wanted = self.keeps_next(key, hash, rows, keep_at);
        // If it is wanted, the read that decodes it offers it, and is counted then.
        if !wanted {
            let bytes = key.batch_size as u64 * TYPICAL_VALUE_BYTES;
            batches.count(hash, bytes, bytes, |earlier| match earlier {
                Some(reads) => reads.count + 1 >= keep_at,
                None => rows >= key.batch_size / FIRST_READ_ROWS,
            });
        }
        wanted
    }

    fn will_want(&self, key: &BatchKey, rows: usize, whole_chunk: bool) -> bool {
        let kept = self.key(key);
        let hash = kept.hash64();
        self.keeps_next(key, hash, rows, keep_at(key, rows, whole_chunk))
            && !self.batches.batches.contains(&kept, hash)
    }

    fn offer(&self, key: &BatchKey, batch: &ArrayRef) {
        let Self { batches, .. } = self;
        let key = self.key(key);
        let hash = key.hash64();
        let decoded = owned_bytes(batch.as_ref());
        let (reads, now) = batches.count(hash, decoded, decoded, is_read_again);
        let has_room = |bytes| batches.batches.keeps(bytes, reads, now);
        // The least it takes, before anything is copied: a key a row.
        if batches.batches.capacity() == 0 || !is_read_again(reads) || !has_room(batch.len() as u64)
        {
            return;
        }
        detached(|| {
            let kept = packed(batch.as_ref()).or_else(|| {
                has_room(decoded)
                    .then(|| server_owned(batch.as_ref()))
                    .flatten()
            });
            if let Some(batch) = kept.map(as_strings) {
                let bytes = batch.get_array_memory_size() as u64;
                let kept = batches.batches.insert(key, hash, batch, bytes, reads, now);
                let admitted = &batches.counters.admitted;
                admitted.fetch_add(u64::from(kept), Ordering::Relaxed);
            }
        });
    }
}

/// Whether a batch with these `earlier` reads is kept at one more, if there is room for it. Of
/// batches without any only some are, see [`Store::has_room_for_first`].
fn is_read_again(earlier: Option<Reads>) -> bool {
    earlier.is_none_or(|reads| reads.count + 1 >= KEEP_AT)
}

/// About the bytes of a copy of `batch`.
fn owned_bytes(batch: &dyn Array) -> u64 {
    let strings = match batch.data_type() {
        DataType::Utf8View => batch.as_string_view().total_buffer_bytes_used(),
        DataType::BinaryView => batch.as_binary_view().total_buffer_bytes_used(),
        _ => return batch.get_array_memory_size() as u64,
    };
    (strings + 16 * batch.len()) as u64
}

/// A copy of `batch` as [`server_owned`] makes, but of a key per row and the distinct strings;
/// `None` if it has no strings, or more distinct ones than a byte can number.
///
/// Strings are told apart by their views. Those of equal long strings are the same only if they are
/// of one entry of a dictionary; the long strings of a plain page are soon too many.
fn packed(batch: &dyn Array) -> Option<ArrayRef> {
    let data = batch.to_data();
    if !matches!(data.data_type(), DataType::Utf8View | DataType::BinaryView) {
        return None;
    }
    let (views, strings) = data.buffers().split_first()?;
    let views = &views.typed_data::<u128>()[data.offset()..][..data.len()];
    let mut distinct = DistinctViews::default();
    let mut keys = vec![0; views.len()];
    match data.nulls() {
        None => {
            for (key, &view) in keys.iter_mut().zip(views) {
                *key = distinct.key(view)?;
            }
        }
        Some(nulls) => {
            for ((key, &view), valid) in keys.iter_mut().zip(views).zip(nulls) {
                // What no row reads can have any bits.
                *key = distinct.key(if valid { view } else { 0 })?;
            }
        }
    }
    let mut views = distinct.views;
    let strings = distinct_strings(&mut views, strings, Unless::Never)?;
    let length = views.len();
    let values = ArrayData::builder(data.data_type().clone())
        .len(length)
        .buffers(std::iter::once(owned(views)).chain(strings).collect());
    // SAFETY: they are views of a valid array, or empty ones, of the same strings where
    // `distinct_strings` put them.
    let values = make_array(unsafe { values.build_unchecked() });
    let keys = UInt8Array::new(ScalarBuffer::from(owned(keys)), owned_nulls(&data));
    DictionaryArray::try_new(keys, values)
        .ok()
        .map(|batch| Arc::new(batch) as _)
}

/// Whether each value is UTF-8, or `None` to leave the check to Arrow when there
/// is more than one buffer or none. The cache usually copies all long values into
/// one buffer, which we can validate in one pass.
fn valid_text(bytes: &BinaryViewArray) -> Option<bool> {
    let [buffer] = bytes.data_buffers().as_ref() else {
        return None;
    };
    let valid = match simdutf8::compat::from_utf8(buffer) {
        Ok(text) => text.len(),
        Err(error) => error.valid_up_to(),
    };
    // Within the valid prefix a boundary is any position other than a continuation byte.
    let boundary = |i: usize| i == valid || buffer[i] & 0xc0 != 0x80;
    Some(bytes.views().iter().all(|&raw| {
        let length = raw as u32;
        if length <= MAX_INLINE_VIEW_LEN {
            return std::str::from_utf8(&raw.to_le_bytes()[4..4 + length as usize]).is_ok();
        }
        let start = ByteView::from(raw).offset as usize;
        let end = start + length as usize;
        // A gap between views can contain invalid bytes. Check values that reach
        // past the valid prefix individually, ignoring bytes no view reads.
        if end > valid {
            return std::str::from_utf8(&buffer[start..end]).is_ok();
        }
        boundary(start) && boundary(end)
    }))
}

/// `batch` as strings, if it has bytes that are. A query that only filters on a column of strings
/// can read it as bytes, unchecked. Strings also serve such a query (see [`ArrayCache`]), and bytes
/// would not serve the others.
fn as_strings(batch: ArrayRef) -> ArrayRef {
    if let Some(bytes) = batch.as_binary_view_opt() {
        if let Some(valid) = valid_text(bytes) {
            if !valid {
                return batch;
            }
            // SAFETY: the binary views are valid, and `valid_text` checked the UTF-8
            // of each value, including every inline value.
            return Arc::new(unsafe { bytes.clone().to_string_view_unchecked() });
        }
        return match bytes.clone().to_string_view() {
            Ok(strings) => Arc::new(strings),
            Err(_) => batch,
        };
    }
    match batch.as_dictionary_opt::<UInt8Type>() {
        Some(packed) => Arc::new(packed.with_values(as_strings(Arc::clone(packed.values())))),
        None => batch,
    }
}

/// Numbers up to 256 distinct views in the order they come.
struct DistinctViews {
    views: Vec<u128>,
    /// A view and one more than its number, at the view's hash or the next free place.
    table: [(u128, u16); Self::PLACES],
}

impl Default for DistinctViews {
    fn default() -> Self {
        Self {
            views: vec![],
            table: [(0, 0); Self::PLACES],
        }
    }
}

impl DistinctViews {
    const PLACES: usize = 1024;

    /// The number of `view`; `None` if it is one too many.
    #[inline]
    fn key(&mut self, view: u128) -> Option<u8> {
        let folded = (view as u64) ^ ((view >> 64) as u64).rotate_left(29);
        let hash = folded.wrapping_mul(0x9e37_79b9_7f4a_7c15) >> (64 - Self::PLACES.ilog2());
        let place = hash as usize % Self::PLACES;
        match self.table[place] {
            // Most rows end here, whichever view they have.
            (found, number) if number > 0 && found == view => Some((number - 1) as u8),
            _ => self.key_from(place, view),
        }
    }

    #[cold]
    #[inline(never)]
    fn key_from(&mut self, mut place: usize, view: u128) -> Option<u8> {
        loop {
            match self.table[place] {
                (_, 0) => {
                    let key = u8::try_from(self.views.len()).ok()?;
                    self.views.push(view);
                    self.table[place] = (view, u16::from(key) + 1);
                    return Some(key);
                }
                (found, number) if found == view => return Some((number - 1) as u8),
                _ => place = (place + 1) % Self::PLACES,
            }
        }
    }
}

/// The nulls of `data`, in a buffer that counts toward no query.
fn owned_nulls(data: &ArrayData) -> Option<NullBuffer> {
    data.nulls().map(|nulls| {
        let bits = BooleanBuffer::new(copy(nulls.buffer()), nulls.offset(), nulls.len());
        NullBuffer::new(bits)
    })
}

/// A copy of `batch` that counts toward no query, whichever drops it; `None` if its strings are
/// too long for one.
fn server_owned(batch: &dyn Array) -> Option<ArrayRef> {
    let data = batch.to_data();
    let buffers = match data.data_type() {
        DataType::Utf8View | DataType::BinaryView => owned_views(&data)?,
        _ => data.buffers().iter().map(copy).collect(),
    };
    let nulls = owned_nulls(&data);
    let builder = data.into_builder().buffers(buffers).nulls(nulls);
    // SAFETY: the buffers have the bytes of those of a valid array, aligned for any type, or
    // views of the same strings where `owned_views` put them.
    Some(make_array(unsafe { builder.build_unchecked() }))
}

/// The views of `data`, and buffers with the strings that are too long for them.
fn owned_views(data: &ArrayData) -> Option<Vec<Buffer>> {
    let (views, strings) = data.buffers().split_first()?;
    let values = data.offset()..data.offset() + data.len();
    let mut views = views.typed_data::<u128>().to_vec();
    // The unused positions may contain arbitrary bits, including invalid offsets.
    views[..values.start].fill(0);
    views[values.end..].fill(0);
    if let Some(nulls) = data.nulls() {
        for (view, valid) in views[values].iter_mut().zip(nulls) {
            if !valid {
                *view = 0;
            }
        }
    }
    let strings = match distinct_strings(&mut views, strings, Unless::FewRepeat) {
        Some(copied) => copied,
        None => match adjacent_strings(&mut views, strings) {
            Some(copied) => copied,
            None => distinct_strings(&mut views, strings, Unless::Never)?,
        },
    };
    Some(std::iter::once(owned(views)).chain(strings).collect())
}

/// When [`distinct_strings`] gives up.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Unless {
    /// If few of the first strings repeat, or more than three in four of all are distinct: it takes
    /// less to copy them as they lie. Queries look for repeated views by the same rule, and would
    /// look through all rows of the latter in vain.
    FewRepeat,
    Never,
}

/// What a thread needs to find the strings that repeat. It is kept from batch to batch: memory that
/// is in the CPU's caches takes far less time to write than what the allocator gives anew.
#[derive(Default)]
struct Finder {
    /// The upper half of a string's hash and one more than its place in `distinct`, at the lower
    /// half or the next free place.
    table: Vec<(u32, u32)>,
    /// The views of the distinct strings, where they lie in `copied`.
    distinct: Vec<u128>,
    copied: Vec<u8>,
    /// The first views as they were.
    before: Vec<u128>,
    hasher: DefaultHashBuilder,
}

/// The most bytes of strings that a thread keeps room for.
const KEPT_ROOM: usize = 4 << 20;

/// Copies each string of `views` once, whether or not they share its bytes, and points `views`
/// there, as strings lie anew in every row of a plain page. `None`, with `views` as they were, if
/// they do not fit, or if it gives up.
fn distinct_strings(views: &mut [u128], strings: &[Buffer], unless: Unless) -> Option<Vec<Buffer>> {
    thread_local! {
        static FINDER: RefCell<Finder> = RefCell::default();
    }
    FINDER.with_borrow_mut(|finder| {
        let found = finder.place(views, strings, unless);
        if found.is_none() {
            for (view, &before) in long(views).zip(&finder.before) {
                *view = before;
            }
        }
        // A copy of its own, of just their size.
        let copied = found.map(|()| vec![owned(finder.copied.as_slice().to_vec())]);
        if finder.copied.capacity() > KEPT_ROOM {
            *finder = Finder::default();
        }
        copied
    })
}

impl Finder {
    /// Fills `copied` with the distinct strings of `views` and points `views` there.
    fn place(&mut self, views: &mut [u128], strings: &[Buffer], unless: Unless) -> Option<()> {
        let places = (2 * views.len()).next_power_of_two();
        self.table.clear();
        self.table.resize(places, (0, 0));
        self.distinct.clear();
        self.copied.clear();
        self.before.clear();
        // Views of an entry of a dictionary often follow each other.
        let mut last = (0, 0);
        for (read, raw) in long(views).enumerate() {
            if unless == Unless::FewRepeat
                && read == SAMPLE_STRINGS
                && (read - self.distinct.len()) * SAMPLE_REPEATS < read
            {
                return None;
            }
            self.before.push(*raw);
            if *raw != last.0 {
                last = (*raw, self.view(*raw, strings, places - 1)?);
            }
            *raw = last.1;
        }
        let few = 4 * self.distinct.len() > 3 * self.before.len();
        (unless == Unless::Never || !few).then_some(())
    }

    /// The view of the string of `raw` in `copied`, where it is copied to if it is not there.
    #[inline]
    fn view(&mut self, raw: u128, strings: &[Buffer], mask: usize) -> Option<u128> {
        let view = ByteView::from(raw);
        let start = view.offset as usize;
        let string = strings
            .get(view.buffer_index as usize)?
            .get(start..start + view.length as usize)?;
        let hash = self.hasher.hash_one(string);
        let tag = (hash >> 32) as u32;
        let mut place = hash as usize & mask;
        loop {
            match self.table[place] {
                (_, 0) => {
                    // Offsets are signed in the format.
                    let offset = i32::try_from(self.copied.len()).ok()? as u32;
                    self.copied.extend_from_slice(string);
                    let found = ByteView {
                        buffer_index: 0,
                        offset,
                        ..view
                    }
                    .as_u128();
                    self.distinct.push(found);
                    self.table[place] = (tag, self.distinct.len() as u32);
                    return Some(found);
                }
                (found, number) if found == tag => {
                    let found = self.distinct[number as usize - 1];
                    // Their lengths and first bytes are in the views.
                    let at = ByteView::from(found).offset as usize;
                    if found as u64 == raw as u64
                        && self.copied.get(at..at + string.len()) == Some(string)
                    {
                        return Some(found);
                    }
                }
                _ => {}
            }
            place = (place + 1) & mask;
        }
    }
}

/// The part of a buffer that a run of views points into.
struct Span {
    buffer: u32,
    bytes: Range<usize>,
}

/// Copies the strings of `views` as they lie, if they follow each other with little between them,
/// as those of a plain page do, and points `views` at the copies. `None`, with `views` as they
/// were, if they do not.
fn adjacent_strings(views: &mut [u128], strings: &[Buffer]) -> Option<Vec<Buffer>> {
    let mut spans: Vec<Span> = vec![];
    let mut used = 0;
    for view in long(views) {
        let view = ByteView::from(*view);
        let start = view.offset as usize;
        let end = start + view.length as usize;
        used += view.length as usize;
        match spans.last_mut() {
            Some(last) if last.buffer == view.buffer_index && last.bytes.end <= start => {
                last.bytes.end = end;
            }
            Some(last) if last.buffer >= view.buffer_index => return None,
            _ => spans.push(Span {
                buffer: view.buffer_index,
                bytes: start..end,
            }),
        }
    }
    if spans.iter().map(|span| span.bytes.len()).sum::<usize>() > used + used / 4 {
        return None;
    }
    let copied = spans
        .iter()
        .map(|span| {
            let bytes = strings.get(span.buffer as usize)?.get(span.bytes.clone())?;
            Some(owned(bytes.to_vec()))
        })
        .collect::<Option<Vec<_>>>()?;
    // No view needs changing when every buffer kept its index and start.
    // This also covers a batch of inline values alone.
    if spans
        .iter()
        .enumerate()
        .all(|(i, span)| span.buffer as usize == i && span.bytes.start == 0)
    {
        return Some(copied);
    }
    let mut index = 0;
    for raw in long(views) {
        let view = ByteView::from(*raw);
        while spans[index].buffer != view.buffer_index {
            index += 1;
        }
        *raw = ByteView {
            buffer_index: index as u32,
            offset: view.offset - spans[index].bytes.start as u32,
            ..view
        }
        .as_u128();
    }
    Some(copied)
}

/// The views whose strings are not in them.
fn long(views: &mut [u128]) -> impl Iterator<Item = &mut u128> {
    views
        .iter_mut()
        .filter(|view| **view as u32 > MAX_INLINE_VIEW_LEN)
}

/// A buffer of `values` that counts toward no query, allocated outside any.
fn owned<T: ArrowNativeType>(values: Vec<T>) -> Buffer {
    struct Values<T>(Vec<T>);

    impl<T: ArrowNativeType> AsRef<[u8]> for Values<T> {
        fn as_ref(&self) -> &[u8] {
            self.0.to_byte_slice()
        }
    }

    Buffer::from(Bytes::from_owner(Shared::new(Values(values))))
}

/// A copy of `buffer`, aligned for any type, that counts toward no query.
fn copy(buffer: &Buffer) -> Buffer {
    // Full words copy in bulk, even when the source starts at an odd byte.
    let (full, tail) = buffer.as_chunks::<16>();
    let mut words = Vec::with_capacity(buffer.len().div_ceil(16));
    words.extend(full.iter().copied().map(u128::from_ne_bytes));
    if !tail.is_empty() {
        let mut word = [0; 16];
        word[..tail.len()].copy_from_slice(tail);
        words.push(u128::from_ne_bytes(word));
    }
    owned(words).slice_with_length(0, buffer.len())
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::collections::HashSet;

    use datafusion::arrow::array::{AsArray, BooleanArray, Int64Array, StringViewArray, make_view};
    use datafusion::arrow::compute::take;
    use datafusion::execution::cache::condition_cache::PART_ROWS;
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
    fn copies_keep_the_exact_bytes_and_start_at_a_word_boundary() {
        let source = Buffer::from_iter(0..128u8);
        for offset in 0..16 {
            for len in 0..=65 {
                let slice = source.slice_with_length(offset, len);
                let copied = copy(&slice);
                assert_eq!(copied.as_slice(), slice.as_slice());
                assert!(copied.as_ptr().cast::<u128>().is_aligned());
                if len != 0 {
                    assert_ne!(copied.as_ptr(), slice.as_ptr());
                }
            }
        }
    }

    #[test]
    fn null_and_unused_views_do_not_keep_their_strings() {
        let long = b"the only string read";
        let valid = make_view(long, 0, 0);
        let unused = b"a string outside the slice or behind a null";
        let other = make_view(unused, 1, 0);
        let views = vec![other, valid, other, valid, other];
        let data = ArrayData::builder(DataType::Utf8View)
            .offset(1)
            .len(3)
            .buffers(vec![
                Buffer::from_vec(views),
                Buffer::from_slice_ref(long),
                Buffer::from_slice_ref(unused),
            ])
            .nulls(Some(NullBuffer::from(vec![true, false, true])))
            .build()
            .unwrap();
        let buffers = owned_views(&data).unwrap();
        assert_eq!(buffers[0].typed_data::<u128>(), &[0, valid, 0, valid, 0]);
        assert_eq!(buffers.len(), 2);
        assert_eq!(buffers[1].as_slice(), long);
    }

    #[test]
    fn a_batch_is_kept_for_its_file_alone() {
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
                assert!(file.get(&key(index)).is_none());
                file.offer(&key(index), array);
                assert_eq!(&file.get(&key(index)).unwrap(), array);
                assert!(batches.file(2).get(&key(index)).is_none());
            });
        }
        assert!(query.allocated().signed().unsigned_abs() < 16 << 10);
    }

    #[test]
    fn first_reads_are_kept_in_a_quarter_of_the_capacity() {
        // Room for some 64 batches of 64 KiB.
        let batches = DecodedBatches::new(4 << 20).unwrap();
        let file = batches.file(1);
        let batch: ArrayRef = Arc::new(Int64Array::from_iter_values(0..8192));
        assert!(file.wants(&key(0), 8192, false));
        for index in 0..100 {
            file.offer(&key(index), &batch);
        }
        let kept = (0..100).filter(|&index| file.get(&key(index)).is_some());
        let kept = kept.collect::<Vec<_>>();
        assert!((12..=16).contains(&kept.len()), "{kept:?}");
        assert!(kept.iter().copied().eq(0..kept.len()), "{kept:?}");
        assert!(batches.memory_used() <= 1 << 20);
        // Others are kept at their second read, and not decoded whole before.
        assert!(!file.wants(&key(200), 8192, false));
        file.offer(&key(99), &batch);
        assert!(file.get(&key(99)).is_some());
    }

    #[test]
    fn a_kept_batch_holds_no_memory_of_the_query_that_read_it() {
        let batches = DecodedBatches::new(64 << 20).unwrap();
        let file = batches.file(1);
        let query = QueryMemory::new();
        let strings = (0..8192).map(|i| match i % 4 {
            0 => None,
            1 => Some("short".to_string()),
            2 => Some("the same long string".to_string()),
            _ => Some(format!("{i} is too long to be inlined")),
        });
        let strings = strings.collect::<Vec<_>>();
        in_scope(&query, || {
            // A page that the query decompressed.
            let mut page = "a header that no row reads, ".repeat(64 << 10).into_bytes();
            let same = page.len() as u32;
            page.extend_from_slice(b"the same long string");
            let views = strings.iter().map(|string| match string.as_deref() {
                None => 7,
                Some("the same long string") => make_view(b"the same long string", 0, same),
                Some(string) => {
                    let offset = page.len() as u32;
                    page.extend_from_slice(string.as_bytes());
                    make_view(string.as_bytes(), 0, offset)
                }
            });
            let views = ScalarBuffer::from(views.collect::<Vec<u128>>());
            let nulls = NullBuffer::from_iter(strings.iter().map(Option::is_some));
            let array = StringViewArray::new(views, vec![Buffer::from(page)], Some(nulls));
            let array: ArrayRef = Arc::new(array.slice(5, 8000));
            file.offer(&key(0), &array);
            assert_eq!(&file.get(&key(0)).unwrap(), &array);
        });
        assert!(query.allocated().signed().unsigned_abs() < 16 << 10);
        let kept = file.get(&key(0)).unwrap();
        kept.to_data().validate_full().unwrap();
        assert_eq!(
            kept.as_string_view(),
            &StringViewArray::from_iter(&strings[5..8005])
        );
        // The views, and the strings that differ, without the rest of the page.
        let held = batches.memory_used();
        assert!(held < 16 * 8192 + 40 * 2048 + 4096, "{held} bytes");
    }

    #[test]
    fn strings_that_lie_together_are_copied_as_they_lie() {
        // Two plain pages, each string after its length, as one batch can span.
        let strings = (0..3000)
            .map(|i| match i % 7 {
                0 => String::new(),
                1 => "short".to_string(),
                _ => format!("{i} is too long to be inlined"),
            })
            .collect::<Vec<_>>();
        let mut pages = [vec![b'x'; 5000], vec![b'y'; 70]];
        let views = strings.iter().enumerate().map(|(row, string)| {
            let index = row / 1800;
            let page = &mut pages[index];
            page.extend_from_slice(&(string.len() as u32).to_le_bytes());
            let offset = page.len() as u32;
            page.extend_from_slice(string.as_bytes());
            make_view(string.as_bytes(), index as u32, offset)
        });
        let views = ScalarBuffer::from(views.collect::<Vec<u128>>());
        // A buffer that no view points into comes first in the second array.
        let [first, second] = pages.map(Buffer::from);
        let shifted = views.iter().map(|&raw| match raw as u32 {
            0..=MAX_INLINE_VIEW_LEN => raw,
            _ => {
                let view = ByteView::from(raw);
                let buffer_index = view.buffer_index + 1;
                ByteView {
                    buffer_index,
                    ..view
                }
                .as_u128()
            }
        });
        let shifted = ScalarBuffer::from(shifted.collect::<Vec<_>>());
        let unread = Buffer::from(vec![b'z'; 10]);
        let arrays = [
            StringViewArray::new(views, vec![first.clone(), second.clone()], None),
            StringViewArray::new(shifted, vec![unread, first, second], None),
        ];
        for array in arrays {
            let kept = server_owned(&array).unwrap();
            kept.to_data().validate_full().unwrap();
            assert_eq!(kept.as_string_view(), &array);
            let copied = kept.as_string_view().data_buffers();
            assert_eq!(copied.len(), 2);
            let bytes = copied.iter().map(Buffer::len).sum::<usize>();
            let used = array.total_buffer_bytes_used();
            assert!((used..=used + used / 4).contains(&bytes), "{bytes}, {used}");
        }
    }

    #[test]
    fn strings_that_repeat_are_kept_once() {
        // Each row has its own bytes, as in a plain page.
        let strings = (0..8192)
            .map(|row| match row % 5 {
                0 => None,
                1 => Some("short".to_string()),
                _ => Some(format!("{} is too long to be inlined", row % 700)),
            })
            .collect::<Vec<_>>();
        let array = StringViewArray::from_iter(&strings);
        let kept = server_owned(&array).unwrap();
        kept.to_data().validate_full().unwrap();
        let kept = kept.as_string_view();
        assert_eq!(kept, &array);
        let distinct = kept.views().iter().copied().collect::<HashSet<_>>();
        // The rows of 700 whose strings are long, the short string and the null.
        assert_eq!(distinct.len(), 420 + 2);
        let bytes = kept.data_buffers().iter().map(Buffer::len).sum::<usize>();
        assert!(bytes <= 420 * 32, "{bytes}");

        // Repeats of strings that lie elsewhere, but too few of them: none in the first rows, and
        // one in five throughout.
        for of in [|row| row % 7000, |row| row - usize::from(row % 5 == 1)] {
            let few = StringViewArray::from_iter_values(
                (0..8192).map(|row| format!("{} is too long to be inlined", of(row))),
            );
            let kept = server_owned(&few).unwrap();
            assert_eq!(kept.as_string_view(), &few);
            let distinct = kept.as_string_view().views().iter().collect::<HashSet<_>>();
            assert_eq!(distinct.len(), 8192);
        }
    }

    #[test]
    fn a_copy_has_nothing_of_the_batches_copied_before() {
        let long = |row: usize| format!("{row} is too long to be inlined");
        let batches = [
            StringViewArray::from_iter_values((0..8192).map(|row| long(row % 100))),
            // More bytes than a thread keeps room for.
            StringViewArray::from_iter_values((0..100).map(|row| long(row % 50).repeat(10_000))),
            StringViewArray::from_iter_values((0..5000).map(long)),
            StringViewArray::from_iter_values((0..3000).map(|row| long(row % 1000 + 50))),
            StringViewArray::from_iter_values(["short"; 10]),
        ];
        for array in &batches {
            let kept = server_owned(array).unwrap();
            kept.to_data().validate_full().unwrap();
            assert_eq!(kept.as_string_view(), array);
            let of_long = kept.as_string_view().data_buffers();
            let bytes = of_long.iter().map(Buffer::len).sum::<usize>();
            assert!(bytes <= array.total_buffer_bytes_used(), "{bytes}");
        }
    }

    #[test]
    fn a_character_may_not_straddle_two_views() {
        let convert = |array: BinaryViewArray, valid: bool| {
            let expected = array.clone().to_string_view().ok();
            assert_eq!(expected.is_some(), valid);
            let kept = as_strings(Arc::new(array.clone()));
            kept.to_data().validate_full().unwrap();
            match expected {
                Some(text) => assert_eq!(kept.as_string_view(), &text),
                None => assert_eq!(kept.as_binary_view(), &array),
            }
        };
        let text = "the first value💡the second value";
        let start = text.find('💡').unwrap();
        for split in start..=start + '💡'.len_utf8() {
            let (first, second) = text.as_bytes().split_at(split);
            let bytes = BinaryViewArray::from_iter_values([first, second]);
            assert_eq!(bytes.data_buffers().len(), 1);
            convert(bytes, text.is_char_boundary(split));
        }
        // A valid buffer does not vouch for inline bytes.
        let long = text.as_bytes();
        convert(BinaryViewArray::from_iter_values([long, &[0xff]]), false);
        convert(
            BinaryViewArray::from_iter_values([long, "é".as_bytes()]),
            true,
        );

        // A gap can contain bytes that nobody reads.
        let mut data = long.to_vec();
        data.push(0xff);
        let offset = data.len() as u32;
        data.extend_from_slice(long);
        let views = vec![make_view(long, 0, 0), make_view(long, 0, offset)];
        convert(
            BinaryViewArray::new(views.into(), vec![Buffer::from(data)], None),
            true,
        );
    }

    #[test]
    fn bytes_that_are_strings_are_kept_as_strings() {
        let file = DecodedBatches::new(64 << 20).unwrap().file(1);
        let strings = |distinct: usize| {
            let value = |i: usize| format!("{} is too long to be inlined", i % distinct);
            StringViewArray::from_iter((0..8192).map(|i| (i % 7 != 0).then(|| value(i))))
        };
        // Kept as views, and as keys: equal strings of a dictionary page are equal views.
        let views = strings(8192);
        let entries = strings(100).slice(1, 6);
        let keys = Int64Array::from_iter_values((0..8192).map(|i| i % 6));
        let repeated = take(&entries, &keys, None).unwrap();
        for (batch, strings) in [views, repeated.as_string_view().clone()]
            .into_iter()
            .enumerate()
        {
            let bytes: ArrayRef = Arc::new(strings.clone().to_binary_view());
            file.offer(&key(batch), &bytes);
            let kept = file.get(&key(batch)).unwrap();
            let is_packed = matches!(kept.data_type(), DataType::Dictionary(..));
            assert_eq!(is_packed, batch == 1);
            let kept = match kept.as_dictionary_opt::<UInt8Type>() {
                Some(kept) => take(kept.values(), kept.keys(), None).unwrap(),
                None => kept,
            };
            assert_eq!(kept.as_string_view(), &strings);
        }
        // Those that are not stay bytes.
        let values = (0..8192_u32).map(|i| [&[0xff; 16], &i.to_be_bytes()[..]].concat());
        let bytes: ArrayRef = Arc::new(BinaryViewArray::from_iter_values(values));
        file.offer(&key(2), &bytes);
        assert_eq!(&file.get(&key(2)).unwrap(), &bytes);
    }

    #[test]
    fn a_look_for_batches_that_are_not_all_there_reads_none() {
        let batches = DecodedBatches::new(64 << 20).unwrap();
        let file = batches.file(1);
        let array: ArrayRef = Arc::new(Int64Array::from_iter_values(0..8192));
        for batch in 0..3 {
            file.offer(&key(batch), &array);
        }
        let reads = || (batches.stats().hits, batches.stats().misses);
        assert!(file.get_all(&[0, 1, 5].map(key)).is_none());
        assert_eq!(reads(), (0, 0));
        assert_eq!(file.get_all(&[0, 2].map(key)).unwrap().len(), 2);
        assert_eq!(reads(), (2, 0));
    }

    #[test]
    fn a_batch_of_few_strings_is_kept_as_keys() {
        let batches = DecodedBatches::new(64 << 20).unwrap();
        let file = batches.file(1);
        // Entries of a dictionary as a page has them, so that equal strings are equal views.
        let array = |distinct: usize| -> ArrayRef {
            let entries = (0..distinct).map(|i| match i % 3 {
                0 => format!("{i}"),
                _ => format!("{i} is too long to be inlined"),
            });
            let entries = StringViewArray::from_iter_values(entries);
            let views = (0..8200).map(|row| entries.views()[row * 7 % distinct]);
            let nulls = NullBuffer::from_iter((0..8200).map(|row| row % 11 != 0));
            let buffers = entries.data_buffers().to_vec();
            let views = ScalarBuffer::from(views.collect::<Vec<u128>>());
            Arc::new(StringViewArray::new(views, buffers, Some(nulls)).slice(8, 8192))
        };
        for (index, (distinct, is_packed)) in [(1, true), (6, true), (250, true), (400, false)]
            .into_iter()
            .enumerate()
        {
            let array = array(distinct);
            file.offer(&key(index), &array);
            let kept = file.get(&key(index)).unwrap();
            kept.to_data().validate_full().unwrap();
            let values = match kept.as_dictionary_opt::<UInt8Type>() {
                Some(kept) => take(kept.values(), kept.keys(), None).unwrap(),
                None => Arc::clone(&kept),
            };
            assert_eq!(&values, &array, "{distinct}");
            let is_dictionary = matches!(kept.data_type(), DataType::Dictionary(..));
            assert_eq!(is_dictionary, is_packed, "{distinct}");
            let bytes = kept.get_array_memory_size();
            assert!(!is_packed || bytes < 8192 + 64 * distinct + 4096, "{bytes}");
        }
        // Long strings of a plain page, each its own view.
        let strings = (0..8192).map(|_| "the same string, written again");
        assert!(packed(&StringViewArray::from_iter_values(strings)).is_none());
        assert!(packed(&Int64Array::from_iter_values(0..8192)).is_none());
    }

    #[test]
    fn a_batch_of_which_less_than_half_is_read_is_wanted_whole_at_its_second_read() {
        let file = DecodedBatches::new(64 << 20).unwrap().file(1);
        assert!(file.wants(&key(2), 4096, false));
        assert!(!file.wants(&key(0), 4095, false));
        assert!(!file.wants(&key(1), 4095, false));
        assert!(file.wants(&key(0), 4095, false));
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
        // 80 MiB, more than the floor.
        for _ in 0..KEEP_AT {
            for index in 0..1280 {
                file.offer(&key(index), &array);
            }
        }
        assert!(batches.memory_used() >= 80 << 20);
        // Files reread for want of memory, and no batch read meanwhile.
        batches.retune(second, 1 << 30);
        assert_eq!(batches.stats().capacity_bytes, FLOOR);
        assert!((FLOOR / 2..=FLOOR).contains(&batches.memory_used()));
        // A query takes all of it back, and nothing is kept or decoded for the cache until the
        // governor lets it grow again.
        assert!(batches.resize(0) >= FLOOR / 2);
        assert_eq!(batches.memory_used(), 0);
        batches.retune(second, 0);
        assert_eq!(batches.stats().capacity_bytes, 0);
        assert!(!file.wants(&key(0), 8192, false));
        file.offer(&key(0), &array);
        assert!(file.get(&key(0)).is_none());
        batches.resize(u64::MAX);
        assert_eq!(batches.allowed(), 4 * FLOOR);
        file.offer(&key(0), &array);
        assert!(file.get(&key(0)).is_some());
    }

    /// Reads batches of `of` as a scan does; returns how many the cache had.
    fn scan(file: &dyn ArrayCache, of: Range<usize>) -> usize {
        let batch: ArrayRef = Arc::new(Int64Array::from_iter_values(0..8192));
        of.filter(|&index| {
            let found = file.get(&key(index)).is_some();
            if !found {
                file.offer(&key(index), &batch);
            }
            found
        })
        .count()
    }

    #[test]
    fn a_scan_of_more_than_fits_keeps_a_part_and_reads_it_every_time() {
        // Room for some 60 batches of 64 KiB, and scans of 300.
        let batches = DecodedBatches::new(4 << 20).unwrap();
        let file = batches.file(1);
        assert_eq!(scan(file.as_ref(), 0..300), 0);
        // A quarter of the room went to first reads, and the second ones fill the rest.
        let first = scan(file.as_ref(), 0..300);
        assert!((12..=16).contains(&first), "{first}");
        let admitted = batches.stats().admitted;
        assert!((50..=64).contains(&admitted), "{admitted}");
        for _ in 0..5 {
            assert_eq!(scan(file.as_ref(), 0..300) as u64, admitted);
        }
        assert_eq!(batches.stats().admitted, admitted);
        // Nor is a batch decoded whole for it.
        assert!((0..300).all(|index| {
            file.get(&key(index)).is_some() || !file.wants(&key(index), 8000, false)
        }));
    }

    #[test]
    fn what_is_read_now_replaces_what_was_read_often_before() {
        let batches = DecodedBatches::new(4 << 20).unwrap();
        let file = batches.file(1);
        for _ in 0..40 {
            scan(file.as_ref(), 0..60);
        }
        assert!(scan(file.as_ref(), 0..60) >= 50);
        for _ in 0..4 {
            scan(file.as_ref(), 1000..1040);
        }
        assert_eq!(scan(file.as_ref(), 1000..1040), 40);
        // A scan that comes back rarely leaves what is read all the time alone.
        for _ in 0..4 {
            scan(file.as_ref(), 2000..2500);
            for _ in 0..20 {
                scan(file.as_ref(), 1000..1040);
            }
        }
        assert_eq!(scan(file.as_ref(), 1000..1040), 40);
    }

    #[test]
    fn queries_that_take_turns_do_not_replace_the_batches_of_each_other() {
        // Room for some 2000 batches. Pairs of queries read the same 1000, each pair others, and
        // all of them read 500 more.
        let batches = DecodedBatches::new(128 << 20).unwrap();
        let file = batches.file(1);
        let round = || {
            let queries = (0..8).map(|query| 1000 + query / 2 * 1000);
            queries
                .map(|own| scan(file.as_ref(), 0..500) + scan(file.as_ref(), own..own + 1000))
                .sum::<usize>()
        };
        for _ in 0..12 {
            round();
        }
        let admitted = batches.stats().admitted;
        for _ in 0..5 {
            // The 500 that all read, and two reads of most of the others that fit.
            let found = round();
            assert!(found >= 8 * 450 + 2 * 1200, "{found}");
        }
        // Next to none are copied for nothing.
        let copied = batches.stats().admitted - admitted;
        assert!(copied < 5 * 100, "{copied}");
        assert_eq!(batches.batches.rule(), Rule::Frequency);
        // Those of a query that is repeated from then on take their place in the end.
        for _ in 0..12 {
            scan(file.as_ref(), 9000..10_500);
        }
        let found = scan(file.as_ref(), 9000..10_500);
        assert!(found >= 1400, "{found}");
    }

    #[test]
    fn a_batch_read_for_few_rows_waits_for_more_reads() {
        // Room for some 64 batches of 64 KiB.
        let batches = DecodedBatches::new(4 << 20).unwrap();
        let file = batches.file(1);
        let few_rows = |index, reads| {
            (0..reads)
                .map(|_| file.wants(&key(index), 1, false))
                .collect::<Vec<_>>()
        };
        assert_eq!(few_rows(200, 2), [false, true], "there is ample room");
        let batch: ArrayRef = Arc::new(Int64Array::from_iter_values(0..8192));
        for index in (0..52).chain(0..52) {
            file.offer(&key(index), &batch);
        }
        assert!((3 << 20..15 << 18).contains(&batches.memory_used()));
        let waits = [vec![false; KEEP_SPARSE_AT as usize - 1], vec![true]].concat();
        assert_eq!(few_rows(201, KEEP_SPARSE_AT), waits);
        // The file has no offset index. To ask ahead does not count as a read.
        let wanted = (0..KEEP_AT).map(|_| {
            let ahead = [(); 3].map(|()| file.will_want(&key(202), 1, true));
            let wanted = file.wants(&key(202), 1, true);
            assert_eq!(ahead, [wanted; 3]);
            wanted
        });
        assert_eq!(wanted.collect::<Vec<_>>(), [false, true]);
        let batch: ArrayRef = Arc::new(UInt8Array::from(vec![7; key(202).batch_size]));
        file.offer(&key(202), &batch);
        assert!(file.get(&key(202)).is_some());
        assert!(!file.will_want(&key(202), 1, true), "it is kept already");
        // The least that a scan reads of a batch by a filter whose matches it knows.
        let wanted = (0..KEEP_AT).map(|_| file.wants(&key(203), PART_ROWS, false));
        assert_eq!(wanted.collect::<Vec<_>>(), [false, true]);
    }

    #[test]
    fn the_first_reads_of_a_wide_table_do_not_look_like_second_ones() {
        let batches = DecodedBatches::new(6 << 30).unwrap();
        let file = batches.file(1);
        // 105 columns of 10 million rows.
        let mut wanted = 0;
        for column in 0..105 {
            for batch in 0..1221 {
                let key = BatchKey {
                    column,
                    ..key(batch)
                };
                // Too few rows for a first read to decode the batch whole.
                wanted += u64::from(file.wants(&key, 4000, false));
            }
        }
        assert!(
            wanted < 105 * 1221 / 50,
            "{wanted} batches look read before"
        );
    }
}
