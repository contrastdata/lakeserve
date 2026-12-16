//! Decompressed Parquet pages kept in memory, so that a scan that reads a page again does not
//! decompress it again.
//!
//! The key is the page offset and the version of the file. Remote readers learn that version
//! through the block cache. Local readers use the identity in the file listing. Both admit a
//! page on its second recent read, as counted by TinyLFU's frequency sketch. A scan that skips
//! filling the block cache also skips filling this one.
//!
//! The memory governor bounds what queries leave for pages ([`DecompressedPages::resize`]).
//! Within that bound the cache adjusts to the time it saves ([`DecompressedPages::retune`]).
//! A local scan can revisit its files several times between adjustments. Give second reads
//! room as they arrive so that the next pass can hit before the first adjustment.

mod curve;
mod sizing;
mod sketch;

use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::{Duration, Instant};

use bytes::Bytes;
use datafusion::parquet::file::page_cache::PageCache;
use lakeserve_memory::{Shared, detached};
use object_store::ObjectMeta;
use object_store::path::Path;
use quick_cache::sync::Cache;
use quick_cache::{OptionsBuilder, Weighter};

use self::curve::Curve;
use self::sizing::{Signals, Sizer};
use self::sketch::FrequencySketch;
use crate::block_cache::BlockCacheObjectStore;

/// What an entry costs beyond its page's bytes, roughly: its key, the buffer's header and the
/// cache's slot.
const ENTRY_OVERHEAD: u64 = 96;
/// The size of a page, for estimates of how many the cache holds.
const TYPICAL_PAGE_BYTES: u64 = 256 << 10;
/// The share of the capacity that pages read again may take, as in the block cache.
const HOT_SHARE: f64 = 0.6;
/// A page read this often recently is admitted: once more after a read that decompressed it.
const ADMIT_READS: u64 = 2;
/// The cache never targets less than this, enough for the hot pages of small, frequent queries.
const FLOOR: u64 = 64 << 20;
/// Few shards, so that each holds the largest pages (8 MiB) even at the floor: quick_cache
/// declines a page heavier than a shard's share of the capacity.
const SHARDS: usize = 8;
/// The target saves this share of what the best simulated size does: past it, memory saves
/// little.
const KNEE_SHARE: f64 = 0.9;
/// Decompression time per byte until the cache has measured it, about zstd's.
const DEFAULT_NANOS_PER_BYTE: f64 = 1.0;

/// A page: the key of its object's version, and the offset of its compressed bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct PageKey {
    file: u128,
    offset: u64,
}

impl PageKey {
    fn hash64(&self) -> u64 {
        (self.file as u64) ^ ((self.file >> 64) as u64).rotate_left(23) ^ self.offset
    }
}

/// The weight of a page: its bytes and its entry's.
#[derive(Clone)]
struct PageBytes;

impl Weighter<PageKey, Bytes> for PageBytes {
    fn weight(&self, _: &PageKey, page: &Bytes) -> u64 {
        page.len() as u64 + ENTRY_OVERHEAD
    }
}

/// The server's shared cache of decompressed Parquet pages.
pub struct DecompressedPages {
    pages: Cache<PageKey, Bytes, PageBytes>,
    sketch: FrequencySketch,
    curve: Mutex<Curve>,
    limit: u64,
    /// What the memory governor lets the pages hold, what the sizer wants them to, and the
    /// lower of the two, which the cache holds at most.
    allowed: AtomicU64,
    /// Weight of local pages reaching their second read in this tuning interval.
    local_reuse: AtomicU64,
    sizer: Mutex<Sizer>,
    capacity: AtomicU64,
    counters: PageCounters,
}

/// What reads of pages found and did, since the cache started.
#[derive(Default)]
struct PageCounters {
    hits: AtomicU64,
    hit_bytes: AtomicU64,
    misses: AtomicU64,
    decompressed_bytes: AtomicU64,
    decompress_nanos: AtomicU64,
    admitted: AtomicU64,
    declined: AtomicU64,
}

/// A snapshot of the cache, for metrics.
#[derive(Debug, Clone, Copy, Default)]
pub struct DecompressedPagesStats {
    pub held_bytes: u64,
    pub capacity_bytes: u64,
    pub target_bytes: u64,
    pub hits: u64,
    pub hit_bytes: u64,
    pub misses: u64,
    pub decompressed_bytes: u64,
    pub decompress_nanos: u64,
    pub admitted: u64,
    pub declined: u64,
}

impl fmt::Debug for DecompressedPages {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DecompressedPages")
            .field("limit", &self.limit)
            .finish_non_exhaustive()
    }
}

impl DecompressedPages {
    /// An empty cache of at most `limit` bytes; `None` if `limit` is zero.
    pub fn new(limit: u64) -> Option<Arc<Self>> {
        if limit == 0 {
            return None;
        }
        let sizer = Sizer::new(FLOOR, limit);
        let capacity = sizer.target();
        let pages = (limit / TYPICAL_PAGE_BYTES).max(1) as usize;
        let options = OptionsBuilder::new()
            .estimated_items_capacity(pages)
            .weight_capacity(capacity)
            .hot_allocation(HOT_SHARE)
            .shards(SHARDS)
            .build()
            .ok()?;
        Some(Arc::new(Self {
            pages: Cache::with_options(options, PageBytes, Default::default(), Default::default()),
            sketch: FrequencySketch::new(pages),
            curve: Mutex::new(Curve::new(limit)),
            limit,
            allowed: AtomicU64::new(limit),
            local_reuse: AtomicU64::new(0),
            sizer: Mutex::new(sizer),
            capacity: AtomicU64::new(capacity),
            counters: PageCounters::default(),
        }))
    }

    /// The pages of the object under `location` in `store`, at the version that the block
    /// cache reads; scans read pages from them, and offer those they decompress unless `fill`
    /// is false.
    pub(crate) fn file(
        self: &Arc<Self>,
        store: Arc<BlockCacheObjectStore>,
        location: Path,
        fill: bool,
    ) -> Arc<dyn PageCache> {
        Arc::new(FilePages {
            pages: Arc::clone(self),
            version: FileVersion::Remote {
                store,
                location,
                known: OnceLock::new(),
            },
            fill,
            miss: Mutex::new(None),
        })
    }

    /// Only local files with a version from the listing can participate. A local ETag
    /// includes the inode, modification time and size. Include the full timestamp too.
    pub(crate) fn local_file(self: &Arc<Self>, meta: &ObjectMeta) -> Option<Arc<dyn PageCache>> {
        let tag = meta.e_tag.as_deref().filter(|tag| !tag.is_empty())?;
        let key = format!(
            "file://{}\0{}\0{}\0{}\0{}",
            meta.location,
            meta.size,
            meta.last_modified.timestamp_nanos_opt()?,
            tag,
            meta.version.as_deref().unwrap_or_default()
        );
        let file = twox_hash::XxHash3_128::oneshot(key.as_bytes());
        Some(Arc::new(FilePages {
            pages: Arc::clone(self),
            version: FileVersion::Local(file),
            fill: true,
            miss: Mutex::new(None),
        }))
    }

    /// The bytes the pages hold.
    pub fn memory_used(&self) -> u64 {
        self.pages.weight()
    }

    /// The most the pages may hold now.
    pub fn capacity(&self) -> u64 {
        self.capacity.load(Ordering::Relaxed)
    }

    /// The most the pages may ever hold.
    pub fn limit(&self) -> u64 {
        self.limit
    }

    /// The most the memory governor lets the pages hold.
    pub fn allowed(&self) -> u64 {
        self.allowed.load(Ordering::Relaxed)
    }

    /// Lets the pages hold at most `allowed` bytes of memory, evicting those beyond it; returns
    /// the bytes evicted.
    pub fn resize(&self, allowed: u64) -> u64 {
        self.allowed
            .store(allowed.min(self.limit), Ordering::Relaxed);
        let before = self.pages.weight();
        self.apply_capacity(&lock(&self.sizer));
        before.saturating_sub(self.pages.weight())
    }

    /// Sets the target size after an interval of `interval` in which `refault_bytes` of files
    /// were read again after the OS page cache dropped them.
    pub fn retune(&self, interval: Duration, refault_bytes: u64) {
        let capacity = self.capacity();
        let signals = {
            let mut curve = lock(&self.curve);
            let signals = Signals {
                interval,
                saved: curve.saved_by(capacity),
                knee: curve.knee(KNEE_SHARE),
                refault_bytes,
                capacity,
            };
            curve.age();
            signals
        };
        let mut sizer = lock(&self.sizer);
        sizer.update(&signals);
        // Give this interval's second reads one interval to turn into measured hits.
        sizer.allow_reuse(self.local_reuse.swap(0, Ordering::Relaxed));
        self.apply_capacity(&sizer);
    }

    pub fn stats(&self) -> DecompressedPagesStats {
        let c = &self.counters;
        let load = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        DecompressedPagesStats {
            held_bytes: self.pages.weight(),
            capacity_bytes: self.capacity(),
            target_bytes: lock(&self.sizer).target(),
            hits: load(&c.hits),
            hit_bytes: load(&c.hit_bytes),
            misses: load(&c.misses),
            decompressed_bytes: load(&c.decompressed_bytes),
            decompress_nanos: load(&c.decompress_nanos),
            admitted: load(&c.admitted),
            declined: load(&c.declined),
        }
    }

    /// Grow in steps before unevenly filled shards start evicting hot pages. Only
    /// crossing half the current capacity takes the sizer lock. Further misses of pages
    /// already admitted do not count again.
    fn note_local_reuse(&self, weight: u64) {
        let before = self.local_reuse.fetch_add(weight, Ordering::Relaxed);
        let threshold = self.capacity() / 2;
        if before < threshold && before + weight >= threshold {
            let mut sizer = lock(&self.sizer);
            sizer.allow_reuse(
                self.local_reuse
                    .load(Ordering::Relaxed)
                    .max(self.capacity()),
            );
            self.apply_capacity(&sizer);
        }
    }

    /// Serialize capacity changes with tuning and eviction so that a concurrent fill
    /// cannot install a stale capacity after a query has reclaimed the memory.
    fn apply_capacity(&self, sizer: &Sizer) {
        let capacity = self.allowed().min(sizer.target());
        if self.capacity() != capacity {
            detached(|| self.pages.set_capacity(capacity));
            self.capacity.store(capacity, Ordering::Relaxed);
        }
    }

    fn get(&self, key: &PageKey, fill: bool) -> Result<Bytes, Miss> {
        let c = &self.counters;
        if let Some(page) = self.pages.get(key) {
            let bytes = page.len() as u64;
            c.hits.fetch_add(1, Ordering::Relaxed);
            c.hit_bytes.fetch_add(bytes, Ordering::Relaxed);
            if fill {
                let nanos = (bytes as f64 * self.nanos_per_byte()) as u64;
                // A page found was admitted: it was read at least that often.
                self.sample(key, bytes, nanos, ADMIT_READS);
            }
            return Ok(page);
        }
        c.misses.fetch_add(1, Ordering::Relaxed);
        Err(Miss {
            key: *key,
            reads: self.sketch.increment(key.hash64()),
            at: Instant::now(),
        })
    }

    /// Takes a page that `miss` read and decompressed, if it was read often enough.
    fn offer(&self, miss: Miss, page: &Bytes, fill: bool) {
        let c = &self.counters;
        let (bytes, nanos) = (page.len() as u64, miss.at.elapsed().as_nanos() as u64);
        c.decompressed_bytes.fetch_add(bytes, Ordering::Relaxed);
        c.decompress_nanos.fetch_add(nanos, Ordering::Relaxed);
        if fill {
            self.sample(&miss.key, bytes, nanos, miss.reads);
        }
        // quick_cache rejects entries heavier than a shard. Avoid allocating a detached
        // copy when the governor has left too little room even for this page.
        if fill
            && miss.reads >= ADMIT_READS
            && PageBytes.weight(&miss.key, page)
                <= self.capacity().div_ceil(self.pages.num_shards() as u64)
        {
            c.admitted.fetch_add(1, Ordering::Relaxed);
            // The cache keeps a copy of its own, which counts toward no query: the query that
            // decompressed the page frees its own, and the copy is freed outside any query,
            // whether the cache evicts it or a query that read it drops it last.
            let cached = detached(|| Bytes::from_owner(Shared::new(page.to_vec())));
            detached(|| self.pages.insert(miss.key, cached));
        } else {
            c.declined.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Notes a read of the page under `key` in the curve, if its pages are sampled.
    fn sample(&self, key: &PageKey, bytes: u64, nanos: u64, reads: u64) {
        if Curve::samples(key.hash64()) {
            lock(&self.curve).read(*key, bytes, nanos, reads);
        }
    }

    /// Decompression time per byte, as measured so far.
    fn nanos_per_byte(&self) -> f64 {
        let c = &self.counters;
        match c.decompressed_bytes.load(Ordering::Relaxed) {
            0 => DEFAULT_NANOS_PER_BYTE,
            bytes => c.decompress_nanos.load(Ordering::Relaxed) as f64 / bytes as f64,
        }
    }
}

/// A page not found, waiting for the reader to decompress it.
#[derive(Debug, Clone, Copy)]
struct Miss {
    key: PageKey,
    /// Its recent reads, this one included.
    reads: u64,
    at: Instant,
}

enum FileVersion {
    Local(u128),
    // Learn the version at the first page, after the block cache has read its bytes.
    Remote {
        store: Arc<BlockCacheObjectStore>,
        location: Path,
        known: OnceLock<Option<u128>>,
    },
}

/// The pages of one object version, for one scan of it.
struct FilePages {
    pages: Arc<DecompressedPages>,
    version: FileVersion,
    fill: bool,
    /// The page the reader is decompressing: a reader decompresses a page it did not find
    /// before it asks for another.
    miss: Mutex<Option<Miss>>,
}

impl fmt::Debug for FilePages {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut debug = f.debug_struct("FilePages");
        if let FileVersion::Remote { location, .. } = &self.version {
            debug.field("location", location);
        }
        debug.finish_non_exhaustive()
    }
}

impl FilePages {
    fn key(&self, offset: u64) -> Option<PageKey> {
        let file = match &self.version {
            FileVersion::Local(id) => *id,
            FileVersion::Remote {
                store,
                location,
                known,
            } => (*known.get_or_init(|| store.object_version(location)))?,
        };
        Some(PageKey { file, offset })
    }
}

impl PageCache for FilePages {
    fn get(&self, offset: u64) -> Option<Bytes> {
        let key = self.key(offset)?;
        match self.pages.get(&key, self.fill) {
            Ok(page) => Some(page),
            Err(miss) => {
                *lock(&self.miss) = Some(miss);
                None
            }
        }
    }

    fn offer(&self, offset: u64, page: &Bytes) {
        let miss = lock(&self.miss).take();
        if let Some(miss) = miss.filter(|miss| miss.key.offset == offset) {
            if matches!(self.version, FileVersion::Local(_)) && miss.reads == ADMIT_READS {
                self.pages
                    .note_local_reuse(PageBytes.weight(&miss.key, page));
            }
            self.pages.offer(miss, page, self.fill);
        }
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use lakeserve_memory::{QueryMemory, in_scope};

    use super::*;

    const PAGE: usize = 4 << 20;

    #[test]
    fn local_pages_follow_file_versions_and_yield_to_queries() {
        let pages = DecompressedPages::new(64 << 20).unwrap();
        let mut meta = ObjectMeta {
            location: Path::from("f.parquet"),
            last_modified: chrono::DateTime::UNIX_EPOCH,
            size: 2048,
            version: None,
            e_tag: None,
        };
        assert!(pages.local_file(&meta).is_none());
        meta.e_tag = Some(String::new());
        assert!(pages.local_file(&meta).is_none());
        meta.e_tag = Some("original".to_string());
        let data = Bytes::from_static(b"data");
        for _ in 0..2 {
            let reader = pages.local_file(&meta).unwrap();
            assert!(reader.get(10).is_none());
            reader.offer(10, &data);
        }
        let reader = pages.local_file(&meta).unwrap();
        assert_eq!(reader.get(10), Some(data));
        assert!(reader.get(11).is_none());
        for index in 0..5 {
            let mut changed = meta.clone();
            match index {
                0 => changed.e_tag = Some("new".to_string()),
                1 => changed.size += 1,
                2 => changed.last_modified += chrono::Duration::nanoseconds(1),
                3 => changed.version = Some("other".to_string()),
                _ => changed.location = Path::from("g.parquet"),
            }
            assert!(pages.local_file(&changed).unwrap().get(10).is_none());
        }
        assert!(pages.resize(0) > 0);
        let admitted = pages.stats().admitted;
        for capacity in [0, 1] {
            pages.resize(capacity);
            assert!(reader.get(10).is_none());
            reader.offer(10, &Bytes::from_static(b"data"));
            assert_eq!(pages.stats().admitted, admitted);
            assert_eq!(pages.memory_used(), 0);
        }
    }

    #[test]
    fn local_second_reads_grow_before_tuning_but_never_past_the_governor() {
        let pages = DecompressedPages::new(4 * FLOOR).unwrap();
        assert_eq!(pages.capacity(), FLOOR);
        pages.note_local_reuse(FLOOR / 2 - 1);
        assert_eq!(pages.capacity(), FLOOR);
        pages.note_local_reuse(1);
        assert_eq!(pages.capacity(), 2 * FLOOR);
        pages.resize(FLOOR / 4);
        pages.note_local_reuse(6 * FLOOR);
        assert_eq!(pages.capacity(), FLOOR / 4);
        pages.retune(Duration::from_secs(1), 0);
        assert_eq!(pages.capacity(), FLOOR / 4);
        pages.resize(u64::MAX);
        assert_eq!(pages.capacity(), 4 * FLOOR);
        pages.retune(Duration::from_secs(1), 0);
        assert_eq!(pages.capacity(), FLOOR);
    }

    #[test]
    fn a_page_the_cache_keeps_counts_toward_no_query() {
        let pages = DecompressedPages::new(64 << 20).unwrap();
        let key = PageKey { file: 1, offset: 0 };
        let (reading, evicting) = (QueryMemory::new(), QueryMemory::new());
        in_scope(&reading, || {
            // Admitted on its second read.
            let _ = pages.get(&key, true);
            let miss = pages.get(&key, true).err().unwrap();
            let page = Bytes::from(vec![1u8; PAGE]);
            pages.offer(miss, &page, true);
            assert!(pages.get(&key, true).is_ok());
        });
        // The query that decompressed the page freed its own.
        assert!(reading.allocated().signed().unsigned_abs() < PAGE / 4);
        // Evicted while a query reads it, it is freed outside that query, which never counted it.
        let read = in_scope(&evicting, || pages.get(&key, true).unwrap());
        in_scope(&evicting, || {
            pages.resize(0);
            drop(read);
        });
        assert!(pages.get(&key, true).is_err());
        assert!(evicting.allocated().signed().unsigned_abs() < PAGE / 4);
    }
}
