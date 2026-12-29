//! Decompressed Parquet pages kept in memory, so that a scan that reads a page again does not
//! decompress it again.
//!
//! The key is the page offset and the version of the file. Remote readers learn that version
//! through the block cache. Local readers use the identity in the file listing, or the one on
//! disk for a file that no listing gave. Remote readers admit a page on the second recent read,
//! as counted by TinyLFU's frequency sketch. Local readers can retain a limited amount of data
//! from the first read. A scan that skips filling the block cache also skips filling this one.
//!
//! The memory governor bounds what queries leave for pages ([`DecompressedPages::resize`]).
//! Within that bound the cache adjusts to the time it saves ([`DecompressedPages::retune`]).
//! A scan can revisit its files several times between adjustments. Give those pages
//! room as they arrive so that the next pass can hit before the first adjustment.

mod batches;
mod curve;
mod duel;
mod sizing;
mod sketch;
mod store;

use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::{Duration, Instant};

use bytes::Bytes;
use datafusion::parquet::file::page_cache::{ArrayCache, PageCache};
use lakeserve_memory::{Shared, detached};
use object_store::ObjectMeta;
#[cfg(unix)]
use object_store::local::LocalFileSystem;
use object_store::path::Path;
use quick_cache::sync::Cache;
use quick_cache::{OptionsBuilder, Weighter};

pub use self::batches::{DecodedBatches, DecodedBatchesStats};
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
const KNEE_SHARE: f64 = 0.98;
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
        page_weight(page.len())
    }
}

fn page_weight(len: usize) -> u64 {
    len as u64 + ENTRY_OVERHEAD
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
    /// Weight budgeted to new entries during this tuning interval.
    fills: AtomicU64,
    sizer: Mutex<Sizer>,
    capacity: AtomicU64,
    counters: PageCounters,
    /// The decoded batches of the local files whose pages these are, if they are kept too.
    batches: Option<Arc<DecodedBatches>>,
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
        Self::with_batches(limit, None)
    }

    /// An empty cache of at most `limit` bytes, whose local readers also keep decoded batches in
    /// `batches`; `None` if `limit` is zero.
    pub fn with_batches(limit: u64, batches: Option<Arc<DecodedBatches>>) -> Option<Arc<Self>> {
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
            fills: AtomicU64::new(0),
            sizer: Mutex::new(sizer),
            capacity: AtomicU64::new(capacity),
            counters: PageCounters::default(),
            batches,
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

    /// The pages of the local file `meta`, at the version its listing gave or, for a file known
    /// only by name and size, as from an Iceberg manifest, the version on disk now. Called before
    /// a scan reads the file's data, so that no page is kept under a later version than its own.
    /// `None` if the version cannot be told.
    pub(crate) fn local_file(self: &Arc<Self>, meta: &ObjectMeta) -> Option<Arc<dyn PageCache>> {
        // A local ETag includes the inode, modification time and size. Include the full
        // timestamp too.
        let key = match meta.e_tag.as_deref().filter(|tag| !tag.is_empty()) {
            Some(tag) => format!(
                "file://{}\0{}\0{}\0{}\0{}",
                meta.location,
                meta.size,
                meta.last_modified.timestamp_nanos_opt()?,
                tag,
                meta.version.as_deref().unwrap_or_default()
            ),
            None => format!("file://{}\0{}", meta.location, version_on_disk(meta)?),
        };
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
        // Give new entries one interval to turn into measured hits.
        sizer.allow_reuse(self.fills.swap(0, Ordering::Relaxed));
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

    /// Count up to half the page budget per tick towards growth. Only local
    /// readers may fill on the first read, up to an eighth of the budget.
    /// The turnover limit applies only to local scans. A remote page already
    /// showed reuse and can still replace another page at the current size.
    fn budget_fill(&self, weight: u64, reads: u64, local: bool) -> bool {
        if !local && reads < ADMIT_READS {
            return false;
        }
        let limit = self.allowed() / if reads < ADMIT_READS { 8 } else { 2 };
        let Ok(before) = self
            .fills
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                used.checked_add(weight).filter(|next| *next <= limit)
            })
        else {
            return !local;
        };

        // Grow in steps, leaving room for unevenly filled shards. Only the thread
        // crossing half the current capacity takes the sizer lock.
        let threshold = self.capacity() / 2;
        if before < threshold && before + weight >= threshold {
            let mut sizer = lock(&self.sizer);
            sizer.allow_reuse(self.fills.load(Ordering::Relaxed).max(self.capacity()));
            self.apply_capacity(&sizer);
        }
        true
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
                self.sample(key, bytes, nanos, true);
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

    /// Record decompression and decide whether to retain the buffer.
    fn admit(&self, miss: Miss, len: usize, fill: bool, local: bool) -> bool {
        let c = &self.counters;
        let (bytes, nanos) = (len as u64, miss.at.elapsed().as_nanos() as u64);
        c.decompressed_bytes.fetch_add(bytes, Ordering::Relaxed);
        c.decompress_nanos.fetch_add(nanos, Ordering::Relaxed);
        let weight = page_weight(len);
        let admit = fill && self.budget_fill(weight, miss.reads, local);
        if fill {
            // Simulate the admission decision, including first reads kept locally.
            self.sample(&miss.key, bytes, nanos, admit);
        }
        // quick_cache rejects entries heavier than a shard.
        if admit && weight <= self.capacity().div_ceil(self.pages.num_shards() as u64) {
            c.admitted.fetch_add(1, Ordering::Relaxed);
            true
        } else {
            c.declined.fetch_add(1, Ordering::Relaxed);
            false
        }
    }

    fn offer(&self, miss: Miss, page: &Bytes, fill: bool, local: bool) {
        if self.admit(miss, page.len(), fill, local) {
            let cached = detached(|| Bytes::from_owner(Shared::new(page.to_vec())));
            detached(|| self.pages.insert(miss.key, cached));
        }
    }

    /// Notes a read of the page under `key` in the curve, if its pages are sampled.
    fn sample(&self, key: &PageKey, bytes: u64, nanos: u64, admit: bool) {
        if Curve::samples(key.hash64()) {
            lock(&self.curve).read(*key, bytes, nanos, admit);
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
    fn take_miss(&self, offset: u64) -> Option<Miss> {
        lock(&self.miss)
            .take()
            .filter(|miss| miss.key.offset == offset)
    }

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
    fn arrays(&self) -> Option<Arc<dyn ArrayCache>> {
        match self.version {
            FileVersion::Local(file) => Some(self.pages.batches.as_ref()?.file(file)),
            FileVersion::Remote { .. } => None,
        }
    }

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
        if let Some(miss) = self.take_miss(offset) {
            self.pages.offer(
                miss,
                page,
                self.fill,
                matches!(self.version, FileVersion::Local(_)),
            );
        }
    }

    fn offer_owned(&self, offset: u64, buffer: Vec<u8>) -> Bytes {
        // An overallocated decoder buffer needs a right-sized copy to respect the cache weight.
        if buffer.capacity() != buffer.len() {
            let page = Bytes::from(buffer);
            self.offer(offset, &page);
            return page;
        }
        if let Some(miss) = self.take_miss(offset)
            && self.pages.admit(
                miss,
                buffer.len(),
                self.fill,
                matches!(self.version, FileVersion::Local(_)),
            )
        {
            // The decoder allocated the buffer in this scope. From here both
            // readers and cache hold the same server-owned allocation.
            let shared = Shared::from_current_scope(buffer);
            return detached(|| {
                let page = Bytes::from_owner(shared);
                self.pages.pages.insert(miss.key, page.clone());
                page
            });
        }
        Bytes::from(buffer)
    }
}

/// The identity of the file at `meta`'s path of the local filesystem, which changes when the file
/// is replaced or rewritten; `None` if there is no file of `meta`'s size there.
#[cfg(unix)]
fn version_on_disk(meta: &ObjectMeta) -> Option<String> {
    use std::os::unix::fs::MetadataExt;

    let path = LocalFileSystem::new()
        .path_to_filesystem(&meta.location)
        .ok()?;
    let file = std::fs::metadata(path)
        .ok()
        .filter(|file| file.is_file() && file.len() == meta.size)?;
    // The change time also tells apart a rewrite that restores the modification time.
    Some(format!(
        "{}\0{}\0{}\0{}.{}\0{}.{}",
        file.dev(),
        file.ino(),
        file.len(),
        file.mtime(),
        file.mtime_nsec(),
        file.ctime(),
        file.ctime_nsec(),
    ))
}

#[cfg(not(unix))]
fn version_on_disk(_: &ObjectMeta) -> Option<String> {
    None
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
        let first = pages.local_file(&meta).unwrap();
        assert!(first.get(10).is_none());
        first.offer(10, &data);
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

    #[cfg(unix)]
    #[test]
    fn files_without_a_tag_take_their_version_from_disk() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("f.parquet");
        std::fs::write(&file, b"first").unwrap();
        // What an Iceberg manifest tells about a file.
        let mut meta = ObjectMeta {
            location: Path::from_filesystem_path(&file).unwrap(),
            last_modified: chrono::DateTime::UNIX_EPOCH,
            size: 5,
            version: None,
            e_tag: None,
        };
        let pages = DecompressedPages::new(64 << 20).unwrap();
        let page = Bytes::from_static(b"page");
        let reader = pages.local_file(&meta).unwrap();
        assert!(reader.get(4).is_none());
        reader.offer(4, &page);
        assert_eq!(pages.local_file(&meta).unwrap().get(4), Some(page));

        // Another file of the same size under the same name, with the same modification time.
        let modified = std::fs::metadata(&file).unwrap().modified().unwrap();
        let other = dir.path().join("other");
        std::fs::write(&other, b"other").unwrap();
        std::fs::File::options()
            .write(true)
            .open(&other)
            .unwrap()
            .set_modified(modified)
            .unwrap();
        std::fs::rename(&other, &file).unwrap();
        assert!(pages.local_file(&meta).unwrap().get(4).is_none());

        // A file that is not the one the manifest names, or that is gone, has no version.
        meta.size = 6;
        assert!(pages.local_file(&meta).is_none());
        meta.size = 5;
        std::fs::remove_file(&file).unwrap();
        assert!(pages.local_file(&meta).is_none());
    }

    #[test]
    fn fills_respect_first_read_and_turnover_limits() {
        let pages = DecompressedPages::new(4 * FLOOR).unwrap();
        assert_eq!(pages.capacity(), FLOOR);
        assert!(pages.budget_fill(FLOOR / 2 - 1, 1, true));
        assert_eq!(pages.capacity(), FLOOR);
        assert!(pages.budget_fill(1, 1, true));
        assert_eq!(pages.capacity(), 2 * FLOOR);
        assert!(!pages.budget_fill(1, 1, true));
        assert!(pages.budget_fill(3 * FLOOR / 2, 2, true));
        assert!(!pages.budget_fill(1, 3, true));
        pages.resize(FLOOR / 4);
        assert_eq!(pages.capacity(), FLOOR / 4);
        assert!(!pages.budget_fill(1, 2, true));
        pages.retune(Duration::from_secs(1), 0);
        assert_eq!(pages.capacity(), FLOOR / 4);
        assert!(pages.budget_fill(FLOOR / 32, 1, true));
        assert!(!pages.budget_fill(1, 1, true));
        pages.resize(u64::MAX);
        assert_eq!(pages.capacity(), 4 * FLOOR);
        pages.retune(Duration::from_secs(1), 0);
        assert_eq!(pages.capacity(), FLOOR);
    }

    #[test]
    fn remote_reuse_gets_room_before_the_next_tick() {
        let pages = DecompressedPages::new(4 * FLOOR).unwrap();
        assert!(!pages.budget_fill(FLOOR, 1, false));
        assert_eq!(pages.capacity(), FLOOR);
        assert!(pages.budget_fill(FLOOR / 2, 2, false));
        assert_eq!(pages.capacity(), 2 * FLOOR);
        assert!(pages.budget_fill(FLOOR / 2, 2, false));
        assert_eq!(pages.capacity(), 4 * FLOOR);
        // Hitting the growth limit still permits replacement.
        assert!(pages.budget_fill(2 * FLOOR, 2, false));
        pages.resize(FLOOR);
        pages.retune(Duration::from_secs(1), 0);
        assert_eq!(pages.capacity(), FLOOR);
        pages.retune(Duration::from_secs(1), 0);
        pages.resize(u64::MAX);
        assert_eq!(pages.capacity(), FLOOR);
    }

    #[test]
    fn a_declined_local_buffer_stays_with_its_query() {
        let pages = DecompressedPages::new(FLOOR).unwrap();
        let reader = FilePages {
            pages: Arc::clone(&pages),
            version: FileVersion::Local(1),
            fill: true,
            miss: Mutex::new(None),
        };
        pages.resize(0);
        let query = QueryMemory::new();
        in_scope(&query, || {
            assert!(reader.get(7).is_none());
            let buffer = vec![3; PAGE];
            let ptr = buffer.as_ptr();
            let page = reader.offer_owned(7, buffer);
            assert_eq!(page.as_ptr(), ptr);
            assert_eq!(page[0], 3);
            assert!(query.allocated().used() >= PAGE);
            assert_eq!(pages.memory_used(), 0);
            drop(page);
        });
        assert!(query.allocated().signed().unsigned_abs() < PAGE / 4);
        assert_eq!(pages.stats().declined, 1);
    }

    #[test]
    fn local_admission_shares_the_decoder_allocation_and_transfers_its_charge() {
        let pages = DecompressedPages::new(64 << 20).unwrap();
        let reader = pages
            .local_file(&ObjectMeta {
                location: Path::from("owned.parquet"),
                last_modified: chrono::DateTime::UNIX_EPOCH,
                size: PAGE as u64,
                version: None,
                e_tag: Some("original".into()),
            })
            .unwrap();
        let reading = QueryMemory::new();
        let evicting = QueryMemory::new();
        let first = in_scope(&reading, || {
            assert!(reader.get(10).is_none());
            let buffer = vec![7u8; PAGE];
            let ptr = buffer.as_ptr();
            let page = reader.offer_owned(10, buffer);
            assert_eq!(page.as_ptr(), ptr);
            page
        });
        assert!(reading.allocated().signed().unsigned_abs() < PAGE / 4);
        let hit = in_scope(&evicting, || reader.get(10).unwrap());
        assert_eq!(hit.as_ptr(), first.as_ptr());
        assert_eq!(pages.memory_used(), page_weight(PAGE));
        pages.resize(0);
        assert_eq!(pages.memory_used(), 0);
        drop(hit);
        in_scope(&evicting, || {
            assert_eq!(first[PAGE - 1], 7);
            drop(first);
        });
        assert!(evicting.allocated().signed().unsigned_abs() < PAGE / 4);
    }

    #[tokio::test]
    async fn remote_buffers_transfer_only_after_reuse_and_only_if_they_fit() {
        let dir = tempfile::tempdir().unwrap();
        let config = crate::BlockCacheConfig {
            disk: crate::BlockCacheDiskConfig {
                path: Some(dir.path().display().to_string()),
                size: 1 << 30,
                ..Default::default()
            },
            ..Default::default()
        };
        let blocks =
            crate::BlockCache::try_new(&config, None, tokio::runtime::Handle::current()).unwrap();
        let pages = DecompressedPages::new(FLOOR).unwrap();
        let reader = FilePages {
            pages: Arc::clone(&pages),
            version: FileVersion::Remote {
                store: Arc::new(BlockCacheObjectStore::new(
                    Arc::new(object_store::memory::InMemory::new()),
                    Arc::new(blocks),
                    "test".into(),
                )),
                location: Path::from("remote.parquet"),
                known: OnceLock::from(Some(1)),
            },
            fill: true,
            miss: Mutex::new(None),
        };
        let query = QueryMemory::new();
        for (offset, extra) in [(0, 0), (1, PAGE)] {
            in_scope(&query, || {
                assert!(reader.get(offset).is_none());
                let first = reader.offer_owned(offset, vec![1; PAGE]);
                assert!(query.allocated().used() >= PAGE);
                drop(first);
                assert!(reader.get(offset).is_none());
                let mut buffer = Vec::with_capacity(PAGE + extra);
                buffer.resize(PAGE, 1);
                let page = reader.offer_owned(offset, buffer);
                let hit = reader.get(offset).unwrap();
                assert_eq!(page.as_ptr() == hit.as_ptr(), extra == 0);
                assert_eq!(page, hit);
                assert_eq!(query.allocated().used() < PAGE / 4, extra == 0);
            });
            assert!(query.allocated().signed().unsigned_abs() < PAGE / 4);
        }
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
            pages.offer(miss, &page, true, false);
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
