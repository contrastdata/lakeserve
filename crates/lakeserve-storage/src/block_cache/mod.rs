//! A cache of remote object data in 2 MiB aligned blocks, kept as files on local disk and read
//! through the OS page cache, which holds the blocks read most in memory.
//!
//! A missing block is fetched once however many readers want it and written to its file in the
//! background, readers taking its bytes until then. Blocks are keyed by an object's location,
//! size and entity tag, as the store gave them when a read first learned the object; its
//! metadata is kept beside them so that a restarted process serves them without a request.
//! Fetches ask for that entity tag, so a read of an object rewritten meanwhile fails rather than
//! mix its versions. A listing, HEAD or other answer of the store that shows an object at
//! another version, and a write, copy, rename or deletion through this store, drop what the
//! cache holds of it; until one does, reads of the blocks cached of an object that another
//! writer rewrote return the earlier version. Without a directory no blocks are cached, only
//! tiny reads. Scans prefetch what they read next: its missing blocks are fetched and kept in
//! memory for their first reads, and the page cache is asked for the blocks in files that it
//! does not hold.
//!
//! Footers, page indexes, Bloom filters and other small reads are kept in 64 KiB slices rather
//! than blocks, as StarRocks caches slices: reads that planning marks as probes, tiny reads and
//! reads of up to a block's bytes that end at the end of the object, unless cached blocks hold
//! them. Slices and the objects' metadata have a share of the disk space of their own,
//! [`BlockCacheDiskConfig::index_share`], which blocks of data do not evict.
//!
//! A read of data fetches the blocks that it covers, and of a block that it covers little of,
//! only what it reads, in 64 KiB data slices: a point lookup reads one column chunk of a row
//! group, or a few pages of one, and the rest of the blocks around them is other columns, which
//! it would fetch for nothing. The ranges that a scan reads together, or prefetches together,
//! count together: of each block they fetch the slices that they cover and the cache does not
//! hold, and with them up to four slices between two of those, so that one request fetches both
//! sides, and the block whole if that leaves at most four of its slices out. Data slices are
//! kept in the disk space of blocks, evicted with them, and never in the share of small reads; a
//! restarted process finds them as it finds blocks. A request fetches the slices and blocks that
//! follow one another together, so a read across blocks takes the slices of the first and the
//! last block in the requests for the blocks between, and a scan of whole row groups makes no
//! more requests than it did. When the slices that a read fetches complete a block, as when a
//! scan reads the block that two row groups meet in a part at a time, the block is written as one
//! file of its slices and they go, so that what scans read whole ends as the files that fetching
//! it whole leaves.
//! Reads take what they miss of a block from the slices of either kind that hold it.
//!
//! Blocks are evicted by CLOCK-PRO, which keeps those read again over those read once. Blocks
//! read again take up to 60% of the disk space, the protected share of ClickHouse's SLRU file
//! cache, so a scan larger than the cache evicts its own blocks rather than those that reads come
//! back to. A Parquet scan that reads more than [`BlockCacheDiskConfig::large_scan_bytes`] on a
//! node, by default the disk's size, reads through the cache without filling it.
//!
//! A block's file is in one of 4096 subdirectories, by its key, and named by its key, generation
//! and size, so that a restarted process indexes the files it finds by their names alone, reading
//! the subdirectories on several threads, in no particular order of use. A file ends with a CRC-32
//! of each 64 KiB chunk of its block: the first read of a chunk of a block that the process found
//! reads the whole chunk and checks it, from the page cache or the disk, and a file that does not
//! match, or has no checksums, loses its block, which is fetched again. Each directory
//! records the layout of its files, [`LAYOUT_VERSION`] and the sizes of blocks, slices and
//! checksummed chunks; a process that finds another, or none, deletes the blocks there first.
//!
//! Files are renamed into place without syncing: after a power loss one may be short or missing,
//! and reads fetch such blocks again. That needs a file system that writes a file's data before
//! its rename, as XFS and ext4 in its default `ordered` mode do, not ext4 with `data=writeback`.
//!
//! Reads keep the files they read open, up to [`BlockCacheDiskConfig::open_files`] of them, each
//! holding a descriptor. A read opens a file it finds closed on its own thread if the kernel
//! resolves the file's path from its caches, as io_uring opens files without waiting
//! (`RESOLVE_CACHED`), on the local file systems whose opens then read nothing; so it reads what
//! the page cache holds of files that an earlier process wrote, and of objects' metadata, as it
//! reads those it wrote. Otherwise a blocking thread opens the file. A server raises its soft
//! limit of open files to the hard limit when it starts, and by default keeps at most a quarter
//! of that open here, leaving the rest to its sessions, connections and spill files, and at most
//! [`MAX_OPEN_FILES`].

mod completion;
mod fetch;
mod files;
mod io_rate;
mod meta;
mod open;
mod peers;
mod pread;
mod prefetch;
mod read_room;
mod store;
#[cfg(test)]
mod tests;
mod tiers;
mod write_through;
use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::ops::Range;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError, Weak};
use std::{fmt, io};

use bytes::Bytes;
use files::BlockFiles;
use futures::future::{BoxFuture, Shared};
use lakeserve_common::config::{deserialize_non_empty_string, deserialize_non_zero};
use lakeserve_common::storage_credentials::store_scope;
use lakeserve_memory::{QueryMemory, ScanGate};
use meta::{Object, encode_meta};
use moka::ops::compute::{CompResult, Op};
use object_store::{ObjectMeta, ObjectStore};
pub use peers::{
    PeerAnswer, PeerDeclined, PeerNotHeld, PeerRead, PeerReadError, PeerReadStats, PeerReads,
    PeerReply, PeerStatus,
};
pub(crate) use prefetch::PrefetchScope;
use read_room::{HeldRead, ReadRoom};
use serde::de::Error as _;
use serde::{Deserialize, Deserializer};
pub use store::{BlockCacheObjectStore, CacheFill, PeerPermit};
use tiers::Tier;
use tokio::runtime::Handle;
use tokio::sync::Semaphore;

/// The version of the layout of the cache's directories, which each records in a file that the
/// cache checks when it opens, deleting the blocks of a directory that records another (see
/// `files::keep_layout`): a file found under the name of a block would otherwise be read as that
/// block, its checksums valid, whatever bytes an earlier build put in it.
///
/// Raise it with any change to what a block's file name or contents mean: how keys derive from
/// objects ([`unit_key`], its kinds, [`METADATA_BIT`], [`META_BLOCK`] and the key of
/// `meta::Object`), the encoding of objects' metadata, the format of file names and of their
/// subdirectories, and the trailer of checksums and its algorithm. The sizes of blocks
/// ([`BLOCK_SIZE`]), of slices ([`SLICE_SIZE`]) and of checksummed chunks, and the digits of the
/// subdirectories, are recorded beside it, so a change to one of them alone needs no new version.
/// The cache deletes only files named as its own, so a layout that names files differently must
/// still recognise the names of the layouts before it, else their files stay and take disk space.
/// Where blocks are placed among several directories is not part of the layout: recovery deletes
/// those it finds in another directory than their own.
pub(super) const LAYOUT_VERSION: u32 = 1;

/// The size of a cached block. Reads are aligned to it.
pub(crate) const BLOCK_SIZE: u64 = 2 * 1024 * 1024;

/// The block index an object's metadata is cached under: no object has that many blocks.
const META_BLOCK: u64 = u64::MAX;

/// The size of the slices that the cache keeps footers, page indexes, Bloom filters and other
/// small reads in, as StarRocks caches 64 KiB slices: they take a few, not a block.
pub(super) const SLICE_SIZE: u64 = 64 << 10;

/// The fetch permits of a block's bytes: a fetch takes one for each slice's bytes it fetches, so
/// that small fetches, such as those of probes, are not each held to a block's share.
pub(super) const PERMITS_PER_BLOCK: usize = (BLOCK_SIZE / SLICE_SIZE) as usize;

/// The bit of the keys of the slices of small reads and object metadata that the share of the
/// disk space of their own holds; the keys of blocks and data slices are without it.
pub(super) const METADATA_BIT: u128 = 1 << 127;

/// Reads up to this size, such as of Bloom filter headers, take a slice rather than a block;
/// without a directory each such range is cached independently, even
/// when a batch fetches nearby ranges in one request.
const TINY_READ_BYTES: u64 = 4096;

/// Tiny reads in flight: a planner probing the Bloom filters of thousands of files would
/// otherwise open as many requests at once.
const TINY_READ_CONCURRENCY: usize = 256;

/// The memory that tiny reads keep.
const TINY_READ_CACHE_BYTES: u64 = 64 << 20;

/// Object metadata entries kept in memory.
const METADATA_ENTRIES: u64 = 1 << 20;

/// The least disk space of the block cache: less evicts blocks before they are read again.
pub const MIN_DISK_SIZE: u64 = 1 << 30;

/// The `block_cache.disk.path` that has each server keep its block cache in a directory of its
/// own beside its spill files, when those are on a disk, sized from the disk's free space.
pub const AUTO_DISK_PATH: &str = "auto";

/// The most block files kept open unless configured otherwise: each takes about 1.5 KiB of kernel
/// memory and 200 bytes of the process's, which no memory budget counts, so 100 MiB at most.
pub const MAX_OPEN_FILES: u64 = 65_536;

/// The least queue of writes by default.
const MIN_WRITE_QUEUE_SIZE: u64 = 256 << 20;
/// Blocks waiting to be written always may take one part in this many of what a node's reads may
/// hold, itself a quarter of the server's memory, and more only while queries leave the memory.
const WRITE_QUEUE_READ_SHARE: u64 = 3;

/// The `block_cache` section of the server's configuration.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct BlockCacheConfig {
    pub disk: BlockCacheDiskConfig,
    /// The blocks' worth of bytes that fetches from object stores hold at once: a fetch of a
    /// slice, such as a probe's, takes a slice's share, so many of those run at once. When a
    /// read's blocks would wait for a fetch, a request fetches up to 8 that follow one another.
    /// Bytes being fetched take memory that nothing accounts for.
    /// When omitted, nodes size the fetch window from their read-buffer budget.
    pub fetch_concurrency: Option<NonZeroUsize>,
    pub prefetch: BlockCachePrefetchConfig,
}

impl BlockCacheConfig {
    fn fetch_window(&self, read_budget: Option<u64>) -> usize {
        // A window of at least 256 MiB, on smaller nodes too. A larger window
        // overlaps more high-latency object reads when a scan has memory to spare.
        // Fetches are shared by all queries on the node.
        self.fetch_concurrency.map_or_else(
            || {
                read_budget.map_or(128, |bytes| {
                    (bytes / 8 / BLOCK_SIZE).clamp(128, 256) as usize
                })
            },
            NonZeroUsize::get,
        )
    }
}

/// How far Parquet scans that read through the cache prefetch beyond what their decoders ask for.
///
/// A decoder reads a row group in phases, the columns that its filter reads before the pages of
/// the other columns that hold the rows it keeps, and row groups and files one after another. On
/// object storage each phase is a round trip of tens of milliseconds, in which a node takes in
/// tens of megabytes, so scans of small row groups or of files read in parts wait on round trips
/// rather than bytes. Prefetches take only what the decoder would read under the scan's row
/// selection, and only into the room that the cache keeps for fetches ahead of reads.
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct BlockCachePrefetchConfig {
    /// With the columns that a decoder asks for first of a row group, the other columns of the
    /// row group that it reads, each of up to this many bytes, as Velox loads a row group's
    /// streams together; 0 for none. What the filter then rules out of these is fetched for
    /// nothing: at most what readers that read whole column chunks fetch.
    pub speculative_chunk_bytes: u64,
    /// The bytes of the row groups after the next one that a scan of a file prefetches, as Arrow's
    /// datasets pre-buffer the row groups they read; 0 for none.
    pub read_ahead_bytes: u64,
    /// The files, or parts of files, with data that a scan plans ahead of the one it reads, each
    /// fetching its first data meanwhile, as Velox preloads a driver's next splits; at least 1.
    #[serde(deserialize_with = "deserialize_non_zero_usize")]
    pub files_ahead: usize,
    /// Whether the rest of a block that a read fetched only slices of is fetched in the room that
    /// reads leave within the bytes the cache keeps in flight, so that later reads of its other
    /// columns find it cached and the block is one file, as fixed-size cache pages and segments
    /// are. A scan with a file-level Parquet row selection waits until at least half the
    /// slices of a block are held or requested before it fills in the rest.
    pub complete_blocks: bool,
}

fn deserialize_non_zero_usize<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<usize, D::Error> {
    match usize::deserialize(deserializer)? {
        0 => Err(D::Error::custom("must be at least 1")),
        n => Ok(n),
    }
}

impl Default for BlockCachePrefetchConfig {
    fn default() -> Self {
        Self {
            speculative_chunk_bytes: 8 << 20,
            read_ahead_bytes: 32 << 20,
            files_ahead: 2,
            complete_blocks: true,
        }
    }
}

/// Where the block cache keeps its blocks.
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct BlockCacheDiskConfig {
    /// A directory on local NVMe for the cached blocks, of this process alone; empty for no
    /// block cache unless `paths` names directories. Queries spill to `spill` beside it unless
    /// `runtime.temporary_files.paths` names directories. With [`AUTO_DISK_PATH`] and no `paths`,
    /// the server keeps the blocks in `block-cache` in the base of each of its spill directories
    /// that is on a disk of its own, which outlives it, or in its own spill directory while
    /// another server holds that one, and takes at most [`DISK_SHARE`] tenths of each disk less
    /// what other files there take, and at most `size`.
    #[serde(deserialize_with = "deserialize_non_empty_string")]
    pub path: Option<String>,
    /// More directories, each on a disk of its own, for the cached blocks beside `path`, or in
    /// its place when `path` is empty or [`AUTO_DISK_PATH`]: blocks are spread over them by
    /// their keys, in the shares of the disks' sizes, as StarRocks' data cache and Doris' file
    /// cache spread over their paths.
    pub paths: Vec<String>,
    /// The disk space in bytes that the blocks take, including those being written, across the
    /// directories, in the shares of their disks' sizes; at least 1 GiB. By default the cache
    /// takes up to [`DISK_SHARE`] of each disk, as StarRocks' data cache does, and gives way to
    /// other files on it (see [`BlockCache::fit_to_disks`]).
    #[serde(deserialize_with = "deserialize_disk_size")]
    pub size: u64,
    /// The bytes of fetched blocks waiting to be written, which count toward `size` too. Blocks
    /// fetched beyond it are not written, so that readers never wait for writes; with 0 none
    /// are. Prefetches take at most half of it, with the bytes of prefetched blocks kept in
    /// memory for their first reads, which no memory pool reserves. By default twice the bytes
    /// of the fetch window, and at least 256 MiB: a window's fetches that end together are all
    /// written, and prefetches, which take at most half the window, have room for theirs and the
    /// bytes kept of the blocks they fetched. Past one part in [`WRITE_QUEUE_READ_SHARE`]
    /// of what reads may hold, the default gives the memory back to queries that need it
    /// ([`BlockCache::resize_write_queue`]): a node of little memory would otherwise fill with
    /// waiting blocks faster than its disk writes them, and hold back its scans. A size set here
    /// holds whatever queries need.
    pub write_queue_size: Option<u64>,
    /// The threads that write fetched blocks to their files; with 0, the I/O runtime's blocking
    /// threads write them.
    pub writer_threads: usize,
    /// The block files kept open for reads, the least recently read closing to make room; below
    /// the process's limit of open files. By default as many as `size` holds slices, as the
    /// blocks that reads cover little of are kept in those, at most a quarter of the process's
    /// limit and at most [`MAX_OPEN_FILES`].
    pub open_files: Option<u64>,
    /// Parquet scans that read more bytes than this on a node read through the cache without
    /// filling it; `0` for `size`.
    #[serde(deserialize_with = "deserialize_non_zero")]
    pub large_scan_bytes: Option<u64>,
    /// The share of `size` that the slices of footers, page indexes, Bloom filters and other
    /// small reads, and the objects' metadata, take, which blocks of data do not evict, as
    /// Doris keeps indexes in a queue of their own; above 0 and below 1.
    #[serde(deserialize_with = "deserialize_share")]
    pub index_share: f64,
    /// Whether the objects this process uploads, such as the data files that writes make, are
    /// kept as the reads that fetch them would keep them: an upload writes the files of its
    /// blocks in `path` as it goes, up to an eighth of `size` across uploads, and they are
    /// renamed into place once the store confirms the object. On
    /// a coordinator with workers, it also has the workers that own the ranges of the data
    /// files that a commit added read them into their caches.
    pub write_through: bool,
}

impl Default for BlockCacheDiskConfig {
    fn default() -> Self {
        Self {
            path: None,
            paths: Vec::new(),
            size: u64::MAX,
            write_queue_size: None,
            writer_threads: 4,
            open_files: None,
            large_scan_bytes: None,
            index_share: 0.1,
            write_through: true,
        }
    }
}

impl BlockCacheDiskConfig {
    /// The bytes of fetched blocks that may wait to be written, with a fetch window of `window`
    /// blocks, on a node whose reads may hold `read_budget` bytes.
    fn write_queue_size(&self, window: usize, read_budget: Option<u64>) -> files::QueueSize {
        if let Some(size) = self.write_queue_size {
            return files::QueueSize::fixed(size);
        }
        let most = (2 * window as u64 * BLOCK_SIZE).max(MIN_WRITE_QUEUE_SIZE);
        let kept = read_budget.map_or(most, |budget| most.min(budget / WRITE_QUEUE_READ_SHARE));
        files::QueueSize { kept, most }
    }

    /// The bytes beyond which a scan reads without filling the cache: by default the size, which
    /// is the cache's disk space when it has no size of its own (see
    /// [`BlockCache::large_scan_threshold`]).
    pub fn large_scan_threshold(&self) -> u64 {
        self.large_scan_bytes.unwrap_or(self.size)
    }

    /// The directories of the cached blocks: `path`, then `paths`, each once.
    pub fn dirs(&self) -> Vec<PathBuf> {
        let mut dirs: Vec<PathBuf> = Vec::new();
        for dir in self.path.iter().chain(&self.paths).map(PathBuf::from) {
            if !dirs.contains(&dir) {
                dirs.push(dir);
            }
        }
        dirs
    }

    /// The disk space that the blocks may take in each of the directories: [`DISK_SHARE`] of
    /// each disk, or `size` in the shares of the disks' sizes. Directories on one file system
    /// share it. Creates the directories.
    pub fn disk_sizes(&self) -> io::Result<Vec<(PathBuf, u64)>> {
        let dirs = self.dirs();
        let mut disks = Vec::with_capacity(dirs.len());
        for dir in &dirs {
            std::fs::create_dir_all(dir)?;
            let device = std::os::unix::fs::MetadataExt::dev(&std::fs::metadata(dir)?);
            let space = rustix::fs::statvfs(dir)?;
            disks.push((device, space.f_blocks.saturating_mul(space.f_frsize)));
        }
        // Each directory's share of its file system.
        let weights: Vec<u64> = disks
            .iter()
            .map(|(device, size)| {
                let sharing = disks.iter().filter(|(other, _)| other == device).count() as u64;
                size / sharing.max(1)
            })
            .collect();
        let total = weights.iter().sum::<u64>().max(1);
        Ok(dirs
            .into_iter()
            .zip(weights)
            .map(|(dir, weight)| {
                let size = match self.size {
                    u64::MAX => weight / 10 * DISK_SHARE,
                    size => (u128::from(size) * u128::from(weight) / u128::from(total)) as u64,
                };
                (dir, size)
            })
            .collect())
    }

    /// The block files kept open in a process that may have up to `open_file_limit` files
    /// open, if it has a limit.
    pub fn files_kept_open(&self, open_file_limit: Option<u64>) -> u64 {
        self.open_files.unwrap_or_else(|| {
            let files = (self.size / SLICE_SIZE).min(MAX_OPEN_FILES);
            open_file_limit.map_or(files, |limit| files.min(limit / 4))
        })
    }
}

/// The tenths of its disk that the block cache and the other files on it may take together, as
/// StarRocks' data cache takes 80% of its disk less what other files take, keeping a fifth of
/// the disk free.
pub const DISK_SHARE: u64 = 8;

/// The disk space that a block cache that may take `capacity` bytes, and takes `held`, may
/// take of a file system of `size` bytes with `free` of them free: [`DISK_SHARE`] of it, less
/// what files other than the cache's take, at least [`MIN_DISK_SIZE`].
pub fn cache_limit(size: u64, free: u64, held: u64, capacity: u64) -> u64 {
    let others = size.saturating_sub(free).saturating_sub(held);
    (size / 10 * DISK_SHARE)
        .saturating_sub(others)
        .max(MIN_DISK_SIZE)
        .min(capacity)
}

fn deserialize_share<'de, D: Deserializer<'de>>(deserializer: D) -> Result<f64, D::Error> {
    let share = f64::deserialize(deserializer)?;
    if !(share > 0.0 && share < 1.0) {
        return Err(D::Error::custom(format!("{share} is not between 0 and 1")));
    }
    Ok(share)
}

fn deserialize_disk_size<'de, D: Deserializer<'de>>(deserializer: D) -> Result<u64, D::Error> {
    let size = u64::deserialize(deserializer)?;
    if size < MIN_DISK_SIZE {
        return Err(D::Error::custom(format!(
            "{size} is less than the least disk size, {MIN_DISK_SIZE}"
        )));
    }
    Ok(size)
}

/// A block being fetched, which every reader of the block awaits.
type Fetch = Shared<BoxFuture<'static, Result<(Bytes, Tier), Arc<object_store::Error>>>>;

/// Bytes that a reader holds of what it read, holding their part of the cache's room for reads
/// until it lets them go.
struct ReadBuffer {
    bytes: Bytes,
    _held: HeldRead,
}

impl AsRef<[u8]> for ReadBuffer {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

/// A server's cache of remote object data.
pub struct BlockCache {
    /// The cached blocks and object metadata, if the server has a directory for them.
    files: Option<Arc<BlockFiles>>,
    /// The objects that reads learned, by location key, at the version whose blocks reads find;
    /// their metadata is also kept in `files`, which outlive the process.
    metas: moka::sync::Cache<String, Arc<Object>>,
    /// Tiny reads that planning sent of the files that this process scans, and without a directory
    /// those of this process, by object key and range.
    tiny_reads: moka::sync::Cache<(String, u64, u64), Bytes>,
    /// The blocks being fetched, by key, each until its fetch ends.
    fetching: Mutex<HashMap<u128, Fetch>>,
    /// Runs fetches, which outlive the readers that start them.
    runtime: Handle,
    fetches: Semaphore,
    fetch_concurrency: usize,
    tiny_fetches: Semaphore,
    /// The blocks being fetched ahead of reads, and their bound: half the fetches at once.
    prefetching: AtomicU64,
    max_prefetching: u64,
    prefetch: PrefetchCounters,
    /// The stores that serve reads through this cache, to prefetch through the one a scan reads.
    stores: Mutex<Vec<Weak<BlockCacheObjectStore>>>,
    /// Where uploads are staged to be written through, if they are.
    staging: Option<Arc<write_through::Staging>>,
    /// Holds back scans' reads while the server is short of memory, if it does.
    scan_gate: Option<Arc<ScanGate>>,
    /// Room for what ranged reads hold, from before they read until their readers let it go.
    reads: ReadRoom,
    /// How far scans that read through the cache prefetch.
    prefetch_config: BlockCachePrefetchConfig,
    /// The bytes beyond which a scan reads without filling the cache.
    large_scan_bytes: u64,
    /// The disk space blocks may take, if the cache has a directory.
    disk_capacity: Option<u64>,
    /// The blocks that reads fetched in part, completed while no other fetch is in flight.
    completions: completion::Completions,
    /// The latency and rate of the cache's fetches, which size what scans keep in flight.
    io: io_rate::IoRate,
    /// Where blocks that other servers own are read, if this server is one of a cluster's.
    peers: OnceLock<Arc<dyn PeerReads>>,
    /// Where peers' reads of this cache's blocks are served, if not on `runtime`.
    serving: OnceLock<Handle>,
    /// The bytes of reads from peers in flight, bounded as `fetches` bound those from the store,
    /// apart from them: a read from a peer waits for the peer, which may wait for its own fetches
    /// from the store, so the two never wait for each other's permits.
    peer_fetches: Semaphore,
    /// The bytes of peers' reads being served, bounded as this server's own reads from peers are:
    /// a read beyond them is refused at once, for the peer to read from the store rather than
    /// queue behind the others.
    peer_serving: Arc<Semaphore>,
    peer: peers::PeerCounters,
    lookups: tiers::Lookups,
    /// The blocks read from peers once lately, which the cache keeps when they are read again.
    peer_seen: Mutex<peers::Doorkeeper>,
}

/// The bytes that scans keep in flight before the cache measured its store, and at least after:
/// enough to keep a typical link to an object store busy, without planning further ahead than a
/// join's probe side uses.
pub const MIN_BYTES_IN_FLIGHT: u64 = 16 << 20;

/// What prefetches did, in bytes of blocks.
#[derive(Default)]
struct PrefetchCounters {
    fetched: AtomicU64,
    advised: AtomicU64,
    skipped: AtomicU64,
}

impl fmt::Debug for BlockCache {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BlockCache").finish_non_exhaustive()
    }
}

impl BlockCache {
    /// The cache that `config` describes, serving the blocks an earlier process left in its
    /// directory, in a process that may have up to `open_file_limit` files open. Fetches, and
    /// file I/O, run on `runtime`.
    pub fn try_new(
        config: &BlockCacheConfig,
        open_file_limit: Option<u64>,
        runtime: Handle,
    ) -> io::Result<Self> {
        Self::try_new_with_read_budget(config, open_file_limit, runtime, None)
    }

    /// Opens a cache with a node-wide budget for the buffers held by range readers.
    pub fn try_new_with_read_budget(
        config: &BlockCacheConfig,
        open_file_limit: Option<u64>,
        runtime: Handle,
        read_budget: Option<u64>,
    ) -> io::Result<Self> {
        let fetch_concurrency = config.fetch_window(read_budget);
        let write_queue_size = config.disk.write_queue_size(fetch_concurrency, read_budget);
        if let (Some(open_files), Some(limit)) = (config.disk.open_files, open_file_limit)
            && open_files >= limit
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "block_cache.disk.open_files ({open_files}) leaves none of the process's \
                     {limit} open files to the rest of it"
                ),
            ));
        }
        let disks = match config.disk.dirs().is_empty() {
            true => vec![],
            false => config.disk.disk_sizes()?,
        };
        let disk_capacity = (!disks.is_empty()).then(|| disks.iter().map(|(_, size)| size).sum());
        let first = disks.first().map(|(dir, _)| dir.clone());
        let files = match disks.is_empty() {
            true => None,
            false => Some(Arc::new(BlockFiles::open(
                disks,
                &config.disk,
                write_queue_size,
                open_file_limit,
                runtime.clone(),
            )?)),
        };
        let staging = match (first, disk_capacity) {
            (Some(dir), Some(capacity)) if config.disk.write_through => {
                Some(Arc::new(write_through::Staging::open(&dir, capacity / 8)?))
            }
            _ => None,
        };
        let large_scan_bytes = config
            .disk
            .large_scan_bytes
            .or(disk_capacity)
            .unwrap_or(config.disk.size);
        Ok(Self {
            files,
            staging,
            metas: moka::sync::Cache::builder()
                .name("lakeserve-object-metas")
                .max_capacity(METADATA_ENTRIES)
                .build(),
            tiny_reads: moka::sync::Cache::builder()
                .name("lakeserve-tiny-reads")
                .support_invalidation_closures()
                .weigher(|(key, _, _): &(String, u64, u64), bytes: &Bytes| {
                    u32::try_from(key.len() + bytes.len()).unwrap_or(u32::MAX)
                })
                .max_capacity(TINY_READ_CACHE_BYTES)
                .build(),
            fetching: Mutex::default(),
            runtime,
            fetches: Semaphore::new(fetch_concurrency * PERMITS_PER_BLOCK),
            fetch_concurrency,
            tiny_fetches: Semaphore::new(TINY_READ_CONCURRENCY),
            prefetching: AtomicU64::new(0),
            max_prefetching: (fetch_concurrency as u64 / 2).max(1),
            prefetch: PrefetchCounters::default(),
            stores: Mutex::default(),
            scan_gate: None,
            reads: ReadRoom::new(read_budget.unwrap_or(u64::MAX)),
            prefetch_config: config.prefetch.clone(),
            disk_capacity,
            large_scan_bytes,
            completions: completion::Completions::default(),
            io: io_rate::IoRate::default(),
            peers: OnceLock::new(),
            serving: OnceLock::new(),
            peer_fetches: Semaphore::new(fetch_concurrency * PERMITS_PER_BLOCK),
            peer_serving: Arc::new(Semaphore::new(fetch_concurrency * PERMITS_PER_BLOCK)),
            peer: peers::PeerCounters::default(),
            lookups: tiers::Lookups::default(),
            peer_seen: Mutex::default(),
        })
    }

    /// Has the scans that read through this cache wait at `gate` while the server is short of
    /// memory.
    pub fn with_scan_gate(mut self, gate: Arc<ScanGate>) -> Self {
        gate.watch_blocked_reads(self.reads.blocked_probe());
        self.scan_gate = Some(gate);
        self
    }

    pub fn scan_gate(&self) -> Option<&Arc<ScanGate>> {
        self.scan_gate.as_ref()
    }

    /// Reads the blocks of ranges that other servers of the cluster own through `peers`, before
    /// the store: see [`PeerReads`]. Set once; later calls change nothing.
    pub fn read_peers_through(&self, peers: Arc<dyn PeerReads>) {
        let _ = self.peers.set(peers);
    }

    /// What reads from peers, and the serving of theirs, did since the cache started.
    pub fn peer_read_stats(&self) -> PeerReadStats {
        let mut stats = self.peer.stats();
        if let Some(files) = &self.files {
            files.read_stats(&mut stats);
        }
        stats
    }

    pub fn store_first_byte_median(&self) -> Option<std::time::Duration> {
        self.io.quantile_after(0.5, 8)
    }

    /// The runtime of the cache's own work, its fetches and writes, which query operators do not
    /// hold.
    pub fn runtime(&self) -> &Handle {
        &self.runtime
    }

    /// Serves peers' reads of this cache's blocks on `runtime`, whose threads have nothing else to
    /// do, rather than on the cache's own, whose threads may all be busy when a read arrives. Set
    /// once; later calls change nothing.
    pub fn serve_peers_on(&self, runtime: Handle) {
        let _ = self.serving.set(runtime);
    }

    /// Where peers' reads of this cache's blocks are served.
    pub fn serving_runtime(&self) -> &Handle {
        self.serving.get().unwrap_or(&self.runtime)
    }

    /// Counts a peer's read that this cache declined, as [`PeerStatus::Busy`].
    pub fn count_refused(&self) {
        peers::PeerCounters::add(&self.peer.refused, 1);
    }

    /// Counts a peer's read of blocks this cache held that it declined, as [`PeerStatus::Busy`],
    /// because the bytes queued to that peer would have held them past the reader's budget.
    pub fn count_refused_late(&self) {
        peers::PeerCounters::add(&self.peer.refused_late, 1);
    }

    /// The store at `url` (its scheme and authority) whose reads this cache serves, if one is.
    pub fn served_scope(&self, scope: &str) -> Option<Arc<BlockCacheObjectStore>> {
        lock(&self.stores)
            .iter()
            .filter_map(Weak::upgrade)
            .find(|served| served.scope() == scope)
    }

    /// The store over `inner` whose reads this cache serves, for objects of the store at `url`.
    /// Objects are keyed by [`store_scope`], which does not tell credentials apart, so `url` must
    /// not be the scoped URL of a read with credentials of its own.
    pub fn serve(
        self: &Arc<Self>,
        inner: Arc<dyn ObjectStore>,
        url: &url::Url,
    ) -> Arc<BlockCacheObjectStore> {
        let store = Arc::new(BlockCacheObjectStore::new(
            inner,
            Arc::clone(self),
            store_scope(url.scheme(), url.authority()),
        ));
        let mut stores = lock(&self.stores);
        stores.retain(|store| store.strong_count() > 0);
        stores.push(Arc::downgrade(&store));
        store
    }

    /// `store` as one that this cache serves, if it is one.
    pub fn served(&self, store: &Arc<dyn ObjectStore>) -> Option<Arc<BlockCacheObjectStore>> {
        let address = Arc::as_ptr(store).cast::<()>();
        lock(&self.stores)
            .iter()
            .filter_map(Weak::upgrade)
            .find(|served| Arc::as_ptr(served).cast::<()>() == address)
    }

    /// Keeps reads of an object made by another process, for tiny reads of it here to find: a
    /// coordinator sends what planning read of the files a worker scans. `url` is the URL of the
    /// object store, as scans name it; reads that are not tiny, or not whole, are left out.
    pub fn preload_tiny_reads(
        &self,
        url: &str,
        meta: &ObjectMeta,
        reads: impl IntoIterator<Item = (Range<u64>, Bytes)>,
    ) {
        if let Ok(url) = url::Url::parse(url) {
            self.preload_tiny_reads_in(&store_scope(url.scheme(), url.authority()), meta, reads);
        }
    }

    /// Bytes read from the files of cached blocks.
    pub fn disk_read_bytes(&self) -> u64 {
        self.files.as_ref().map_or(0, |files| files.read_bytes())
    }

    /// Bytes of [`Self::disk_read_bytes`] read on blocking threads: of what the page cache did not
    /// hold, of files not yet open that the kernel could not open without waiting, and all reads
    /// where files cannot be read without waiting.
    pub fn disk_blocking_read_bytes(&self) -> u64 {
        self.files
            .as_ref()
            .map_or(0, |files| files.blocking_read_bytes())
    }

    /// Files of cached blocks and objects' metadata opened on blocking threads, as the kernel could
    /// not open them without waiting for the disk.
    pub fn disk_blocking_opens(&self) -> u64 {
        self.files
            .as_ref()
            .map_or(0, |files| files.blocking_opens())
    }

    /// Bytes written to the files of cached blocks.
    pub fn disk_write_bytes(&self) -> u64 {
        self.files.as_ref().map_or(0, |files| files.write_bytes())
    }

    /// The bytes of fetched blocks waiting to be written that [`Self::resize_write_queue`] can give
    /// back to queries: those beyond what always may wait.
    pub fn write_queue_spare(&self) -> u64 {
        (self.files.as_ref()).map_or(0, |files| {
            (files.waiting_bytes()).saturating_sub(files.queue_size().kept)
        })
    }

    /// The bytes beyond what always may wait that fetched blocks may take now while they wait to
    /// be written, and the most they ever may.
    pub fn write_queue_room(&self) -> (u64, u64) {
        self.files.as_ref().map_or((0, 0), |files| {
            let size = files.queue_size();
            let room = files.queue_bound().saturating_sub(size.kept);
            (room, size.most - size.kept)
        })
    }

    /// Lets blocks waiting to be written take `room` bytes beyond what they always may, and gives
    /// up writing the newest that hold more; returns the bytes given up.
    pub fn resize_write_queue(&self, room: u64) -> u64 {
        (self.files.as_ref()).map_or(0, |files| {
            files.resize_queue(files.queue_size().kept.saturating_add(room))
        })
    }

    /// Bytes of fetched blocks not written because the queue of writes was full, or because
    /// queries needed the memory they waited in.
    pub fn disk_dropped_bytes(&self) -> u64 {
        self.files.as_ref().map_or(0, |files| files.dropped_bytes())
    }

    /// How far scans that read through the cache prefetch beyond what their decoders ask for.
    /// The bytes that the scans reading through the cache keep in flight between them: twice the
    /// rate at which its fetches deliver times the latency to their first byte, as measured, at
    /// least [`MIN_BYTES_IN_FLIGHT`] and at most what its prefetches may hold.
    pub fn bytes_in_flight(&self) -> u64 {
        // Prefetches may hold half the queue of writes, which they share.
        let room = (self.files.as_ref()).map_or(u64::MAX, |files| files.queue_bound() / 2);
        let cap = room.min(self.max_prefetching.saturating_mul(BLOCK_SIZE));
        self.io.bytes_in_flight(MIN_BYTES_IN_FLIGHT, cap)
    }

    pub fn prefetch_config(&self) -> &BlockCachePrefetchConfig {
        &self.prefetch_config
    }

    /// Whether prefetched ranges have a block store to receive them.
    pub(crate) fn can_prefetch(&self) -> bool {
        self.files.is_some()
    }

    /// Bytes of blocks fetched ahead of reads.
    pub fn prefetch_fetched_bytes(&self) -> u64 {
        self.prefetch.fetched.load(Ordering::Relaxed)
    }

    /// Bytes of block files that the page cache was asked to read ahead of reads.
    pub fn prefetch_advised_bytes(&self) -> u64 {
        self.prefetch.advised.load(Ordering::Relaxed)
    }

    /// The disk space that cached blocks may take; `None` without a disk.
    pub fn disk_capacity(&self) -> Option<u64> {
        self.disk_capacity
    }

    /// The disk space that cached blocks may take now, which [`Self::set_disk_limit`] lowers
    /// below [`Self::disk_capacity`] while the disk is wanted for other files; `None` without a
    /// disk.
    pub fn disk_limit(&self) -> Option<u64> {
        self.files.as_ref().map(|files| files.capacity())
    }

    /// Lets cached blocks take `bytes` of disk space, at most [`Self::disk_capacity`], evicting
    /// what is beyond it and deleting its files before it returns; then the limit it set. The
    /// cache gives the disk back to spill files and other files that need it, and takes it again
    /// once they leave.
    /// Without a disk, `None`.
    pub fn set_disk_limit(&self, bytes: u64) -> Option<u64> {
        let (files, capacity) = (self.files.as_ref()?, self.disk_capacity?);
        let bytes = bytes.min(capacity);
        if bytes != files.capacity() {
            files.set_capacity(bytes);
        }
        Some(bytes)
    }

    /// The bytes beyond which a Parquet scan on this node reads through the cache without
    /// filling it: `block_cache.disk.large_scan_bytes`, or the cache's disk space.
    pub fn large_scan_threshold(&self) -> u64 {
        self.large_scan_bytes
    }

    /// The directories of the cached blocks, if the cache has a disk.
    pub fn disk_dirs(&self) -> Vec<PathBuf> {
        self.files.as_ref().map_or_else(Vec::new, |files| {
            files.dirs().iter().map(|(dir, _)| dir.clone()).collect()
        })
    }

    /// Fits the disk space that cached blocks may take to what their disks hold besides them:
    /// on each disk, [`cache_limit`] of it, the disk's share of the blocks taking at most that,
    /// as StarRocks' data cache keeps to each of its disks. The limit is lowered at once, and
    /// raised only once there is room for a twentieth of the smallest disk more, or for the
    /// whole size, so that it does not flap. Then the limit, if it changed.
    pub fn fit_to_disks(&self) -> Option<u64> {
        let (files, capacity) = (self.files.as_ref()?, self.disk_capacity?);
        let held = files.disk_bytes();
        // The directories' shares by file system: those on one share its space.
        let mut disks: Vec<(u64, u64, u64, f64)> = Vec::new();
        for (dir, share) in files.dirs() {
            let (Ok(metadata), Ok(space)) = (std::fs::metadata(dir), rustix::fs::statvfs(dir))
            else {
                continue;
            };
            let device = std::os::unix::fs::MetadataExt::dev(&metadata);
            let size = space.f_blocks.saturating_mul(space.f_frsize);
            let free = space.f_bavail.saturating_mul(space.f_frsize);
            match disks.iter_mut().find(|(other, ..)| *other == device) {
                Some(disk) => disk.3 += share,
                None => disks.push((device, size, free, *share)),
            }
        }
        let (mut limit, mut smallest) = (capacity, u64::MAX);
        for (_, size, free, share) in disks {
            if share <= 0.0 {
                continue;
            }
            let on_disk = |bytes: u64| (bytes as f64 * share) as u64;
            let disk_limit = cache_limit(size, free, on_disk(held), on_disk(capacity));
            limit = limit.min((disk_limit as f64 / share) as u64);
            smallest = smallest.min(size);
        }
        let current = files.capacity();
        let changes = limit < current
            || limit >= current.saturating_add(smallest / 20)
            || (limit == capacity && current != capacity);
        (changes && limit != current).then(|| {
            files.set_capacity(limit);
            limit
        })
    }

    /// The disk space that cached blocks take; 0 without a disk.
    pub fn disk_bytes(&self) -> u64 {
        self.files.as_ref().map_or(0, |files| files.disk_bytes())
    }

    /// Bytes of prefetched blocks kept in memory for their first reads.
    pub fn prefetch_held_bytes(&self) -> u64 {
        self.files.as_ref().map_or(0, |files| files.held_bytes())
    }

    /// Bytes that ranged reads hold, from before they read until their readers let them go,
    /// such as the column chunks of the row groups that scans decode.
    pub fn read_buffer_bytes(&self) -> u64 {
        self.reads.held()
    }

    /// The bytes that ranged reads may hold at once before a read waits for others to let some
    /// go: see [`BlockCache::limit_reads`].
    pub fn read_room(&self) -> u64 {
        self.reads.capacity()
    }

    /// Lets ranged reads hold `bytes` at once, beyond which a read waits for others to let some
    /// go; a read larger than that goes ahead alone.
    pub fn limit_reads(&self, bytes: u64) {
        self.reads.set_capacity(bytes);
    }

    /// Room for a ranged read of `ranges` by `reader`'s query, which it holds until the reader
    /// lets the bytes go; `None` if the query was cancelled while the read waited. A read goes
    /// ahead of a room that stays full only as far as the scan gate's hard level lets it.
    async fn admit_read(
        &self,
        ranges: &[Range<u64>],
        reader: Option<&Arc<QueryMemory>>,
    ) -> Option<HeldRead> {
        let bytes = ranges
            .iter()
            .map(|range| range.end.saturating_sub(range.start))
            .sum();
        let gate = self.scan_gate.as_deref();
        self.reads
            .admit(
                bytes,
                |bytes| gate.is_none_or(|gate| gate.has_memory_for(bytes as usize)),
                || reader.is_some_and(|query| query.is_cancelled()),
            )
            .await
    }

    /// `read` as returned to a reader, each part holding its share of `held` while the reader
    /// holds it.
    fn handed_out(&self, read: Vec<Bytes>, mut held: HeldRead) -> Vec<Bytes> {
        read.into_iter()
            .map(|bytes| {
                if bytes.is_empty() {
                    return bytes;
                }
                let held = held.split(bytes.len() as u64);
                Bytes::from_owner(ReadBuffer { bytes, _held: held })
            })
            .collect()
    }

    /// Bytes of blocks not fetched ahead of reads: the queue of writes had too little room for
    /// them, or as many fetches as may be were ahead of reads.
    pub fn prefetch_skipped_bytes(&self) -> u64 {
        self.prefetch.skipped.load(Ordering::Relaxed)
    }

    /// Bytes of the blocks that reads fetched in part that the cache fetched to complete them.
    pub fn completed_bytes(&self) -> u64 {
        self.completions.fetched.load(Ordering::Relaxed)
    }

    /// The blocks that reads fetched in part waiting to be completed.
    pub fn pending_completions(&self) -> usize {
        self.completions.pending()
    }

    /// Keeps reads of `meta`'s object, in the store of `scope`.
    fn preload_tiny_reads_in(
        &self,
        scope: &str,
        meta: &ObjectMeta,
        reads: impl IntoIterator<Item = (Range<u64>, Bytes)>,
    ) {
        // In memory only: the metadata is the planner's, not the store's answer.
        let object = self.observe(&format!("{scope}/{}", meta.location), meta);
        if !object.is_version_of(meta) {
            return;
        }
        for (range, bytes) in reads {
            let len = range.end.saturating_sub(range.start);
            if len <= TINY_READ_BYTES && bytes.len() as u64 == len {
                self.tiny_reads
                    .insert((object.key.clone(), range.start, range.end), bytes);
            }
        }
    }

    /// The object under the location key `location`, as reads know it.
    fn known(&self, location: &str) -> Option<Arc<Object>> {
        self.metas.get(location)
    }

    /// The object under `location` at the version reads know, else at that of `meta`, which the
    /// store gave.
    fn remember(&self, location: &str, meta: &ObjectMeta) -> Arc<Object> {
        self.metas
            .entry(location.to_string())
            .or_insert_with(|| Arc::new(Object::new(location.to_string(), meta.clone())))
            .into_value()
    }

    /// Notes `meta`, which the store gave of the object under `location` as it is now: if reads
    /// know it at another size or entity tag, it changed, and what the cache held of it goes.
    /// Then the object as reads know it.
    fn observe(&self, location: &str, meta: &ObjectMeta) -> Arc<Object> {
        match self.known(location) {
            Some(known) if known.is_version_of(meta) => self.with_e_tag_of(&known, meta),
            Some(known) => {
                self.forget(&known);
                self.remember(location, meta)
            }
            None => self.remember(location, meta),
        }
    }

    /// `known`, which the cache knows, with the entity tag of `meta`, an answer of the store at
    /// its version, if it knew none: a planner's metadata, which may name none, keys the blocks
    /// of an object some reads learn of first, and the tag lets later reads check the version
    /// against peers and issue conditional requests to the store.
    fn with_e_tag_of(&self, known: &Arc<Object>, meta: &ObjectMeta) -> Arc<Object> {
        let Some(tagged) = known.with_e_tag_of(meta) else {
            return Arc::clone(known);
        };
        let tagged = Arc::new(tagged);
        let entry = self
            .metas
            .entry_by_ref(&known.location)
            .and_compute_with(|current| match current {
                Some(current) if current.value().key == known.key => Op::Put(Arc::clone(&tagged)),
                _ => Op::Nop,
            });
        match entry {
            CompResult::ReplacedWith(entry) => entry.into_value(),
            _ => Arc::clone(known),
        }
    }

    /// Notes `meta`, which a listing or another answer of the store gave of the object under
    /// `location` as it is now, without learning an object that reads do not know: if reads know
    /// it at another version, what the cache held of it goes, and so does its metadata's file if
    /// reads do not know it, as that may be of another.
    fn notice(&self, location: &str, meta: &ObjectMeta) {
        match self.known(location) {
            Some(known) if !known.is_version_of(meta) => self.forget(&known),
            Some(_) => {}
            None => {
                if let Some(files) = &self.files {
                    files.remove(meta_key(location));
                }
            }
        }
    }

    /// Forgets `object`: its version, its metadata's file and its blocks, which reads of the
    /// object then fetch again.
    fn forget(&self, object: &Object) {
        self.metas
            .entry_by_ref(&object.location)
            .and_compute_with(|known| match known {
                Some(known) if known.value().key == object.key => Op::Remove,
                _ => Op::Nop,
            });
        let key = object.key.clone();
        let _ = self
            .tiny_reads
            .invalidate_entries_if(move |(tiny, _, _), _| *tiny == key);
        if let Some(files) = &self.files {
            files.remove(meta_key(&object.location));
            for unit in [Unit::Block, Unit::DataSlice, Unit::Slice] {
                for n in 0..object.meta.size.div_ceil(unit.size()) {
                    files.remove(unit.key(&object.key, n));
                }
            }
        }
    }

    /// Forgets the object under `location` at whatever version reads know it, which a write of
    /// this process changes.
    fn forget_location(&self, location: &str) {
        match self.known(location) {
            Some(known) => self.forget(&known),
            None => {
                if let Some(files) = &self.files {
                    files.remove(meta_key(location));
                }
            }
        }
    }
}

/// Keeps the metadata of `object` beside its blocks in `files`, unless it is there.
fn keep_meta(files: &Arc<BlockFiles>, object: &Object) {
    let id = meta_key(&object.location);
    if !files.contains(id) {
        files.write_meta(id, encode_meta(&object.kept_meta()));
    }
}

/// Locks `mutex`, whose holders leave its value whole even if they panic.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The cache key of block `block` of the object under `location`.
fn block_key(location: &str, block: u64) -> u128 {
    unit_key(location, block, b"b") & !METADATA_BIT
}

/// The cache key of slice `slice` of the object under `location`.
fn slice_key(location: &str, slice: u64) -> u128 {
    unit_key(location, slice, b"s") | METADATA_BIT
}

/// The cache key of data slice `slice` of the object under `location`.
fn data_slice_key(location: &str, slice: u64) -> u128 {
    unit_key(location, slice, b"d") & !METADATA_BIT
}

/// The cache key of the metadata of the object under `location`.
fn meta_key(location: &str) -> u128 {
    unit_key(location, META_BLOCK, b"m") | METADATA_BIT
}

fn unit_key(location: &str, n: u64, kind: &[u8]) -> u128 {
    let mut bytes = Vec::with_capacity(location.len() + 9);
    bytes.extend_from_slice(location.as_bytes());
    bytes.extend_from_slice(kind);
    bytes.extend_from_slice(&n.to_le_bytes());
    twox_hash::XxHash3_128::oneshot(&bytes)
}

/// The units that the cache keeps objects' bytes in.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Unit {
    /// 2 MiB blocks, of the data that scans read.
    Block,
    /// 64 KiB slices of data, of the blocks that reads cover little of, in the disk space that
    /// blocks take.
    DataSlice,
    /// 64 KiB slices, of footers, page indexes, Bloom filters and other small reads, in the share
    /// of the disk space of their own.
    Slice,
}

impl Unit {
    pub(super) fn size(self) -> u64 {
        match self {
            Self::Block => BLOCK_SIZE,
            Self::DataSlice | Self::Slice => SLICE_SIZE,
        }
    }

    /// The cache key of unit `n` of the object of key `key`.
    pub(super) fn key(self, key: &str, n: u64) -> u128 {
        match self {
            Self::Block => block_key(key, n),
            Self::DataSlice => data_slice_key(key, n),
            Self::Slice => slice_key(key, n),
        }
    }

    /// The units that the non-empty `range` covers.
    pub(super) fn of(self, range: &Range<u64>) -> std::ops::RangeInclusive<u64> {
        range.start / self.size()..=(range.end - 1) / self.size()
    }

    /// Where unit `n` starts in its object.
    pub(super) fn start(self, n: u64) -> u64 {
        n * self.size()
    }

    /// The part of `range` in unit `n`, as offsets in it.
    pub(super) fn within(self, n: u64, range: &Range<u64>) -> Range<usize> {
        let start = n * self.size();
        let end = range.end.min(start + self.size());
        (range.start.max(start) - start) as usize..(end - start) as usize
    }
}
