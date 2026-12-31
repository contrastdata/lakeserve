//! Cached blocks as files in a local directory, read through the OS page cache.

use std::collections::{HashMap, VecDeque, hash_map};
use std::io::{self, ErrorKind, Write};
use std::ops::Range;
use std::path::{Path, PathBuf};
#[cfg(target_os = "linux")]
use std::sync::atomic::AtomicBool;
use std::sync::atomic::{AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};
use std::{fs, mem};

use bytes::Bytes;
use log::warn;
use quick_cache::sync::{Cache, EntryAction, EntryResult};
use quick_cache::{Lifecycle, OptionsBuilder, Weighter};
use tokio::runtime::Handle;

use super::open::OpenFiles;
use super::pread::{Fill, PiecesRead, read_waiting_vectored};
use super::{
    BLOCK_SIZE, BlockCacheDiskConfig, LAYOUT_VERSION, METADATA_BIT, SLICE_SIZE, Unit, lock,
};

/// The prefix of the temporary files that writes fill and then rename.
pub(super) const TEMP_PREFIX: &str = ".partial-";

/// The file in each directory that records the layout of the files in it: see [`layout`].
pub(super) const LAYOUT_FILE: &str = "layout";

/// Files take whole blocks of the file system.
const FS_BLOCK_SIZE: u32 = 4096;

/// The hexadecimal digits of a block's key that name the subdirectory of its file: 4096
/// subdirectories, as ClickHouse's file cache keeps, so that none holds many files.
pub(super) const PREFIX_DIGITS: usize = 3;

/// The threads that read the subdirectories when the files open, as many as ClickHouse loads
/// its file cache with.
const RECOVERY_THREADS: usize = 16;

/// A failing disk logs at most this often.
const LOG_EVERY: Duration = Duration::from_secs(60);

/// The share of the index's capacity that its hot blocks take: the protected share of
/// ClickHouse's SLRU file cache.
const HOT_SHARE: f64 = 0.6;

/// The most entries an index sizes its tables for at first, whatever its capacity: a cache of
/// terabytes of slices would otherwise allocate gigabytes of tables it may never fill. They
/// grow as entries come.
const MAX_ESTIMATED_ITEMS: u64 = 1 << 20;

/// The chunks of a block's bytes that each have a CRC-32 in the file's trailer, as RocksDB
/// checksums each block of a file: a read checks the chunks it reads, not the whole block. A
/// block has at most 32 of them.
const CHUNK: u64 = 64 << 10;

/// The most files that one read opens on the calling thread, in a few microseconds each; it reads
/// the pieces of the rest on a blocking thread.
#[cfg(target_os = "linux")]
const MAX_OPENS_WITHOUT_WAITING: usize = 32;

/// How every [`layout`] begins, which tells the cache's record of it from another file of the
/// same name.
const LAYOUT_PREFIX: &str = "lakeserve block cache layout ";

/// What [`LAYOUT_FILE`] holds: [`LAYOUT_VERSION`] and the sizes that the names and contents of
/// the files depend on, so that a change of a size alone is a change of layout too.
pub(super) fn layout() -> String {
    format!(
        "{LAYOUT_PREFIX}{LAYOUT_VERSION}: blocks of {BLOCK_SIZE} bytes, slices of {SLICE_SIZE}, a \
         CRC-32 of each {CHUNK}, subdirectories of {PREFIX_DIGITS} digits\n"
    )
}

/// Makes `dir` hold files of this process's [`layout`] alone. Unless its [`LAYOUT_FILE`] records
/// that layout, the files that the cache would take for its own go before the layout is
/// recorded: unfinished files, and in each subdirectory named by [`PREFIX_DIGITS`] lowercase
/// hexadecimal digits the regular files named as blocks' files or unfinished files are, then the
/// subdirectory if nothing else is left in it. A file of another layout found under a name of
/// this one would be read as another block with valid checksums. A start that stops meanwhile
/// leaves the layout unrecorded, and the next start deletes them again. Other entries, such as a
/// server's lock or files that are not the cache's, are left alone, and symbolic links are not
/// followed. A [`LAYOUT_FILE`] that is not a record of the cache's refuses the directory.
fn keep_layout(dir: &Path) -> io::Result<()> {
    let path = dir.join(LAYOUT_FILE);
    let layout = layout();
    match fs::read(&path) {
        Ok(found) if found == layout.as_bytes() => return Ok(()),
        Ok(found) if found.starts_with(LAYOUT_PREFIX.as_bytes()) => {}
        Ok(_) => {
            return Err(io::Error::new(
                ErrorKind::AlreadyExists,
                format!(
                    "{} is not a block cache's record of its layout: set block_cache.disk.path \
                     and paths to directories of the cache's own",
                    path.display()
                ),
            ));
        }
        Err(e) if e.kind() == ErrorKind::NotFound => {}
        Err(e) => return Err(e),
    }
    let mut removed = 0_u64;
    let mut remove = |entry: &fs::DirEntry| -> io::Result<()> {
        if removed == 0 {
            warn!(
                "deleting the cached blocks in {}, which another layout of the cache wrote, or \
                 one that recorded none; they are fetched again",
                dir.display()
            );
        }
        match fs::remove_file(entry.path()) {
            Err(e) if e.kind() != ErrorKind::NotFound => Err(e),
            _ => {
                removed += 1;
                Ok(())
            }
        }
    };
    // From the directory entries, which do not follow symbolic links.
    let is_file = |entry: &fs::DirEntry| entry.file_type().is_ok_and(|kind| kind.is_file());
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(prefix) = name.to_str() else {
            continue;
        };
        if prefix.starts_with(TEMP_PREFIX) && is_file(&entry) {
            remove(&entry)?;
            continue;
        }
        if prefix.len() != PREFIX_DIGITS
            || !is_lower_hex(prefix)
            || !entry.file_type().is_ok_and(|kind| kind.is_dir())
        {
            continue;
        }
        for file in fs::read_dir(entry.path())? {
            let file = file?;
            let name = file.file_name();
            let Some(name) = name.to_str() else {
                continue;
            };
            let ours = name.starts_with(TEMP_PREFIX)
                || (name.starts_with(prefix) && BlockFile::parse(name).is_some());
            if ours && is_file(&file) {
                remove(&file)?;
            }
        }
        // Kept while anything else is in it.
        let _ = fs::remove_dir(entry.path());
    }
    if removed > 0 {
        warn!("deleted {removed} cached files in {}", dir.display());
    }
    let mut temporary = tempfile::Builder::new()
        .prefix(TEMP_PREFIX)
        .tempfile_in(dir)?;
    temporary.write_all(layout.as_bytes())?;
    temporary.persist(path)?;
    Ok(())
}

/// Copies the file at `from` to `path` in `dir` through a temporary file renamed into place, so
/// that a copy that fails leaves no file under `path`.
fn copy_into(from: &Path, dir: &Path, path: &Path) -> io::Result<()> {
    let mut temporary = tempfile::Builder::new()
        .prefix(TEMP_PREFIX)
        .tempfile_in(dir)?;
    io::copy(&mut fs::File::open(from)?, temporary.as_file_mut())?;
    temporary.persist(path)?;
    Ok(())
}

/// The length of the file of a block of `size` bytes: its bytes, then a little-endian CRC-32 of
/// each chunk of them.
fn file_len(size: u64) -> u64 {
    size + 4 * size.div_ceil(CHUNK)
}

/// The checksums of the chunks of `bytes`, as a file's trailer holds them.
fn trailer(bytes: &[u8]) -> Vec<u8> {
    chunk_sums(&[bytes])
        .into_iter()
        .flat_map(u32::to_le_bytes)
        .collect()
}

/// The CRC-32 of each chunk of the bytes of `parts`, laid end to end from the start of a chunk.
fn chunk_sums(parts: &[&[u8]]) -> Vec<u32> {
    let mut sums = vec![];
    let (mut hasher, mut filled) = (crc32fast::Hasher::new(), 0);
    for mut part in parts.iter().copied() {
        while !part.is_empty() {
            let take = part.len().min(CHUNK as usize - filled);
            hasher.update(&part[..take]);
            (part, filled) = (&part[take..], filled + take);
            if filled == CHUNK as usize {
                sums.push(mem::take(&mut hasher).finalize());
                filled = 0;
            }
        }
    }
    if filled > 0 {
        sums.push(hasher.finalize());
    }
    sums
}

/// The file of a block written as its bytes arrive, such as those of an upload, before the
/// block's key is known: [`BlockFiles::adopt`] files it under the key once it is.
pub(super) struct BlockWriter {
    file: tempfile::NamedTempFile,
    sums: Vec<u32>,
    hasher: crc32fast::Hasher,
    /// The bytes of the chunk that `hasher` sums.
    filled: u64,
    size: u64,
}

impl BlockWriter {
    /// A block's file in `dir`, which must be in the file system of the cache's directory.
    pub(super) fn create(dir: &Path) -> io::Result<Self> {
        Ok(Self {
            file: tempfile::Builder::new()
                .prefix(TEMP_PREFIX)
                .tempfile_in(dir)?,
            sums: vec![],
            hasher: crc32fast::Hasher::new(),
            filled: 0,
            size: 0,
        })
    }

    /// The bytes written so far.
    pub(super) fn size(&self) -> u64 {
        self.size
    }

    pub(super) fn append(&mut self, mut bytes: &[u8]) -> io::Result<()> {
        self.file.write_all(bytes)?;
        self.size += bytes.len() as u64;
        while !bytes.is_empty() {
            let take = bytes.len().min((CHUNK - self.filled) as usize);
            self.hasher.update(&bytes[..take]);
            (bytes, self.filled) = (&bytes[take..], self.filled + take as u64);
            if self.filled == CHUNK {
                self.sums.push(mem::take(&mut self.hasher).finalize());
                self.filled = 0;
            }
        }
        Ok(())
    }

    /// The block's file with its trailer.
    pub(super) fn finish(mut self) -> io::Result<WrittenBlock> {
        if self.filled > 0 {
            self.sums.push(self.hasher.finalize());
        }
        let trailer: Vec<u8> = self.sums.iter().flat_map(|sum| sum.to_le_bytes()).collect();
        self.file.write_all(&trailer)?;
        Ok(WrittenBlock {
            file: self.file,
            size: u32::try_from(self.size).map_err(io::Error::other)?,
        })
    }
}

/// The file of a block that [`BlockWriter`] wrote, deleted unless it is adopted.
#[derive(Debug)]
pub(super) struct WrittenBlock {
    file: tempfile::NamedTempFile,
    pub(super) size: u32,
}

/// Asks the page cache to start reading `range` of `file`, without waiting for it.
fn read_ahead(file: &fs::File, range: &Range<u64>) {
    #[cfg(target_os = "linux")]
    {
        let len = std::num::NonZeroU64::new(range.end - range.start);
        let _ = rustix::fs::fadvise(file, range.start, len, rustix::fs::Advice::WillNeed);
    }
    #[cfg(not(target_os = "linux"))]
    let _ = (file, range);
}

/// A block that a read takes a piece of.
pub(super) enum Block {
    /// The block's file.
    File(BlockFile),
    /// The block's bytes, as fetched.
    Fetched(Bytes, super::Tier),
}

/// The file of block `id`, of a generation of its own and of `size` bytes, which name it, with
/// the chunks of it that are `checked`, by bit: all of those written here, none of those that an
/// earlier process wrote until their first reads check them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct BlockFile {
    pub(super) id: u128,
    pub(super) generation: u64,
    pub(super) size: u32,
    pub(super) checked: u32,
}

impl BlockFile {
    /// The file's path in `dir`: in the subdirectory of the first [`PREFIX_DIGITS`] digits of
    /// the key, named by the key, the generation and the size, all in lowercase hexadecimal.
    fn path(&self, dir: &Path) -> PathBuf {
        let name = format!("{:032x}-{:016x}-{:x}", self.id, self.generation, self.size);
        dir.join(&name[..PREFIX_DIGITS]).join(name)
    }

    /// The file a name of [`Self::path`] names: a key of 32 digits, a generation of 16 below the
    /// last, which no write reaches, and a size of at most 8.
    fn parse(name: &str) -> Option<Self> {
        let mut parts = name.split('-');
        let (id, generation, size) = (parts.next()?, parts.next()?, parts.next()?);
        if parts.next().is_some()
            || id.len() != 32
            || generation.len() != 16
            || !(1..=8).contains(&size.len())
            || ![id, generation, size].into_iter().all(is_lower_hex)
        {
            return None;
        }
        let generation = u64::from_str_radix(generation, 16).ok()?;
        (generation != u64::MAX).then_some(())?;
        Some(Self {
            id: u128::from_str_radix(id, 16).ok()?,
            generation,
            size: u32::from_str_radix(size, 16).ok()?,
            checked: 0,
        })
    }

    fn open_key(&self) -> (u128, u64) {
        (self.id, self.generation)
    }

    /// Whether the chunks that `range` of the block covers are all checked.
    fn is_checked(&self, range: &Range<u64>) -> bool {
        let chunks = Self::chunks(range);
        self.checked & chunks == chunks
    }

    /// The chunks of the block that `range` of it covers, by bit.
    fn chunks(range: &Range<u64>) -> u32 {
        let (first, last) = (range.start / CHUNK, (range.end.max(1) - 1) / CHUNK);
        (first..=last.min(31)).fold(0, |chunks, chunk| chunks | 1 << chunk)
    }

    /// Reads the rest of piece `at` of `read`, `range` of the block, in place from `file`, its
    /// open file, with `fill`, together with the rest of the chunks that `range` covers, and
    /// checks those of them not checked yet against their checksums, which the disk reads
    /// meanwhile; then the bytes of the chunks read. A file without checksums, or not the block
    /// written, fails with `UnexpectedEof` or `InvalidData`.
    fn read_checked(
        &self,
        read: &mut PiecesRead,
        at: usize,
        range: &Range<u64>,
        file: &fs::File,
        fill: Fill,
    ) -> io::Result<usize> {
        let size = u64::from(self.size);
        let (first, last) = (range.start / CHUNK, (range.end.max(1) - 1) / CHUNK);
        let chunks = first * CHUNK..((last + 1) * CHUNK).min(size);
        let sums = size + 4 * first..size + 4 * (last + 1);
        // The checksums follow the bytes of the last chunk, so a read of that chunk takes them
        // along; else the disk reads them while it reads the chunks.
        let along = chunks.end == size;
        let around = match along {
            true => chunks.start..sums.end,
            false => {
                read_ahead(file, &sums);
                chunks.clone()
            }
        };
        read.read_around(at, file, around, fill, |before, piece, after| {
            let (after, stored) = match along {
                true => {
                    let (after, trailer) = after.split_at((size - range.end) as usize);
                    (after, trailer[4 * first as usize..].to_vec())
                }
                false => {
                    let len = (sums.end - sums.start) as usize;
                    let mut stored = Vec::with_capacity(len);
                    fill(
                        file,
                        &mut [&mut stored.spare_capacity_mut()[..len]],
                        sums.start,
                    )?;
                    // SAFETY: the read initialised all `len` bytes.
                    unsafe { stored.set_len(len) };
                    (after, stored)
                }
            };
            let computed = chunk_sums(&[before, piece, after]);
            let checks = computed.iter().zip(stored.as_chunks::<4>().0).zip(first..);
            for ((sum, stored), chunk) in checks {
                if self.checked & (1 << chunk) == 0 && sum.to_le_bytes() != *stored {
                    return Err(io::Error::new(
                        ErrorKind::InvalidData,
                        "a block's file is not the block written",
                    ));
                }
            }
            Ok(())
        })?;
        Ok((chunks.end - chunks.start) as usize)
    }
}

/// What a read takes of unit `n` of an object, of kind `unit`: the range of it, from `block`.
pub(super) struct Piece {
    pub(super) block: Block,
    pub(super) range: Range<usize>,
    pub(super) unit: Unit,
    pub(super) n: u64,
}

/// Why a read of pieces failed.
pub(super) enum ReadError {
    /// The file of piece `at` of `read` could not be read whole: its block was evicted after it
    /// was looked up, a crash cut the file short, or the disk failed.
    Lost {
        read: PiecesRead,
        at: usize,
    },
    /// A fetched block is shorter than its piece: the read is beyond the end of the object.
    Short,
    Failed(io::Error),
}

/// A fetched block is shorter than a piece of it: the read is beyond the end of the object.
pub(super) struct BeyondEnd;

/// A read of pieces of blocks, done or waiting for the disk.
pub(super) enum Reading {
    Read(Bytes),
    Waiting(PiecesRead),
}

/// A block in the index. Each file a block is written to has a generation of its own, in its
/// name, so that removing an entry or deleting a file never touches a newer one.
#[derive(Clone)]
struct Entry(Arc<EntryState>);

struct EntryState {
    generation: u64,
    /// The size of the block, its file's bytes before the trailer.
    size: u32,
    /// The block's bytes until its file is written; reads take them meanwhile. Its write
    /// marks it written in place, so that the index counts no use of it.
    writing: Mutex<Option<Bytes>>,
    /// The chunks of the file that are checked, by bit.
    checked: AtomicU32,
}

impl Entry {
    /// Block `bytes`, waiting to be written as the file of `generation`.
    fn writing(generation: u64, bytes: Bytes) -> Self {
        Self(Arc::new(EntryState {
            generation,
            size: bytes.len() as u32,
            writing: Mutex::new(Some(bytes)),
            checked: AtomicU32::new(u32::MAX),
        }))
    }

    /// A block in its file of `generation`, of `size` bytes, which an earlier process wrote.
    fn inherited(generation: u64, size: u32) -> Self {
        Self(Arc::new(EntryState {
            generation,
            size,
            writing: Mutex::new(None),
            checked: AtomicU32::new(0),
        }))
    }

    /// A block in its file of `generation`, of `size` bytes, which this process wrote.
    fn written(generation: u64, size: u32) -> Self {
        Self(Arc::new(EntryState {
            generation,
            size,
            writing: Mutex::new(None),
            checked: AtomicU32::new(u32::MAX),
        }))
    }

    fn generation(&self) -> u64 {
        self.0.generation
    }

    /// The file of block `id` that this entry is, or will be once written.
    fn file(&self, id: u128) -> BlockFile {
        BlockFile {
            id,
            generation: self.0.generation,
            size: self.0.size,
            checked: self.0.checked.load(Ordering::Relaxed),
        }
    }

    /// The block's bytes while it waits to be written.
    fn bytes(&self) -> Option<Bytes> {
        lock(&self.0.writing).clone()
    }

    fn is_written(&self) -> bool {
        lock(&self.0.writing).is_none()
    }

    /// The disk space of the block's file.
    fn weight(&self) -> u32 {
        (file_len(u64::from(self.0.size)) as u32).next_multiple_of(FS_BLOCK_SIZE)
    }
}

/// The weight of an entry in the index: the disk space of its file.
#[derive(Clone)]
struct DiskSpace;

impl Weighter<u128, Entry> for DiskSpace {
    fn weight(&self, _: &u128, entry: &Entry) -> u64 {
        u64::from(entry.weight())
    }
}

/// Queues the files of the written blocks that the index evicts to be deleted.
#[derive(Clone)]
struct Evictions(Arc<Mutex<Vec<BlockFile>>>);

impl Lifecycle<u128, Entry> for Evictions {
    type RequestState = ();

    fn begin_request(&self) {}

    fn on_evict(&self, (): &mut (), id: u128, entry: Entry) {
        // A write that ends meanwhile deletes its file itself (see `QueuedWrite::run`).
        if entry.is_written() {
            lock(&self.0).push(entry.file(id));
        }
    }
}

/// The blocks in their files and those waiting to be written, evicted by quick_cache's
/// CLOCK-PRO, which resists scans as an SLRU does: once its hot blocks fill [`HOT_SHARE`] of the
/// capacity, a new block is cold, and becomes hot only if it is read again before it is evicted,
/// or comes back soon after; a scan larger than the cache evicts its own blocks then, and not
/// those that reads come back to. A read marks its block in place, and evictions happen as
/// blocks are added.
type Index = Cache<u128, Entry, DiskSpace, std::hash::RandomState, Evictions>;

/// Blocks and object metadata in files named by their keys, up to a capacity in bytes of disk
/// space; evicting one deletes its file.
pub(super) struct BlockFiles {
    /// The directories of the files, one on each disk, with the share of the blocks that each
    /// holds: a block's file is in the one that rendezvous hashing of its key, weighted by the
    /// shares, chooses (see [`Self::dir_of`]).
    dirs: Vec<(PathBuf, f64)>,
    /// The seed of each directory's draws in [`Self::dir_of`], from its path, so that listing
    /// the directories in another order moves no block.
    seeds: Vec<u64>,
    /// The blocks of data.
    index: Index,
    /// The slices of footers, page indexes, Bloom filters and other small reads, and the
    /// objects' metadata, in a share of the disk space of their own, as Doris keeps indexes in a
    /// queue of their own and RocksDB index and filter blocks in a pool of their own: the keys
    /// with [`METADATA_BIT`].
    metadata: Index,
    /// Runs reads, writes and deletions of files.
    runtime: Handle,
    /// Block files open for reads.
    open: OpenFiles,
    /// The files of entries that left the index, which writes delete.
    deletions: Arc<Mutex<Vec<BlockFile>>>,
    /// Generations below this boundary were recovered from an earlier process.
    pub(super) first_local_generation: u64,
    next_generation: AtomicU64,
    /// The disk space of the blocks waiting to be written, its bound now, and what that may be.
    queued: AtomicU64,
    queue_bound: AtomicU64,
    queue_size: QueueSize,
    /// When a failure of the disk was last logged.
    logged: Mutex<Option<Instant>>,
    /// Whether the file system reads what the page cache holds without waiting for reads from
    /// the disk, as it does until it fails such a read as unsupported.
    #[cfg(target_os = "linux")]
    reads_without_waiting: AtomicBool,
    read_bytes: AtomicU64,
    /// The bytes of `read_bytes` read on blocking threads.
    blocking_read_bytes: AtomicU64,
    memory_samples: AtomicU64,
    memory_bytes: AtomicU64,
    memory_nanos: AtomicU64,
    disk_reads: AtomicU64,
    disk_nanos: AtomicU64,

    write_bytes: AtomicU64,
    dropped_bytes: AtomicU64,
    /// The bytes of prefetched blocks kept for their first read, by key, with the address of the
    /// prefetch scope that keeps them; how many there are; and the bytes of those whose blocks
    /// have left the queue of writes, which count toward the room of prefetches as the queue
    /// counts the others.
    held: Mutex<HashMap<u128, Held>>,
    held_count: AtomicUsize,
    held_bytes: AtomicU64,
    writers: Writers,
}

/// The bytes of blocks that may wait to be written.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct QueueSize {
    /// What always may.
    pub(super) kept: u64,
    /// What may while queries leave the memory for it: see [`BlockFiles::resize_queue`].
    pub(super) most: u64,
}

impl QueueSize {
    /// `bytes`, whatever memory queries need.
    pub(super) fn fixed(bytes: u64) -> Self {
        Self {
            kept: bytes,
            most: bytes,
        }
    }
}

/// The writes of blocks, which run in the order they are queued: on threads of their own, as
/// ClickHouse's background download threads and Foyer's flushers write, or on the runtime's
/// blocking threads.
struct Writers {
    waiting: Arc<WaitingWrites>,
    threads: bool,
}

/// The writes that no writer has taken yet.
#[derive(Default)]
struct WaitingWrites {
    state: Mutex<Waiting>,
    /// Told of each write that arrives, and of the end.
    arrived: Condvar,
}

#[derive(Default)]
struct Waiting {
    /// Oldest first.
    writes: VecDeque<(QueuedWrite, Bytes)>,
    /// The disk space of the blocks of data among them.
    data: u64,
    ended: bool,
}

impl Waiting {
    fn pop(&mut self) -> Option<(QueuedWrite, Bytes)> {
        let next = self.writes.pop_front()?;
        self.data -= next.0.data_weight();
        Some(next)
    }
}

impl WaitingWrites {
    fn push(&self, write: QueuedWrite, bytes: Bytes) {
        let mut state = lock(&self.state);
        state.data += write.data_weight();
        state.writes.push_back((write, bytes));
        drop(state);
        self.arrived.notify_one();
    }

    /// The next write, waiting for one; none once there will be no more.
    fn next(&self) -> Option<(QueuedWrite, Bytes)> {
        let mut state = lock(&self.state);
        loop {
            if let Some(next) = state.pop() {
                return Some(next);
            }
            if state.ended {
                return None;
            }
            state = (self.arrived.wait(state)).unwrap_or_else(std::sync::PoisonError::into_inner);
        }
    }

    /// The disk space of the blocks of data that wait.
    fn data(&self) -> u64 {
        lock(&self.state).data
    }

    /// Takes the newest blocks of data out until those that wait take at most `bound`: they would
    /// wait the longest, and a full queue would not have admitted them. Metadata stays: it is
    /// small, and every scan of its file reads it.
    fn give_up(&self, bound: u64) -> Vec<(QueuedWrite, Bytes)> {
        let mut state = lock(&self.state);
        let mut given_up = vec![];
        let mut at = state.writes.len();
        while state.data > bound && at > 0 {
            at -= 1;
            let weight = state.writes[at].0.data_weight();
            if weight > 0
                && let Some(write) = state.writes.remove(at)
            {
                state.data -= weight;
                given_up.push(write);
            }
        }
        given_up
    }
}

/// A turn on the runtime's blocking threads for the next write. A runtime that shuts down drops the
/// turns that have not run, and the write each was for with it.
struct WriteTurn(Option<Arc<WaitingWrites>>);

impl WriteTurn {
    fn next(waiting: &WaitingWrites) -> Option<(QueuedWrite, Bytes)> {
        lock(&waiting.state).pop()
    }

    fn run(mut self) {
        if let Some((write, bytes)) = self.0.take().and_then(|waiting| Self::next(&waiting)) {
            write.run(&bytes);
        }
    }
}

impl Drop for WriteTurn {
    fn drop(&mut self) {
        drop(self.0.take().and_then(|waiting| Self::next(&waiting)));
    }
}

impl Writers {
    /// `count` threads that write the blocks sent to them, or none to write them on the
    /// runtime's blocking threads. The threads end once nothing can send them more.
    fn start(count: usize) -> io::Result<Self> {
        let writers = Self {
            waiting: Arc::default(),
            threads: count > 0,
        };
        for index in 0..count {
            let waiting = Arc::clone(&writers.waiting);
            std::thread::Builder::new()
                .name(format!("lakeserve-block-writer-{index}"))
                .spawn(move || {
                    while let Some((write, bytes)) = waiting.next() {
                        write.run(&bytes);
                    }
                })?;
        }
        Ok(writers)
    }
}

impl Drop for Writers {
    fn drop(&mut self) {
        lock(&self.waiting.state).ended = true;
        self.waiting.arrived.notify_all();
    }
}

/// A prefetched block's bytes, kept for its first read by a prefetch scope.
struct Held {
    tier: super::Tier,
    bytes: Bytes,
    scope: usize,
    /// Whether `bytes` count toward the bytes kept: once the block has left the queue of
    /// writes, so that each block counts once toward the room of prefetches.
    counted: bool,
}

impl Drop for Held {
    /// Prefetches fetch for no query, so the query whose scan drops the bytes kept, or whose
    /// read evicts them, is not credited with memory it never counted.
    fn drop(&mut self) {
        let bytes = std::mem::take(&mut self.bytes);
        lakeserve_memory::detached(|| drop(bytes));
    }
}

impl BlockFiles {
    /// The files in `dir`, with those that an earlier process of the same [`layout`] left there,
    /// taking the disk space and keeping the files open that `config` allows a process that may
    /// have up to `open_file_limit` files open. Writes run on the threads of `config`, and the
    /// rest of the file I/O on `runtime`'s blocking threads.
    pub(super) fn open(
        disks: Vec<(PathBuf, u64)>,
        config: &BlockCacheDiskConfig,
        queue_size: QueueSize,
        open_file_limit: Option<u64>,
        runtime: Handle,
    ) -> io::Result<Self> {
        let capacity = disks.iter().map(|(_, size)| size).sum::<u64>();
        let writers = Writers::start(config.writer_threads)?;
        let open_files = config.files_kept_open(open_file_limit);
        for (dir, _) in &disks {
            fs::create_dir_all(dir)?;
            keep_layout(dir)
                .map_err(|e| io::Error::new(e.kind(), format!("{}: {e}", dir.display())))?;
        }
        let dirs: Vec<(PathBuf, f64)> = disks
            .into_iter()
            .map(|(dir, size)| (dir, size as f64 / capacity.max(1) as f64))
            .collect();
        let seeds = dirs
            .iter()
            .map(|(dir, _)| twox_hash::XxHash3_64::oneshot(dir.as_os_str().as_encoded_bytes()))
            .collect();
        let deletions = Arc::new(Mutex::new(vec![]));
        let index = |capacity: u64, unit: u64| -> io::Result<Index> {
            let options = OptionsBuilder::new()
                .estimated_items_capacity((capacity / unit).clamp(1, MAX_ESTIMATED_ITEMS) as usize)
                .weight_capacity(capacity)
                .hot_allocation(HOT_SHARE)
                .build()
                .map_err(io::Error::other)?;
            Ok(Cache::with_options(
                options,
                DiskSpace,
                std::hash::RandomState::default(),
                Evictions(Arc::clone(&deletions)),
            ))
        };
        let metadata = (capacity as f64 * config.index_share) as u64;
        let mut files = Self {
            dirs,
            seeds,
            index: index(capacity - metadata, BLOCK_SIZE)?,
            metadata: index(metadata, SLICE_SIZE)?,
            open: OpenFiles::new(open_files, runtime.clone()),
            runtime,
            deletions,
            first_local_generation: 0,
            next_generation: AtomicU64::new(0),
            queued: AtomicU64::new(0),
            queue_bound: AtomicU64::new(queue_size.most),
            queue_size,
            logged: Mutex::new(None),
            #[cfg(target_os = "linux")]
            reads_without_waiting: AtomicBool::new(true),
            read_bytes: AtomicU64::new(0),
            blocking_read_bytes: AtomicU64::new(0),
            memory_samples: AtomicU64::new(0),
            memory_bytes: AtomicU64::new(0),
            memory_nanos: AtomicU64::new(0),
            disk_reads: AtomicU64::new(0),
            disk_nanos: AtomicU64::new(0),

            write_bytes: AtomicU64::new(0),
            dropped_bytes: AtomicU64::new(0),
            held: Mutex::default(),
            held_count: AtomicUsize::new(0),
            held_bytes: AtomicU64::new(0),
            writers,
        };
        // A file system that may wait to open a file whose path the kernel resolved, as FUSE and
        // NFS may ask their servers, has its files opened on blocking threads.
        #[cfg(target_os = "linux")]
        if !files
            .dirs
            .iter()
            .all(|(dir, _)| super::open::opens_without_waiting(dir))
        {
            files.open.open_on_blocking_threads();
        }
        files.recover()?;
        files.first_local_generation = files.next_generation.load(Ordering::Relaxed);
        Ok(files)
    }

    /// Indexes the newest file of each block that an earlier process wrote, and deletes its
    /// older and unfinished files, reading the subdirectories on several threads, as ClickHouse
    /// loads its file cache: names tell all that recovery needs, so it opens and stats no file.
    /// Blocks are indexed in no particular order. Entries that are not such files, or vanish
    /// meanwhile, are left alone.
    #[expect(
        clippy::disallowed_methods,
        reason = "the cache recovers on the cores of this process"
    )]
    fn recover(&self) -> io::Result<()> {
        let subdirs = 1_usize << (4 * PREFIX_DIGITS);
        let units = subdirs * self.dirs.len();
        let (next, newest) = (AtomicUsize::new(0), AtomicU64::new(0));
        let threads = std::thread::available_parallelism()
            .map_or(1, std::num::NonZeroUsize::get)
            .min(RECOVERY_THREADS);
        std::thread::scope(|scope| {
            let workers = (0..threads)
                .map(|_| {
                    scope.spawn(|| -> io::Result<()> {
                        loop {
                            let at = next.fetch_add(1, Ordering::Relaxed);
                            if at >= units {
                                return Ok(());
                            }
                            let (disk, at) = (at / subdirs, at % subdirs);
                            for file in self.recover_in(disk, &format!("{at:0PREFIX_DIGITS$x}"))? {
                                newest.fetch_max(file.generation + 1, Ordering::Relaxed);
                                let entry = Entry::inherited(file.generation, file.size);
                                self.index_of(file.id).insert(file.id, entry);
                            }
                        }
                    })
                })
                .collect::<Vec<_>>();
            workers.into_iter().try_for_each(|worker| {
                worker
                    .join()
                    .map_err(|_| io::Error::other("a recovery thread panicked"))?
            })
        })?;
        self.next_generation
            .store(newest.load(Ordering::Relaxed), Ordering::Relaxed);
        self.delete_removed();
        Ok(())
    }

    /// The newest file of each block in subdirectory `prefix` of directory `disk`, if there is
    /// one, deleting older and unfinished files, and those of blocks that another directory
    /// holds now, as when disks were added or resized.
    fn recover_in(&self, disk: usize, prefix: &str) -> io::Result<Vec<BlockFile>> {
        let dir = &self.dirs[disk].0;
        let entries = match fs::read_dir(dir.join(prefix)) {
            Ok(entries) => entries,
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(vec![]),
            Err(e) => return Err(e),
        };
        let mut found = HashMap::new();
        for entry in entries.flatten() {
            // From the directory entry, without a stat on file systems that record the type.
            if !entry.file_type().is_ok_and(|kind| kind.is_file()) {
                continue;
            }
            let name = entry.file_name();
            let Some(name) = name.to_str() else {
                continue;
            };
            if name.starts_with(TEMP_PREFIX) {
                let _ = fs::remove_file(entry.path());
                continue;
            }
            let Some(file) = BlockFile::parse(name).filter(|_| name.starts_with(prefix)) else {
                continue;
            };
            if self.dir_of(file.id) != dir.as_path() {
                let _ = fs::remove_file(entry.path());
                continue;
            }
            match found.entry(file.id) {
                hash_map::Entry::Vacant(vacant) => {
                    vacant.insert(file);
                }
                hash_map::Entry::Occupied(mut occupied) => {
                    let known = *occupied.get();
                    let (older, newer) = match known.generation < file.generation {
                        true => (known, file),
                        false => (file, known),
                    };
                    let _ = fs::remove_file(older.path(dir));
                    occupied.insert(newer);
                }
            }
        }
        Ok(found.into_values().collect())
    }

    /// Block `id` for a read: the bytes a prefetch kept of it for its first read, else its bytes
    /// while it is written, else its file. With `counts`, the read counts as a use of it for
    /// eviction, unless it takes kept bytes: a prefetch and the read it fetched for are one use.
    pub(super) fn get(&self, id: u128, counts: bool) -> Option<Block> {
        if let Some((bytes, tier)) = self.take_held(id) {
            return Some(Block::Fetched(bytes, tier));
        }
        let entry = if counts {
            self.index_of(id).get(&id)
        } else {
            self.index_of(id).peek(&id)
        }?;
        Some(match entry.bytes() {
            Some(bytes) => Block::Fetched(bytes, super::Tier::Memory),
            None => Block::File(entry.file(id)),
        })
    }

    /// Block `id` as [`Self::get`] finds it, leaving the bytes kept of it for a read, and
    /// without counting as a use of it.
    pub(super) fn peek(&self, id: u128) -> Option<Block> {
        self.index_of(id)
            .peek(&id)
            .map(|entry| match entry.bytes() {
                Some(bytes) => Block::Fetched(bytes, super::Tier::Memory),
                None => Block::File(entry.file(id)),
            })
    }

    /// Keeps `bytes` of prefetched block `id` for its first read, for the prefetch scope at
    /// address `scope`, unless bytes are kept of it already; then whether it keeps them.
    pub(super) fn hold(&self, id: u128, bytes: Bytes, tier: super::Tier, scope: usize) -> bool {
        let mut held = lock(&self.held);
        let hash_map::Entry::Vacant(vacant) = held.entry(id) else {
            return false;
        };
        // A block waiting to be written counts toward the queue of writes until it leaves it;
        // its write counts the kept bytes then (see `count_held`).
        let waiting = (self.index_of(id).peek(&id)).is_some_and(|entry| !entry.is_written());
        if !waiting {
            self.held_bytes
                .fetch_add(bytes.len() as u64, Ordering::Relaxed);
        }
        vacant.insert(Held {
            tier,
            bytes,
            scope,
            counted: !waiting,
        });
        self.held_count.fetch_add(1, Ordering::Relaxed);
        true
    }

    /// Counts the bytes kept of block `id`, whose write leaves the queue, toward the bytes kept.
    /// Under the lock that [`Self::hold`] takes too, so that the bytes of a block whose write
    /// leaves the queue while they are kept count once.
    fn count_held(&self, id: u128) {
        if let Some(kept) = lock(&self.held).get_mut(&id)
            && !kept.counted
        {
            kept.counted = true;
            self.held_bytes
                .fetch_add(kept.bytes.len() as u64, Ordering::Relaxed);
        }
    }

    /// Drops the bytes kept of the blocks of `ids` for the prefetch scope at address `scope`.
    pub(super) fn release(&self, ids: &[u128], scope: usize) {
        let mut held = lock(&self.held);
        for id in ids {
            if held.get(id).is_some_and(|kept| kept.scope == scope)
                && let Some(kept) = held.remove(id)
            {
                self.uncount(&kept);
            }
        }
    }

    /// The bytes kept of block `id` for its first read, which this read is.
    fn take_held(&self, id: u128) -> Option<(Bytes, super::Tier)> {
        if self.held_count.load(Ordering::Relaxed) == 0 {
            return None;
        }
        let mut kept = lock(&self.held).remove(&id)?;
        self.uncount(&kept);
        Some((std::mem::take(&mut kept.bytes), kept.tier))
    }

    /// Takes `kept`, which left the bytes kept, off their count.
    fn uncount(&self, kept: &Held) {
        self.held_count.fetch_sub(1, Ordering::Relaxed);
        if kept.counted {
            self.held_bytes
                .fetch_sub(kept.bytes.len() as u64, Ordering::Relaxed);
        }
    }

    /// The disk space that the cached blocks and object metadata take.
    pub(super) fn disk_bytes(&self) -> u64 {
        self.index.weight().saturating_add(self.metadata.weight())
    }

    /// The bytes of fetched blocks that may ever wait to be written, and those that always may.
    pub(super) fn queue_size(&self) -> QueueSize {
        self.queue_size
    }

    /// The bytes of fetched blocks that may wait to be written now.
    pub(super) fn queue_bound(&self) -> u64 {
        self.queue_bound.load(Ordering::Relaxed)
    }

    /// The bytes of the blocks of data waiting to be written that no writer has taken.
    pub(super) fn waiting_bytes(&self) -> u64 {
        self.writers.waiting.data()
    }

    /// Lets blocks of `bound` bytes wait to be written, within the queue's size, and gives up the
    /// writes of the newest beyond it, whose blocks a later read fetches again. Returns the bytes
    /// given up; reads that have them already keep them until they are done.
    pub(super) fn resize_queue(&self, bound: u64) -> u64 {
        let bound = bound.clamp(self.queue_size.kept, self.queue_size.most);
        self.queue_bound.store(bound, Ordering::Relaxed);
        // Dropped outside the lock of the queue, and for no query: the blocks were fetched for none.
        let given_up = self.writers.waiting.give_up(bound);
        let weight = given_up.iter().map(|(write, _)| write.weight).sum();
        let bytes = given_up.iter().map(|(_, bytes)| bytes.len() as u64).sum();
        self.dropped_bytes.fetch_add(bytes, Ordering::Relaxed);
        lakeserve_memory::detached(|| drop(given_up));
        weight
    }

    /// The bytes of prefetched blocks kept for their first read.
    pub(super) fn held_bytes(&self) -> u64 {
        self.held_bytes.load(Ordering::Relaxed)
    }

    /// The index that holds the entry of key `id`.
    fn index_of(&self, id: u128) -> &Index {
        match id & METADATA_BIT {
            0 => &self.index,
            _ => &self.metadata,
        }
    }

    /// Whether block `id` is cached, without counting as a use of it.
    pub(super) fn contains(&self, id: u128) -> bool {
        self.index_of(id).contains_key(&id)
    }

    /// Removes block `id` and the bytes kept of it, and deletes its file.
    pub(super) fn remove(&self, id: u128) {
        if let Some(kept) = lock(&self.held).remove(&id) {
            self.uncount(&kept);
        }
        self.remove_if(id, |_| true);
    }

    /// Removes the units of `ids`, as [`Self::remove`] does each, and deletes their files on a
    /// blocking thread rather than with the next write.
    pub(super) fn remove_all(self: &Arc<Self>, ids: impl IntoIterator<Item = u128>) {
        for id in ids {
            self.remove(id);
        }
        let files = Arc::clone(self);
        drop(self.runtime.spawn_blocking(move || files.delete_removed()));
    }

    /// Forgets the file of `generation` of block `id`, which could not be read, unless the
    /// block was written again since.
    pub(super) fn forget(&self, id: u128, generation: u64) {
        self.remove_if(id, |entry| entry.generation() == generation);
    }

    /// Removes block `id` from the index if its entry is as `observed`, and deletes its file.
    fn remove_if(&self, id: u128, observed: impl FnOnce(&Entry) -> bool) {
        if let Some((_, entry)) = self.index_of(id).remove_if(&id, observed)
            && entry.is_written()
        {
            lock(&self.deletions).push(entry.file(id));
        }
    }

    /// The bytes of `read`, reading the rest of it: what memory and the page cache hold on this
    /// thread, and the rest on a blocking thread.
    pub(super) async fn read(self: &Arc<Self>, mut read: PiecesRead) -> Result<Bytes, ReadError> {
        loop {
            match self
                .start_read(read)
                .map_err(|BeyondEnd| ReadError::Short)?
            {
                Reading::Read(bytes) => return Ok(bytes),
                Reading::Waiting(waiting) => read = self.read_rest(waiting).await?,
            }
        }
    }

    /// Reads the rest of `read` into its buffer as far as memory and the page cache hold it,
    /// without waiting for the disk to open files or read them; a miss may still start such a
    /// read, and take memory of the page cache for it, on this thread.
    pub(super) fn start_read(&self, mut read: PiecesRead) -> Result<Reading, BeyondEnd> {
        // Sample the hot path without a shared counter or a clock read on every hit.
        // A file satisfied by the OS page cache is also a memory read.
        thread_local! { static HITS: std::cell::Cell<u8> = const { std::cell::Cell::new(0) }; }
        let sample = HITS
            .with(|n| {
                let next = n.get().wrapping_add(1);
                n.set(next);
                next % 64 == 0
            })
            .then(Instant::now);
        if !read.copy_fetched() {
            return Err(BeyondEnd);
        }
        self.read_held(&mut read);
        Ok(match read.finish() {
            Ok(bytes) => {
                if let Some(start) = sample {
                    self.memory_nanos
                        .fetch_add(start.elapsed().as_nanos() as u64, Ordering::Relaxed);
                    self.memory_bytes
                        .fetch_add(bytes.len() as u64, Ordering::Relaxed);
                    self.memory_samples.fetch_add(1, Ordering::Relaxed);
                }
                Reading::Read(bytes)
            }
            Err(read) => Reading::Waiting(read),
        })
    }

    /// Reads what the page cache holds of the files of `read`: of those open, and of those that
    /// the kernel opens without waiting, up to [`MAX_OPENS_WITHOUT_WAITING`] of them, whose
    /// pieces a blocking thread reads otherwise. Chunks of a found block that are not checked are
    /// checked here if the page cache holds them whole, with their checksums: it may hold what the
    /// kernel read ahead of a file that a crash of the machine left torn.
    #[cfg(target_os = "linux")]
    fn read_held(&self, read: &mut PiecesRead) {
        let mut opens = 0;
        for at in 0..read.len() {
            let Block::File(file) = *read.block(at) else {
                continue;
            };
            if read.is_read(at) {
                continue;
            }
            if !self.reads_without_waiting.load(Ordering::Relaxed) {
                return;
            }
            let open = match self.open.get(file.id, file.generation) {
                Some(open) => open,
                None if opens < MAX_OPENS_WITHOUT_WAITING => {
                    opens += 1;
                    let path = file.path(self.dir_of(file.id));
                    match self
                        .open
                        .get_or_open_without_waiting(file.id, file.generation, &path)
                    {
                        Some(open) => open,
                        None => continue,
                    }
                }
                None => continue,
            };
            let (bytes, supported) = if file.is_checked(&read.rest_of(at)) {
                read.read_held(at, open.file())
            } else {
                // A chunk that fails its check is left to the read that waits, which loses it.
                let fill = super::pread::read_held_vectored;
                match self.read_checking(read, at, file, open.file(), fill) {
                    Ok(bytes) => (bytes, true),
                    Err(e) => (0, e.kind() != ErrorKind::Unsupported),
                }
            };
            self.read_bytes.fetch_add(bytes as u64, Ordering::Relaxed);
            if !supported {
                self.reads_without_waiting.store(false, Ordering::Relaxed);
            }
        }
    }

    /// Reads nothing: without `RWF_NOWAIT`, files are read on blocking threads.
    #[cfg(not(target_os = "linux"))]
    fn read_held(&self, _: &mut PiecesRead) {}

    /// Asks the page cache, on a blocking thread, to read the pieces of block files in `pieces`
    /// (by file and range) that it does not hold; then the bytes asked for. Where files cannot be
    /// read without waiting, which tells what the page cache holds, it asks for nothing.
    #[cfg(target_os = "linux")]
    pub(super) fn advise(self: &Arc<Self>, pieces: Vec<(BlockFile, Range<usize>)>) -> u64 {
        use super::pread::{Held, holds};
        let mut opens = 0;
        let cold = pieces
            .into_iter()
            .filter(|(file, range)| {
                if !self.reads_without_waiting.load(Ordering::Relaxed) {
                    return false;
                }
                // A file that is neither open nor opened without waiting has not been read lately.
                let open = self.open.get(file.id, file.generation).or_else(|| {
                    (opens < MAX_OPENS_WITHOUT_WAITING).then_some(())?;
                    opens += 1;
                    let path = file.path(self.dir_of(file.id));
                    self.open
                        .get_or_open_without_waiting(file.id, file.generation, &path)
                });
                let Some(file) = open else {
                    return true;
                };
                match holds(file.file(), range) {
                    Held::Read(_) => false,
                    Held::Nothing => true,
                    Held::Unsupported => {
                        self.reads_without_waiting.store(false, Ordering::Relaxed);
                        false
                    }
                }
            })
            .collect::<Vec<_>>();
        if cold.is_empty() {
            return 0;
        }
        let bytes = cold.iter().map(|(_, range)| range.len() as u64).sum();
        let files = Arc::clone(self);
        drop(self.runtime.spawn_blocking(move || {
            for (file, range) in cold {
                let path = file.path(files.dir_of(file.id));
                // A block evicted since is not read; others are, if the advice fails.
                if let Ok(file) = files.open.get_or_open(file.id, file.generation, &path) {
                    let advised = rustix::fs::fadvise(
                        file.file(),
                        range.start as u64,
                        std::num::NonZeroU64::new(range.len() as u64),
                        rustix::fs::Advice::WillNeed,
                    );
                    if let Err(e) = advised {
                        log::debug!("cannot advise reading {}: {e}", path.display());
                    }
                }
            }
        }));
        bytes
    }

    /// Reads the rest of the pieces of files in `read` on a blocking thread, opening the files
    /// that are not open.
    async fn read_rest(self: &Arc<Self>, mut read: PiecesRead) -> Result<PiecesRead, ReadError> {
        let files = Arc::clone(self);
        let finish = move || {
            for at in 0..read.len() {
                let Block::File(file) = *read.block(at) else {
                    continue;
                };
                if read.is_read(at) {
                    continue;
                }
                let path = file.path(files.dir_of(file.id));
                let bytes = (files.open.get_or_open(file.id, file.generation, &path))
                    .and_then(|open| files.read_waiting(&mut read, at, file, open.file()));
                match bytes {
                    Ok(bytes) => {
                        files.read_bytes.fetch_add(bytes as u64, Ordering::Relaxed);
                        files
                            .blocking_read_bytes
                            .fetch_add(bytes as u64, Ordering::Relaxed);
                    }
                    Err(e) => return Err(files.fail(read, at, e)),
                }
            }
            Ok(read)
        };
        let start = Instant::now();
        let read = self
            .runtime
            .spawn_blocking(finish)
            .await
            .map_err(|e| ReadError::Failed(io::Error::other(e)))??;
        self.disk_nanos
            .fetch_add(start.elapsed().as_nanos() as u64, Ordering::Relaxed);
        self.disk_reads.fetch_add(1, Ordering::Relaxed);
        Ok(read)
    }

    pub(super) fn read_stats(&self, stats: &mut super::PeerReadStats) {
        stats.memory_samples = self.memory_samples.load(Ordering::Relaxed);
        stats.memory_bytes = self.memory_bytes.load(Ordering::Relaxed).saturating_mul(64);
        stats.memory_nanos = self.memory_nanos.load(Ordering::Relaxed).saturating_mul(64);
        stats.disk_reads = self.disk_reads.load(Ordering::Relaxed);
        stats.disk_bytes = self.blocking_read_bytes();
        stats.disk_nanos = self.disk_nanos.load(Ordering::Relaxed);
    }

    /// Reads the rest of piece `at` of `read` from `open`, the file of its block `file`, waiting
    /// for the disk; then the bytes read from it.
    fn read_waiting(
        &self,
        read: &mut PiecesRead,
        at: usize,
        file: BlockFile,
        open: &fs::File,
    ) -> io::Result<usize> {
        if file.is_checked(&read.rest_of(at)) {
            return read.read_waiting(at, open);
        }
        self.read_checking(read, at, file, open, read_waiting_vectored)
    }

    /// Reads the rest of piece `at` of `read` from `open`, the file of its block `file`, with
    /// `fill`, and checks the chunks of it that are not checked, as StarRocks and Foyer check what
    /// they read from their disk caches; then the bytes read from it. The chunks are checked once.
    fn read_checking(
        &self,
        read: &mut PiecesRead,
        at: usize,
        file: BlockFile,
        open: &fs::File,
        fill: Fill,
    ) -> io::Result<usize> {
        let rest = read.rest_of(at);
        let bytes = file.read_checked(read, at, &rest, open, fill)?;
        if let Some(entry) = self.index_of(file.id).peek(&file.id)
            && entry.generation() == file.generation
        {
            let chunks = BlockFile::chunks(&rest);
            entry.0.checked.fetch_or(chunks, Ordering::Relaxed);
        }
        Ok(bytes)
    }

    /// Fails `read`, which could not read the file of its piece `at`: the block is lost if its
    /// file is gone, short, not the block written or unreadable, and the read fails otherwise.
    fn fail(&self, read: PiecesRead, at: usize, e: io::Error) -> ReadError {
        match e.kind() {
            ErrorKind::NotFound | ErrorKind::UnexpectedEof | ErrorKind::InvalidData => {
                ReadError::Lost { read, at }
            }
            _ if e.raw_os_error() == Some(libc::EIO) => {
                let dir = match read.block(at) {
                    Block::File(file) => self.dir_of(file.id),
                    Block::Fetched(..) => &self.dirs[0].0,
                };
                self.report(dir, "cannot read a cached block", &e);
                ReadError::Lost { read, at }
            }
            _ => ReadError::Failed(e),
        }
    }

    /// The contents of `block`, or `None` if its file cannot be read or is not the block
    /// written. A file that the kernel opens and the page cache holds whole is read on this
    /// thread, and others on a blocking thread.
    pub(super) async fn read_whole(&self, block: Block) -> Option<Bytes> {
        match block {
            Block::Fetched(bytes, _) => Some(bytes),
            Block::File(file) => {
                let path = file.path(self.dir_of(file.id));
                let len = file_len(u64::from(file.size)) as usize;
                let mut bytes = match self.read_whole_held(&path, len) {
                    Some(bytes) => bytes,
                    None => {
                        self.open.opened_blocking();
                        let read = self.runtime.spawn_blocking(move || fs::read(path)).await;
                        read.ok()?.ok()?
                    }
                };
                let size = file.size as usize;
                (bytes.len() as u64 == file_len(size as u64)
                    && trailer(&bytes[..size]) == bytes[size..])
                    .then_some(())?;
                bytes.truncate(size);
                Some(Bytes::from(bytes))
            }
        }
    }

    /// The `len` bytes of the file at `path`, if the kernel opens it without waiting and the page
    /// cache holds them all; it then reads them on this thread. The file closes here unless it was
    /// unlinked, when closing it may free its disk space, which a blocking thread then does.
    #[cfg(target_os = "linux")]
    fn read_whole_held(&self, path: &Path, len: usize) -> Option<Vec<u8>> {
        use std::os::unix::fs::MetadataExt;
        if !self.reads_without_waiting.load(Ordering::Relaxed) {
            return None;
        }
        let file = self.open.open_without_waiting(path)?;
        let mut bytes = Vec::with_capacity(len);
        let mut read = 0;
        let held = loop {
            if read == len {
                break true;
            }
            match super::pread::read_held(
                &file,
                &mut bytes.spare_capacity_mut()[read..len],
                read as u64,
            ) {
                super::pread::Held::Read(n) => read += n,
                super::pread::Held::Nothing => break false,
                super::pread::Held::Unsupported => {
                    self.reads_without_waiting.store(false, Ordering::Relaxed);
                    break false;
                }
            }
        };
        let stat = file.metadata().ok();
        if stat.as_ref().is_some_and(|stat| stat.nlink() > 0) {
            drop(file);
        } else {
            drop(self.runtime.spawn_blocking(move || drop(file)));
        }
        // A file of another length is not the one written, which a read that waits finds out.
        let whole = stat.is_some_and(|stat| stat.len() == len as u64);
        (held && whole).then(|| {
            // SAFETY: the reads initialised all `len` bytes.
            unsafe { bytes.set_len(len) };
            bytes
        })
    }

    /// Reads nothing: without `RWF_NOWAIT`, files are read on blocking threads.
    #[cfg(not(target_os = "linux"))]
    fn read_whole_held(&self, _: &Path, _: usize) -> Option<Vec<u8>> {
        None
    }

    /// Writes `bytes` as a new file of block `id` on a writer, unless the queue of writes is
    /// full; reads take the bytes until the file is written. Returns whether the queue admitted
    /// the write, not whether the writer succeeded.
    pub(super) fn write(self: &Arc<Self>, id: u128, bytes: Bytes) -> bool {
        self.write_opened(id, bytes, true)
    }

    /// Writes the metadata of an object as [`write`](Self::write) writes a block, but leaves its
    /// file closed: reads take metadata whole, by its path.
    pub(super) fn write_meta(self: &Arc<Self>, id: u128, bytes: Bytes) -> bool {
        self.write_opened(id, bytes, false)
    }

    fn write_opened(self: &Arc<Self>, id: u128, bytes: Bytes, open: bool) -> bool {
        let weight = weight(file_len(bytes.len() as u64) as usize);
        match self.reserve(weight, self.queue_bound()) {
            Some(room) => {
                self.queue_write(id, bytes, room, open);
                true
            }
            None => {
                self.dropped_bytes
                    .fetch_add(bytes.len() as u64, Ordering::Relaxed);
                false
            }
        }
    }

    /// Room in the queue of writes for a unit of `size` bytes yet to be fetched, if the queue,
    /// with the bytes kept of prefetched blocks for their first reads, has it while filled to at
    /// most half: what prefetches take never fills the queue, and so never keeps the blocks that
    /// readers wait for from being written.
    pub(super) fn reserve_unit(self: &Arc<Self>, size: u64) -> Option<QueueRoom> {
        let bound = (self.queue_bound() / 2).saturating_sub(self.held_bytes());
        self.reserve(weight(file_len(size) as usize), bound)
    }

    /// Whether bytes of prefetched unit `id` are kept for its first read.
    pub(super) fn is_held(&self, id: u128) -> bool {
        self.held_count.load(Ordering::Relaxed) > 0 && lock(&self.held).contains_key(&id)
    }

    /// `weight` bytes of room in the queue of writes, if it holds at most `bound` bytes then.
    fn reserve(self: &Arc<Self>, weight: u64, bound: u64) -> Option<QueueRoom> {
        if self.queued.fetch_add(weight, Ordering::Relaxed) + weight > bound {
            self.queued.fetch_sub(weight, Ordering::Relaxed);
            return None;
        }
        Some(QueueRoom {
            files: Arc::clone(self),
            weight,
        })
    }

    /// Writes `bytes` as a new file of block `id` on a writer, in `room` of the queue of
    /// writes, which holds them; reads take the bytes until the file is written.
    pub(super) fn write_in(self: &Arc<Self>, id: u128, bytes: Bytes, room: QueueRoom) {
        self.queue_write(id, bytes, room, true);
    }

    /// Files `block`, written elsewhere in the directory's file system, as the file of block
    /// `id`, unless the cache holds the block or fetches it; returns whether it did. Blocking.
    pub(super) fn adopt(&self, id: u128, block: WrittenBlock) -> bool {
        if self.contains(id) {
            return false;
        }
        let generation = self.next_generation.fetch_add(1, Ordering::Relaxed);
        let entry = Entry::written(generation, block.size);
        let file = entry.file(id);
        let dir = self.dir_of(id);
        let path = file.path(dir);
        let parent = path.parent().unwrap_or(dir);
        if let Err(e) = fs::create_dir(parent)
            && e.kind() != ErrorKind::AlreadyExists
        {
            self.report(dir, "cannot file a written block", &e);
            return false;
        }
        if let Err(e) = block.file.persist(&path) {
            // Staged on another disk than the one that holds the block: copied there.
            let filed = match e.error.kind() {
                ErrorKind::CrossesDevices => copy_into(e.file.path(), parent, &path),
                _ => Err(e.error),
            };
            if let Err(e) = filed {
                self.report(dir, "cannot file a written block", &e);
                return false;
            }
        }
        // A read that fetched the block meanwhile keeps its own.
        let adopted = match self
            .index_of(id)
            .entry(&id, None, |_, _| EntryAction::Retain(()))
        {
            EntryResult::Vacant(vacant) => {
                let _ = vacant.insert(entry);
                true
            }
            _ => false,
        };
        if adopted {
            self.write_bytes
                .fetch_add(u64::from(block.size), Ordering::Relaxed);
        } else {
            lock(&self.deletions).push(file);
        }
        self.delete_removed();
        adopted
    }

    /// Queues the write of [`write_in`](Self::write_in); the writer opens the file for reads
    /// once it is written if `open`.
    fn queue_write(self: &Arc<Self>, id: u128, bytes: Bytes, mut room: QueueRoom, open: bool) {
        let generation = self.next_generation.fetch_add(1, Ordering::Relaxed);
        let entry = Entry::writing(generation, bytes.clone());
        let weight = u64::from(entry.weight()).min(room.weight);
        // The rest of the room is given back, and the write takes over what it needs.
        self.queued
            .fetch_sub(room.weight - weight, Ordering::Relaxed);
        room.weight = 0;
        // The file of a block written before is deleted.
        let replaced = match self.index_of(id).entry(&id, None, |_, existing| {
            EntryAction::Retain(mem::replace(existing, entry.clone()))
        }) {
            EntryResult::Retained(replaced) => Some(replaced),
            EntryResult::Vacant(vacant) => {
                let _ = vacant.insert(entry.clone());
                None
            }
            EntryResult::Removed(..) | EntryResult::Replaced(..) | EntryResult::Timeout => None,
        };
        if let Some(replaced) = replaced
            && replaced.is_written()
        {
            lock(&self.deletions).push(replaced.file(id));
        }
        let write = QueuedWrite {
            files: Arc::clone(self),
            id,
            entry,
            weight,
            open,
        };
        self.writers.waiting.push(write, bytes);
        if !self.writers.threads {
            let turn = WriteTurn(Some(Arc::clone(&self.writers.waiting)));
            self.runtime.spawn_blocking(move || turn.run());
        }
    }

    /// Writes a temporary file beside `file` and renames it, so that a crash leaves no partial
    /// file. The subdirectory is made the first time a file is written to it.
    fn write_file(&self, file: BlockFile, bytes: &[u8]) -> io::Result<()> {
        let dir = self.dir_of(file.id);
        let path = file.path(dir);
        let parent = path.parent().unwrap_or(dir);
        let temporary = || {
            tempfile::Builder::new()
                .prefix(TEMP_PREFIX)
                .tempfile_in(parent)
        };
        let mut temporary = match temporary() {
            // Another writer may make it meanwhile; a directory that is gone is not made again.
            Err(e) if e.kind() == ErrorKind::NotFound => {
                if let Err(e) = fs::create_dir(parent)
                    && e.kind() != ErrorKind::AlreadyExists
                {
                    return Err(e);
                }
                temporary()?
            }
            created => created?,
        };
        temporary.write_all(bytes)?;
        temporary.write_all(&trailer(bytes))?;
        temporary.persist(path)?;
        self.write_bytes
            .fetch_add(bytes.len() as u64, Ordering::Relaxed);
        Ok(())
    }

    /// Deletes the files of the entries that left the index, and then closes them.
    fn delete_removed(&self) {
        let removed = mem::take(&mut *lock(&self.deletions));
        for file in &removed {
            let dir = self.dir_of(file.id);
            if let Err(e) = fs::remove_file(file.path(dir))
                && e.kind() != ErrorKind::NotFound
            {
                self.report(dir, "cannot delete an evicted block", &e);
            }
        }
        self.open.close(removed.iter().map(BlockFile::open_key));
    }

    /// Logs a failure of the disk of `dir`, unless one was logged recently.
    fn report(&self, dir: &Path, what: &str, e: &io::Error) {
        let mut logged = lock(&self.logged);
        if logged.is_none_or(|at| at.elapsed() >= LOG_EVERY) {
            *logged = Some(Instant::now());
            warn!("{what} in {}: {e}", dir.display());
        }
    }

    /// Closes the files kept open for reads, as in a process that has opened none of them.
    #[cfg(test)]
    pub(super) fn close_open_files(&self) {
        self.open.close_all();
    }

    pub(super) fn read_bytes(&self) -> u64 {
        self.read_bytes.load(Ordering::Relaxed)
    }

    pub(super) fn blocking_read_bytes(&self) -> u64 {
        self.blocking_read_bytes.load(Ordering::Relaxed)
    }

    pub(super) fn blocking_opens(&self) -> u64 {
        self.open.blocking_opens()
    }

    /// The bytes of the blocks waiting to be written, and of the room taken for blocks yet to be
    /// fetched.
    #[cfg(test)]
    pub(super) fn queued_bytes(&self) -> u64 {
        self.queued.load(Ordering::Relaxed)
    }

    pub(super) fn write_bytes(&self) -> u64 {
        self.write_bytes.load(Ordering::Relaxed)
    }

    pub(super) fn dropped_bytes(&self) -> u64 {
        self.dropped_bytes.load(Ordering::Relaxed)
    }
}

/// Room in the queue of writes, taken for a block until it is written; dropped, it is given back.
pub(super) struct QueueRoom {
    files: Arc<BlockFiles>,
    weight: u64,
}

impl Drop for QueueRoom {
    fn drop(&mut self) {
        self.files.queued.fetch_sub(self.weight, Ordering::Relaxed);
    }
}

/// The disk space of a file of `len` bytes.
fn weight(len: usize) -> u64 {
    (len as u64).next_multiple_of(u64::from(FS_BLOCK_SIZE))
}

/// A block waiting to be written. Dropped, written or not, it leaves the queue, and the index
/// unless the block is in its file; the files of entries evicted meanwhile are deleted.
struct QueuedWrite {
    files: Arc<BlockFiles>,
    id: u128,
    entry: Entry,
    weight: u64,
    /// Whether reads take the block from its file, which the writer then opens for them.
    open: bool,
}

impl QueuedWrite {
    /// The disk space of a block of data; none for metadata.
    fn data_weight(&self) -> u64 {
        match self.id & METADATA_BIT {
            0 => self.weight,
            _ => 0,
        }
    }

    fn run(self, bytes: &[u8]) {
        let (files, file) = (&self.files, self.entry.file(self.id));
        // A block evicted while it waited has nothing to write.
        if !self.is_waiting() {
            return;
        }
        if let Err(e) = files.write_file(file, bytes) {
            files.report(files.dir_of(file.id), "cannot write a block", &e);
            return;
        }
        *lock(&self.entry.0.writing) = None;
        // An entry that left the index before it was written left its file to the write.
        if !self.is_in_index() {
            lock(&files.deletions).push(file);
            return;
        }
        // The file is opened for reads here rather than by its first read, which would open it
        // on a blocking thread although the page cache holds what was just written: a query that
        // follows the one that fetched many small slices would otherwise open each of them.
        if self.open {
            let _ =
                files
                    .open
                    .get_or_open(file.id, file.generation, &file.path(files.dir_of(file.id)));
        }
    }

    fn is_waiting(&self) -> bool {
        (self.files.index_of(self.id).peek(&self.id)).is_some_and(|entry| self.waits(&entry))
    }

    fn is_in_index(&self) -> bool {
        (self.files.index_of(self.id).peek(&self.id))
            .is_some_and(|entry| Arc::ptr_eq(&entry.0, &self.entry.0))
    }

    fn waits(&self, entry: &Entry) -> bool {
        Arc::ptr_eq(&entry.0, &self.entry.0) && !entry.is_written()
    }
}

impl Drop for QueuedWrite {
    fn drop(&mut self) {
        self.files.remove_if(self.id, |entry| self.waits(entry));
        // Counted toward the bytes kept before it leaves the queue, so that it counts toward the
        // room of prefetches throughout.
        self.files.count_held(self.id);
        self.files.queued.fetch_sub(self.weight, Ordering::Relaxed);
        self.files.delete_removed();
    }
}

fn is_lower_hex(digits: &str) -> bool {
    digits
        .bytes()
        .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

impl BlockFiles {
    /// The directory that holds the file of block `id`: by rendezvous hashing of its key over
    /// the directories, weighted by their shares, as Doris spreads its file cache over its
    /// paths by key; a directory added or removed moves only the blocks it takes or held.
    pub(super) fn dir_of(&self, id: u128) -> &Path {
        if let [(dir, _)] = self.dirs.as_slice() {
            return dir;
        }
        let mut best = (f64::NEG_INFINITY, 0);
        for (at, ((_, share), seed)) in self.dirs.iter().zip(&self.seeds).enumerate() {
            let mut bytes = [0u8; 24];
            bytes[..16].copy_from_slice(&id.to_le_bytes());
            bytes[16..].copy_from_slice(&seed.to_le_bytes());
            let hash = twox_hash::XxHash3_64::oneshot(&bytes);
            // A uniform draw in (0, 1), and the weighted score of rendezvous hashing.
            let draw = ((hash >> 11) as f64 + 0.5) / (1u64 << 53) as f64;
            let score = share / -draw.ln();
            if score > best.0 {
                best = (score, at);
            }
        }
        &self.dirs[best.1].0
    }

    /// The directories, each with the share of the blocks it holds.
    pub(super) fn dirs(&self) -> &[(PathBuf, f64)] {
        &self.dirs
    }

    /// The disk space that the blocks and object metadata may take.
    pub(super) fn capacity(&self) -> u64 {
        self.index
            .capacity()
            .saturating_add(self.metadata.capacity())
    }

    /// Lets the blocks and object metadata take `bytes` of disk space, in the shares they had,
    /// evicting what is beyond it and deleting the files of what it evicted, so that the disk
    /// has the space back once this returns.
    pub(super) fn set_capacity(&self, bytes: u64) {
        let (blocks, metadata) = (self.index.capacity(), self.metadata.capacity());
        let total = blocks.saturating_add(metadata).max(1);
        let metadata = (u128::from(bytes) * u128::from(metadata) / u128::from(total)) as u64;
        self.index.set_capacity(bytes.saturating_sub(metadata));
        self.metadata.set_capacity(metadata);
        self.delete_removed();
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn a_block_written_in_pieces_is_the_file_a_write_makes() {
        let dir = tempfile::tempdir().unwrap();
        let bytes: Vec<u8> = (0..(3 * CHUNK + 1234)).map(|i| (i % 251) as u8).collect();
        let mut writer = BlockWriter::create(dir.path()).unwrap();
        // Pieces that end inside chunks and across them.
        for piece in bytes.chunks(50_000) {
            writer.append(piece).unwrap();
        }
        assert_eq!(writer.size(), bytes.len() as u64);
        let block = writer.finish().unwrap();
        assert_eq!(u64::from(block.size), bytes.len() as u64);
        let written = fs::read(block.file.path()).unwrap();
        let mut expected = bytes.clone();
        expected.extend(trailer(&bytes));
        assert_eq!(written, expected);
        assert_eq!(written.len() as u64, file_len(bytes.len() as u64));
    }

    #[test]
    fn a_copy_that_fails_leaves_no_file_under_the_blocks_name() {
        let (from, to) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let path = to.path().join("block");
        // A directory opens but cannot be read: the copy fails after it began.
        assert!(copy_into(from.path(), to.path(), &path).is_err());
        assert_eq!(fs::read_dir(to.path()).unwrap().count(), 0);
        let staged = from.path().join("staged");
        fs::write(&staged, b"block").unwrap();
        copy_into(&staged, to.path(), &path).unwrap();
        assert_eq!(fs::read(&path).unwrap(), b"block");
        assert_eq!(fs::read_dir(to.path()).unwrap().count(), 1);
    }
}
