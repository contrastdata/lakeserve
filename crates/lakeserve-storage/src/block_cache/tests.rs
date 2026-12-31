#![expect(clippy::unwrap_used)]

use std::fs;
use std::os::unix::fs::MetadataExt;
use std::path::PathBuf;
use std::sync::{Arc, mpsc};

use bytes::Bytes;
use chrono::DateTime;
use futures::future::try_join_all;
use lakeserve_common_datafusion::scan::ProbeCache;
use lakeserve_memory::{QueryMemory, Tracked};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{GetOptions, GetRange, ObjectMeta, ObjectStore, ObjectStoreExt, PutPayload};
use tempfile::TempDir;
use tokio::runtime::{Handle, Runtime};

use super::meta::{decode_meta, encode_meta};
use super::*;
use crate::counting::{CountingObjectStore, ObjectStoreCounters};

/// The object metadata in the file at `file`, of the object at `path`: the file's bytes but its
/// checksum.
fn metadata_in(path: &Path, file: &std::path::Path) -> Option<ObjectMeta> {
    let bytes = fs::read(file).ok()?;
    decode_meta(path, &bytes[..bytes.len().checked_sub(4)?])
}

/// The disk space of a block's file, its checksums with it.
const BLOCK_DISK: u64 = BLOCK_SIZE + 4096;

/// The length of the file of a block of `size` bytes, its checksums with it.
fn file_len(size: u64) -> u64 {
    size + 4 * size.div_ceil(64 << 10)
}

/// A cache whose blocks take up to `size` bytes of `dir`, and its slices and metadata as many,
/// fetching only what reads ask for: no completions of the blocks they fetch in part.
fn config(dir: &TempDir, size: u64) -> BlockCacheConfig {
    BlockCacheConfig {
        disk: BlockCacheDiskConfig {
            path: Some(dir.path().display().to_string()),
            ..disk(size)
        },
        prefetch: BlockCachePrefetchConfig {
            complete_blocks: false,
            ..Default::default()
        },
        ..Default::default()
    }
}

async fn store(size: usize) -> (TestStore, Vec<u8>) {
    let dir = tempfile::tempdir().unwrap();
    let config = config(&dir, 64 << 20);
    store_with(size, &config, Some(dir)).await
}

async fn store_with(
    size: usize,
    config: &BlockCacheConfig,
    dir: Option<TempDir>,
) -> (TestStore, Vec<u8>) {
    let data = (0..size).map(|i| (i % 251) as u8).collect::<Vec<_>>();
    let objects = Arc::new(InMemory::new());
    objects
        .put(&Path::from("f"), PutPayload::from(data.clone()))
        .await
        .unwrap();
    let counters = Arc::new(ObjectStoreCounters::default());
    let counted: Arc<dyn ObjectStore> = Arc::new(CountingObjectStore::new(
        Arc::clone(&objects) as Arc<dyn ObjectStore>,
        Arc::clone(&counters),
    ));
    let store = TestStore {
        cached: cached(&counted, config),
        counted,
        objects,
        counters,
        dir,
    };
    (store, data)
}

fn cached(counted: &Arc<dyn ObjectStore>, config: &BlockCacheConfig) -> BlockCacheObjectStore {
    BlockCacheObjectStore::new(
        Arc::clone(counted),
        Arc::new(BlockCache::try_new(config, None, Handle::current()).unwrap()),
        "memory://test".to_string(),
    )
}

/// Runs `test` on a runtime with one blocking thread, which runs the cache's file I/O in the order
/// it is queued.
fn run<F: Future>(test: F) -> F::Output {
    tokio::runtime::Builder::new_multi_thread()
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap()
        .block_on(test)
}

/// Waits for the file I/O queued so far on the runtime of [`run`].
async fn flush() {
    Handle::current().spawn_blocking(|| ()).await.unwrap();
}

/// Waits for the blocking threads (see [`flush`]) until the cache of `store` fetches no block and
/// has written each block waiting to be written, or given up on it: a fetch that ends leaves the
/// blocks being fetched only after it hands its bytes to its readers, and a read in between
/// takes them.
async fn settled(store: &BlockCacheObjectStore) {
    loop {
        flush().await;
        let fetching = !store
            .cache
            .fetching
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .is_empty();
        let files = store.cache.files.as_ref().unwrap();
        if !fetching && files.queued_bytes() == 0 {
            return;
        }
    }
}

/// A runtime whose only blocking thread is busy until `release` is sent to, so that the cache's
/// writes wait.
fn runtime_with_held_writes() -> (Runtime, mpsc::Sender<()>) {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let (release, held) = mpsc::channel::<()>();
    drop(runtime.spawn_blocking(move || held.recv()));
    (runtime, release)
}

struct TestStore {
    cached: BlockCacheObjectStore,
    /// The store below the cache, which counts the requests that reach it.
    counted: Arc<dyn ObjectStore>,
    objects: Arc<InMemory>,
    counters: Arc<ObjectStoreCounters>,
    dir: Option<TempDir>,
}

impl TestStore {
    fn requests(&self) -> u64 {
        let counted = self.counters.snapshot();
        counted.get_requests + counted.head_requests
    }

    /// Makes the cache know the test object, as a HEAD request does.
    async fn learn(&self) {
        self.head(&Path::from("f")).await.unwrap();
    }

    fn files(&self) -> &Arc<files::BlockFiles> {
        self.cache.files.as_ref().unwrap()
    }

    /// The files in the directory, and in its subdirectories, as paths relative to it.
    fn file_names(&self) -> Vec<String> {
        names(self.dir.as_ref().unwrap())
    }

    /// The file of block `block` of the test object, if it has one: of the version that reads
    /// know, or else that its metadata's file names.
    fn block_file(&self, block: u64) -> Option<PathBuf> {
        let (path, location) = (Path::from("f"), self.location_key(&Path::from("f")));
        let id = match block {
            META_BLOCK => meta_key(&location),
            _ => match self.cache.known(&location) {
                Some(object) => block_key(&object.key, block),
                None => {
                    let meta = metadata_in(&path, &self.block_file(META_BLOCK)?)?;
                    block_key(&meta::Object::new(location, meta).key, block)
                }
            },
        };
        let id = format!("{id:032x}-");
        let prefix = format!("{}/{id}", &id[..files::PREFIX_DIGITS]);
        let name = self
            .file_names()
            .into_iter()
            .find(|name| name.starts_with(&prefix))?;
        Some(self.dir.as_ref().unwrap().path().join(name))
    }

    /// The files of 64 KiB slices in the directory: those of data, in the room of blocks, or
    /// those of small reads, in the share of their own.
    fn slice_files(&self, data: bool) -> usize {
        let small = |name: &str| matches!(name.as_bytes()[0], b'8'..=b'9' | b'a'..=b'f');
        self.file_names()
            .iter()
            .filter_map(|name| name.split_once('/'))
            .filter(|(_, name)| name.ends_with("-10000") && small(name) != data)
            .count()
    }

    /// The names of the files in the directory that the process has open, which end in
    /// ` (deleted)` once they are deleted.
    #[cfg(target_os = "linux")]
    fn open_files(&self) -> Vec<String> {
        let dir = self.dir.as_ref().unwrap().path().canonicalize().unwrap();
        let mut names = fs::read_dir("/proc/self/fd")
            .unwrap()
            .filter_map(|entry| fs::read_link(entry.ok()?.path()).ok())
            .filter(|target| target.starts_with(&dir) && *target != dir)
            .filter_map(|target| Some(target.file_name()?.to_str()?.to_string()))
            .collect::<Vec<_>>();
        names.sort();
        names
    }

    /// The disk space that the files in the directory take, as the file system allocates it.
    fn disk_space(&self) -> u64 {
        let dir = self.dir.as_ref().unwrap().path();
        self.file_names()
            .iter()
            .map(|name| fs::metadata(dir.join(name)).unwrap().blocks() * 512)
            .sum()
    }
}

impl std::ops::Deref for TestStore {
    type Target = BlockCacheObjectStore;
    fn deref(&self) -> &BlockCacheObjectStore {
        &self.cached
    }
}

/// Notes that a test is skipped for want of a file system that `what`, unless
/// `LAKESERVE_TEST_PAGE_CACHE` is set, as CI sets it, which fails the test instead.
fn skipped(what: &str) {
    assert!(
        std::env::var_os("LAKESERVE_TEST_PAGE_CACHE").is_none(),
        "no file system here {what}"
    );
    eprintln!("skipped: no file system here {what}");
}

/// A directory on a file system that reads what the page cache holds without waiting for the
/// disk, and drops pages from the page cache when told to: in the temporary directory, or beside
/// the test binary. `None` if neither is on one.
#[cfg(target_os = "linux")]
fn page_cache_dir() -> Option<TempDir> {
    let binary = std::env::current_exe().ok()?;
    [std::env::temp_dir(), binary.parent()?.to_path_buf()]
        .into_iter()
        .find_map(|parent| {
            let dir = tempfile::tempdir_in(parent).ok()?;
            let probe = dir.path().join("probe");
            fs::write(&probe, vec![1; 1 << 16]).ok()?;
            let mut usable = held(&probe, 0) == pread::Held::Read(1);
            if usable {
                drop_pages(&probe);
                usable = held(&probe, 0) == pread::Held::Nothing;
            }
            fs::remove_file(&probe).ok()?;
            usable.then_some(dir)
        })
}

/// A directory on a file system that refuses reads without waiting, as tmpfs does, so that every
/// read of a file in it waits: in `/dev/shm`, or `None` without one. On a disk the kernel reads
/// ahead of the reads it gets, and a read without waiting takes what has arrived by then.
#[cfg(target_os = "linux")]
fn waiting_dir() -> Option<TempDir> {
    tempfile::tempdir_in("/dev/shm").ok().filter(|dir| {
        let probe = dir.path().join("probe");
        fs::write(&probe, [1]).is_ok() && held(&probe, 0) == pread::Held::Unsupported
    })
}

/// What a read without waiting gets of the byte at `offset` of the file at `path`. Asking
/// reads the byte's pages ahead if the page cache lacks them.
#[cfg(target_os = "linux")]
fn held(path: &std::path::Path, offset: u64) -> pread::Held {
    let file = fs::File::open(path).unwrap();
    pread::read_held(&file, &mut [std::mem::MaybeUninit::uninit()], offset)
}

/// Drops the pages of the file at `path` from the page cache. The kernel keeps a page that
/// reclaim or another task holds at the moment it is asked, so it is asked until none is left.
#[cfg(target_os = "linux")]
fn drop_pages(path: &std::path::Path) {
    let file = fs::File::open(path).unwrap();
    file.sync_all().unwrap();
    for tries in 1.. {
        rustix::fs::fadvise(&file, 0, None, rustix::fs::Advice::DontNeed).unwrap();
        let resident = resident_pages(&file);
        if resident == 0 {
            return;
        }
        assert!(tries < 1000, "{resident} pages of {} stay", path.display());
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
}

/// The pages of `file` that the page cache holds, by mincore(2), which reads none.
#[cfg(target_os = "linux")]
fn resident_pages(file: &fs::File) -> usize {
    use std::os::fd::AsRawFd;
    let len = file.metadata().unwrap().len() as usize;
    if len == 0 {
        return 0;
    }
    // SAFETY: sysconf reads a constant of the system.
    let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) } as usize;
    let mut resident = vec![0_u8; len.div_ceil(page)];
    // SAFETY: a shared read-only mapping of the whole file, which nothing writes through, is
    // only passed to mincore, which fills one byte per page of it, and then unmapped.
    unsafe {
        let addr = libc::mmap(
            std::ptr::null_mut(),
            len,
            libc::PROT_READ,
            libc::MAP_SHARED,
            file.as_raw_fd(),
            0,
        );
        assert_ne!(addr, libc::MAP_FAILED);
        let found = libc::mincore(addr, len, resident.as_mut_ptr());
        libc::munmap(addr, len);
        assert_eq!(found, 0);
    }
    resident.iter().filter(|&&page| page & 1 == 1).count()
}

/// Reads the first `len` bytes of the file at `path` into the page cache, and no more of it.
#[cfg(target_os = "linux")]
fn cache_start(path: &std::path::Path, len: u64) {
    use std::os::unix::fs::FileExt;
    let file = fs::File::open(path).unwrap();
    rustix::fs::fadvise(&file, 0, None, rustix::fs::Advice::Random).unwrap();
    file.read_exact_at(&mut vec![0; len as usize], 0).unwrap();
}

/// A store whose blocks of a 3-block object are in open files of a file system that drops pages
/// when told to, the files read once by `range`; `None` without such a file system.
#[cfg(target_os = "linux")]
async fn store_of_open_files(range: std::ops::Range<u64>) -> Option<(TestStore, Vec<u8>)> {
    let Some(dir) = page_cache_dir() else {
        skipped("reads the page cache without waiting");
        return None;
    };
    let config = config(&dir, 64 << 20);
    let (store, data) = store_with(3 * BLOCK_SIZE as usize, &config, Some(dir)).await;
    let path = Path::from("f");
    store.get_range(&path, range.clone()).await.unwrap();
    settled(&store).await;
    // The files are open since they were written, so the first read of them takes what the page
    // cache holds without a blocking thread.
    let blocking = store.cache.disk_blocking_read_bytes();
    store.get_range(&path, range.clone()).await.unwrap();
    assert_eq!(store.cache.disk_blocking_read_bytes(), blocking);
    Some((store, data))
}

fn bounded(range: std::ops::Range<u64>) -> GetOptions {
    GetOptions {
        range: Some(GetRange::Bounded(range)),
        ..Default::default()
    }
}

#[test]
fn ranges_across_blocks_and_the_end_of_the_object_are_exact() {
    run(async {
        let size = 5 * BLOCK_SIZE as usize + 123;
        let (store, data) = store(size).await;
        let path = Path::from("f");
        let b = BLOCK_SIZE as usize;
        for range in [
            0..10,
            b - 5..b + 5,
            10..3 * b + 7,
            size - 100..size,
            4 * b..size,
        ] {
            let bytes = store
                .get_range(&path, range.start as u64..range.end as u64)
                .await
                .unwrap();
            assert_eq!(&bytes[..], &data[range.clone()], "{range:?}");
        }
        let parts = store
            .get_ranges(&path, &[0..1, (size as u64 - 1)..size as u64])
            .await
            .unwrap();
        assert_eq!(
            parts,
            vec![
                Bytes::from(vec![data[0]]),
                Bytes::from(vec![data[size - 1]])
            ]
        );
        assert!(
            store
                .get_range(&path, size as u64..size as u64 + 1)
                .await
                .is_err()
        );
    })
}

#[test]
fn tiny_reads_of_uncached_blocks_fetch_their_range_once() {
    run(async {
        let (store, data) = store(3 * BLOCK_SIZE as usize).await;
        let path = Path::from("f");
        let b = BLOCK_SIZE as usize;
        // The object's first read, its footer, loads the last block with what is beside it.
        let footer = store
            .get_range(&path, 3 * BLOCK_SIZE - 8..3 * BLOCK_SIZE)
            .await
            .unwrap();
        assert_eq!(&footer[..], &data[3 * b - 8..]);
        store
            .get_range(&path, 3 * BLOCK_SIZE - 900..3 * BLOCK_SIZE - 8)
            .await
            .unwrap();
        assert_eq!(store.requests(), 1);
        for _ in 0..3 {
            let bytes = store
                .get_range(&path, BLOCK_SIZE + 5..BLOCK_SIZE + 37)
                .await
                .unwrap();
            assert_eq!(&bytes[..], &data[b + 5..b + 37]);
        }
        assert_eq!(store.requests(), 2);
        // A larger read loads the block, which then serves tiny reads.
        store.get_range(&path, 0..2 * BLOCK_SIZE).await.unwrap();
        assert_eq!(store.requests(), 4);
        let bytes = store
            .get_range(&path, BLOCK_SIZE + 100..BLOCK_SIZE + 132)
            .await
            .unwrap();
        assert_eq!(&bytes[..], &data[b + 100..b + 132]);
        assert_eq!(store.requests(), 4);
    })
}

#[test]
fn preloaded_reads_are_served_without_requests() {
    run(async {
        let (store, data) = store(3 * BLOCK_SIZE as usize).await;
        let path = Path::from("f");
        let meta = store.objects.head(&path).await.unwrap();
        let range = BLOCK_SIZE + 10..BLOCK_SIZE + 42;
        let bytes = Bytes::copy_from_slice(&data[range.start as usize..range.end as usize]);
        store.cache.preload_tiny_reads(
            "memory://test/",
            &meta,
            [(range.clone(), bytes.clone()), (0..1, Bytes::new())],
        );
        assert_eq!(store.get_range(&path, range).await.unwrap(), bytes);
        assert_eq!(store.requests(), 0);
    })
}

#[test]
fn a_second_read_is_read_from_the_files() {
    run(async {
        let (store, data) = store(3 * BLOCK_SIZE as usize).await;
        let path = Path::from("f");
        store.get_range(&path, 100..BLOCK_SIZE + 100).await.unwrap();
        settled(&store).await;
        let requests = store.requests();
        let read = store.cache.disk_read_bytes();
        let range = 200..BLOCK_SIZE + 50;
        for _ in 0..3 {
            let result = store.get_opts(&path, bounded(range.clone())).await.unwrap();
            assert_eq!(result.meta.size, 3 * BLOCK_SIZE);
            let bytes = result.bytes().await.unwrap();
            assert_eq!(&bytes[..], &data[range.start as usize..range.end as usize]);
        }
        assert_eq!(store.requests(), requests);
        assert_eq!(
            store.cache.disk_read_bytes() - read,
            3 * (range.end - range.start)
        );
    })
}

#[test]
fn ranges_of_cached_blocks_are_read_together_from_the_files() {
    run(async {
        let (store, data) = store(3 * BLOCK_SIZE as usize).await;
        let path = Path::from("f");
        store.get_range(&path, 0..3 * BLOCK_SIZE).await.unwrap();
        settled(&store).await;
        let (requests, read) = (store.requests(), store.cache.disk_read_bytes());
        let ranges = [
            5..5,
            10..20,
            BLOCK_SIZE - 7..2 * BLOCK_SIZE + 9,
            0..3 * BLOCK_SIZE,
        ];
        let parts = store.get_ranges(&path, &ranges).await.unwrap();
        for (part, range) in parts.iter().zip(&ranges) {
            assert_eq!(&part[..], &data[range.start as usize..range.end as usize]);
        }
        assert_eq!(store.requests(), requests);
        assert_eq!(
            store.cache.disk_read_bytes() - read,
            ranges
                .iter()
                .map(|range| range.end - range.start)
                .sum::<u64>()
        );
    })
}

#[test]
fn ranged_reads_count_toward_the_query_that_holds_them() {
    run(async {
        let (store, _) = store(3 * BLOCK_SIZE as usize).await;
        let path = Path::from("f");
        let query = QueryMemory::new();
        // Cached and not: the count is the same.
        for _ in 0..2 {
            let read = store.get_ranges(&path, &[0..10, BLOCK_SIZE..2 * BLOCK_SIZE + 5]);
            let parts = Tracked::new(read, Arc::clone(&query)).await.unwrap();
            assert_eq!(query.adopted() as u64, BLOCK_SIZE + 15);
            // A slice keeps its part held.
            let slice = parts[1].slice(..1);
            drop(parts);
            assert_eq!(query.adopted() as u64, BLOCK_SIZE + 5);
            drop(slice);
            assert_eq!(query.adopted(), 0);
            settled(&store).await;
        }
        // A read for no query counts toward none.
        let parts = store.get_ranges(&path, &[0..10, 20..30]).await.unwrap();
        assert_eq!(query.adopted(), 0);
        drop(parts);
    })
}

#[cfg(target_os = "linux")]
#[test]
fn ranges_read_together_read_what_the_page_cache_holds_once() {
    run(async {
        let Some(dir) = page_cache_dir() else {
            skipped("reads the page cache without waiting");
            return;
        };
        let config = config(&dir, 64 << 20);
        let (store, data) = store_with(4 * BLOCK_SIZE as usize, &config, Some(dir)).await;
        let path = Path::from("f");
        // Blocks 0 and 1 in open files, block 1's out of the page cache; block 3 not cached.
        for _ in 0..2 {
            store.get_range(&path, 0..2 * BLOCK_SIZE).await.unwrap();
            settled(&store).await;
        }
        drop_pages(&store.block_file(1).unwrap());
        let b = BLOCK_SIZE;
        let ranges = [10..20, b + 5..b + 4096, 3 * b + 1..3 * b + 9, 30..40];
        let (requests, read, blocking) = (
            store.requests(),
            store.cache.disk_read_bytes(),
            store.cache.disk_blocking_read_bytes(),
        );
        let parts = store.get_ranges(&path, &ranges).await.unwrap();
        for (part, range) in parts.iter().zip(&ranges) {
            assert_eq!(&part[..], &data[range.start as usize..range.end as usize]);
        }
        // Block 3 is fetched; each byte of the files is read once, those of block 1 waiting,
        // unless the read without waiting that started reading them found them read when it
        // looked again.
        assert_eq!(store.requests(), requests + 1);
        assert_eq!(store.cache.disk_read_bytes() - read, 10 + 4091 + 10);
        let blocking = store.cache.disk_blocking_read_bytes() - blocking;
        assert!(blocking == 4091 || blocking == 0, "{blocking} bytes waited");
    })
}

#[cfg(target_os = "linux")]
#[test]
fn reads_of_open_files_that_the_page_cache_holds_wait_for_nothing() {
    run(async {
        let range = 100..BLOCK_SIZE + 100;
        let Some((store, data)) = store_of_open_files(range.clone()).await else {
            return;
        };
        let (blocking, read) = (
            store.cache.disk_blocking_read_bytes(),
            store.cache.disk_read_bytes(),
        );
        let bytes = store
            .get_range(&Path::from("f"), range.clone())
            .await
            .unwrap();
        assert_eq!(&bytes[..], &data[range.start as usize..range.end as usize]);
        assert_eq!(store.cache.disk_blocking_read_bytes(), blocking);
        assert_eq!(
            store.cache.disk_read_bytes() - read,
            range.end - range.start
        );
    })
}

/// A process restarted over the cache's files reads what the page cache holds of them, and the
/// objects' metadata, on the calling thread, as it reads the files that it wrote: the kernel opens
/// their paths from its caches without waiting for the disk.
#[cfg(target_os = "linux")]
#[test]
fn a_restarted_process_reads_what_the_page_cache_holds_of_the_files_it_finds_on_the_calling_thread()
{
    run(async {
        let Some(dir) = page_cache_dir() else {
            skipped("reads the page cache without waiting");
            return;
        };
        let config = config(&dir, 64 << 20);
        let size = 3 * BLOCK_SIZE + 5000;
        let (store, data) = store_with(size as usize, &config, Some(dir)).await;
        let path = Path::from("f");
        // A footer, which a probe keeps in slices, and data across two blocks.
        let footer = size - 40_000..size;
        let blocks = 100..BLOCK_SIZE + 100;
        store
            .get_opts(&path, probe(footer.clone()))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        store.get_range(&path, blocks.clone()).await.unwrap();
        settled(&store).await;
        let restarted = TestStore {
            cached: cached(&store.counted, &config),
            ..store
        };
        let (requests, blocking, opens) = (
            restarted.requests(),
            restarted.cache.disk_blocking_read_bytes(),
            restarted.cache.disk_blocking_opens(),
        );
        let read = restarted
            .get_opts(&path, probe(footer.clone()))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        assert_eq!(&read[..], &data[footer.start as usize..]);
        let read = restarted.get_range(&path, blocks.clone()).await.unwrap();
        assert_eq!(&read[..], &data[blocks.start as usize..blocks.end as usize]);
        assert_eq!(restarted.requests(), requests);
        assert_eq!(restarted.cache.disk_blocking_read_bytes(), blocking);
        assert_eq!(restarted.cache.disk_blocking_opens(), opens);
    })
}

/// An object's metadata that a restarted process finds of another length than written is not the
/// metadata written: the object is learned again.
#[cfg(target_os = "linux")]
#[test]
fn found_metadata_of_another_length_is_learned_again() {
    run(async {
        for longer in [true, false] {
            let Some(dir) = page_cache_dir() else {
                skipped("reads the page cache without waiting");
                return;
            };
            let config = config(&dir, 64 << 20);
            let (store, data) = store_with(BLOCK_SIZE as usize, &config, Some(dir)).await;
            let path = Path::from("f");
            let footer = BLOCK_SIZE - 4000..BLOCK_SIZE;
            store
                .get_opts(&path, probe(footer.clone()))
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap();
            settled(&store).await;
            let meta = store.block_file(META_BLOCK).unwrap();
            let mut bytes = fs::read(&meta).unwrap();
            match longer {
                true => bytes.push(0),
                false => drop(bytes.pop()),
            }
            fs::write(&meta, &bytes).unwrap();
            let restarted = TestStore {
                cached: cached(&store.counted, &config),
                ..store
            };
            let requests = restarted.requests();
            let read = restarted
                .get_opts(&path, probe(footer.clone()))
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap();
            assert_eq!(&read[..], &data[footer.start as usize..]);
            assert!(restarted.requests() > requests, "longer: {longer}");
        }
    })
}

/// A restarted process's prefetch of what the page cache holds of a found block asks it for
/// nothing, and the read that follows takes it on the calling thread.
#[cfg(target_os = "linux")]
#[test]
fn a_restarted_prefetch_of_what_the_page_cache_holds_leaves_its_read_on_the_calling_thread() {
    run(async {
        let Some(dir) = page_cache_dir() else {
            skipped("reads the page cache without waiting");
            return;
        };
        let config = config(&dir, 64 << 20);
        let (store, data) = store_with(2 * BLOCK_SIZE as usize, &config, Some(dir)).await;
        let path = Path::from("f");
        store.get_range(&path, 0..2 * BLOCK_SIZE).await.unwrap();
        settled(&store).await;
        let restarted = TestStore {
            cached: cached(&store.counted, &config),
            ..store
        };
        restarted.head(&path).await.unwrap();
        let range = BLOCK_SIZE + 1000..BLOCK_SIZE + 2000;
        let (requests, blocking, opens) = (
            restarted.requests(),
            restarted.cache.disk_blocking_read_bytes(),
            restarted.cache.disk_blocking_opens(),
        );
        assert!(restarted.prefetch(&path, std::slice::from_ref(&range), &Arc::default()));
        assert_eq!(restarted.cache.prefetch_advised_bytes(), 0);
        let read = restarted.get_range(&path, range.clone()).await.unwrap();
        assert_eq!(&read[..], &data[range.start as usize..range.end as usize]);
        assert_eq!(restarted.requests(), requests);
        assert_eq!(restarted.cache.disk_blocking_read_bytes(), blocking);
        assert_eq!(restarted.cache.disk_blocking_opens(), opens);
    })
}

#[cfg(target_os = "linux")]
#[test]
fn blocks_the_page_cache_dropped_are_read_from_the_disk() {
    run(async {
        let range = 100..2 * BLOCK_SIZE - 100;
        let Some((store, data)) = store_of_open_files(range.clone()).await else {
            return;
        };
        for block in 0..2 {
            drop_pages(&store.block_file(block).unwrap());
        }
        let (requests, read, blocking) = (
            store.requests(),
            store.cache.disk_read_bytes(),
            store.cache.disk_blocking_read_bytes(),
        );
        let bytes = store
            .get_range(&Path::from("f"), range.clone())
            .await
            .unwrap();
        assert_eq!(&bytes[..], &data[range.start as usize..range.end as usize]);
        // Read from the block files again, not fetched again.
        assert_eq!(store.requests(), requests);
        assert_eq!(
            store.cache.disk_read_bytes() - read,
            range.end - range.start
        );
        // A read without waiting starts the disk reading the pages it lacks and takes those read
        // when it looks again, so on a fast disk most of them do not wait; none waits twice.
        let blocking = store.cache.disk_blocking_read_bytes() - blocking;
        assert!(
            blocking <= range.end - range.start,
            "{blocking} bytes waited"
        );
    })
}

#[cfg(target_os = "linux")]
#[test]
fn a_read_goes_on_from_where_the_page_cache_stops() {
    run(async {
        let range = 100..BLOCK_SIZE + 100;
        let Some((store, data)) = store_of_open_files(range.clone()).await else {
            return;
        };
        let half = BLOCK_SIZE / 2;
        let file = store.block_file(0).unwrap();
        drop_pages(&file);
        cache_start(&file, half);
        let (blocking, read) = (
            store.cache.disk_blocking_read_bytes(),
            store.cache.disk_read_bytes(),
        );
        let bytes = store
            .get_range(&Path::from("f"), range.clone())
            .await
            .unwrap();
        assert_eq!(&bytes[..], &data[range.start as usize..range.end as usize]);
        // The first piece is read up to the dropped pages and the second whole, without
        // waiting, and a blocking thread reads the rest of the first: each byte once. A read
        // without waiting starts reading the pages it lacks and takes them if they are read when
        // it looks again, so it may go on past the half.
        let blocking = store.cache.disk_blocking_read_bytes() - blocking;
        assert!(blocking <= BLOCK_SIZE - half, "{blocking} bytes waited");
        assert_eq!(
            store.cache.disk_read_bytes() - read,
            range.end - range.start
        );
    })
}

#[cfg(target_os = "linux")]
#[test]
fn files_that_cannot_be_read_without_waiting_are_read_on_blocking_threads() {
    run(async {
        let Some(dir) = waiting_dir() else {
            skipped("refuses reads without waiting");
            return;
        };
        let config = config(&dir, 64 << 20);
        let (store, data) = store_with(3 * BLOCK_SIZE as usize, &config, Some(dir)).await;
        let path = Path::from("f");
        let range = 100..BLOCK_SIZE + 100;
        for _ in 0..2 {
            store.get_range(&path, range.clone()).await.unwrap();
            settled(&store).await;
        }
        for _ in 0..2 {
            let blocking = store.cache.disk_blocking_read_bytes();
            let bytes = store.get_range(&path, range.clone()).await.unwrap();
            assert_eq!(&bytes[..], &data[range.start as usize..range.end as usize]);
            assert_eq!(
                store.cache.disk_blocking_read_bytes() - blocking,
                range.end - range.start
            );
        }
    })
}

#[test]
fn prefetches_fetch_the_missing_blocks_once_for_the_reads_that_follow() {
    run(async {
        let (store, data) = store(3 * BLOCK_SIZE as usize).await;
        let path = Path::from("f");
        store.get_range(&path, 0..8192).await.unwrap();
        settled(&store).await;
        let requests = store.requests();
        // Two ranges in block 1 and one across blocks 1 and 2; what is read of block 0 is cached.
        let b = BLOCK_SIZE;
        let ranges = [5..20, b + 10..b + 20, b + 100..2 * b + 100];
        let scope = Arc::default();
        assert!(store.prefetch(&path, &ranges, &scope));
        settled(&store).await;
        // Block 1, and with it the slice of block 2 that the last range reaches.
        assert_eq!(store.requests(), requests + 1);
        assert_eq!(
            store.cache.prefetch_fetched_bytes(),
            BLOCK_SIZE + SLICE_SIZE
        );
        let parts = store.get_ranges(&path, &ranges).await.unwrap();
        for (part, range) in parts.iter().zip(&ranges) {
            assert_eq!(&part[..], &data[range.start as usize..range.end as usize]);
        }
        assert_eq!(store.requests(), requests + 1);
    })
}

#[test]
fn prefetches_fetch_nothing_without_room_in_half_the_write_queue() {
    run(async {
        let dir = tempfile::tempdir().unwrap();
        let mut config = config(&dir, 64 << 20);
        // Half the queue holds less than a block.
        config.disk.write_queue_size = Some(BLOCK_SIZE);
        let (store, _) = store_with(2 * BLOCK_SIZE as usize, &config, Some(dir)).await;
        let path = Path::from("f");
        store.get_range(&path, 0..10).await.unwrap();
        settled(&store).await;
        let requests = store.requests();
        let range = BLOCK_SIZE..2 * BLOCK_SIZE;
        let scope = Arc::default();
        assert!(!store.prefetch(&path, std::slice::from_ref(&range), &scope));
        settled(&store).await;
        assert_eq!(store.requests(), requests);
        assert_eq!(store.cache.prefetch_skipped_bytes(), BLOCK_SIZE);
        // The read still fetches and writes the block.
        store.get_range(&path, range).await.unwrap();
        assert_eq!(store.requests(), requests + 1);
    })
}

#[test]
fn the_first_read_of_a_prefetched_block_takes_its_bytes_from_memory() {
    run(async {
        let (store, data) = store(BLOCK_SIZE as usize).await;
        store.learn().await;
        let (path, range, scope) = (Path::from("f"), 100..BLOCK_SIZE - 100, Arc::default());
        assert!(store.prefetch(&path, std::slice::from_ref(&range), &scope));
        settled(&store).await;
        assert_eq!(store.cache.prefetch_held_bytes(), BLOCK_SIZE);
        // The block's file goes, from a process that does not hold it open: the first read does
        // not need it.
        store.files().close_open_files();
        fs::remove_file(store.block_file(0).unwrap()).unwrap();
        let requests = store.requests();
        let bytes = store.get_range(&path, range.clone()).await.unwrap();
        assert_eq!(&bytes[..], &data[100..BLOCK_SIZE as usize - 100]);
        assert_eq!(store.requests(), requests);
        assert_eq!(store.cache.prefetch_held_bytes(), 0);
        // A second read finds the file lost and fetches the block again.
        store.get_range(&path, range).await.unwrap();
        assert_eq!(store.requests(), requests + 1);
    })
}

#[test]
fn what_a_prefetch_keeps_counts_toward_its_room_until_its_scope_ends() {
    run(async {
        let dir = tempfile::tempdir().unwrap();
        let mut config = config(&dir, 64 << 20);
        // Half the queue holds two blocks.
        config.disk.write_queue_size = Some(4 * BLOCK_DISK);
        let (store, _) = store_with(4 * BLOCK_SIZE as usize, &config, Some(dir)).await;
        let path = Path::from("f");
        let b = BLOCK_SIZE;
        // The object's metadata is written first, so that no fetch of a prefetch writes it.
        store.get_range(&path, 3 * b..3 * b + 10).await.unwrap();
        settled(&store).await;
        // Each block counts once toward the room, whether it waits to be written or is written
        // and kept, as the first block's fetch may end before the second starts.
        let scope = Arc::default();
        assert!(store.prefetch(&path, &[0..b, b..2 * b], &scope));
        settled(&store).await;
        assert_eq!(store.cache.prefetch_held_bytes(), 2 * BLOCK_SIZE);
        // The kept blocks fill the room: nothing more is fetched ahead of reads.
        let third = 2 * b..3 * b;
        let other = Arc::default();
        assert!(!store.prefetch(&path, std::slice::from_ref(&third), &other));
        assert_eq!(store.cache.prefetch_skipped_bytes(), BLOCK_SIZE);
        // The scope ends without reading them, and gives the room back.
        drop(scope);
        assert_eq!(store.cache.prefetch_held_bytes(), 0);
        assert!(store.prefetch(&path, std::slice::from_ref(&third), &other));
        settled(&store).await;
        assert_eq!(store.cache.prefetch_held_bytes(), BLOCK_SIZE);
    })
}

#[test]
fn a_prefetched_block_counts_once_toward_the_room_while_it_waits_to_be_written() {
    let (runtime, release) = runtime_with_held_writes();
    runtime.block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let mut config = config(&dir, 64 << 20);
        // Half the queue holds one block.
        config.disk.write_queue_size = Some(2 * BLOCK_DISK);
        let (store, _) = store_with(2 * BLOCK_SIZE as usize, &config, Some(dir)).await;
        store.learn().await;
        let path = Path::from("f");
        let (scope, other) = (Arc::default(), Arc::default());
        let (first, second) = (0..BLOCK_SIZE, BLOCK_SIZE..2 * BLOCK_SIZE);
        assert!(store.prefetch(&path, std::slice::from_ref(&first), &scope));
        // The block's fetch ends while its write waits: the queue counts it, not the bytes kept.
        while !lock(&store.cache.fetching).is_empty() {
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
        assert_eq!(store.cache.prefetch_held_bytes(), 0);
        assert!(!store.prefetch(&path, std::slice::from_ref(&second), &other));
        // Written, it counts as kept instead, and still fills the room until its scope ends.
        release.send(()).unwrap();
        settled(&store).await;
        assert_eq!(store.cache.prefetch_held_bytes(), BLOCK_SIZE);
        assert!(!store.prefetch(&path, std::slice::from_ref(&second), &other));
        drop(scope);
        assert!(store.prefetch(&path, std::slice::from_ref(&second), &other));
    })
}

#[test]
fn a_prefetch_of_a_block_being_fetched_fetches_it_once() {
    let (runtime, release) = runtime_with_held_writes();
    runtime.block_on(async {
        let (store, _) = store(BLOCK_SIZE as usize).await;
        store.learn().await;
        let path = Path::from("f");
        let (range, scope) = (0..BLOCK_SIZE, Arc::default());
        let read = store.get_range(&path, range.clone());
        assert!(store.prefetch(&path, std::slice::from_ref(&range), &scope));
        read.await.unwrap();
        // The block waits to be written; a prefetch finds it in memory.
        assert!(store.prefetch(&path, std::slice::from_ref(&range), &scope));
        assert_eq!(store.requests(), 2);
        assert_eq!(store.cache.prefetch_fetched_bytes(), BLOCK_SIZE);
        release.send(()).unwrap();
    })
}

#[cfg(target_os = "linux")]
#[test]
fn prefetches_ask_the_page_cache_for_the_pieces_of_files_it_dropped() {
    run(async {
        let range = 100..BLOCK_SIZE + 100;
        let Some((store, _)) = store_of_open_files(range.clone()).await else {
            return;
        };
        let file = store.block_file(0).unwrap();
        drop_pages(&file);
        let (requests, scope) = (store.requests(), Arc::default());
        assert!(store.prefetch_ranges(
            &Path::from("f"),
            std::slice::from_ref(&range),
            &scope,
            false
        ));
        assert_eq!(store.cache.prefetch_advised_bytes(), 0);
        assert!(store.prefetch(&Path::from("f"), std::slice::from_ref(&range), &scope));
        // Block 0's piece is asked for; block 1's the page cache holds.
        assert_eq!(store.cache.prefetch_advised_bytes(), BLOCK_SIZE - 100);
        flush().await;
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while held(&file, BLOCK_SIZE - 1) != pread::Held::Read(1) {
            assert!(
                std::time::Instant::now() < deadline,
                "the pages were not read"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert_eq!(store.requests(), requests);
        let config = config(store.dir.as_ref().unwrap(), 64 << 20);
        let restarted = cached(&store.counted, &config);
        restarted.head(&Path::from("f")).await.unwrap();
        drop_pages(&file);
        assert!(restarted.prefetch_ranges(
            &Path::from("f"),
            std::slice::from_ref(&range),
            &scope,
            false
        ));
        assert!(restarted.cache.prefetch_advised_bytes() >= BLOCK_SIZE - 100);
    })
}

/// A store of an object of `blocks` blocks whose cache fetches up to `fetches` blocks at once.
async fn store_fetching(blocks: u64, fetches: usize) -> (TestStore, Vec<u8>) {
    let dir = tempfile::tempdir().unwrap();
    let mut config = config(&dir, 64 << 20);
    config.fetch_concurrency = std::num::NonZeroUsize::new(fetches);
    store_with((blocks * BLOCK_SIZE) as usize, &config, Some(dir)).await
}

#[test]
fn fetches_take_permits_by_the_slice_of_bytes() {
    run(async {
        // One block's worth of bytes fetched at once, of which a read holds all but a slice's.
        let (store, data) = store_fetching(4, 1).await;
        store.learn().await;
        let path = Path::from("f");
        let b = BLOCK_SIZE;
        let held = (store.cache.fetches)
            .acquire_many((PERMITS_PER_BLOCK - 1) as u32)
            .await
            .unwrap();
        // A probe fetches its slice with the slice's worth left.
        let range = b + 1000..b + 1032;
        let read = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            store.get_opts(&path, probe(range.clone())),
        );
        let bytes = read.await.unwrap().unwrap().bytes().await.unwrap();
        assert_eq!(&bytes[..], &data[range.start as usize..range.end as usize]);
        // A block's fetch waits for the bytes held.
        let range = 2 * b..2 * b + 100_000;
        let block = store.get_range(&path, range.clone());
        tokio::pin!(block);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(200), &mut block)
                .await
                .is_err()
        );
        drop(held);
        let bytes = block.await.unwrap();
        assert_eq!(&bytes[..], &data[range.start as usize..range.end as usize]);
    })
}

#[test]
fn blocks_that_would_wait_for_a_fetch_are_fetched_together() {
    run(async {
        // Four fetches at once: twelve missing blocks take four requests of three.
        let (store, data) = store_fetching(13, 4).await;
        let path = Path::from("f");
        let b = BLOCK_SIZE;
        store.get_range(&path, 3 * b..3 * b + 10).await.unwrap();
        settled(&store).await;
        let range = 10..13 * b - 10;
        let requests = store.requests();
        let bytes = store.get_range(&path, range.clone()).await.unwrap();
        assert_eq!(&bytes[..], &data[range.start as usize..range.end as usize]);
        // Blocks 0 to 2, 4 to 6, 7 to 9 and 10 to 12; block 3 is cached.
        assert_eq!(store.requests(), requests + 4);
        settled(&store).await;
        store.get_range(&path, range).await.unwrap();
        assert_eq!(store.requests(), requests + 4);
        // With fetches to spare, blocks are fetched in parallel, a request each.
        let (store, _) = store_fetching(3, 128).await;
        store.get_range(&path, 10..3 * b - 10).await.unwrap();
        assert_eq!(store.requests(), 3);
    })
}

#[test]
fn the_missing_blocks_of_ranges_read_together_are_fetched_together() {
    run(async {
        let (store, data) = store_fetching(4, 2).await;
        store.learn().await;
        let path = Path::from("f");
        let b = BLOCK_SIZE;
        // Ranges that cover blocks 0 and 1, one in block 2, and one across blocks 2 and 3.
        let ranges = [
            10..b - 5000,
            b - 5000..2 * b - 10,
            2 * b..2 * b + 5000,
            2 * b + 100..4 * b,
        ];
        let parts = store.get_ranges(&path, &ranges).await.unwrap();
        for (part, range) in parts.iter().zip(&ranges) {
            assert_eq!(&part[..], &data[range.start as usize..range.end as usize]);
        }
        // Two fetches at once: blocks 0 and 1, and blocks 2 and 3.
        assert_eq!(store.requests(), 1 + 2);
    })
}

#[test]
fn a_read_of_a_block_another_request_fetches_awaits_it() {
    run(async {
        let (store, data) = store_fetching(4, 2).await;
        store.learn().await;
        let path = Path::from("f");
        let b = BLOCK_SIZE;
        let (whole, last) = futures::join!(
            store.get_range(&path, 0..4 * b),
            store.get_range(&path, 3 * b + 5..3 * b + 9000)
        );
        assert_eq!(&whole.unwrap()[..], &data[..]);
        assert_eq!(
            &last.unwrap()[..],
            &data[3 * b as usize + 5..3 * b as usize + 9000]
        );
        assert_eq!(store.requests(), 1 + 2);
    })
}

#[test]
fn requests_fetch_as_few_blocks_each_as_fill_the_free_fetches() {
    assert_eq!(fetch::run_length(3, 128, 8), 1);
    assert_eq!(fetch::run_length(12, 4, 8), 3);
    assert_eq!(fetch::run_length(100, 4, 8), 8);
    assert_eq!(fetch::run_length(5, 0, 8), 5);
    assert_eq!(fetch::run_length(5, 0, 2), 2);
}

#[test]
fn writer_threads_write_the_blocks_fetched() {
    run(async {
        let dir = tempfile::tempdir().unwrap();
        let mut config = config(&dir, 64 << 20);
        config.disk.writer_threads = 2;
        let (store, data) = store_with(5 * BLOCK_SIZE as usize, &config, Some(dir)).await;
        let path = Path::from("f");
        let range = 100..5 * BLOCK_SIZE - 100;
        store.get_range(&path, range.clone()).await.unwrap();
        settled(&store).await;
        for block in 0..5 {
            let file = store.block_file(block).unwrap();
            assert_eq!(fs::metadata(file).unwrap().len(), file_len(BLOCK_SIZE));
        }
        let requests = store.requests();
        let bytes = store.get_range(&path, range.clone()).await.unwrap();
        assert_eq!(&bytes[..], &data[range.start as usize..range.end as usize]);
        assert_eq!(store.requests(), requests);
    })
}

/// `size` bytes unlike those of the test object.
fn other_bytes(size: usize) -> Vec<u8> {
    (0..size).map(|i| (i % 241) as u8 ^ 0x5a).collect()
}

#[test]
fn a_rewritten_object_is_read_anew_once_the_store_shows_it_changed() {
    run(async {
        let (store, data) = store(3 * BLOCK_SIZE as usize).await;
        let path = Path::from("f");
        let whole = 0..3 * BLOCK_SIZE;
        assert_eq!(
            &store.get_range(&path, whole.clone()).await.unwrap()[..],
            &data[..]
        );
        settled(&store).await;
        // Another writer rewrites it, of the same size; a listing shows its new entity tag.
        let rewritten = other_bytes(data.len());
        store
            .objects
            .put(&path, rewritten.clone().into())
            .await
            .unwrap();
        let listed: Vec<_> = futures::StreamExt::collect(store.list(None)).await;
        assert_eq!(listed.len(), 1);
        assert_eq!(
            &store.get_range(&path, whole.clone()).await.unwrap()[..],
            &rewritten[..]
        );
        settled(&store).await;
        // Rewritten again, shorter; a HEAD shows its new size.
        let shorter = data[..BLOCK_SIZE as usize].to_vec();
        store
            .objects
            .put(&path, shorter.clone().into())
            .await
            .unwrap();
        assert_eq!(store.head(&path).await.unwrap().size, BLOCK_SIZE);
        let read = store.get_range(&path, 0..BLOCK_SIZE).await.unwrap();
        assert_eq!(&read[..], &shorter[..]);
        assert!(store.get_range(&path, whole).await.is_err());
    })
}

#[test]
fn an_object_that_changes_while_it_is_read_fails_the_read() {
    run(async {
        let (store, data) = store(3 * BLOCK_SIZE as usize).await;
        let path = Path::from("f");
        store.get_range(&path, 0..10).await.unwrap();
        settled(&store).await;
        // Rewritten after its first block was cached: the rest is of another version.
        let rewritten = other_bytes(data.len());
        store
            .objects
            .put(&path, rewritten.clone().into())
            .await
            .unwrap();
        let whole = 0..3 * BLOCK_SIZE;
        let read = store.get_range(&path, whole.clone()).await;
        assert!(
            matches!(read, Err(object_store::Error::Precondition { .. })),
            "{read:?}"
        );
        // The cache forgot it: the next read is of the new version alone.
        assert_eq!(
            &store.get_range(&path, whole).await.unwrap()[..],
            &rewritten[..]
        );
    })
}

#[test]
fn writes_through_the_store_forget_what_it_cached_of_their_objects() {
    run(async {
        let (store, data) = store(3 * BLOCK_SIZE as usize).await;
        let (path, other) = (Path::from("f"), Path::from("g"));
        let whole = 0..3 * BLOCK_SIZE;
        let cache = |store: &TestStore| {
            let (store, whole) = (store.cached.clone(), whole.clone());
            async move {
                store.get_range(&Path::from("f"), whole).await.unwrap();
            }
        };
        let read = |store: &TestStore| {
            let (store, whole) = (store.cached.clone(), whole.clone());
            async move { store.get_range(&Path::from("f"), whole).await }
        };
        // A put, of other bytes of the same size.
        cache(&store).await;
        settled(&store).await;
        let put = other_bytes(data.len());
        store.put(&path, put.clone().into()).await.unwrap();
        assert_eq!(&read(&store).await.unwrap()[..], &put[..]);
        // A multipart upload of the original bytes.
        settled(&store).await;
        let mut upload = store.put_multipart(&path).await.unwrap();
        upload.put_part(data.clone().into()).await.unwrap();
        upload.complete().await.unwrap();
        assert_eq!(&read(&store).await.unwrap()[..], &data[..]);
        // A copy onto it, and a rename onto it.
        settled(&store).await;
        store.objects.put(&other, put.clone().into()).await.unwrap();
        store.copy(&other, &path).await.unwrap();
        assert_eq!(&read(&store).await.unwrap()[..], &put[..]);
        settled(&store).await;
        store
            .objects
            .put(&other, data.clone().into())
            .await
            .unwrap();
        store.rename(&other, &path).await.unwrap();
        assert_eq!(&read(&store).await.unwrap()[..], &data[..]);
        // A deletion.
        settled(&store).await;
        store.delete(&path).await.unwrap();
        assert!(matches!(
            read(&store).await,
            Err(object_store::Error::NotFound { .. })
        ));
    })
}

/// The options of a read of `range` that planning marks as a probe of all of it.
fn probe(range: std::ops::Range<u64>) -> GetOptions {
    probe_within(range.clone(), range)
}

/// The options of a read of `range` that planning marks as a probe of a piece of `within`.
fn probe_within(range: std::ops::Range<u64>, within: std::ops::Range<u64>) -> GetOptions {
    let mut options = bounded(range);
    options
        .extensions
        .insert(lakeserve_common_datafusion::scan::ProbeRead { within });
    options
}

#[test]
fn probe_prefetch_requires_enough_parallel_files_and_recent_store_measurements() {
    run(async {
        let (store, _) = store(1).await;
        let observe = |millis| {
            store.cache.io.latency(
                std::time::Duration::from_millis(millis),
                std::time::Instant::now(),
            );
        };
        let window = (super::MIN_BYTES_IN_FLIGHT / BLOCK_SIZE) as usize;
        for _ in 0..7 {
            observe(1);
        }
        assert_eq!(store.prefetch_limit(window + 1), 0);
        observe(1);
        assert_eq!(store.prefetch_limit(window), 0);
        assert_eq!(store.prefetch_limit(window + 1), 90_000);
        for _ in 0..9 {
            observe(100);
        }
        assert_eq!(store.prefetch_limit(1), 0);
        assert_eq!(store.prefetch_limit(window), 0);
        assert_eq!(store.prefetch_limit(window + 1), BLOCK_SIZE);
    })
}

#[cfg(target_os = "linux")]
#[test]
fn cached_probes_neither_fetch_nor_wait_for_disk() {
    run(async {
        let Some((store, data)) = store_of_open_files(0..BLOCK_SIZE).await else {
            return;
        };
        let mut meta = store.objects.head(&Path::from("f")).await.unwrap();
        let requests = store.requests();
        let blocking = store.cache.disk_blocking_read_bytes();
        let range = SLICE_SIZE - 20..SLICE_SIZE + 12;
        let before = store.cache.lookup_metrics();
        let bytes = store.cached_probe(&meta, &range).unwrap();
        assert_eq!(&bytes[..], &data[range.start as usize..range.end as usize]);
        let served = store.cache.lookup_metrics();
        assert!(served[1].2 > before[1].2);
        assert!(
            store
                .cached_probe(&meta, &(BLOCK_SIZE..BLOCK_SIZE + 32))
                .is_none()
        );
        assert!(
            store
                .cached_probe(&meta, &(meta.size..meta.size + 1))
                .is_none()
        );
        assert!(store.cached_probe(&meta, &(0..SLICE_SIZE + 1)).is_none());
        let tag = meta.e_tag.replace("other-version".into());
        assert!(store.cached_probe(&meta, &range).is_none());
        meta.e_tag = tag;
        let version = meta.version.replace("other-version".into());
        assert!(store.cached_probe(&meta, &range).is_none());
        meta.version = version;
        drop_pages(&store.block_file(0).unwrap());
        assert!(store.cached_probe(&meta, &range).is_none());
        assert_eq!(store.cache.lookup_metrics(), served);
        assert_eq!(store.cache.disk_blocking_read_bytes(), blocking);
        assert_eq!(store.requests(), requests);

        // Fetch two metadata slices. A read crossing their boundary must
        // succeed, but one extending into a missing slice must return nothing.
        let start = 2 * BLOCK_SIZE;
        store
            .get_opts(&meta.location, probe(start..start + 2 * SLICE_SIZE))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        settled(&store).await;
        let requests = store.requests();
        let across = start + range.start..start + range.end;
        let bytes = store.cached_probe(&meta, &across).unwrap();
        assert_eq!(
            &bytes[..],
            &data[across.start as usize..across.end as usize]
        );
        let end = start + 2 * SLICE_SIZE;
        assert!(store.cached_probe(&meta, &(end - 1..end + 1)).is_none());
        assert_eq!(store.requests(), requests);
    })
}

#[test]
fn a_probe_that_misses_fetches_its_whole_filter_for_probes_of_other_values() {
    run(async {
        let (store, data) = store(4 * BLOCK_SIZE as usize).await;
        let path = Path::from("f");
        store.learn().await;
        let requests = store.requests();
        // A Bloom filter of 200 KB in block 1, of which a probe reads one 32-byte block.
        let filter = BLOCK_SIZE + 1000..BLOCK_SIZE + 201_000;
        let read = |range: std::ops::Range<u64>| {
            let (store, path, filter) = (&store, &path, filter.clone());
            async move {
                let read = store.get_opts(path, probe_within(range, filter)).await;
                read.unwrap().bytes().await.unwrap()
            }
        };
        let first = BLOCK_SIZE + 150_000..BLOCK_SIZE + 150_032;
        let bytes = read(first.clone()).await;
        assert_eq!(&bytes[..], &data[first.start as usize..first.end as usize]);
        // The filter's slices came in one request, and probes of its other blocks find them.
        settled(&store).await;
        assert_eq!(store.requests(), requests + 1);
        for other in [
            BLOCK_SIZE + 1000..BLOCK_SIZE + 1032,
            BLOCK_SIZE + 200_900..BLOCK_SIZE + 200_932,
        ] {
            let bytes = read(other.clone()).await;
            assert_eq!(&bytes[..], &data[other.start as usize..other.end as usize]);
        }
        assert_eq!(store.requests(), requests + 1);
    })
}

#[test]
fn probes_are_fetched_in_slices_which_reads_of_the_same_bytes_find() {
    run(async {
        let (store, data) = store(4 * BLOCK_SIZE as usize).await;
        let path = Path::from("f");
        // A Bloom filter of 200 KB in block 1, which planning probes: four slices, one request.
        let filter = BLOCK_SIZE + 1000..BLOCK_SIZE + 201_000;
        let read = store.get_opts(&path, probe(filter.clone())).await.unwrap();
        let bytes = read.bytes().await.unwrap();
        assert_eq!(
            &bytes[..],
            &data[filter.start as usize..filter.end as usize]
        );
        assert_eq!(store.requests(), 1);
        assert_eq!(store.counters.snapshot().get_bytes, 4 * SLICE_SIZE);
        settled(&store).await;
        assert!(store.block_file(1).is_none());
        // A scan's read of the same filter finds the slices, and fetches no block.
        let bytes = store.get_range(&path, filter.clone()).await.unwrap();
        assert_eq!(
            &bytes[..],
            &data[filter.start as usize..filter.end as usize]
        );
        assert_eq!(store.requests(), 1);
        // A read of other bytes of the block fetches the block.
        store
            .get_range(&path, BLOCK_SIZE + 300_000..BLOCK_SIZE + 400_000)
            .await
            .unwrap();
        assert_eq!(store.requests(), 2);
    })
}

#[test]
fn prefetches_reuse_slices_instead_of_fetching_their_block() {
    run(async {
        let (store, data) = store(4 * BLOCK_SIZE as usize).await;
        let path = Path::from("f");
        let range = BLOCK_SIZE + 1000..BLOCK_SIZE + 201_000;
        store.get_opts(&path, probe(range.clone())).await.unwrap();
        settled(&store).await;
        let requests = store.requests();
        let fetched = store.cache.prefetch_fetched_bytes();
        assert!(store.prefetch(&path, std::slice::from_ref(&range), &Arc::default()));
        settled(&store).await;
        assert_eq!(store.requests(), requests);
        assert_eq!(store.cache.prefetch_fetched_bytes(), fetched);
        assert!(store.block_file(1).is_none());
        let read = store.get_range(&path, range.clone()).await.unwrap();
        assert_eq!(&read[..], &data[range.start as usize..range.end as usize]);
    })
}

#[test]
fn a_restarted_prefetch_of_what_slices_hold_fetches_nothing() {
    run(async {
        let dir = tempfile::tempdir().unwrap();
        let config = config(&dir, 64 << 20);
        let (store, data) = store_with(4 * BLOCK_SIZE as usize, &config, None).await;
        let path = Path::from("f");
        let range = BLOCK_SIZE + 1000..BLOCK_SIZE + 201_000;
        store.get_opts(&path, probe(range.clone())).await.unwrap();
        settled(&store).await;
        let meta = store.objects.head(&path).await.unwrap();
        let restarted = cached(&store.counted, &config);
        restarted
            .cache
            .preload_tiny_reads("memory://test/", &meta, []);
        let requests = store.requests();
        assert!(restarted.prefetch(&path, std::slice::from_ref(&range), &Arc::default()));
        let read = restarted.get_range(&path, range.clone()).await.unwrap();
        assert_eq!(&read[..], &data[range.start as usize..range.end as usize]);
        assert_eq!(store.requests(), requests);
    })
}

#[test]
fn no_fill_batches_share_block_fetches_with_tiny_ranges() {
    run(async {
        let (store, data) = store(2 * BLOCK_SIZE as usize).await;
        store.learn().await;
        let reader = store.without_fill();
        let path = Path::from("f");
        let ranges = [0..8192, 4..12];
        for _ in 0..32 {
            settled(&store).await;
            let requests = store.requests();
            let reads = reader.get_ranges(&path, &ranges).await.unwrap();
            for (range, bytes) in ranges.iter().zip(reads) {
                assert_eq!(&bytes[..], &data[range.start as usize..range.end as usize]);
            }
            assert_eq!(store.requests(), requests + 1);
        }
        assert_eq!(store.cache.disk_write_bytes(), 0);
    })
}

#[test]
fn tiny_reads_reuse_mixed_cached_blocks_and_slices() {
    run(async {
        let (store, data) = store(4 * BLOCK_SIZE as usize).await;
        let path = Path::from("f");
        store
            .get_opts(&path, probe(BLOCK_SIZE..BLOCK_SIZE + SLICE_SIZE))
            .await
            .unwrap();
        store.get_range(&path, 0..BLOCK_SIZE).await.unwrap();
        settled(&store).await;
        let requests = store.requests();
        let range = BLOCK_SIZE - 500..BLOCK_SIZE + 500;
        let read = store.get_range(&path, range.clone()).await.unwrap();
        assert_eq!(&read[..], &data[range.start as usize..range.end as usize]);
        assert_eq!(store.requests(), requests);
        let reads = store
            .get_ranges(&path, std::slice::from_ref(&range))
            .await
            .unwrap();
        assert_eq!(
            &reads[0][..],
            &data[range.start as usize..range.end as usize]
        );
        assert_eq!(store.requests(), requests);
    })
}

#[test]
fn mixed_blocks_and_slices_preserve_range_order() {
    run(async {
        let (store, data) = store(4 * BLOCK_SIZE as usize).await;
        let path = Path::from("f");
        let filter = BLOCK_SIZE..BLOCK_SIZE + 201_000;
        store.get_opts(&path, probe(filter.clone())).await.unwrap();
        settled(&store).await;
        let range = BLOCK_SIZE - 1000..filter.end;
        let requests = store.requests();
        let bytes = store.get_range(&path, range.clone()).await.unwrap();
        assert_eq!(&bytes[..], &data[range.start as usize..range.end as usize]);
        assert_eq!(store.requests(), requests + 1);
        settled(&store).await;
        assert!(store.block_file(1).is_none());
        let requests = store.requests();
        let ranges = [filter, range, BLOCK_SIZE - 3000..BLOCK_SIZE + 3000];
        let reads = store.get_ranges(&path, &ranges).await.unwrap();
        for (range, bytes) in ranges.into_iter().zip(reads) {
            assert_eq!(&bytes[..], &data[range.start as usize..range.end as usize]);
        }
        assert_eq!(store.requests(), requests);
    })
}

#[test]
fn a_restarted_process_finds_the_slices_of_probes_for_reads_of_the_same_bytes() {
    run(async {
        let dir = tempfile::tempdir().unwrap();
        let config = config(&dir, 64 << 20);
        let (store, data) = store_with(4 * BLOCK_SIZE as usize, &config, None).await;
        let path = Path::from("f");
        let filter = BLOCK_SIZE + 1000..BLOCK_SIZE + 201_000;
        store.get_opts(&path, probe(filter.clone())).await.unwrap();
        settled(&store).await;
        let restarted = TestStore {
            cached: cached(&store.counted, &config),
            dir: Some(dir),
            ..store
        };
        // The object's metadata tells that slices of it are kept.
        let requests = restarted.requests();
        let bytes = restarted.get_range(&path, filter.clone()).await.unwrap();
        assert_eq!(
            &bytes[..],
            &data[filter.start as usize..filter.end as usize]
        );
        assert_eq!(restarted.requests(), requests);
    })
}

#[test]
fn footers_and_tiny_reads_are_kept_in_slices_across_a_restart() {
    run(async {
        let dir = tempfile::tempdir().unwrap();
        let config = config(&dir, 64 << 20);
        let size = 3 * BLOCK_SIZE + 5000;
        let (store, data) = store_with(size as usize, &config, None).await;
        let path = Path::from("f");
        store.learn().await;
        // The footer, the last 512 KiB, in one request for its slices, and a tiny read's slice.
        let footer = size - (512 << 10)..size;
        let read = store.get_range(&path, footer.clone()).await.unwrap();
        assert_eq!(&read[..], &data[footer.start as usize..]);
        let tiny = 100_000..100_032;
        let read = store.get_range(&path, tiny.clone()).await.unwrap();
        assert_eq!(&read[..], &data[100_000..100_032]);
        assert_eq!(store.requests(), 1 + 2);
        settled(&store).await;
        let restarted = TestStore {
            cached: cached(&store.counted, &config),
            dir: Some(dir),
            ..store
        };
        let requests = restarted.requests();
        let read = restarted.get_range(&path, footer.clone()).await.unwrap();
        assert_eq!(&read[..], &data[footer.start as usize..]);
        let read = restarted.get_range(&path, tiny).await.unwrap();
        assert_eq!(&read[..], &data[100_000..100_032]);
        assert_eq!(restarted.requests(), requests);
    })
}

#[test]
fn preloaded_and_head_metadata_recover_persisted_slices() {
    run(async {
        let dir = tempfile::tempdir().unwrap();
        let config = config(&dir, 64 << 20);
        let (store, data) = store_with(4 * BLOCK_SIZE as usize, &config, None).await;
        let path = Path::from("f");
        let filter = BLOCK_SIZE + 1000..BLOCK_SIZE + 201_000;
        store.get_opts(&path, probe(filter.clone())).await.unwrap();
        settled(&store).await;
        let meta = store.objects.head(&path).await.unwrap();
        for preload in [true, false] {
            let restarted = cached(&store.counted, &config);
            if preload {
                restarted
                    .cache
                    .preload_tiny_reads("memory://test/", &meta, []);
            } else {
                restarted.head(&path).await.unwrap();
            }
            let requests = store.requests();
            let bytes = restarted.get_range(&path, filter.clone()).await.unwrap();
            assert_eq!(
                &bytes[..],
                &data[filter.start as usize..filter.end as usize]
            );
            assert_eq!(store.requests(), requests);
        }
    })
}

#[test]
fn slices_have_a_share_of_the_disk_that_blocks_do_not_evict() {
    run(async {
        let dir = tempfile::tempdir().unwrap();
        // Room for three blocks, and as much for slices.
        let (store, data) = store_with(
            40 * BLOCK_SIZE as usize,
            &config(&dir, 3 * BLOCK_DISK),
            Some(dir),
        )
        .await;
        let path = Path::from("f");
        let filter = 100..60_000;
        store.get_opts(&path, probe(filter.clone())).await.unwrap();
        settled(&store).await;
        // A scan of thirty blocks, a block each.
        for block in 10..40 {
            let start = block * BLOCK_SIZE;
            store
                .get_range(&path, start..start + BLOCK_SIZE - 100)
                .await
                .unwrap();
            settled(&store).await;
        }
        let requests = store.requests();
        let read = store.get_opts(&path, probe(filter.clone())).await.unwrap();
        let bytes = read.bytes().await.unwrap();
        assert_eq!(
            &bytes[..],
            &data[filter.start as usize..filter.end as usize]
        );
        assert_eq!(store.requests(), requests);
    })
}

/// Reads `range` of the test object and checks its bytes against `data`.
async fn read(store: &TestStore, data: &[u8], range: std::ops::Range<u64>) {
    let bytes = store.get_range(&Path::from("f"), range.clone()).await;
    assert_eq!(
        &bytes.unwrap()[..],
        &data[range.start as usize..range.end as usize]
    );
}

/// Keep completions queued so tests can check their admission without timing a task.
fn hold_completions(cache: &BlockCache) -> tokio::sync::SemaphorePermit<'_> {
    let permits = cache.fetches.available_permits() / 2;
    let held = cache.fetches.try_acquire_many(permits as u32).unwrap();
    assert!(!completion::has_room(cache));
    held
}

#[tokio::test(start_paused = true)]
async fn cold_probes_arriving_after_headers_share_the_body() {
    use object_store::throttle::{ThrottleConfig, ThrottledStore};
    let (mut store, data) = store(SLICE_SIZE as usize).await;
    store.cached.inner = Arc::new(ThrottledStore::new(
        Arc::clone(&store.counted),
        ThrottleConfig {
            wait_get_per_byte: std::time::Duration::from_micros(1),
            ..Default::default()
        },
    ));
    let path = Path::from("f");
    let mut first = store.get_opts(&path, probe(16..40));
    assert!(futures::poll!(&mut first).is_pending());
    // The request is made by a task of its own.
    tokio::task::yield_now().await;
    assert_eq!(store.requests(), 1);
    let next = store.get_opts(&path, probe(0..88));
    let (a, b) = futures::try_join!(first, next).unwrap();
    assert_eq!(&a.bytes().await.unwrap()[..], &data[16..40]);
    assert_eq!(&b.bytes().await.unwrap()[..], &data[..88]);
    assert_eq!(store.requests(), 1);
}

#[tokio::test(start_paused = true)]
async fn failed_cold_probes_can_be_retried() {
    let (store, data) = slow_store().await;
    let path = Path::from("missing");
    let (a, b) = futures::join!(
        store.get_opts(&path, probe(0..4)),
        store.get_opts(&path, probe(4..8))
    );
    for result in [a, b] {
        assert!(matches!(result, Err(object_store::Error::NotFound { .. })));
    }
    store.objects.put(&path, data.clone().into()).await.unwrap();
    let bytes = store
        .get_opts(&path, probe(0..4))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(&bytes[..], &data[..4]);
}

#[tokio::test(start_paused = true)]
async fn cold_probe_waiters_recheck_the_object_version() {
    let (store, _) = slow_store().await;
    let path = Path::from("f");
    let mut first = store.get_opts(&path, probe(0..123));
    let mut next = store.get_opts(&path, probe(64..128));
    assert!(futures::poll!(&mut first).is_pending());
    assert!(futures::poll!(&mut next).is_pending());
    first.await.unwrap().bytes().await.unwrap();
    // Replace the object before the waiter sees the first read's result.
    store.put(&path, vec![42; 256].into()).await.unwrap();
    let bytes = next.await.unwrap().bytes().await.unwrap();
    assert_eq!(&bytes[..], &[42; 64]);
}

#[tokio::test(start_paused = true)]
async fn cold_probes_without_fill_do_not_hold_up_other_readers() {
    let (store, data) = slow_store().await;
    let path = Path::from("f");
    let skip = store.without_fill();
    let mut read = skip.get_opts(&path, probe(0..123));
    assert!(futures::poll!(&mut read).is_pending());
    let next = store.get_opts(&path, probe(64..128));
    let bytes = tokio::time::timeout(std::time::Duration::from_secs(1), next)
        .await
        .unwrap()
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(&bytes[..], &data[64..128]);
    assert_eq!(
        &read.await.unwrap().bytes().await.unwrap()[..],
        &data[..123]
    );
    assert_eq!(store.requests(), 2);
}

/// Delay the store's response so the reads overlap even with an in-memory store.
async fn slow_store() -> (TestStore, Vec<u8>) {
    let (store, data) = store(2 * SLICE_SIZE as usize).await;
    (slowed(store), data)
}

async fn slow_store_without_a_directory() -> (TestStore, Vec<u8>) {
    let config = BlockCacheConfig::default();
    let (store, data) = store_with(2 * SLICE_SIZE as usize, &config, None).await;
    (slowed(store), data)
}

/// `store`, whose requests take 10 ms.
fn slowed(mut store: TestStore) -> TestStore {
    use object_store::throttle::{ThrottleConfig, ThrottledStore};

    store.cached.inner = Arc::new(ThrottledStore::new(
        Arc::clone(&store.counted),
        ThrottleConfig {
            wait_get_per_call: std::time::Duration::from_millis(10),
            ..Default::default()
        },
    ));
    store
}

#[tokio::test(start_paused = true)]
async fn cold_probes_of_the_same_slices_share_one_request() {
    use lakeserve_common_datafusion::scan::MetadataReads;

    let (store, data) = slow_store().await;
    let path = Path::from("f");
    let probes = MetadataReads::new(Arc::new(store.cached.clone()));
    // The planner and the filter sample need different parts of the same footer.
    let reads =
        try_join_all((0..8).map(|i| probes.get_range(&path, SLICE_SIZE + i..2 * SLICE_SIZE)));
    for (i, bytes) in reads.await.unwrap().into_iter().enumerate() {
        assert_eq!(&bytes[..], &data[SLICE_SIZE as usize + i..]);
    }
    assert_eq!(store.requests(), 1);
    assert_eq!(store.counters.snapshot().get_bytes, SLICE_SIZE);
    read(&store, &data, SLICE_SIZE..2 * SLICE_SIZE).await;
    assert_eq!(store.requests(), 1);
}

#[tokio::test(start_paused = true)]
async fn cancelling_the_first_cold_probe_releases_its_waiters() {
    let (store, data) = slow_store().await;
    let path = Path::from("f");
    let mut first = store.get_opts(&path, probe(0..123));
    let mut next = store.get_opts(&path, probe(64..128));
    assert!(futures::poll!(&mut first).is_pending());
    assert!(futures::poll!(&mut next).is_pending());
    drop(first);
    let bytes = next.await.unwrap().bytes().await.unwrap();
    assert_eq!(&bytes[..], &data[64..128]);
    assert_eq!(store.requests(), 1);
}

/// As the inputs of a join do: the reader that came first is not polled again before the one that
/// waits for its request has finished.
#[tokio::test(start_paused = true)]
async fn a_first_cold_probe_that_is_not_polled_holds_up_no_other() {
    let (store, data) = slow_store().await;
    let path = Path::from("f");
    let mut first = store.get_opts(&path, probe(0..123));
    assert!(futures::poll!(&mut first).is_pending());
    let next = store.get_opts(&path, probe(64..128));
    let bytes = tokio::time::timeout(std::time::Duration::from_secs(1), next)
        .await
        .unwrap()
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(&bytes[..], &data[64..128]);
    assert_eq!(
        &first.await.unwrap().bytes().await.unwrap()[..],
        &data[..123]
    );
    assert_eq!(store.requests(), 1);
}

#[tokio::test(start_paused = true)]
async fn cold_probes_of_different_slices_do_not_wait_for_each_other() {
    let (store, data) = slow_store().await;
    let path = Path::from("f");
    let mut first = store.get_opts(&path, probe(0..123));
    assert!(futures::poll!(&mut first).is_pending());
    // Leave the first read unpolled while the second finishes.
    let next = store.get_opts(&path, probe(SLICE_SIZE..2 * SLICE_SIZE));
    let bytes = tokio::time::timeout(std::time::Duration::from_secs(1), next)
        .await
        .unwrap()
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(&bytes[..], &data[SLICE_SIZE as usize..]);
    assert_eq!(
        &first.await.unwrap().bytes().await.unwrap()[..],
        &data[..123]
    );
    assert_eq!(store.requests(), 2);
}

#[test]
fn concurrent_metadata_probes_share_slices_without_completing_data_blocks() {
    use lakeserve_common_datafusion::scan::MetadataReads;

    run(async {
        let dir = tempfile::tempdir().unwrap();
        let config = BlockCacheConfig {
            prefetch: BlockCachePrefetchConfig::default(),
            ..config(&dir, 64 << 20)
        };
        let (store, data) = store_with(BLOCK_SIZE as usize, &config, Some(dir)).await;
        let _held = hold_completions(&store.cache);
        let path = Path::from("f");
        let probes = MetadataReads::new(Arc::new(store.cached.clone()));
        // A directory suffix is an exact read that also learns the object's version.
        let suffix = GetOptions::new().with_range(Some(GetRange::Suffix(32768)));
        let tail = probes
            .get_opts(&path, suffix)
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        assert_eq!(&tail[..], &data[data.len() - 32768..]);
        let range = SLICE_SIZE - 7000..SLICE_SIZE + 9384;
        let reads = try_join_all((0..8).map(|_| probes.get_range(&path, range.clone())));
        for bytes in reads.await.unwrap() {
            assert_eq!(&bytes[..], &data[range.start as usize..range.end as usize]);
        }
        settled(&store).await;
        assert_eq!(store.requests(), 2);
        assert_eq!(store.counters.snapshot().get_bytes, 32768 + 2 * SLICE_SIZE);
        assert_eq!((store.slice_files(true), store.slice_files(false)), (0, 2));
        assert_eq!(store.cache.pending_completions(), 0);
        // An overlapping dictionary page finds those slices on the next lookup.
        read(&store, &data, SLICE_SIZE..2 * SLICE_SIZE).await;
        assert_eq!(store.requests(), 2);
    })
}

#[test]
fn caller_cached_ranges_cross_slices_without_overfetch() {
    run(async {
        let dir = tempfile::tempdir().unwrap();
        let config = BlockCacheConfig {
            prefetch: BlockCachePrefetchConfig::default(),
            ..config(&dir, 64 << 20)
        };
        let (store, data) = store_with(BLOCK_SIZE as usize, &config, Some(dir)).await;
        let path = Path::from("f");
        let range = SLICE_SIZE - 7000..SLICE_SIZE + 9384;
        for _ in 0..2 {
            let mut options = GetOptions::new().with_range(Some(GetRange::Bounded(range.clone())));
            options.extensions.insert(CacheFill::Bypass);
            let bytes = store
                .get_opts(&path, options)
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap();
            assert_eq!(&bytes[..], &data[range.start as usize..range.end as usize]);
        }
        settled(&store).await;
        assert_eq!(store.requests(), 2);
        assert_eq!(
            store.counters.snapshot().get_bytes,
            2 * (range.end - range.start)
        );
        assert_eq!((store.slice_files(true), store.slice_files(false)), (0, 0));
        assert_eq!(store.cache.pending_completions(), 0);
    })
}

#[test]
fn row_selection_defers_completion_until_reads_cover_half_a_block() {
    use datafusion::datasource::listing::PartitionedFile;
    use datafusion::datasource::physical_plan::parquet::ParquetRowSelection;
    use datafusion::parquet::arrow::arrow_reader::{RowSelection, RowSelector};
    use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
    use datafusion::prelude::SessionContext;

    run(async {
        let dir = tempfile::tempdir().unwrap();
        let config = BlockCacheConfig {
            prefetch: BlockCachePrefetchConfig::default(),
            ..config(&dir, 64 << 20)
        };
        let size = 2 * BLOCK_SIZE + 4 * SLICE_SIZE;
        let (store, data) = store_with(size as usize, &config, Some(dir)).await;
        let cache = &store.cache;
        let held = hold_completions(cache);
        let path = Path::from("f");
        let served = cache.serve(
            Arc::clone(&store.counted),
            &url::Url::parse("memory://test").unwrap(),
        );
        let plain = PartitionedFile::new_from_meta(served.head(&path).await.unwrap());
        let selected = plain
            .clone()
            .with_extension(ParquetRowSelection::new(RowSelection::from(vec![
                RowSelector::select(1),
                RowSelector::skip(4095),
            ])));
        let metadata = SessionContext::new()
            .runtime_env()
            .cache_manager
            .get_file_metadata_cache();
        let factory = crate::parquet_reader_factory(cache, served, metadata, None, None, true);
        let metrics = ExecutionPlanMetricsSet::new();
        let mut ahead = factory.create_prefetch(0, &selected).unwrap();
        let mut reader = factory.create_reader(0, selected, None, &metrics).unwrap();

        // Read ahead in the first block and demand one slice from the short last block.
        let first = 0..SLICE_SIZE;
        let tail = 2 * BLOCK_SIZE..2 * BLOCK_SIZE + SLICE_SIZE;
        assert!(ahead.prefetch(std::slice::from_ref(&first)));
        let ranges = vec![tail, first];
        for _ in 0..2 {
            let pages = reader.get_byte_ranges(ranges.clone()).await.unwrap();
            for (bytes, range) in pages.iter().zip(&ranges) {
                assert_eq!(&bytes[..], &data[range.start as usize..range.end as usize]);
            }
        }
        settled(&store).await;
        assert_eq!(store.counters.snapshot().get_bytes, 2 * SLICE_SIZE);
        assert_eq!(cache.pending_completions(), 0);

        // Additional reads in the same block eventually justify fetching the rest.
        reader
            .get_bytes(SLICE_SIZE..BLOCK_SIZE / 2 - SLICE_SIZE)
            .await
            .unwrap();
        settled(&store).await;
        assert_eq!(cache.pending_completions(), 0);
        reader
            .get_bytes(BLOCK_SIZE / 2 - SLICE_SIZE..BLOCK_SIZE / 2)
            .await
            .unwrap();
        assert_eq!(cache.pending_completions(), 1);
        // Ordinary readers from this same factory retain the normal completion policy.
        let mut plain = factory.create_reader(0, plain, None, &metrics).unwrap();
        plain
            .get_bytes(BLOCK_SIZE..BLOCK_SIZE + SLICE_SIZE)
            .await
            .unwrap();
        assert_eq!(cache.pending_completions(), 2);
        drop(held);
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while cache.pending_completions() != 0
                || cache.completed_bytes() < BLOCK_SIZE + BLOCK_SIZE / 2 - SLICE_SIZE
            {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        settled(&store).await;
        assert_eq!(
            store.counters.snapshot().get_bytes,
            2 * BLOCK_SIZE + SLICE_SIZE
        );
    })
}

#[test]
fn the_rest_of_a_block_read_in_part_is_fetched_in_the_room_reads_leave() {
    run(async {
        let dir = tempfile::tempdir().unwrap();
        let config = BlockCacheConfig {
            prefetch: BlockCachePrefetchConfig::default(),
            ..config(&dir, 64 << 20)
        };
        let (store, data) = store_with(4 * BLOCK_SIZE as usize, &config, Some(dir)).await;
        store.learn().await;
        // A column chunk of 200 KB in block 1 fetches its four slices; the rest of the block
        // arrives in the room the read leaves, which may be before the read returns, and the
        // block is one file again. Each byte of it is fetched once.
        let chunk = BLOCK_SIZE + 100_000..BLOCK_SIZE + 300_000;
        read(&store, &data, chunk).await;
        // The slices' files go on a blocking thread after the block is written.
        for _ in 0..1000 {
            settled(&store).await;
            if store.cache.pending_completions() == 0
                && store.block_file(1).is_some()
                && store.slice_files(true) == 0
            {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert!(store.block_file(1).is_some());
        assert_eq!(store.slice_files(true), 0);
        assert_eq!(store.counters.snapshot().get_bytes, BLOCK_SIZE);
        assert_eq!(store.cache.completed_bytes(), BLOCK_SIZE - 4 * SLICE_SIZE);
        let completed = store.requests();
        read(&store, &data, BLOCK_SIZE..2 * BLOCK_SIZE).await;
        assert_eq!(store.requests(), completed);
    });
}

#[test]
fn completions_wait_while_reads_keep_the_bytes_in_flight_busy() {
    run(async {
        let (store, _) = store(BLOCK_SIZE as usize).await;
        let cache = &store.cache;
        assert!(completion::has_room(cache));
        // Reads hold all but less than a block of what the cache keeps in flight.
        let held = (cache.bytes_in_flight() - BLOCK_SIZE) / SLICE_SIZE + 1;
        let reads = cache.fetches.try_acquire_many(held as u32).unwrap();
        assert!(!completion::has_room(cache));
        drop(reads);
        assert!(completion::has_room(cache));
    });
}

#[test]
fn the_bytes_of_ranges_the_cache_holds_count_by_block_and_slice() {
    run(async {
        let (store, data) = store(4 * BLOCK_SIZE as usize).await;
        let path = Path::from("f");
        let held =
            |range: std::ops::Range<u64>| store.cached_bytes(&path, std::slice::from_ref(&range));
        // Of an object that no read has learned, none.
        assert_eq!(held(0..BLOCK_SIZE), 0);
        store.learn().await;
        // Block 0 whole, and a chunk of block 1, which takes its four slices.
        read(&store, &data, 0..BLOCK_SIZE).await;
        let chunk = BLOCK_SIZE + 100_000..BLOCK_SIZE + 300_000;
        read(&store, &data, chunk.clone()).await;
        settled(&store).await;
        assert_eq!(held(0..BLOCK_SIZE), BLOCK_SIZE);
        assert_eq!(
            store.cached_bytes(&path, &[100..1100, chunk]),
            1000 + 200_000
        );
        assert_eq!(held(BLOCK_SIZE..2 * BLOCK_SIZE), 4 * SLICE_SIZE);
        assert_eq!(held(2 * BLOCK_SIZE..3 * BLOCK_SIZE), 0);
    });
}

#[test]
fn a_read_of_little_of_a_block_fetches_its_slices_and_no_more() {
    run(async {
        let (store, data) = store(4 * BLOCK_SIZE as usize).await;
        store.learn().await;
        let requests = store.requests();
        // A column chunk of 200 KB in block 1: four slices, one request.
        let chunk = BLOCK_SIZE + 100_000..BLOCK_SIZE + 300_000;
        read(&store, &data, chunk.clone()).await;
        assert_eq!(store.requests(), requests + 1);
        assert_eq!(store.counters.snapshot().get_bytes, 4 * SLICE_SIZE);
        settled(&store).await;
        // They are kept as data slices, in the room of blocks, and no block is.
        assert!(store.block_file(1).is_none());
        assert_eq!((store.slice_files(true), store.slice_files(false)), (4, 0));
        // The read again, reads within it, tiny ones and probes too, find the slices.
        read(&store, &data, chunk.clone()).await;
        read(&store, &data, chunk.start + 5000..chunk.end - 5000).await;
        read(&store, &data, chunk.start + 70_000..chunk.start + 70_010).await;
        let path = Path::from("f");
        let probed = store.get_opts(&path, probe(chunk.clone())).await;
        let bytes = probed.unwrap().bytes().await.unwrap();
        assert_eq!(&bytes[..], &data[chunk.start as usize..chunk.end as usize]);
        assert_eq!(store.requests(), requests + 1);
        // A read of other bytes of the block fetches those alone.
        read(
            &store,
            &data,
            BLOCK_SIZE + 1_000_000..BLOCK_SIZE + 1_050_000,
        )
        .await;
        assert_eq!(store.requests(), requests + 2);
        assert_eq!(store.counters.snapshot().get_bytes, 6 * SLICE_SIZE);
    })
}

#[test]
fn the_read_that_learns_an_object_fetches_the_slices_of_what_it_reads() {
    run(async {
        let (store, data) = store(4 * BLOCK_SIZE as usize).await;
        let chunk = BLOCK_SIZE + 100_000..BLOCK_SIZE + 300_000;
        read(&store, &data, chunk.clone()).await;
        assert_eq!(store.requests(), 1);
        assert_eq!(store.counters.snapshot().get_bytes, 4 * SLICE_SIZE);
        settled(&store).await;
        read(&store, &data, chunk).await;
        assert_eq!(store.requests(), 1);
    })
}

#[test]
fn a_read_takes_the_slices_around_the_blocks_it_covers_in_their_requests() {
    run(async {
        let (store, data) = store(4 * BLOCK_SIZE as usize).await;
        store.learn().await;
        let requests = store.requests();
        // The last four slices of block 0, blocks 1 and 2, and two slices of block 3.
        let range = BLOCK_SIZE - 200_000..3 * BLOCK_SIZE + 100_000;
        read(&store, &data, range.clone()).await;
        // With fetches to spare, a request for each block, the slices next to it with it.
        assert_eq!(store.requests(), requests + 2);
        assert_eq!(
            store.counters.snapshot().get_bytes,
            2 * BLOCK_SIZE + 6 * SLICE_SIZE
        );
        settled(&store).await;
        let blocks = (0..4).filter(|&block| store.block_file(block).is_some());
        assert_eq!(blocks.collect::<Vec<_>>(), [1, 2]);
        assert_eq!(store.slice_files(true), 6);
        read(&store, &data, range).await;
        assert_eq!(store.requests(), requests + 2);
    })
}

#[test]
fn slices_on_both_sides_of_a_few_that_no_range_covers_come_in_one_request() {
    run(async {
        let (store, data) = store(4 * BLOCK_SIZE as usize).await;
        store.learn().await;
        let path = Path::from("f");
        let (requests, b) = (store.requests(), BLOCK_SIZE);
        // Slices 0 and 1, and 4 to 6, of block 1: the two between them come along.
        let ranges = [b..b + 100_000, b + 300_000..b + 400_000];
        let parts = store.get_ranges(&path, &ranges).await.unwrap();
        for (part, range) in parts.iter().zip(&ranges) {
            assert_eq!(&part[..], &data[range.start as usize..range.end as usize]);
        }
        assert_eq!(store.requests(), requests + 1);
        assert_eq!(store.counters.snapshot().get_bytes, 7 * SLICE_SIZE);
        // Slices 0 and 1, and 15 and 16, of block 2: a megabyte apart, a request each.
        let ranges = [2 * b..2 * b + 100_000, 2 * b + 1_000_000..2 * b + 1_100_000];
        store.get_ranges(&path, &ranges).await.unwrap();
        assert_eq!(store.requests(), requests + 3);
        assert_eq!(store.counters.snapshot().get_bytes, 11 * SLICE_SIZE);
    })
}

#[test]
fn a_read_that_leaves_few_slices_of_a_block_out_fetches_the_block() {
    run(async {
        let (store, data) = store(4 * BLOCK_SIZE as usize).await;
        store.learn().await;
        let requests = store.requests();
        // All but the first three slices of block 1.
        read(&store, &data, BLOCK_SIZE + 200_000..2 * BLOCK_SIZE - 10).await;
        assert_eq!(store.requests(), requests + 1);
        assert_eq!(store.counters.snapshot().get_bytes, BLOCK_SIZE);
        settled(&store).await;
        assert!(store.block_file(1).is_some());
        assert_eq!(store.slice_files(true), 0);
    })
}

#[test]
fn the_slices_that_complete_a_block_make_it_one_file() {
    run(async {
        let (store, data) = store(4 * BLOCK_SIZE as usize).await;
        store.learn().await;
        let requests = store.requests();
        // A row group ends in block 1, and the next begins there: a scan reads the block in two
        // parts, and fetches each of its bytes once.
        read(&store, &data, 100..BLOCK_SIZE + 500_000).await;
        settled(&store).await;
        assert_eq!(store.slice_files(true), 8);
        read(&store, &data, BLOCK_SIZE + 500_000..3 * BLOCK_SIZE - 100).await;
        assert_eq!(store.counters.snapshot().get_bytes, 3 * BLOCK_SIZE);
        // The first read took block 0 and the slices with it, the second the rest of block 1
        // with block 2: as many requests as blocks.
        assert_eq!(store.requests(), requests + 2);
        // Block 1 is written as one file, as the others are, and its slices go.
        for _ in 0..1000 {
            settled(&store).await;
            if store.block_file(1).is_some() && store.slice_files(true) == 0 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert!((0..3).all(|block| store.block_file(block).is_some()));
        assert_eq!(store.slice_files(true), 0);
        let block = store.block_file(1).unwrap();
        assert_eq!(fs::metadata(block).unwrap().len(), file_len(BLOCK_SIZE));
        read(&store, &data, 100..3 * BLOCK_SIZE - 100).await;
        read(&store, &data, BLOCK_SIZE + 400_000..BLOCK_SIZE + 600_000).await;
        assert_eq!(store.requests(), requests + 2);
    })
}

#[test]
fn a_read_whose_slices_went_into_their_block_reads_the_block() {
    run(async {
        let (store, data) = store(4 * BLOCK_SIZE as usize).await;
        store.learn().await;
        let path = Path::from("f");
        read(&store, &data, BLOCK_SIZE..BLOCK_SIZE + 500_000).await;
        settled(&store).await;
        // A read is opened of the slices' files, and reads them only once it is polled.
        let range = BLOCK_SIZE + 100_000..BLOCK_SIZE + 300_000;
        let opened = store.get_opts(&path, bounded(range.clone())).await.unwrap();
        // Meanwhile another read completes the block, and the slices' files go.
        read(&store, &data, BLOCK_SIZE + 500_000..2 * BLOCK_SIZE - 100).await;
        for _ in 0..1000 {
            settled(&store).await;
            if store.block_file(1).is_some() && store.slice_files(true) == 0 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert!(store.block_file(1).is_some());
        assert_eq!(store.slice_files(true), 0);
        // The opened read takes its pieces from the block: no request, and no slice again.
        let requests = store.requests();
        let bytes = opened.bytes().await.unwrap();
        assert_eq!(&bytes[..], &data[range.start as usize..range.end as usize]);
        assert_eq!(store.requests(), requests);
        settled(&store).await;
        assert_eq!(store.slice_files(true), 0);
    })
}

#[test]
fn prefetches_fetch_the_slices_of_the_blocks_that_their_ranges_cover_little_of() {
    run(async {
        let (store, data) = store(4 * BLOCK_SIZE as usize).await;
        store.learn().await;
        let (path, requests) = (Path::from("f"), store.requests());
        let chunk = BLOCK_SIZE + 100_000..BLOCK_SIZE + 300_000;
        let scope = Arc::default();
        assert!(store.prefetch(&path, std::slice::from_ref(&chunk), &scope));
        settled(&store).await;
        assert_eq!(store.requests(), requests + 1);
        assert_eq!(store.cache.prefetch_fetched_bytes(), 4 * SLICE_SIZE);
        assert_eq!(store.cache.prefetch_held_bytes(), 4 * SLICE_SIZE);
        assert!(store.block_file(1).is_none());
        // The read that follows takes what was kept for it.
        let parts = store.get_ranges(&path, std::slice::from_ref(&chunk));
        assert_eq!(
            &parts.await.unwrap()[0][..],
            &data[chunk.start as usize..chunk.end as usize]
        );
        assert_eq!(store.requests(), requests + 1);
        assert_eq!(store.cache.prefetch_held_bytes(), 0);
    })
}

#[test]
fn a_restarted_process_finds_the_data_slices_it_kept() {
    run(async {
        let dir = tempfile::tempdir().unwrap();
        let config = config(&dir, 64 << 20);
        let (store, data) = store_with(4 * BLOCK_SIZE as usize, &config, None).await;
        let chunk = BLOCK_SIZE + 100_000..BLOCK_SIZE + 300_000;
        read(&store, &data, chunk.clone()).await;
        settled(&store).await;
        let restarted = TestStore {
            cached: cached(&store.counted, &config),
            dir: Some(dir),
            ..store
        };
        let requests = restarted.requests();
        assert_eq!(restarted.slice_files(true), 4);
        read(&restarted, &data, chunk.clone()).await;
        assert_eq!(restarted.requests(), requests);
        // What they do not hold of the block is fetched to the slice.
        read(&restarted, &data, chunk.end..chunk.end + 100_000).await;
        assert_eq!(restarted.requests(), requests + 1);
        assert_eq!(restarted.counters.snapshot().get_bytes, 6 * SLICE_SIZE);
    })
}

#[test]
fn data_slices_take_the_room_of_blocks_and_none_of_that_of_small_reads() {
    run(async {
        let dir = tempfile::tempdir().unwrap();
        // Room for three blocks, or ninety slices, and as much for the slices of small reads.
        let capacity = 3 * BLOCK_DISK;
        let (store, data) =
            store_with(40 * BLOCK_SIZE as usize, &config(&dir, capacity), Some(dir)).await;
        let path = Path::from("f");
        let filter = 100..60_000;
        store.get_opts(&path, probe(filter.clone())).await.unwrap();
        settled(&store).await;
        // A column chunk of five slices in each of thirty-nine blocks.
        let chunk = |block: u64| {
            let start = block * BLOCK_SIZE + 500_000;
            start..start + 300_000
        };
        for block in 1..40 {
            read(&store, &data, chunk(block)).await;
            settled(&store).await;
        }
        let kept = store.slice_files(true) as u64;
        assert!(kept > 0 && kept * (SLICE_SIZE + 4096) <= capacity, "{kept}");
        // The slices of other chunks made room for those of the last.
        let requests = store.requests();
        read(&store, &data, chunk(39)).await;
        assert_eq!(store.requests(), requests);
        let evicted = (1..40).filter(|&block| {
            let slice = *Unit::DataSlice.of(&chunk(block)).start();
            let object = store.cache.known(&store.location_key(&path)).unwrap();
            !store
                .files()
                .contains(Unit::DataSlice.key(&object.key, slice))
        });
        assert!(evicted.count() >= 20);
        // The probe's slice is where it was.
        let read = store.get_opts(&path, probe(filter.clone())).await.unwrap();
        let bytes = read.bytes().await.unwrap();
        assert_eq!(
            &bytes[..],
            &data[filter.start as usize..filter.end as usize]
        );
        assert_eq!(store.requests(), requests);
    })
}

#[test]
fn concurrent_readers_of_the_slices_of_a_block_fetch_them_once() {
    run(async {
        let (store, data) = store(4 * BLOCK_SIZE as usize).await;
        store.learn().await;
        let (path, requests) = (Path::from("f"), store.requests());
        // Eight readers of a column chunk, some of its pages each, and a prefetch of it.
        let chunk = BLOCK_SIZE + 100_000..BLOCK_SIZE + 300_000;
        let scope = Arc::default();
        let reads = try_join_all((0..8).map(|i| {
            let range = chunk.start + i * 10_000..chunk.end - i * 10_000;
            let read = store.get_range(&path, range.clone());
            async move { read.await.map(|bytes| (range, bytes)) }
        }));
        assert!(store.prefetch(&path, std::slice::from_ref(&chunk), &scope));
        for (range, bytes) in reads.await.unwrap() {
            assert_eq!(&bytes[..], &data[range.start as usize..range.end as usize]);
        }
        assert_eq!(store.counters.snapshot().get_bytes, 4 * SLICE_SIZE);
        assert_eq!(store.requests(), requests + 1);
    })
}

#[test]
fn concurrent_readers_of_a_block_fetch_it_once() {
    run(async {
        let (store, _) = store(3 * BLOCK_SIZE as usize).await;
        let path = Path::from("f");
        try_join_all((0..8).map(|i| store.get_range(&path, i * 8192..(i + 1) * 8192)))
            .await
            .unwrap();
        assert_eq!(store.requests(), 1);
    })
}

#[test]
fn a_read_opened_and_dropped_leaves_its_blocks_for_a_later_read() {
    run(async {
        let (store, data) = store(3 * BLOCK_SIZE as usize).await;
        let path = Path::from("f");
        let range = 100..3 * BLOCK_SIZE - 100;
        drop(store.get_opts(&path, bounded(range.clone())).await.unwrap());
        assert_eq!(store.requests(), 3);
        assert_eq!(store.cache.disk_read_bytes(), 0);
        let bytes = store.get_range(&path, range.clone()).await.unwrap();
        assert_eq!(&bytes[..], &data[range.start as usize..range.end as usize]);
        assert_eq!(store.requests(), 3);
    })
}

#[test]
fn reads_take_the_bytes_of_blocks_being_written() {
    let (runtime, release) = runtime_with_held_writes();
    runtime.block_on(async {
        let (store, data) = store(3 * BLOCK_SIZE as usize).await;
        let path = Path::from("f");
        let range = 100..2 * BLOCK_SIZE - 100;
        store.get_range(&path, range.clone()).await.unwrap();
        let bytes = store.get_range(&path, range.clone()).await.unwrap();
        assert_eq!(&bytes[..], &data[range.start as usize..range.end as usize]);
        assert_eq!(store.requests(), 2);
        assert_eq!(store.cache.disk_read_bytes(), 0);
        assert!(store.block_file(0).is_none());
        release.send(()).unwrap();
        settled(&store).await;
        assert!(store.block_file(0).is_some() && store.block_file(1).is_some());
    });
}

#[test]
fn a_block_evicted_while_it_waits_to_be_written_is_not_written() {
    let (runtime, release) = runtime_with_held_writes();
    runtime.block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let capacity = 2 * BLOCK_DISK + 4096;
        let config = config(&dir, capacity);
        let (store, _) = store_with(3 * BLOCK_SIZE as usize, &config, Some(dir)).await;
        let path = Path::from("f");
        for block in 0..3 {
            let start = block * BLOCK_SIZE;
            store
                .get_range(&path, start..start + BLOCK_SIZE - 100)
                .await
                .unwrap();
        }
        release.send(()).unwrap();
        settled(&store).await;
        // One of the three was evicted, and only the others were written.
        let written = (0..3).filter(|&block| store.block_file(block).is_some());
        assert_eq!(written.count(), 2);
        assert!(store.disk_space() <= capacity);
    });
}

#[test]
fn blocks_beyond_the_write_queue_are_not_written() {
    run(async {
        let dir = tempfile::tempdir().unwrap();
        let mut config = config(&dir, 64 << 20);
        config.disk.write_queue_size = Some(0);
        let (store, _) = store_with(3 * BLOCK_SIZE as usize, &config, Some(dir)).await;
        let path = Path::from("f");
        let range = 100..2 * BLOCK_SIZE - 100;
        store.get_range(&path, range.clone()).await.unwrap();
        settled(&store).await;
        assert!(store.file_names().is_empty());
        assert!(store.cache.disk_dropped_bytes() >= 2 * BLOCK_SIZE);
        store.get_range(&path, range).await.unwrap();
        assert_eq!(store.requests(), 4);
    })
}

#[test]
fn evicted_blocks_lose_their_files_and_are_fetched_again() {
    run(async {
        let dir = tempfile::tempdir().unwrap();
        let capacity = 2 * BLOCK_DISK + 4096;
        let (store, data) =
            store_with(3 * BLOCK_SIZE as usize, &config(&dir, capacity), Some(dir)).await;
        let path = Path::from("f");
        for block in 0..3 {
            let start = block * BLOCK_SIZE;
            store
                .get_range(&path, start..start + BLOCK_SIZE - 100)
                .await
                .unwrap();
            settled(&store).await;
        }
        // One block made room for another.
        assert_eq!(store.requests(), 3);
        let evicted = (0..3)
            .filter(|&block| store.block_file(block).is_none())
            .collect::<Vec<_>>();
        assert_eq!(evicted.len(), 1, "evicted {evicted:?}");
        let evicted = evicted[0];
        let start = evicted * BLOCK_SIZE;
        let range = start..start + BLOCK_SIZE - 100;
        let bytes = store.get_range(&path, range.clone()).await.unwrap();
        assert_eq!(&bytes[..], &data[range.start as usize..range.end as usize]);
        assert_eq!(store.requests(), 4);
        settled(&store).await;
        assert!(store.block_file(evicted).is_some());
        assert!(store.disk_space() <= capacity);
    })
}

#[test]
fn a_lower_disk_limit_evicts_and_deletes_blocks_at_once_and_a_higher_one_lets_them_back() {
    run(async {
        let dir = tempfile::tempdir().unwrap();
        let capacity = 10 * BLOCK_DISK + 4096;
        let (store, _) =
            store_with(20 * BLOCK_SIZE as usize, &config(&dir, capacity), Some(dir)).await;
        let path = Path::from("f");
        let read = |block: u64| {
            let start = block * BLOCK_SIZE;
            store.get_range(&path, start..start + BLOCK_SIZE - 100)
        };
        for block in 0..8 {
            read(block).await.unwrap();
            settled(&store).await;
        }
        let full = store.disk_space();
        assert!(full >= 7 * BLOCK_DISK, "{full}");
        // Down to three blocks, of the half of the disk space that blocks take here: the others
        // are evicted and their files deleted before the call returns.
        let limit = store.cache.set_disk_limit(6 * BLOCK_DISK).unwrap();
        assert_eq!(store.cache.disk_limit(), Some(limit));
        assert!(store.cache.disk_bytes() <= limit);
        assert!(store.disk_space() <= limit + 4096, "{}", store.disk_space());
        // Never above the configured size, and back up to it: blocks are cached again.
        let configured = store.cache.disk_capacity();
        assert_eq!(store.cache.set_disk_limit(u64::MAX), configured);
        for block in 8..16 {
            read(block).await.unwrap();
            settled(&store).await;
        }
        assert!(store.cache.disk_bytes() > limit);
        assert!(store.disk_space() <= configured.unwrap());
    })
}

#[test]
fn blocks_read_again_outlast_a_scan_larger_than_the_cache() {
    run(async {
        let dir = tempfile::tempdir().unwrap();
        let capacity = 10 * BLOCK_DISK + 4096;
        let (store, _) =
            store_with(40 * BLOCK_SIZE as usize, &config(&dir, capacity), Some(dir)).await;
        let path = Path::from("f");
        let read = |block: u64| {
            let start = block * BLOCK_SIZE;
            store.get_range(&path, start..start + BLOCK_SIZE - 100)
        };
        for _ in 0..2 {
            for block in 0..2 {
                read(block).await.unwrap();
                settled(&store).await;
            }
        }
        // A scan of thirty blocks, read once each.
        for block in 10..40 {
            read(block).await.unwrap();
            settled(&store).await;
        }
        let requests = store.requests();
        for block in 0..2 {
            read(block).await.unwrap();
        }
        assert_eq!(store.requests(), requests);
        assert!(store.disk_space() <= capacity);
    })
}

#[test]
fn blocks_read_again_outlast_a_prefetched_scan_larger_than_the_cache() {
    run(async {
        let dir = tempfile::tempdir().unwrap();
        let capacity = 10 * BLOCK_DISK + 4096;
        let (store, _) =
            store_with(40 * BLOCK_SIZE as usize, &config(&dir, capacity), Some(dir)).await;
        let path = Path::from("f");
        let range = |block: u64| block * BLOCK_SIZE..(block + 1) * BLOCK_SIZE - 100;
        for _ in 0..2 {
            for block in 0..2 {
                store.get_range(&path, range(block)).await.unwrap();
                settled(&store).await;
            }
        }
        // Each block of the scan is prefetched and then read once: one use.
        for block in 10..40 {
            let scope = Arc::default();
            assert!(store.prefetch(&path, &[range(block)], &scope));
            settled(&store).await;
            store.get_range(&path, range(block)).await.unwrap();
        }
        let requests = store.requests();
        for block in 0..2 {
            store.get_range(&path, range(block)).await.unwrap();
        }
        assert_eq!(store.requests(), requests);
    })
}

#[test]
fn reads_without_fill_write_no_block_and_find_those_cached() {
    run(async {
        let (store, data) = store(3 * BLOCK_SIZE as usize).await;
        let path = Path::from("f");
        let passing = store.without_fill();
        let range = 100..3 * BLOCK_SIZE - 100;
        let bytes = passing.get_range(&path, range.clone()).await.unwrap();
        assert_eq!(&bytes[..], &data[range.start as usize..range.end as usize]);
        settled(&store).await;
        assert!((0..3).all(|block| store.block_file(block).is_none()));
        // A read that fills fetches the blocks again and keeps them for reads without fill.
        let requests = store.requests();
        store.get_range(&path, range.clone()).await.unwrap();
        assert_eq!(store.requests(), requests + 3);
        settled(&store).await;
        let bytes = passing.get_range(&path, range.clone()).await.unwrap();
        assert_eq!(&bytes[..], &data[range.start as usize..range.end as usize]);
        assert_eq!(store.requests(), requests + 3);
    })
}

#[test]
fn a_read_that_skips_the_cache_writes_no_block() {
    run(async {
        let (store, data) = store(BLOCK_SIZE as usize).await;
        let path = Path::from("f");
        let mut options = bounded(100..BLOCK_SIZE - 100);
        options.extensions.insert(CacheFill::Skip);
        let read = store.get_opts(&path, options).await.unwrap();
        assert_eq!(
            &read.bytes().await.unwrap()[..],
            &data[100..BLOCK_SIZE as usize - 100]
        );
        settled(&store).await;
        assert!(store.block_file(0).is_none());
        store.get_range(&path, 100..BLOCK_SIZE - 100).await.unwrap();
        settled(&store).await;
        assert!(store.block_file(0).is_some());
    })
}

#[test]
fn a_prefetch_without_fill_keeps_its_blocks_for_their_first_reads_alone() {
    run(async {
        let (store, data) = store(2 * BLOCK_SIZE as usize).await;
        store.learn().await;
        let path = Path::from("f");
        let passing = store.without_fill();
        let (range, scope) = (100..2 * BLOCK_SIZE - 100, Arc::default());
        assert!(passing.prefetch(&path, std::slice::from_ref(&range), &scope));
        settled(&store).await;
        assert!(store.block_file(0).is_none() && store.block_file(1).is_none());
        let requests = store.requests();
        let bytes = passing.get_range(&path, range.clone()).await.unwrap();
        assert_eq!(&bytes[..], &data[range.start as usize..range.end as usize]);
        assert_eq!(store.requests(), requests);
        assert_eq!(store.cache.prefetch_held_bytes(), 0);
        passing.get_range(&path, range).await.unwrap();
        assert_eq!(store.requests(), requests + 2);
    })
}

#[cfg(target_os = "linux")]
#[test]
fn files_kept_open_for_reads_are_closed_when_their_blocks_are_evicted() {
    run(async {
        let dir = tempfile::tempdir().unwrap();
        let capacity = 2 * BLOCK_DISK + 4096;
        let (store, data) =
            store_with(3 * BLOCK_SIZE as usize, &config(&dir, capacity), Some(dir)).await;
        let path = Path::from("f");
        for block in 0..3 {
            let range = block * BLOCK_SIZE..(block + 1) * BLOCK_SIZE - 100;
            // The second read reads the block's file.
            for _ in 0..2 {
                let bytes = store.get_range(&path, range.clone()).await.unwrap();
                assert_eq!(&bytes[..], &data[range.start as usize..range.end as usize]);
                settled(&store).await;
            }
        }
        let mut kept = (0..3)
            .filter_map(|block| {
                let file = store.block_file(block)?;
                Some(file.file_name()?.to_str()?.to_string())
            })
            .collect::<Vec<_>>();
        kept.sort();
        assert_eq!(kept.len(), 2);
        assert_eq!(store.open_files(), kept);
    })
}

#[cfg(target_os = "linux")]
#[test]
fn the_least_recently_read_files_close_beyond_the_open_files_bound() {
    run(async {
        let dir = tempfile::tempdir().unwrap();
        let mut config = config(&dir, 64 << 20);
        config.disk.open_files = Some(2);
        let (store, data) = store_with(4 * BLOCK_SIZE as usize, &config, Some(dir)).await;
        let path = Path::from("f");
        let name = |block| {
            let file = store.block_file(block).unwrap();
            file.file_name().unwrap().to_str().unwrap().to_string()
        };
        for block in 0..4 {
            let range = block * BLOCK_SIZE..(block + 1) * BLOCK_SIZE - 100;
            // The second read reads the block's file, keeping it open.
            for _ in 0..2 {
                let bytes = store.get_range(&path, range.clone()).await.unwrap();
                assert_eq!(&bytes[..], &data[range.start as usize..range.end as usize]);
                settled(&store).await;
            }
            // The file that made room closes on the blocking thread after the read.
            settled(&store).await;
            assert!(store.open_files().len() <= 2);
        }
        let mut newest = [name(2), name(3)];
        newest.sort();
        assert_eq!(store.open_files(), newest);
        // A closed file is opened again.
        let bytes = store.get_range(&path, 0..BLOCK_SIZE).await.unwrap();
        assert_eq!(&bytes[..], &data[..BLOCK_SIZE as usize]);
        settled(&store).await;
        settled(&store).await;
        let mut newest = [name(0), name(3)];
        newest.sort();
        assert_eq!(store.open_files(), newest);
    })
}

#[test]
fn only_the_blocks_whose_files_are_lost_or_short_are_fetched_again() {
    run(async {
        let (store, data) = store(3 * BLOCK_SIZE as usize).await;
        let path = Path::from("f");
        let range = 100..3 * BLOCK_SIZE - 100;
        store.get_range(&path, range.clone()).await.unwrap();
        settled(&store).await;
        // The files are lost and cut short to a process that does not hold them open.
        store.files().close_open_files();
        fs::remove_file(store.block_file(0).unwrap()).unwrap();
        fs::File::options()
            .write(true)
            .open(store.block_file(2).unwrap())
            .unwrap()
            .set_len(10)
            .unwrap();
        let (requests, read) = (store.requests(), store.cache.disk_read_bytes());
        let bytes = store.get_range(&path, range.clone()).await.unwrap();
        assert_eq!(&bytes[..], &data[range.start as usize..range.end as usize]);
        assert_eq!(store.requests(), requests + 2);
        // Block 1's file is read once, not again with each lost piece. Of block 2's, cut short,
        // a read that opens it without waiting takes the bytes it still holds before it finds the
        // file short.
        let read = store.cache.disk_read_bytes() - read;
        assert!((BLOCK_SIZE..=BLOCK_SIZE + 10).contains(&read), "{read}");
        settled(&store).await;
        let block = store.block_file(2).unwrap();
        assert_eq!(fs::metadata(block).unwrap().len(), file_len(BLOCK_SIZE));
    })
}

#[test]
fn a_file_cut_short_while_open_is_fetched_again() {
    run(async {
        let (store, data) = store(2 * BLOCK_SIZE as usize).await;
        let path = Path::from("f");
        let range = 100..2 * BLOCK_SIZE - 100;
        store.get_range(&path, range.clone()).await.unwrap();
        settled(&store).await;
        // The second read opens the files and keeps them open.
        store.get_range(&path, range.clone()).await.unwrap();
        fs::File::options()
            .write(true)
            .open(store.block_file(1).unwrap())
            .unwrap()
            .set_len(10)
            .unwrap();
        let requests = store.requests();
        let bytes = store.get_range(&path, range.clone()).await.unwrap();
        assert_eq!(&bytes[..], &data[range.start as usize..range.end as usize]);
        assert_eq!(store.requests(), requests + 1);
    })
}

#[test]
fn a_restarted_process_reads_the_blocks_it_finds_without_requests() {
    run(async {
        let dir = tempfile::tempdir().unwrap();
        let config = config(&dir, 64 << 20);
        let unfinished = dir
            .path()
            .join("abc")
            .join(format!("{}AbC123", files::TEMP_PREFIX));
        let (store, data) = store_with(3 * BLOCK_SIZE as usize, &config, None).await;
        let path = Path::from("f");
        let range = 100..BLOCK_SIZE + 100;
        store.get_range(&path, range.clone()).await.unwrap();
        settled(&store).await;
        fs::create_dir_all(unfinished.parent().unwrap()).unwrap();
        fs::write(&unfinished, b"part of a block").unwrap();

        let restarted = cached(&store.counted, &config);
        assert!(!unfinished.exists());
        let requests = store.requests();
        let result = restarted
            .get_opts(&path, bounded(range.clone()))
            .await
            .unwrap();
        assert_eq!(result.meta, store.objects.head(&path).await.unwrap());
        let bytes = result.bytes().await.unwrap();
        assert_eq!(&bytes[..], &data[range.start as usize..range.end as usize]);
        assert_eq!(store.requests(), requests);
    })
}

#[test]
fn recovery_keeps_the_newest_file_of_a_block_and_leaves_foreign_entries() {
    run(async {
        let dir = tempfile::tempdir().unwrap();
        let id = 0xabc0_0000_0000_0000_0000_0000_0000_0000_u128;
        let name = |generation: u64| file_name(id, generation, 5);
        let subdirectory = &name(1)[..files::PREFIX_DIGITS];
        // Files of an earlier layout, others' files, misnamed files and files in another
        // subdirectory than their key's.
        let foreign = [
            format!("{id:032x}-{:016x}", 1),
            "notes.txt".to_string(),
            format!("{subdirectory}/notes.txt"),
            name(1).to_uppercase(),
            format!("{subdirectory}/+{}", &name(1)[files::PREFIX_DIGITS + 2..]),
            format!("{subdirectory}/{id:032x}-{:016x}", 1),
            format!("{subdirectory}/{id:032x}-{:016x}-123456789", 1),
            format!("abd/{}", &name(1)[files::PREFIX_DIGITS + 1..]),
        ];
        for name in [name(1), name(3)].iter().chain(&foreign) {
            let path = dir.path().join(name);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, b"block").unwrap();
        }
        fs::write(dir.path().join(files::LAYOUT_FILE), files::layout()).unwrap();
        let partial = format!("{subdirectory}/{}dir", files::TEMP_PREFIX);
        fs::create_dir(dir.path().join(&partial)).unwrap();
        let unfinished = format!("{subdirectory}/{}AbC", files::TEMP_PREFIX);
        fs::write(dir.path().join(&unfinished), b"bl").unwrap();
        let (store, _) = store_with(1, &config(&dir, 64 << 20), Some(dir)).await;
        let mut expected = foreign.to_vec();
        expected.extend([name(3), partial]);
        expected.sort();
        assert_eq!(store.file_names(), expected);
        assert!(matches!(
            store.files().get(id, true),
            Some(files::Block::File(file)) if file.generation == 3 && file.size == 5
        ));
    })
}

#[cfg(target_os = "linux")]
#[test]
fn reads_from_the_disk_check_the_chunks_of_found_blocks_they_read() {
    run(async {
        let Some(dir) = waiting_dir() else {
            skipped("refuses reads without waiting");
            return;
        };
        let config = config(&dir, 64 << 20);
        let (store, data) = store_with(BLOCK_SIZE as usize, &config, Some(dir)).await;
        let path = Path::from("f");
        store.get_range(&path, 0..BLOCK_SIZE).await.unwrap();
        settled(&store).await;
        // The block's third chunk changes on the disk, unseen; its length stays.
        let changed = store.block_file(0).unwrap();
        let mut bytes = fs::read(&changed).unwrap();
        bytes[2 * (64 << 10) + 5] ^= 1;
        fs::write(&changed, &bytes).unwrap();
        let restarted = TestStore {
            cached: cached(&store.counted, &config),
            ..store
        };
        // A piece of the first chunk reads and checks that chunk alone.
        let (requests, blocking) = (
            restarted.requests(),
            restarted.cache.disk_blocking_read_bytes(),
        );
        let read = restarted.get_range(&path, 100..200).await.unwrap();
        assert_eq!(&read[..], &data[100..200]);
        assert_eq!(restarted.requests(), requests);
        assert_eq!(
            restarted.cache.disk_blocking_read_bytes() - blocking,
            64 << 10
        );
        // A piece of the third finds it changed, and the block is fetched again.
        let range = 2 * (64 << 10)..2 * (64 << 10) + 100;
        let read = restarted.get_range(&path, range.clone()).await.unwrap();
        assert_eq!(&read[..], &data[range.start as usize..range.end as usize]);
        assert_eq!(restarted.requests(), requests + 1);
    })
}

#[cfg(target_os = "linux")]
#[test]
fn chunks_of_found_blocks_that_the_page_cache_holds_are_checked_on_the_calling_thread() {
    run(async {
        let Some(dir) = page_cache_dir() else {
            skipped("reads the page cache without waiting");
            return;
        };
        let config = config(&dir, 64 << 20);
        let (store, data) = store_with(BLOCK_SIZE as usize, &config, Some(dir)).await;
        let path = Path::from("f");
        store.get_range(&path, 0..BLOCK_SIZE).await.unwrap();
        settled(&store).await;
        // The second chunk changes in the file, and so in the page cache too.
        let file = store.block_file(0).unwrap();
        let mut bytes = fs::read(&file).unwrap();
        let start = (64 << 10) + 100;
        bytes[start] ^= 1;
        fs::write(&file, bytes).unwrap();
        let restarted = TestStore {
            cached: cached(&store.counted, &config),
            ..store
        };
        // A piece of the first chunk is read with the chunk and its checksum, without waiting.
        let (requests, read, blocking) = (
            restarted.requests(),
            restarted.cache.disk_read_bytes(),
            restarted.cache.disk_blocking_read_bytes(),
        );
        let piece = restarted.get_range(&path, 100..200).await.unwrap();
        assert_eq!(&piece[..], &data[100..200]);
        assert_eq!(restarted.requests(), requests);
        assert_eq!(restarted.cache.disk_read_bytes() - read, 64 << 10);
        assert_eq!(restarted.cache.disk_blocking_read_bytes(), blocking);
        // Checked once, the chunk is read alone.
        restarted.get_range(&path, 300..400).await.unwrap();
        assert_eq!(restarted.cache.disk_read_bytes() - read, (64 << 10) + 100);
        // The last chunk is read with the checksums that follow it.
        let range = BLOCK_SIZE - 200..BLOCK_SIZE - 100;
        let piece = restarted.get_range(&path, range.clone()).await.unwrap();
        assert_eq!(&piece[..], &data[range.start as usize..range.end as usize]);
        assert_eq!(restarted.cache.disk_blocking_read_bytes(), blocking);
        // A piece of the second finds it changed, and the block is fetched again.
        let range = start as u64..(start + 100) as u64;
        let piece = restarted.get_range(&path, range).await.unwrap();
        assert_eq!(&piece[..], &data[start..start + 100]);
        assert_eq!(restarted.requests(), requests + 1);
    })
}

#[cfg(target_os = "linux")]
#[test]
fn reads_from_the_disk_check_chunks_across_their_bounds_and_at_the_end_of_a_block() {
    run(async {
        let Some(dir) = waiting_dir() else {
            skipped("refuses reads without waiting");
            return;
        };
        let config = config(&dir, 64 << 20);
        let chunk = 64 << 10;
        // The second block has three chunks and a bit.
        let size = BLOCK_SIZE + 3 * chunk + 1000;
        let (store, data) = store_with(size as usize, &config, Some(dir)).await;
        let path = Path::from("f");
        store.get_range(&path, 0..size).await.unwrap();
        settled(&store).await;
        // The last chunk of the second block changes on the disk, unseen.
        let changed = store.block_file(1).unwrap();
        let mut bytes = fs::read(&changed).unwrap();
        bytes[3 * chunk as usize + 5] ^= 1;
        fs::write(&changed, &bytes).unwrap();
        let restarted = TestStore {
            cached: cached(&store.counted, &config),
            ..store
        };
        let requests = restarted.requests();
        // A piece across the bound of two chunks reads and checks both.
        let range = BLOCK_SIZE + chunk - 10..BLOCK_SIZE + chunk + 10;
        let read = restarted.get_range(&path, range.clone()).await.unwrap();
        assert_eq!(&read[..], &data[range.start as usize..range.end as usize]);
        assert_eq!(restarted.requests(), requests);
        // A piece of the last chunk, whose checksums follow it, finds it changed.
        let range = BLOCK_SIZE + 3 * chunk + 10..size - 10;
        let read = restarted.get_range(&path, range.clone()).await.unwrap();
        assert_eq!(&read[..], &data[range.start as usize..range.end as usize]);
        assert_eq!(restarted.requests(), requests + 1);
    })
}

#[cfg(target_os = "linux")]
#[test]
fn a_found_block_file_without_checksums_is_fetched_again() {
    run(async {
        let Some(dir) = waiting_dir() else {
            skipped("refuses reads without waiting");
            return;
        };
        let config = config(&dir, 64 << 20);
        let (store, data) = store_with(BLOCK_SIZE as usize, &config, Some(dir)).await;
        let path = Path::from("f");
        store.get_range(&path, 0..BLOCK_SIZE).await.unwrap();
        settled(&store).await;
        // The file holds the block's bytes alone, without their checksums.
        let file = store.block_file(0).unwrap();
        let bytes = fs::read(&file).unwrap();
        fs::write(&file, &bytes[..BLOCK_SIZE as usize]).unwrap();
        let restarted = TestStore {
            cached: cached(&store.counted, &config),
            ..store
        };
        let requests = restarted.requests();
        let read = restarted.get_range(&path, 100..200).await.unwrap();
        assert_eq!(&read[..], &data[100..200]);
        assert_eq!(restarted.requests(), requests + 1);
    })
}

#[test]
fn a_restarted_process_evicts_what_exceeds_its_capacity() {
    run(async {
        let dir = tempfile::tempdir().unwrap();
        let (store, _) = store_with(3 * BLOCK_SIZE as usize, &config(&dir, 64 << 20), None).await;
        let path = Path::from("f");
        store.get_range(&path, 0..3 * BLOCK_SIZE).await.unwrap();
        settled(&store).await;
        let capacity = 2 * BLOCK_DISK + 4096;
        let restarted = TestStore {
            cached: cached(&store.counted, &config(&dir, capacity)),
            dir: Some(dir),
            ..store
        };
        assert!(restarted.disk_space() <= capacity);
        // Two blocks fit, and the files left are served; the evicted block costs a GET.
        let (kept, evicted): (Vec<u64>, Vec<u64>) =
            (0..3).partition(|&block| restarted.block_file(block).is_some());
        assert_eq!(kept.len(), 2);
        let gets = restarted.counters.snapshot().get_requests;
        for block in kept.into_iter().chain(evicted) {
            let start = block * BLOCK_SIZE;
            restarted
                .get_range(&path, start..start + 8192)
                .await
                .unwrap();
        }
        assert_eq!(restarted.counters.snapshot().get_requests, gets + 1);
    })
}

#[test]
fn lost_metadata_costs_one_request_and_is_written_again() {
    run(async {
        let dir = tempfile::tempdir().unwrap();
        let config = config(&dir, 64 << 20);
        let (store, _) = store_with(3 * BLOCK_SIZE as usize, &config, Some(dir)).await;
        let path = Path::from("f");
        store.get_range(&path, 0..10).await.unwrap();
        settled(&store).await;
        let meta = store.block_file(META_BLOCK).unwrap();
        fs::write(&meta, b"not metadata").unwrap();
        store.cache.metas.invalidate_all();
        let requests = store.requests();
        for _ in 0..3 {
            store.get_opts(&path, bounded(0..10)).await.unwrap();
        }
        assert_eq!(store.requests(), requests + 1);
        settled(&store).await;
        let written = store.block_file(META_BLOCK).unwrap();
        assert!(metadata_in(&path, &written).is_some());
        let restarted = cached(&store.counted, &config);
        restarted.get_opts(&path, bounded(0..10)).await.unwrap();
        assert_eq!(store.requests(), requests + 1);
    })
}

#[test]
fn preloaded_metadata_is_still_written_beside_the_blocks() {
    run(async {
        let (store, _) = store(3 * BLOCK_SIZE as usize).await;
        let path = Path::from("f");
        let meta = store.objects.head(&path).await.unwrap();
        store.cache.preload_tiny_reads("memory://test/", &meta, []);
        store.get_range(&path, 0..8192).await.unwrap();
        settled(&store).await;
        assert!(store.block_file(META_BLOCK).is_some());
    })
}

#[test]
fn reads_are_served_when_blocks_cannot_be_written() {
    run(async {
        let dir = tempfile::tempdir().unwrap();
        let config = config(&dir, 64 << 20);
        let (store, data) = store_with(3 * BLOCK_SIZE as usize, &config, None).await;
        fs::remove_dir_all(dir.path()).unwrap();
        let path = Path::from("f");
        let range = 100..2 * BLOCK_SIZE - 100;
        for read in 1..=2 {
            let bytes = store.get_range(&path, range.clone()).await.unwrap();
            assert_eq!(&bytes[..], &data[range.start as usize..range.end as usize]);
            settled(&store).await;
            // Each read fetches each of its blocks once.
            assert_eq!(store.requests(), 2 * read);
        }
    })
}

#[test]
fn a_fetch_its_runtime_drops_releases_its_block() {
    let cache_runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let config = config(&dir, 64 << 20);
    let handle = cache_runtime.handle().clone();
    let store = runtime.block_on(async {
        let (store, _) =
            store_with(3 * BLOCK_SIZE as usize, &BlockCacheConfig::default(), None).await;
        let store = BlockCacheObjectStore::new(
            Arc::clone(&store.counted),
            Arc::new(BlockCache::try_new(&config, None, handle).unwrap()),
            "memory://test".to_string(),
        );
        // Known, the object's blocks are fetched on the cache's runtime.
        store.head(&Path::from("f")).await.unwrap();
        store
    });
    drop(cache_runtime);
    runtime.block_on(async {
        let path = Path::from("f");
        assert!(store.get_range(&path, 0..8192).await.is_err());
        assert!(store.cache.fetching.lock().unwrap().is_empty());
    });
}

/// Disk space of `capacity` bytes for block files, of which up to 1024 stay open.
fn disk(capacity: u64) -> BlockCacheDiskConfig {
    BlockCacheDiskConfig {
        size: 2 * capacity,
        index_share: 0.5,
        // Writes run on the test runtime's blocking threads, in the order they are queued.
        writer_threads: 0,
        open_files: Some(1024),
        ..Default::default()
    }
}

#[tokio::test]
async fn the_query_that_drops_prefetched_bytes_is_not_credited_with_them() {
    const BLOCK: usize = 4 << 20;
    let (files, _dir) = block_files(64 << 20);
    // Prefetches fetch for no query.
    let fetched = lakeserve_memory::detached(|| {
        (0..3u128)
            .map(|id| (id, Bytes::from(vec![1u8; BLOCK])))
            .collect::<Vec<_>>()
    });
    // In an `Arc`, as scans hold it: a scope is known by its address.
    let scope = Arc::new(PrefetchScope::default());
    for (id, bytes) in fetched {
        scope.hold(&files, id, bytes, super::Tier::Store);
    }
    assert_eq!(files.held_bytes(), 3 * BLOCK as u64);
    let query = QueryMemory::new();
    lakeserve_memory::in_scope(&query, || {
        files.remove(2);
        drop(scope);
    });
    assert_eq!(files.held_bytes(), 0);
    // The scan's query neither gains nor loses the bytes it released.
    assert!(
        query.allocated().signed().unsigned_abs() < BLOCK / 4,
        "{}",
        query.allocated().signed()
    );
}

/// Files of up to `capacity` bytes in a new directory, with the directory.
fn block_files(capacity: u64) -> (Arc<files::BlockFiles>, TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let files = files::BlockFiles::open(
        vec![(dir.path().to_path_buf(), disk(capacity).size)],
        &disk(capacity),
        files::QueueSize::fixed(256 << 20),
        None,
        Handle::current(),
    )
    .unwrap();
    (Arc::new(files), dir)
}

/// The path, relative to the directory, of the file of `generation` of block `id`, of `size`
/// bytes.
fn file_name(id: u128, generation: u64, size: usize) -> String {
    let name = format!("{id:032x}-{generation:016x}-{size:x}");
    format!("{}/{name}", &name[..files::PREFIX_DIGITS])
}

/// The files and other entries in `dir`, and in its subdirectories, as paths relative to it,
/// but the staging of uploads and the record of the layout.
fn names(dir: &TempDir) -> Vec<String> {
    let mut names = vec![];
    for entry in fs::read_dir(dir.path()).unwrap() {
        let entry = entry.unwrap();
        let name = entry.file_name().into_string().unwrap();
        if name == write_through::STAGING_DIR || name == files::LAYOUT_FILE {
            continue;
        }
        let is_subdirectory =
            name.len() == files::PREFIX_DIGITS && entry.file_type().unwrap().is_dir();
        if !is_subdirectory {
            names.push(name);
            continue;
        }
        for inner in fs::read_dir(entry.path()).unwrap() {
            let inner = inner.unwrap().file_name().into_string().unwrap();
            names.push(format!("{name}/{inner}"));
        }
    }
    names.sort();
    names
}

fn block() -> Bytes {
    Bytes::from(vec![7; BLOCK_SIZE as usize])
}

#[test]
fn a_failed_write_still_deletes_the_files_it_evicted() {
    run(async {
        let (files, dir) = block_files(2 * BLOCK_DISK);
        files.write(1, block());
        flush().await;
        files.write(2, block());
        flush().await;
        // Block 3, the third write, cannot be renamed into place.
        let blocked = file_name(3, 2, BLOCK_SIZE as usize);
        fs::create_dir_all(dir.path().join(&blocked)).unwrap();
        files.write(3, block());
        flush().await;
        assert!(files.get(3, true).is_none());
        // Block 3 evicted one of the others, whose file is deleted.
        let names = names(&dir);
        assert_eq!(names.len(), 2);
        assert!(names.contains(&blocked));
    })
}

#[test]
fn a_write_replaced_while_it_waits_is_not_written() {
    let (runtime, release) = runtime_with_held_writes();
    runtime.block_on(async {
        let (files, dir) = block_files(64 << 20);
        files.write(1, Bytes::from_static(b"first"));
        files.write(1, Bytes::from_static(b"second"));
        release.send(()).unwrap();
        flush().await;
        assert_eq!(names(&dir), [file_name(1, 1, 6)]);
        let read = fs::read(dir.path().join(file_name(1, 1, 6))).unwrap();
        assert_eq!(&read[..6], b"second");
    })
}

#[test]
fn forgetting_a_stale_generation_keeps_the_newer_file() {
    run(async {
        let (files, dir) = block_files(64 << 20);
        files.write(1, block());
        flush().await;
        files.write(1, block());
        flush().await;
        files.forget(1, 0);
        assert!(matches!(
            files.get(1, true),
            Some(files::Block::File(file)) if file.generation == 1
        ));
        assert_eq!(names(&dir), [file_name(1, 1, BLOCK_SIZE as usize)]);
    })
}

#[test]
fn generations_continue_after_those_recovered() {
    run(async {
        let dir = tempfile::tempdir().unwrap();
        let recovered = dir.path().join(file_name(1, 5, 5));
        fs::create_dir_all(recovered.parent().unwrap()).unwrap();
        fs::write(recovered, b"block").unwrap();
        fs::write(dir.path().join(files::LAYOUT_FILE), files::layout()).unwrap();
        let files = Arc::new(
            files::BlockFiles::open(
                vec![(dir.path().to_path_buf(), disk(64 << 20).size)],
                &disk(64 << 20),
                files::QueueSize::fixed(256 << 20),
                None,
                Handle::current(),
            )
            .unwrap(),
        );
        files.write(2, block());
        flush().await;
        assert_eq!(
            names(&dir),
            [file_name(1, 5, 5), file_name(2, 6, BLOCK_SIZE as usize)]
        );
    })
}

#[test]
fn blocks_of_another_layout_are_deleted_rather_than_read() {
    run(async {
        let dir = tempfile::tempdir().unwrap();
        let open = || {
            files::BlockFiles::open(
                vec![(dir.path().to_path_buf(), disk(64 << 20).size)],
                &disk(64 << 20),
                files::QueueSize::fixed(256 << 20),
                None,
                Handle::current(),
            )
            .unwrap()
        };
        let layout = dir.path().join(files::LAYOUT_FILE);
        let found = dir.path().join(file_name(1, 5, 5));
        let leave = |layout_found: Option<&str>| {
            fs::create_dir_all(found.parent().unwrap()).unwrap();
            fs::write(&found, b"block").unwrap();
            if let Some(layout_found) = layout_found {
                fs::write(&layout, layout_found).unwrap();
            }
        };
        // A directory that a build before the layout was recorded wrote, with a server's lock and
        // a directory of another's beside the blocks.
        leave(None);
        fs::write(dir.path().join("lock"), b"").unwrap();
        fs::create_dir(dir.path().join("notes")).unwrap();
        let files = open();
        assert!(!files.contains(1));
        assert!(!found.exists());
        assert!(dir.path().join("lock").exists() && dir.path().join("notes").exists());
        assert_eq!(fs::read_to_string(&layout).unwrap(), files::layout());
        drop(files);
        // Blocks of the same layout are kept.
        leave(Some(&files::layout()));
        assert!(open().contains(1));
        // Of another layout, or of other sizes, they go.
        let other = files::layout().replace(&BLOCK_SIZE.to_string(), &(2 * BLOCK_SIZE).to_string());
        leave(Some(&other));
        assert!(!open().contains(1));
        assert!(!found.exists());
        assert_eq!(fs::read_to_string(&layout).unwrap(), files::layout());
    })
}

#[test]
fn a_directory_without_a_layout_loses_only_what_is_named_as_the_caches() {
    run(async {
        let (dir, elsewhere) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let open = || {
            files::BlockFiles::open(
                vec![(dir.path().to_path_buf(), disk(64 << 20).size)],
                &disk(64 << 20),
                files::QueueSize::fixed(256 << 20),
                None,
                Handle::current(),
            )
        };
        let block = file_name(1, 5, 5);
        let (subdirectory, name) = block.split_once('/').unwrap();
        // A directory that is not only the cache's: a block, and beside it files and directories
        // of other names, some of hexadecimal digits, and a link out of it.
        let foreign = [
            format!("{subdirectory}/notes"),
            format!("ab/{name}"),
            format!("cafe/{name}"),
            format!("data/{name}"),
        ];
        for path in [&block].into_iter().chain(&foreign) {
            let path = dir.path().join(path);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, b"block").unwrap();
        }
        let (linked, link) = (
            elsewhere.path().join(name),
            dir.path().join(file_name(1, 6, 5)),
        );
        fs::write(&linked, b"block").unwrap();
        std::os::unix::fs::symlink(&linked, &link).unwrap();
        let files = open().unwrap();
        assert!(!files.contains(1));
        assert!(!dir.path().join(&block).exists());
        for path in &foreign {
            assert!(dir.path().join(path).exists(), "{path} deleted");
        }
        assert!(linked.exists() && link.symlink_metadata().is_ok());
        drop(files);
        // A file of that name that is not the cache's record refuses the directory.
        fs::write(dir.path().join(files::LAYOUT_FILE), b"a plan").unwrap();
        fs::write(dir.path().join(&block), b"block").unwrap();
        assert!(open().is_err());
        assert!(dir.path().join(&block).exists());
        assert_eq!(
            fs::read(dir.path().join(files::LAYOUT_FILE)).unwrap(),
            b"a plan"
        );
    })
}

#[test]
fn blocks_spread_over_directories_by_their_shares_and_stay_there_across_restarts() {
    run(async {
        let (a, b, c) = (
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
        );
        let config = disk(400 << 20);
        let open = |dirs: Vec<(PathBuf, u64)>| {
            Arc::new(
                files::BlockFiles::open(
                    dirs,
                    &config,
                    files::QueueSize::fixed(256 << 20),
                    None,
                    Handle::current(),
                )
                .unwrap(),
            )
        };
        // Three quarters of the space in a, a quarter in b.
        let files = open(vec![
            (a.path().to_path_buf(), 600 << 20),
            (b.path().to_path_buf(), 200 << 20),
        ]);
        for id in 0..100u128 {
            files.write(id, block());
        }
        flush().await;
        let (in_a, in_b) = (names(&a).len(), names(&b).len());
        assert_eq!(in_a + in_b, 100);
        // Three quarters of the keys go to a, whatever seeds the directories' random paths give:
        // of 100,000 keys the bound is over seven standard deviations each side, which fails in
        // fewer than one run in a trillion.
        let to_a = (0..100_000u128)
            .filter(|id| files.dir_of(*id) == a.path())
            .count();
        assert!((74_000..=76_000).contains(&to_a), "{to_a} of 100,000 to a");
        for id in 0..100u128 {
            let dir = files.dir_of(id);
            let name = names(if dir == a.path() { &a } else { &b })
                .into_iter()
                .find(|name| name.contains(&format!("{id:032x}-")));
            assert!(name.is_some(), "block {id} not in {}", dir.display());
        }
        drop(files);
        // A restart finds every block where it was.
        let files = open(vec![
            (a.path().to_path_buf(), 600 << 20),
            (b.path().to_path_buf(), 200 << 20),
        ]);
        assert!((0..100u128).all(|id| files.contains(id)));
        drop(files);
        // With b replaced by c, the blocks of a that c holds now are deleted, the rest kept.
        let files = open(vec![
            (a.path().to_path_buf(), 600 << 20),
            (c.path().to_path_buf(), 200 << 20),
        ]);
        let kept = (0..100u128).filter(|id| files.contains(*id)).count();
        assert_eq!(kept, names(&a).len());
        assert!(kept < in_a, "{kept} of {in_a} kept");
        assert!(
            (0..100u128)
                .filter(|id| files.contains(*id))
                .all(|id| files.dir_of(id) == a.path())
        );
    })
}

#[test]
fn a_cache_without_a_size_takes_a_share_of_each_disk() {
    let (a, b) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let config = BlockCacheDiskConfig {
        path: Some(a.path().display().to_string()),
        paths: vec![b.path().display().to_string()],
        ..Default::default()
    };
    let sizes = config.disk_sizes().unwrap();
    let disk = {
        let space = rustix::fs::statvfs(a.path()).unwrap();
        space.f_blocks * space.f_frsize
    };
    // Two directories on one file system share it: 80% of it in all.
    assert_eq!(sizes.len(), 2);
    let total: u64 = sizes.iter().map(|(_, size)| size).sum();
    assert!(total.abs_diff(disk / 10 * 8) < 1 << 20, "{total} of {disk}");
    // With a size, it is split between them.
    let config = BlockCacheDiskConfig {
        size: 10 << 30,
        ..config
    };
    let sizes = config.disk_sizes().unwrap();
    assert_eq!(sizes.iter().map(|(_, size)| size).sum::<u64>(), 10 << 30);
    assert_eq!(sizes[0].1, sizes[1].1);
}

#[test]
fn without_a_directory_reads_go_to_the_store_but_tiny_reads_are_kept() {
    run(async {
        let config = BlockCacheConfig::default();
        let (store, data) = store_with(3 * BLOCK_SIZE as usize, &config, None).await;
        let path = Path::from("f");
        for _ in 0..2 {
            let bytes = store.get_range(&path, 0..8192).await.unwrap();
            assert_eq!(&bytes[..], &data[..8192]);
        }
        assert_eq!(store.requests(), 2);
        for _ in 0..2 {
            let result = store.get_opts(&path, bounded(100..132)).await.unwrap();
            assert_eq!(result.meta.size, 3 * BLOCK_SIZE);
            assert_eq!(&result.bytes().await.unwrap()[..], &data[100..132]);
        }
        assert_eq!(store.requests(), 3);
    })
}

/// As the inputs of a join do: the readers that came first are not polled again before the one that
/// came after them has finished. They are as many as may read at once.
#[tokio::test(start_paused = true)]
async fn tiny_reads_that_are_not_polled_hold_up_no_other() {
    let (store, data) = slow_store_without_a_directory().await;
    let path = Path::from("f");
    let read = |n: usize| Box::pin(store.get_range(&path, (16 * n) as u64..(16 * n + 16) as u64));
    let mut first: Vec<_> = (0..super::TINY_READ_CONCURRENCY).map(read).collect();
    for reader in &mut first {
        assert!(futures::poll!(reader).is_pending());
    }
    let after = super::TINY_READ_CONCURRENCY;
    let bytes = tokio::time::timeout(std::time::Duration::from_secs(1), read(after))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&bytes[..], &data[16 * after..16 * after + 16]);
    for (n, bytes) in try_join_all(first).await.unwrap().iter().enumerate() {
        assert_eq!(&bytes[..], &data[16 * n..16 * n + 16]);
    }
    assert_eq!(store.requests(), after as u64 + 1);
}

#[tokio::test(start_paused = true)]
async fn a_tiny_read_ends_with_its_reader() {
    let (store, _) = slow_store_without_a_directory().await;
    let path = Path::from("f");
    let mut reader = Box::pin(store.get_range(&path, 0..16));
    assert!(futures::poll!(&mut reader).is_pending());
    tokio::task::yield_now().await;
    let free = || store.cache.tiny_fetches.available_permits();
    assert_eq!(free(), super::TINY_READ_CONCURRENCY - 1);
    drop(reader);
    tokio::task::yield_now().await;
    assert_eq!(free(), super::TINY_READ_CONCURRENCY);
    assert!(store.cache.tiny_reads.iter().next().is_none());
}

#[test]
fn contiguous_tiny_pages_share_reads_and_remain_independently_cached() {
    run(async {
        let (store, data) = store_with(16_384, &BlockCacheConfig::default(), None).await;
        let path = Path::from("f");
        // Establish the version and preload one page between two runs of misses.
        store.get_range(&path, 80..120).await.unwrap();
        let before = store.requests();
        let ranges = [0..40, 40..80, 80..120, 120..160, 160..200, 11..11];
        let parts = store.get_ranges(&path, &ranges).await.unwrap();
        assert_eq!(store.requests() - before, 2);
        for (range, bytes) in ranges.iter().zip(parts) {
            assert_eq!(&bytes[..], &data[range.start as usize..range.end as usize]);
        }
        // Memory keeps the pages, not the spans that were fetched for them.
        let object = store.cache.known(&store.location_key(&path)).unwrap();
        for span in [0..80, 120..200] {
            let extent = (object.key.clone(), span.start, span.end);
            assert!(!store.cache.tiny_reads.contains_key(&extent));
        }
        let before = store.requests();
        for range in ranges.iter().rev().filter(|r| !r.is_empty()) {
            let got = store.get_range(&path, range.clone()).await.unwrap();
            assert_eq!(&got[..], &data[range.start as usize..range.end as usize]);
        }
        assert_eq!(store.requests(), before);
        // A contiguous request can be larger than any one cache entry.
        let ranges = [1000..3000, 3000..5000, 5000..7000];
        store.get_ranges(&path, &ranges).await.unwrap();
        assert_eq!(store.requests() - before, 1);
    })
}

#[test]
fn memory_only_reads_join_adjacent_pages_without_reading_across_gaps_or_hits() {
    run(async {
        let (store, data) = store_with(2 << 20, &BlockCacheConfig::default(), None).await;
        let path = Path::from("f");
        // The ordinary reader has no external row selection.
        // Warm one page, then ask for two full runs, that page, and two more
        // pages separated by just one byte.
        let end = 1 << 20;
        store.get_range(&path, end..end + 4096).await.unwrap();
        let ranges = (0_u64..257)
            .map(|i| i * 4096..(i + 1) * 4096)
            .chain([end + 4096..end + 8192, end + 8193..end + 9000])
            .collect::<Vec<_>>();
        let before = store.counters.snapshot();
        let got = store.get_ranges(&path, &ranges).await.unwrap();
        assert_eq!(got.len(), ranges.len());
        for (part, range) in got.iter().zip(&ranges) {
            assert_eq!(&part[..], &data[range.start as usize..range.end as usize]);
        }
        let after = store.counters.snapshot();
        assert_eq!(after.get_requests - before.get_requests, 4);
        assert_eq!(after.get_bytes - before.get_bytes, end + 9000 - 4096 - 1);
        assert_eq!(store.get_ranges(&path, &ranges).await.unwrap(), got);
        assert_eq!(store.requests(), after.get_requests);
    })
}

#[test]
fn cold_selected_pages_learn_the_object_without_a_head() {
    run(async {
        let (mut store, data) = store_with(2 << 20, &BlockCacheConfig::default(), None).await;
        store.cached = store.for_selected_rows();
        let path = Path::from("f");
        // No footer read on this worker. Ask for a run split by the GET
        // limit, then another column with a gap. Preserve input order.
        let ranges = (0_u64..513)
            .map(|i| 8192 + i * 1024..8192 + (i + 1) * 1024)
            .chain([0..64, 128..192, 150..160, 160..160])
            .collect::<Vec<_>>();
        assert!(store.cache.known(&store.location_key(&path)).is_none());
        let parts = store.get_ranges(&path, &ranges).await.unwrap();
        assert_eq!(parts.len(), ranges.len());
        for (range, bytes) in ranges.iter().zip(&parts) {
            assert_eq!(&bytes[..], &data[range.start as usize..range.end as usize]);
        }
        let first = store.counters.snapshot();
        assert_eq!(first.head_requests, 0);
        assert_eq!(first.get_requests, 4);
        assert_eq!(first.get_bytes, 513 * 1024 + 192 + 10);
        assert_eq!(store.get_ranges(&path, &ranges).await.unwrap(), parts);
        assert_eq!(store.requests(), 4);

        // Two new misses must use the learned version.
        store
            .objects
            .put(&path, other_bytes(data.len()).into())
            .await
            .unwrap();
        assert!(matches!(
            store.get_ranges(&path, &[256..288, 320..352]).await,
            Err(object_store::Error::Precondition { .. })
        ));
    })
}

#[test]
fn a_short_first_selected_run_caches_no_pages() {
    run(async {
        let (mut store, data) = store_with(128, &BlockCacheConfig::default(), None).await;
        store.cached = store.for_selected_rows();
        let path = Path::from("f");
        // A bounded GET may be truncated at EOF. Do not return or retain
        // even the first page until the entire span has arrived.
        assert!(store.get_ranges(&path, &[0..64, 96..160]).await.is_err());
        assert_eq!(store.requests(), 1);
        let got = store.get_range(&path, 0..64).await.unwrap();
        assert_eq!(&got[..], &data[..64]);
        assert_eq!(store.requests(), 2);
    })
}

#[test]
fn warm_pages_are_charged_as_gaps_and_never_extend_the_ends_of_a_fetch() {
    run(async {
        let (mut store, data) = store_with(64 << 10, &BlockCacheConfig::default(), None).await;
        store.cached = store.for_selected_rows();
        let path = Path::from("f");
        let ranges = [
            0..64,
            64..128,
            128..192,
            192..256,
            256..4352,
            4352..4416,
            4416..4480,
        ];
        for i in [0, 2, 4, 6] {
            store.get_range(&path, ranges[i].clone()).await.unwrap();
        }
        let before = store.counters.snapshot();
        let got = store.get_ranges(&path, &ranges).await.unwrap();
        for (part, range) in got.iter().zip(&ranges) {
            assert_eq!(&part[..], &data[range.start as usize..range.end as usize]);
        }
        let after = store.counters.snapshot();
        assert_eq!(after.get_requests - before.get_requests, 1);
        assert_eq!(after.get_bytes - before.get_bytes, 4416 - 64);
        assert_eq!(store.get_ranges(&path, &ranges).await.unwrap(), got);
        assert_eq!(store.counters.snapshot().get_requests, after.get_requests);

        // Reads in reversed order, overlapping ranges and empty ranges
        // are separate. They cannot enter a forward slice of a joined GET.
        let mixed = [5010..5020, 5000..5010, 5004..5006, 5006..5006, 5011..5022];
        let got = store.get_ranges(&path, &mixed).await.unwrap();
        for (part, range) in got.iter().zip(&mixed) {
            assert_eq!(&part[..], &data[range.start as usize..range.end as usize]);
        }
    })
}

#[test]
fn page_runs_bound_requests_and_leave_large_gaps_unread() {
    run(async {
        let (mut store, data) = store_with(2 << 20, &BlockCacheConfig::default(), None).await;
        store.cached = store.for_selected_rows();
        let path = Path::from("f");
        store.learn().await;
        let ranges = (0_u64..256)
            .map(|i| i * 4096..(i + 1) * 4096)
            .chain([1024..1024, 1_500_000..1_500_100, 1_500_100..1_500_135])
            .collect::<Vec<_>>();
        let before = store.counters.snapshot();
        let got = store.get_ranges(&path, &ranges).await.unwrap();
        assert_eq!(got.len(), ranges.len());
        for (range, bytes) in ranges.iter().zip(&got) {
            assert_eq!(&bytes[..], &data[range.start as usize..range.end as usize]);
        }
        let after = store.counters.snapshot();
        assert_eq!(after.get_requests - before.get_requests, 3);
        assert_eq!(after.get_bytes - before.get_bytes, (1 << 20) + 135);
        assert_eq!(store.get_ranges(&path, &ranges).await.unwrap(), got);
        assert_eq!(store.counters.snapshot().get_requests, after.get_requests);
    })
}

#[test]
fn tiny_page_gaps_are_bounded_and_never_cached() {
    run(async {
        let (mut store, data) = store_with(64 << 10, &BlockCacheConfig::default(), None).await;
        store.cached = store.for_selected_rows();
        let path = Path::from("f");
        store.learn().await;
        // The first 4 KiB gap fits. The second would cost too much for
        // these tiny pages. The last pair is separated by more than 4 KiB.
        let ranges = [0..8, 4104..4112, 8208..8216, 16384..16392];
        let before = store.counters.snapshot();
        let got = store.get_ranges(&path, &ranges).await.unwrap();
        for (range, bytes) in ranges.iter().zip(&got) {
            assert_eq!(&bytes[..], &data[range.start as usize..range.end as usize]);
        }
        let after = store.counters.snapshot();
        assert_eq!(after.get_requests - before.get_requests, 3);
        assert_eq!(after.get_bytes - before.get_bytes, 4096 + 32);
        store.get_range(&path, 8..4104).await.unwrap();
        assert_eq!(
            store.counters.snapshot().get_requests,
            after.get_requests + 1
        );
    })
}

#[test]
fn joined_tiny_pages_fail_together_if_the_object_changes() {
    run(async {
        let (store, data) = store_with(1024, &BlockCacheConfig::default(), None).await;
        let path = Path::from("f");
        store.get_range(&path, 0..10).await.unwrap();
        let new = other_bytes(data.len());
        store.objects.put(&path, new.clone().into()).await.unwrap();
        let ranges = [0..10, 20..50, 50..80];
        let read = store.get_ranges(&path, &ranges).await;
        assert!(matches!(
            read,
            Err(object_store::Error::Precondition { .. })
        ));
        for (r, part) in ranges
            .iter()
            .zip(store.get_ranges(&path, &ranges).await.unwrap())
        {
            assert_eq!(&part[..], &new[r.start as usize..r.end as usize]);
        }
        assert!(
            store
                .get_ranges(&path, &[1000..1020, 1020..1040])
                .await
                .is_err()
        );
    })
}

#[test]
fn without_a_directory_the_store_coalesces_ranges() {
    run(async {
        let config = BlockCacheConfig::default();
        let (store, data) = store_with(3 * BLOCK_SIZE as usize, &config, None).await;
        let ranges = [0..8192, 10_000..20_000, 30_000..40_000];
        let parts = store.get_ranges(&Path::from("f"), &ranges).await.unwrap();
        for (part, range) in parts.iter().zip(&ranges) {
            assert_eq!(&part[..], &data[range.start as usize..range.end as usize]);
        }
        assert_eq!(store.requests(), 1);
    })
}

#[test]
fn metadata_round_trips_and_other_bytes_are_refused() {
    let path = Path::from("a/b.parquet");
    let meta = ObjectMeta {
        location: path.clone(),
        last_modified: DateTime::from_timestamp(1_762_000_000, 123_000_000).unwrap(),
        size: 42 << 30,
        e_tag: Some("\"9b2cf535f27731c974343645a3985328\"".to_string()),
        version: None,
    };
    let encoded = encode_meta(&meta);
    assert_eq!(decode_meta(&path, &encoded), Some(meta));
    assert_eq!(decode_meta(&path, &encoded[..encoded.len() - 1]), None);
    let mut unknown_format = encoded.to_vec();
    unknown_format[0] = 2;
    assert_eq!(decode_meta(&path, &unknown_format), None);
    assert_eq!(decode_meta(&path, &[0; 64]), None);
}

/// Waits until the cache holds every block of `path`'s object as the cache knows it, or a second
/// has passed; whether it does.
async fn written_through(store: &TestStore, path: &Path, size: u64) -> bool {
    let location = store.location_key(path);
    for _ in 0..1000 {
        settled(store).await;
        if let Some(object) = store.cache.known(&location)
            && (0..size.div_ceil(BLOCK_SIZE))
                .all(|n| store.files().contains(block_key(&object.key, n)))
        {
            return true;
        }
        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
    }
    false
}

/// The files the upload staging holds.
fn staged(store: &TestStore) -> usize {
    let dir = store
        .dir
        .as_ref()
        .unwrap()
        .path()
        .join(write_through::STAGING_DIR);
    fs::read_dir(dir).unwrap().count()
}

#[test]
fn an_upload_is_read_back_without_requests() {
    run(async {
        let (store, _) = store(0).await;
        let path = Path::from("written");
        let data = other_bytes(5 * BLOCK_SIZE as usize + 12345);
        let mut upload = store.put_multipart(&path).await.unwrap();
        // Parts that do not line up with blocks, as the writer's 5 MiB parts do not.
        for part in data.chunks(3 * 1024 * 1024 + 7) {
            upload
                .put_part(Bytes::copy_from_slice(part).into())
                .await
                .unwrap();
        }
        upload.complete().await.unwrap();
        assert!(written_through(&store, &path, data.len() as u64).await);
        assert_eq!(staged(&store), 0);
        // Ranges, as scans read data files; whole-object reads always go to the store.
        let before = store.requests();
        let read = store.get_range(&path, 0..data.len() as u64).await.unwrap();
        assert_eq!(&read[..], &data[..]);
        let range = store
            .get_range(&path, BLOCK_SIZE - 10..3 * BLOCK_SIZE + 10)
            .await
            .unwrap();
        assert_eq!(
            &range[..],
            &data[BLOCK_SIZE as usize - 10..3 * BLOCK_SIZE as usize + 10]
        );
        assert_eq!(store.requests(), before);
    })
}

#[test]
fn a_put_is_read_back_without_requests() {
    run(async {
        let (store, _) = store(0).await;
        let path = Path::from("put");
        let data = other_bytes(BLOCK_SIZE as usize + 100);
        store.put(&path, data.clone().into()).await.unwrap();
        assert!(written_through(&store, &path, data.len() as u64).await);
        let before = store.requests();
        let read = store.get_range(&path, 0..data.len() as u64).await.unwrap();
        assert_eq!(&read[..], &data[..]);
        assert_eq!(store.requests(), before);
    })
}

#[test]
fn a_bypassed_put_invalidates_old_blocks_without_staging_or_a_head() {
    run(async {
        let (store, _) = store(0).await;
        let path = Path::from("put");
        let data = other_bytes(BLOCK_SIZE as usize);
        store.put(&path, data.clone().into()).await.unwrap();
        assert!(written_through(&store, &path, data.len() as u64).await);
        let before = store.requests();
        let mut options = object_store::PutOptions::default();
        options.extensions.insert(CacheFill::Bypass);
        store
            .put_opts(&path, Bytes::from_static(b"replacement").into(), options)
            .await
            .unwrap();
        assert!(!written_through(&store, &path, 11).await);
        assert_eq!(staged(&store), 0);
        assert_eq!(store.requests(), before);
        let read = store.get_range(&path, 0..11).await.unwrap();
        assert_eq!(&read[..], b"replacement");
    })
}

#[test]
fn an_aborted_upload_is_not_kept() {
    run(async {
        let (store, _) = store(0).await;
        let path = Path::from("aborted");
        let mut upload = store.put_multipart(&path).await.unwrap();
        upload
            .put_part(Bytes::from(other_bytes(BLOCK_SIZE as usize)).into())
            .await
            .unwrap();
        upload.abort().await.unwrap();
        drop(upload);
        settled(&store).await;
        assert!(store.cache.known(&store.location_key(&path)).is_none());
        assert_eq!(staged(&store), 0);
    })
}

#[test]
fn uploads_beyond_the_staging_bound_are_read_from_the_store() {
    run(async {
        let dir = tempfile::tempdir().unwrap();
        // 16 MiB of cache, so 2 MiB of staging: the second part does not fit.
        let config = config(&dir, 8 << 20);
        let (store, _) = store_with(0, &config, Some(dir)).await;
        let path = Path::from("large");
        let data = other_bytes(3 * BLOCK_SIZE as usize);
        let mut upload = store.put_multipart(&path).await.unwrap();
        for part in data.chunks(BLOCK_SIZE as usize) {
            upload
                .put_part(Bytes::copy_from_slice(part).into())
                .await
                .unwrap();
        }
        upload.complete().await.unwrap();
        assert!(!written_through(&store, &path, data.len() as u64).await);
        assert_eq!(staged(&store), 0);
        let read = store.get(&path).await.unwrap().bytes().await.unwrap();
        assert_eq!(&read[..], &data[..]);
    })
}

#[test]
fn write_through_can_be_turned_off() {
    run(async {
        let dir = tempfile::tempdir().unwrap();
        let mut config = config(&dir, 64 << 20);
        config.disk.write_through = false;
        let (store, _) = store_with(0, &config, Some(dir)).await;
        let path = Path::from("put");
        let data = other_bytes(BLOCK_SIZE as usize);
        store.put(&path, data.clone().into()).await.unwrap();
        assert!(!written_through(&store, &path, data.len() as u64).await);
    })
}

#[test]
fn fetch_window_scales_with_node_read_room_and_honors_explicit_limits() {
    let config = BlockCacheConfig::default();
    assert_eq!(config.fetch_window(None), 128);
    assert_eq!(config.fetch_window(Some(1 << 30)), 128);
    assert_eq!(config.fetch_window(Some(3 << 30)), 192);
    assert_eq!(config.fetch_window(Some(4 << 30)), 256);
    assert_eq!(config.fetch_window(Some(16 << 30)), 256);
    let configured = BlockCacheConfig {
        fetch_concurrency: std::num::NonZeroUsize::new(64),
        ..config
    };
    assert_eq!(configured.fetch_window(Some(16 << 30)), 64);
}

#[test]
fn write_queues_hold_twice_the_fetch_window_unless_configured() {
    const MIB: u64 = 1 << 20;
    let disk = BlockCacheDiskConfig::default();
    let fixed = |mib: u64| files::QueueSize::fixed(mib * MIB);
    assert_eq!(disk.write_queue_size(128, None), fixed(512));
    assert_eq!(disk.write_queue_size(256, None), fixed(1024));
    // A small configured window keeps the queue that every window had.
    assert_eq!(disk.write_queue_size(4, None), fixed(256));
    // Nodes with memory to spare always keep it; the others give what is beyond a third of
    // what their reads may hold back to queries.
    assert_eq!(disk.write_queue_size(256, Some(4096 * MIB)), fixed(1024));
    assert_eq!(disk.write_queue_size(128, Some(1536 * MIB)), fixed(512));
    let small = files::QueueSize {
        kept: 128 * MIB,
        most: 512 * MIB,
    };
    assert_eq!(disk.write_queue_size(128, Some(384 * MIB)), small);
    for size in [0, 1024 * MIB] {
        let configured = BlockCacheDiskConfig {
            write_queue_size: Some(size),
            ..disk.clone()
        };
        let queue = configured.write_queue_size(128, Some(384 * MIB));
        assert_eq!(queue, files::QueueSize::fixed(size));
    }
}

#[test]
fn a_queue_of_writes_gives_up_its_newest_blocks_beyond_those_it_keeps() {
    let (runtime, release) = runtime_with_held_writes();
    let dir = tempfile::tempdir().unwrap();
    let config = BlockCacheDiskConfig {
        writer_threads: 0,
        ..disk(1 << 30)
    };
    let queue = files::QueueSize {
        kept: 2 * BLOCK_DISK,
        most: 6 * BLOCK_DISK,
    };
    let files = files::BlockFiles::open(
        vec![(dir.path().to_path_buf(), config.size)],
        &config,
        queue,
        None,
        runtime.handle().clone(),
    );
    let files = Arc::new(files.unwrap());
    let block = Bytes::from(other_bytes(BLOCK_SIZE as usize));
    let footer = super::METADATA_BIT | 9;
    for id in 0..5 {
        assert!(files.write(id, block.clone()));
    }
    assert!(files.write_meta(footer, Bytes::from(other_bytes(100))));
    let held =
        |files: &files::BlockFiles| (0..8).filter(|&id| files.contains(id)).collect::<Vec<_>>();
    assert_eq!(files.waiting_bytes(), 5 * BLOCK_DISK);
    // Room for what waits already gives nothing up.
    assert_eq!(files.resize_queue(5 * BLOCK_DISK), 0);
    assert_eq!(files.resize_queue(4 * BLOCK_DISK), BLOCK_DISK);
    assert_eq!(held(&files), [0, 1, 2, 3]);
    // Until it may hold more again, the queue takes no more.
    assert!(!files.write(5, block.clone()));
    // Whatever queries need, it keeps its part, and metadata.
    assert_eq!(files.resize_queue(0), 2 * BLOCK_DISK);
    assert_eq!(files.queue_bound(), queue.kept);
    assert_eq!(held(&files), [0, 1]);
    assert!(files.contains(footer));
    assert_eq!(files.dropped_bytes(), 4 * BLOCK_SIZE);
    // It grows back to its size at most, and the writes that stayed reach the disk.
    assert_eq!(files.resize_queue(u64::MAX), 0);
    assert_eq!(files.queue_bound(), queue.most);
    assert!(files.write(6, block.clone()));
    release.send(()).unwrap();
    runtime.block_on(async {
        while files.queued_bytes() > 0 {
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
    });
    assert_eq!(held(&files), [0, 1, 6]);
    assert_eq!(files.write_bytes(), 3 * BLOCK_SIZE + 100);
}

#[test]
fn caches_size_their_queue_of_writes_from_their_fetch_window() {
    run(async {
        let dir = tempfile::tempdir().unwrap();
        let mut config = BlockCacheConfig::default();
        config.disk.path = Some(dir.path().to_string_lossy().into_owned());
        let cache =
            BlockCache::try_new_with_read_budget(&config, None, Handle::current(), Some(16 << 30))
                .unwrap();
        assert_eq!(cache.fetch_concurrency, 256);
        assert_eq!(cache.files.as_ref().unwrap().queue_bound(), 1 << 30);
    })
}

/// How a test's peer answers the reads of blocks its cache owns.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PeerAnswer {
    NotHeld,
    Busy,
    /// With the bytes its cache reads.
    Serve,
    /// With one byte fewer.
    Short,
    /// Not before the store would.
    Slow,
}

/// A peer that owns every block of the test object, which `owner` caches.
#[derive(Debug)]
struct TestPeer {
    owner: BlockCacheObjectStore,
    answer: PeerAnswer,
    reads: std::sync::atomic::AtomicU64,
    /// Whether the reader keeps what it reads at once, as of ranges it owns.
    keep: std::sync::atomic::AtomicBool,
    /// The reads of slices asked of it, once it serves those it holds as a coordinator does, and
    /// the entity tag it names their version by.
    slice_reads: std::sync::atomic::AtomicU64,
    serves_slices: std::sync::atomic::AtomicBool,
    names_tag: std::sync::atomic::AtomicBool,
}

impl PeerReads for TestPeer {
    fn read_slice(&self, read: PeerRead) -> Option<PeerReply> {
        use futures::FutureExt;
        if !self.serves_slices.load(Ordering::Relaxed) {
            return None;
        }
        self.slice_reads.fetch_add(1, Ordering::Relaxed);
        let (owner, answer) = (self.owner.clone(), self.answer);
        let names_tag = self.names_tag.load(Ordering::Relaxed);
        Some(PeerReply {
            keep: true,
            answer: async move {
                let (location, size) = (read.location, read.size);
                let e_tag = read.e_tag.as_deref();
                let status = owner.slice_status(&location, size, e_tag, &read.range);
                let (super::PeerStatus::Held, Some(serving)) = status else {
                    return Err(Box::new(super::PeerNotHeld) as super::PeerReadError);
                };
                let known = owner.known_e_tag(&location).filter(|_| names_tag);
                let bytes = async move {
                    if answer == PeerAnswer::Slow {
                        tokio::time::sleep(std::time::Duration::from_secs(30)).await;
                    }
                    let read =
                        owner.read_slices_for_peer(&location, size, None, read.range, &serving);
                    Ok(read.await?)
                };
                Ok(super::PeerAnswer {
                    held: true,
                    e_tag: known,
                    bytes: bytes.boxed(),
                })
            }
            .boxed(),
        })
    }

    fn read(&self, read: PeerRead) -> Option<PeerReply> {
        use futures::FutureExt;
        self.reads.fetch_add(1, Ordering::Relaxed);
        let (owner, answer) = (self.owner.clone(), self.answer);
        Some(PeerReply {
            keep: self.keep.load(Ordering::Relaxed),
            answer: async move {
                if answer == PeerAnswer::NotHeld {
                    return Err(Box::new(super::PeerNotHeld) as super::PeerReadError);
                }
                if answer == PeerAnswer::Busy {
                    return Err(Box::new(super::PeerDeclined) as super::PeerReadError);
                }
                let (held, serving) = match owner.peer_status(&read.location, &read.range) {
                    (super::PeerStatus::Held, Some(serving)) => (true, serving),
                    (super::PeerStatus::Fetching, Some(serving)) => (false, serving),
                    (super::PeerStatus::Busy, _) => {
                        return Err(Box::new(super::PeerDeclined) as super::PeerReadError);
                    }
                    _ => return Err("unable to serve".into()),
                };
                let bytes = async move {
                    if answer == PeerAnswer::Slow {
                        tokio::time::sleep(std::time::Duration::from_secs(30)).await;
                    }
                    let bytes = owner
                        .read_for_peer(
                            &read.location,
                            read.size,
                            read.e_tag.as_deref(),
                            read.range,
                            &serving,
                        )
                        .await?;
                    Ok(match answer {
                        PeerAnswer::Short => bytes.slice(..bytes.len() - 1),
                        _ => bytes,
                    })
                };
                Ok(super::PeerAnswer {
                    held,
                    e_tag: None,
                    bytes: bytes.boxed(),
                })
            }
            .boxed(),
        })
    }
}

/// A test store whose cache reads the blocks of its object from a peer answering as `answer`,
/// with the peer's cache over the same object store and its requests counted apart.
async fn store_with_peer(
    size: usize,
    answer: PeerAnswer,
) -> (
    TestStore,
    Vec<u8>,
    Arc<TestPeer>,
    Arc<ObjectStoreCounters>,
    TempDir,
) {
    let (store, data) = store(size).await;
    let dir = tempfile::tempdir().unwrap();
    let counters = Arc::new(ObjectStoreCounters::default());
    let counted: Arc<dyn ObjectStore> = Arc::new(CountingObjectStore::new(
        Arc::clone(&store.objects) as Arc<dyn ObjectStore>,
        Arc::clone(&counters),
    ));
    let peer = Arc::new(TestPeer {
        owner: cached(&counted, &config(&dir, 64 << 20)),
        answer,
        reads: Default::default(),
        keep: Default::default(),
        slice_reads: Default::default(),
        serves_slices: Default::default(),
        names_tag: true.into(),
    });
    store.cache.read_peers_through(Arc::clone(&peer) as _);
    (store, data, peer, counters, dir)
}

/// Has the cache of `store` measure its store as an S3 bucket rather than memory, so that it waits
/// for a peer as long as a request to such a store would take before asking the store as well.
fn measured_like_s3(store: &TestStore) {
    let now = std::time::Instant::now();
    for _ in 0..1024 {
        store
            .cache
            .io
            .latency(std::time::Duration::from_secs(1), now);
    }
}

fn gets(counters: &ObjectStoreCounters) -> u64 {
    counters.snapshot().get_requests
}

#[test]
fn only_explicit_owner_misses_count_once_per_moved_reader() {
    run(async {
        use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
        for (answer, keep, expected) in [
            (PeerAnswer::NotHeld, false, 1),
            (PeerAnswer::NotHeld, true, 0),
            (PeerAnswer::Busy, false, 0),
        ] {
            let (store, _, peer, _, _dir) = store_with_peer(4 * BLOCK_SIZE as usize, answer).await;
            store.learn().await;
            measured_like_s3(&store);
            peer.keep.store(keep, Ordering::Relaxed);
            let metrics = ExecutionPlanMetricsSet::new();
            let reader = store.with_metrics(&metrics, 0);
            let path = Path::from("f");
            reader.get_range(&path, 0..2 * BLOCK_SIZE).await.unwrap();
            reader
                .get_range(&path, 2 * BLOCK_SIZE..3 * BLOCK_SIZE)
                .await
                .unwrap();
            let counts = metrics.clone_inner();
            assert_eq!(counts.sum_by_name("cache_store").unwrap().as_usize(), 3);
            assert_eq!(
                counts.sum_by_name("moved_owner_miss").unwrap().as_usize(),
                expected
            );
            assert_eq!(store.cache.lookup_metrics()[5].2, expected as u64);
        }
    })
}

#[test]
fn blocks_a_peer_owns_are_read_from_its_cache_and_kept_when_read_again() {
    run(async {
        let size = 3 * BLOCK_SIZE as usize;
        let (store, data, peer, owner_requests, _dir) =
            store_with_peer(size, PeerAnswer::Serve).await;
        let path = Path::from("f");
        store.learn().await;
        measured_like_s3(&store);
        let before = gets(&store.counters);
        let read = || async {
            let bytes = store
                .get_range(&path, 100..2 * BLOCK_SIZE + 7)
                .await
                .unwrap();
            assert_eq!(&bytes[..], &data[100..2 * BLOCK_SIZE as usize + 7]);
            settled(&store).await;
            (gets(&owner_requests), peer.reads.load(Ordering::Relaxed))
        };
        // The owner fetches what the read takes, once; this cache keeps nothing of it.
        let (owner_gets, first_reads) = read().await;
        assert_eq!(store.cache.lookup_metrics()[3].2, 3);
        assert!(first_reads >= 1);
        assert_eq!(store.block_file(0), None);
        let served = peer.owner.cache.peer_read_stats();
        let stats = store.cache.peer_read_stats();
        assert_eq!(
            (stats.reads, stats.failed, stats.hedged),
            (first_reads, 0, 0)
        );
        assert_eq!(stats.admitted_bytes, 0);
        assert_eq!(stats.fetching_reads, first_reads);
        assert_eq!(stats.fetching_read_bytes, stats.read_bytes);
        assert_eq!(stats.held_reads, 0);
        #[cfg(target_os = "linux")]
        assert!(served.served_cpu_nanos > 0);
        assert_eq!(served.served_bytes, stats.read_bytes);
        // Read from the owner again, it is kept: a third read takes nothing from the owner.
        let (again, reads) = read().await;
        assert_eq!(store.cache.lookup_metrics()[2].2, 3);
        assert_eq!((again, reads), (owner_gets, 2 * first_reads));
        assert!(store.block_file(0).is_some() && store.block_file(1).is_some());
        assert_eq!(read().await, (owner_gets, 2 * first_reads));
        assert_eq!(gets(&store.counters), before);
        let stats = store.cache.peer_read_stats();
        assert_eq!(stats.admitted_bytes, stats.read_bytes / 2);
    })
}

#[test]
fn blocks_of_a_range_this_cache_owns_are_kept_from_their_first_read_from_a_peer() {
    run(async {
        let size = 3 * BLOCK_SIZE as usize;
        let (store, data, peer, owner_requests, _dir) =
            store_with_peer(size, PeerAnswer::Serve).await;
        peer.keep.store(true, Ordering::Relaxed);
        let path = Path::from("f");
        store.learn().await;
        measured_like_s3(&store);
        let before = gets(&store.counters);
        let read = || async {
            let bytes = store
                .get_range(&path, 100..2 * BLOCK_SIZE + 7)
                .await
                .unwrap();
            assert_eq!(&bytes[..], &data[100..2 * BLOCK_SIZE as usize + 7]);
            settled(&store).await;
            (gets(&owner_requests), peer.reads.load(Ordering::Relaxed))
        };
        let (owner_gets, first_reads) = read().await;
        assert!(first_reads >= 1);
        // Kept at once: the next read takes nothing from the peer or the store.
        assert!(store.block_file(0).is_some() && store.block_file(1).is_some());
        assert_eq!(read().await, (owner_gets, first_reads));
        assert_eq!(gets(&store.counters), before);
        let stats = store.cache.peer_read_stats();
        assert_eq!(stats.admitted_bytes, stats.read_bytes);
    })
}

#[test]
fn a_peer_answering_other_bytes_than_asked_leaves_the_read_to_the_store() {
    run(async {
        let size = 2 * BLOCK_SIZE as usize;
        let (store, data, peer, _, _dir) = store_with_peer(size, PeerAnswer::Short).await;
        let path = Path::from("f");
        store.learn().await;
        measured_like_s3(&store);
        let before = gets(&store.counters);
        let bytes = store.get_range(&path, 0..2 * BLOCK_SIZE).await.unwrap();
        assert_eq!(&bytes[..], &data[..]);
        // A block each.
        assert_eq!(peer.reads.load(Ordering::Relaxed), 2);
        assert_eq!(gets(&store.counters), before + 2);
        assert_eq!(store.cache.peer_read_stats().failed, 2);
    })
}

#[test]
fn a_peer_slower_than_the_store_is_raced_by_it() {
    run(async {
        let size = 2 * BLOCK_SIZE as usize;
        let (store, data, _, _, _dir) = store_with_peer(size, PeerAnswer::Slow).await;
        let path = Path::from("f");
        store.learn().await;
        let started = std::time::Instant::now();
        let bytes = store.get_range(&path, 0..2 * BLOCK_SIZE).await.unwrap();
        assert_eq!(&bytes[..], &data[..]);
        assert!(started.elapsed() < std::time::Duration::from_secs(10));
        let stats = store.cache.peer_read_stats();
        assert_eq!((stats.hedged, stats.store_won), (2, 2));
    })
}

#[test]
fn an_owner_without_room_to_fetch_declines_and_the_read_goes_to_the_store_at_once() {
    run(async {
        let size = 2 * BLOCK_SIZE as usize;
        let (store, data, peer, owner_requests, _dir) =
            store_with_peer(size, PeerAnswer::Serve).await;
        let path = Path::from("f");
        store.learn().await;
        // The owner fetches as much as it may.
        let owner = &peer.owner.cache;
        let busy = owner
            .fetches
            .acquire_many(owner.fetches.available_permits() as u32)
            .await
            .unwrap();
        let before = gets(&store.counters);
        let started = std::time::Instant::now();
        let bytes = store.get_range(&path, 0..2 * BLOCK_SIZE).await.unwrap();
        assert_eq!(&bytes[..], &data[..]);
        assert!(started.elapsed() < std::time::Duration::from_secs(10));
        let stats = store.cache.peer_read_stats();
        let reads = peer.reads.load(Ordering::Relaxed);
        assert!(reads >= 1);
        assert_eq!((stats.declined, stats.failed, stats.hedged), (reads, 0, 0));
        // This cache fetched the blocks itself, and the owner nothing.
        assert_eq!(gets(&store.counters), before + reads);
        assert_eq!(gets(&owner_requests), 0);
        drop(busy);
        settled(&store).await;
        assert!(store.block_file(0).is_some());
    })
}

#[test]
fn an_owner_tells_whether_it_holds_fetches_or_declines_a_read() {
    run(async {
        let size = 3 * BLOCK_SIZE as usize;
        let (store, _, peer, _, _dir) = store_with_peer(size, PeerAnswer::Serve).await;
        let path = Path::from("f");
        let owner = &peer.owner;
        let first = 0..BLOCK_SIZE;
        assert_eq!(
            owner.peer_status(&path, &first).0,
            super::PeerStatus::Fetching
        );
        owner.get_range(&path, first.clone()).await.unwrap();
        settled(owner).await;
        assert_eq!(owner.peer_status(&path, &first).0, super::PeerStatus::Held);
        assert_eq!(
            owner.peer_status(&path, &(10..100)).0,
            super::PeerStatus::Held
        );
        // Of blocks it lacks, with no room to fetch them, or as many peers' reads as it may.
        let rest = BLOCK_SIZE..3 * BLOCK_SIZE;
        assert_eq!(
            owner.peer_status(&path, &rest).0,
            super::PeerStatus::Fetching
        );
        let fetches = &owner.cache.fetches;
        let busy = fetches
            .acquire_many(fetches.available_permits() as u32)
            .await
            .unwrap();
        assert_eq!(owner.peer_status(&path, &rest).0, super::PeerStatus::Busy);
        assert_eq!(owner.peer_status(&path, &first).0, super::PeerStatus::Held);
        drop(busy);
        let serving = &owner.cache.peer_serving;
        let all = serving
            .acquire_many(serving.available_permits() as u32)
            .await
            .unwrap();
        assert_eq!(owner.peer_status(&path, &first).0, super::PeerStatus::Busy);
        drop(all);
        // A read it serves takes its room at once: with all but one read's room taken, a second
        // read is declined until the first is sent.
        let keep = serving.available_permits()
            - super::store::serving_slices(&owner.cache, &first) as usize;
        let others = serving.acquire_many(keep as u32).await.unwrap();
        let (status, permit) = owner.peer_status(&path, &first);
        assert!(status == super::PeerStatus::Held && permit.is_some());
        assert_eq!(owner.peer_status(&path, &first).0, super::PeerStatus::Busy);
        drop((permit, others));
        // Nothing to read is no read to serve.
        assert_eq!(
            owner.peer_status(&path, &(5..5)).0,
            super::PeerStatus::Unable
        );
        drop(store);
    })
}

#[test]
fn footers_and_other_small_reads_stay_in_each_cache() {
    run(async {
        let size = 3 * BLOCK_SIZE as usize;
        let (store, data, peer, _, _dir) = store_with_peer(size, PeerAnswer::Serve).await;
        let path = Path::from("f");
        let end = 3 * BLOCK_SIZE;
        let footer = store.get_range(&path, end - 8..end).await.unwrap();
        assert_eq!(&footer[..], &data[end as usize - 8..]);
        store.get_range(&path, end - 900..end - 8).await.unwrap();
        assert_eq!(peer.reads.load(Ordering::Relaxed), 0);
    })
}

/// An object the cache learned without an entity tag, as from a planner's metadata, takes the tag
/// of the store's answer, which a peer's read names: a peer that knows the tag reads it, before
/// and after the cache fetches it, and a process restarted over its files finds its blocks.
#[test]
fn an_object_learned_without_an_entity_tag_takes_the_stores() {
    run(async {
        let dir = tempfile::tempdir().unwrap();
        let config = config(&dir, 64 << 20);
        let (store, data) = store_with(2 * BLOCK_SIZE as usize, &config, Some(dir)).await;
        let path = Path::from("f");
        let meta = store.objects.head(&path).await.unwrap();
        let e_tag = meta.e_tag.clone().unwrap();
        let size = meta.size;
        let planned = ObjectMeta {
            e_tag: None,
            ..meta.clone()
        };
        store
            .cache
            .preload_tiny_reads("memory://test/", &planned, []);
        let known = || store.cache.known(&store.location_key(&path)).unwrap();
        let key = known().key.clone();
        assert_eq!(known().meta.e_tag, None);
        let (_, serving) = store.peer_status(&path, &(10..BLOCK_SIZE));
        let serving = serving.unwrap();
        let read = store
            .read_for_peer(&path, size, Some(&e_tag), 10..BLOCK_SIZE, &serving)
            .await
            .unwrap();
        assert_eq!(&read[..], &data[10..BLOCK_SIZE as usize]);
        // The fetch named the tag, under the key the blocks were filed under.
        assert_eq!(known().meta.e_tag.as_deref(), Some(e_tag.as_str()));
        assert_eq!(known().key, key);
        assert!(
            store
                .read_for_peer(&path, size, Some("other"), 10..20, &serving)
                .await
                .is_err()
        );
        let read = store
            .read_for_peer(&path, size, Some(&e_tag), 20..30, &serving)
            .await
            .unwrap();
        assert_eq!(&read[..], &data[20..30]);
        drop(serving);
        settled(&store).await;
        let restarted = TestStore {
            cached: cached(&store.counted, &config),
            ..store
        };
        let requests = restarted.requests();
        let (_, serving) = restarted.peer_status(&path, &(10..BLOCK_SIZE));
        let read = restarted
            .read_for_peer(&path, size, Some(&e_tag), 10..BLOCK_SIZE, &serving.unwrap())
            .await
            .unwrap();
        assert_eq!(&read[..], &data[10..BLOCK_SIZE as usize]);
        assert_eq!(restarted.requests(), requests);
    })
}

#[test]
fn a_peer_serves_only_the_version_of_the_object_it_is_asked_for() {
    run(async {
        let (store, data) = store(2 * BLOCK_SIZE as usize).await;
        let path = Path::from("f");
        let meta = store.objects.head(&path).await.unwrap();
        let e_tag = meta.e_tag.clone().unwrap();
        let size = meta.size;
        let (_, serving) = store.peer_status(&path, &(10..BLOCK_SIZE));
        let serving = serving.unwrap();
        let read = store
            .read_for_peer(&path, size, Some(&e_tag), 10..BLOCK_SIZE, &serving)
            .await
            .unwrap();
        assert_eq!(&read[..], &data[10..BLOCK_SIZE as usize]);
        assert!(
            store
                .read_for_peer(&path, size, Some("other"), 10..20, &serving)
                .await
                .is_err()
        );
        for tag in [Some(e_tag.as_str()), None] {
            assert!(
                store
                    .read_for_peer(&path, size + 1, tag, 10..20, &serving)
                    .await
                    .is_err()
            );
        }
        // Past the object's end.
        assert!(
            store
                .read_for_peer(&path, size, Some(&e_tag), 10..size + 1, &serving)
                .await
                .is_err()
        );
    })
}

#[test]
fn a_reader_can_take_its_first_block_from_a_peer_before_it_knows_the_tag() {
    run(async {
        let (store, data, peer, owner_requests, _dir) =
            store_with_peer(2 * BLOCK_SIZE as usize, PeerAnswer::Serve).await;
        let path = Path::from("f");
        let range = 0..BLOCK_SIZE;
        peer.owner.get_range(&path, range.clone()).await.unwrap();
        settled(&peer.owner).await;
        let before = gets(&owner_requests);

        let mut planned = store.objects.head(&path).await.unwrap();
        planned.e_tag = None;
        store
            .cache
            .preload_tiny_reads("memory://test/", &planned, []);
        measured_like_s3(&store);
        let bytes = store.get_range(&path, range).await.unwrap();
        assert_eq!(&bytes[..], &data[..BLOCK_SIZE as usize]);
        assert_eq!(store.requests(), 0);
        assert_eq!(gets(&owner_requests), before);
        assert_eq!(store.cache.peer_read_stats().read_bytes, BLOCK_SIZE);
    })
}

/// The first read of a planned file through a cache with a peer that serves the slices it holds:
/// the last bytes of an object of two blocks and a bit, of which the plan gave the size alone.
/// The peer planned with them if `planned`.
struct FirstRead {
    store: TestStore,
    data: Vec<u8>,
    peer: Arc<TestPeer>,
    peer_requests: Arc<ObjectStoreCounters>,
    reader: BlockCacheObjectStore,
    range: Range<u64>,
    _dir: TempDir,
}

impl FirstRead {
    async fn new(answer: PeerAnswer, planned: bool) -> Self {
        let size = 2 * BLOCK_SIZE as usize + 100_000;
        let (store, data, peer, peer_requests, dir) = store_with_peer(size, answer).await;
        peer.serves_slices.store(true, Ordering::Relaxed);
        let (path, size) = (Path::from("f"), size as u64);
        let range = size - 1000..size;
        if planned {
            peer.owner.get_range(&path, range.clone()).await.unwrap();
            settled(&peer.owner).await;
        }
        let meta = ObjectMeta {
            e_tag: None,
            ..store.objects.head(&path).await.unwrap()
        };
        let reader = store.of_planned_file(&meta);
        Self {
            store,
            data,
            peer,
            peer_requests,
            reader,
            range,
            _dir: dir,
        }
    }

    /// Reads `range` of the file, which must be right, and the requests to the store that this
    /// cache and the peer's made for it.
    async fn read(&self, range: Range<u64>) -> (u64, u64) {
        let before = (self.store.requests(), gets(&self.peer_requests));
        let read = self.reader.get_range(&Path::from("f"), range.clone()).await;
        let expected = &self.data[range.start as usize..range.end as usize];
        assert_eq!(&read.unwrap()[..], expected);
        settled(&self.store).await;
        (
            self.store.requests() - before.0,
            gets(&self.peer_requests) - before.1,
        )
    }

    fn stats(&self) -> super::PeerReadStats {
        self.store.cache.peer_read_stats()
    }
}

#[test]
fn the_first_read_of_a_planned_footer_takes_the_slices_a_peer_holds() {
    run(async {
        let first = FirstRead::new(PeerAnswer::Serve, true).await;
        measured_like_s3(&first.store);
        assert_eq!(first.read(first.range.clone()).await, (0, 0));
        let stats = first.stats();
        assert_eq!((stats.slice_reads, stats.slice_held_reads), (1, 1));
        // Reads of data alone say what a peer's cache costs.
        assert_eq!((stats.reads, stats.held_reads), (1, 0));
        assert_eq!(stats.admitted_bytes, stats.read_bytes);
        // Kept, and read again from here. The peer named the version.
        assert_eq!(first.read(first.range.clone()).await, (0, 0));
        assert_eq!(first.peer.slice_reads.load(Ordering::Relaxed), 1);
        let path = Path::from("f");
        let known = first.store.known_e_tag(&path);
        assert!(known.is_some());
        assert_eq!(known, first.store.objects.head(&path).await.unwrap().e_tag);
        // A replaced object of the same size: the read of its data finds the change.
        let other = vec![9u8; first.data.len()];
        (first
            .store
            .objects
            .put(&path, PutPayload::from(other))
            .await)
            .unwrap();
        assert!(first.reader.get_range(&path, 0..BLOCK_SIZE).await.is_err());
        // The peer still holds the footer of the version before: the store names the new one.
        let new = first.store.objects.head(&path).await.unwrap().e_tag;
        let learned = async {
            while first.store.known_e_tag(&path) != new {
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
        };
        let limit = std::time::Duration::from_secs(10);
        tokio::time::timeout(limit, learned).await.unwrap();
        let read = first.reader.get_range(&path, first.range.clone()).await;
        assert_eq!(&read.unwrap()[..], &[9u8; 1000]);
    })
}

#[test]
fn a_footer_that_a_peer_does_not_hold_comes_from_the_store() {
    run(async {
        // The peer never read the file, or not these slices of it: it fetches nothing for this
        // cache.
        for planned in [false, true] {
            let first = FirstRead::new(PeerAnswer::Serve, planned).await;
            measured_like_s3(&first.store);
            let range = match planned {
                true => 100..200,
                false => first.range.clone(),
            };
            assert_eq!(first.read(range).await, (1, 0));
            let stats = first.stats();
            assert_eq!((stats.slice_reads, stats.slice_held_reads), (1, 0));
            assert_eq!((stats.declined, stats.failed), (1, 0));
        }
    })
}

#[test]
fn a_footer_of_another_version_than_the_plans_comes_from_the_store() {
    run(async {
        let first = FirstRead::new(PeerAnswer::Serve, true).await;
        measured_like_s3(&first.store);
        let path = Path::from("f");
        let grown = vec![5u8; first.data.len() + 10];
        let put = PutPayload::from(grown.clone());
        first.store.objects.put(&path, put).await.unwrap();
        let meta = first.store.objects.head(&path).await.unwrap();
        // By its size, and by its tag.
        for (size, e_tag) in [
            (grown.len() as u64, None),
            (first.data.len() as u64, meta.e_tag.clone()),
        ] {
            let range = size - 1000..size;
            let (status, _) =
                (first.peer.owner).slice_status(&path, size, e_tag.as_deref(), &range);
            assert!(matches!(status, super::PeerStatus::Fetching));
        }
        let reader = first.store.of_planned_file(&meta);
        let size = grown.len() as u64;
        let read = reader.get_range(&path, size - 1000..size).await.unwrap();
        assert_eq!(&read[..], &grown[..1000]);
        assert_eq!(first.peer.slice_reads.load(Ordering::Relaxed), 1);
        assert_eq!(first.stats().slice_held_reads, 0);
    })
}

#[test]
fn a_footer_whose_version_nobody_names_comes_from_the_store() {
    run(async {
        let first = FirstRead::new(PeerAnswer::Serve, true).await;
        measured_like_s3(&first.store);
        first.peer.names_tag.store(false, Ordering::Relaxed);
        assert_eq!(first.read(first.range.clone()).await, (1, 0));
        let stats = first.stats();
        assert_eq!((stats.slice_held_reads, stats.declined), (0, 1));
        assert!(first.store.known_e_tag(&Path::from("f")).is_some());
    })
}

#[test]
fn a_peer_slower_with_a_footer_than_the_store_is_raced_by_it() {
    run(async {
        let first = FirstRead::new(PeerAnswer::Slow, true).await;
        let started = std::time::Instant::now();
        assert_eq!(first.read(first.range.clone()).await, (1, 0));
        assert!(started.elapsed() < std::time::Duration::from_secs(10));
        let stats = first.stats();
        assert_eq!((stats.hedged, stats.store_won), (1, 1));
        assert_eq!(stats.slice_held_reads, 0);
        // The store named the version.
        assert!(first.store.known_e_tag(&Path::from("f")).is_some());
    })
}

#[test]
fn a_file_that_no_plan_named_or_reads_without_peers_ask_no_peer() {
    run(async {
        let first = FirstRead::new(PeerAnswer::Serve, true).await;
        let path = Path::from("f");
        let meta = first.store.objects.head(&path).await.unwrap();
        for reader in [
            first.store.cached.clone(),
            first.store.without_peers().of_planned_file(&meta),
        ] {
            reader.get_range(&path, first.range.clone()).await.unwrap();
            first.store.cache.forget(
                &first
                    .store
                    .cache
                    .known(&reader.location_key(&path))
                    .unwrap(),
            );
        }
        assert_eq!(first.peer.slice_reads.load(Ordering::Relaxed), 0);
    })
}

#[test]
fn slices_dropped_after_the_answer_are_not_fetched_for_a_peer() {
    run(async {
        let first = FirstRead::new(PeerAnswer::Serve, true).await;
        let (owner, path) = (&first.peer.owner, Path::from("f"));
        let size = first.data.len() as u64;
        let (status, serving) = owner.slice_status(&path, size, None, &first.range);
        assert!(matches!(status, super::PeerStatus::Held));
        let serving = serving.unwrap();
        let before = gets(&first.peer_requests);
        let read =
            |e_tag| owner.read_slices_for_peer(&path, size, e_tag, first.range.clone(), &serving);
        assert!(read(None).await.is_ok());
        assert!(read(Some("other")).await.is_err());
        owner
            .cache
            .forget(&owner.cache.known(&owner.location_key(&path)).unwrap());
        assert!(read(None).await.is_err());
        assert_eq!(gets(&first.peer_requests), before);
    })
}
