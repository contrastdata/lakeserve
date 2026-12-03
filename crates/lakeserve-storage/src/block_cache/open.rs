//! Block files kept open for reads, up to a number of them. Opening a file looks up its path, and
//! closing the last descriptor of a deleted file frees its disk space, either of which may wait
//! for the disk, so files are opened and closed on blocking threads, except opens whose path the
//! kernel resolves from its caches alone: on Linux, `openat2(RESOLVE_CACHED)`, with which io_uring
//! opens files without waiting, fails rather than wait for the disk, and such an open takes the
//! calling thread a few microseconds.

use std::collections::HashMap;
use std::fs::File;
use std::hash::{BuildHasher, BuildHasherDefault, Hash, Hasher};
use std::io;
use std::mem::ManuallyDrop;
use std::os::unix::fs::MetadataExt;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, PoisonError, RwLock};

use tokio::runtime::Handle;

/// Open files per shard, beyond which the files are spread over shards.
const SHARD_FILES: u64 = 1024;

/// The most shards, each locked on its own.
const MAX_SHARDS: u64 = 16;

/// The key and generation of a block file.
type Key = (u128, u64);

/// Open files whose keys fall to one shard. A list of its own rather than a moka cache, which
/// evicts later and by estimate: a shard closes a file exactly when it opens one beyond its bound.
type Shard = RwLock<Lru<Key, Arc<OpenFile>, BuildHasherDefault<KeyHasher>>>;

/// Open block files by key and generation, evicted by a second-chance clock in each shard.
pub(super) struct OpenFiles {
    shards: Box<[Shard]>,
    runtime: Handle,
    /// Whether the kernel opens files whose paths it resolves from its caches without waiting,
    /// as it does until it refuses such an open as unsupported.
    opens_without_waiting: AtomicBool,
    /// The files opened on blocking threads.
    blocking_opens: AtomicU64,
}

impl OpenFiles {
    /// Up to `capacity` open files, which close on `runtime`'s blocking threads.
    pub(super) fn new(capacity: u64, runtime: Handle) -> Self {
        Self::in_shards_of(capacity, SHARD_FILES, runtime)
    }

    /// Up to `capacity` open files, in shards of `shard_files` while there are shards to spare.
    fn in_shards_of(capacity: u64, shard_files: u64, runtime: Handle) -> Self {
        let count = capacity.div_ceil(shard_files).clamp(1, MAX_SHARDS);
        let shards = (0..count)
            .map(|shard| {
                let files = capacity / count + u64::from(shard < capacity % count);
                RwLock::new(Lru::new(files as usize))
            })
            .collect();
        Self {
            shards,
            runtime,
            opens_without_waiting: AtomicBool::new(cfg!(target_os = "linux")),
            blocking_opens: AtomicU64::new(0),
        }
    }

    /// The file of `generation` of block `id`, if it is open.
    pub(super) fn get(&self, id: u128, generation: u64) -> Option<Arc<OpenFile>> {
        let key = (id, generation);
        let shard = self
            .shard(&key)
            .read()
            .unwrap_or_else(PoisonError::into_inner);
        let file = &shard.nodes[*shard.slots.get(&key)?].value;
        file.referenced.store(true, Ordering::Relaxed);
        Some(Arc::clone(file))
    }

    /// The file of `generation` of block `id`, opened at `path` unless it is open. To be called
    /// on a blocking thread. Out of descriptors, it closes a quarter of the cached files and
    /// tries once more.
    pub(super) fn get_or_open(
        &self,
        id: u128,
        generation: u64,
        path: &Path,
    ) -> io::Result<Arc<OpenFile>> {
        if let Some(file) = self.get(id, generation) {
            return Ok(file);
        }
        let file = match open(path) {
            Err(e) if matches!(e.raw_os_error(), Some(libc::EMFILE | libc::ENFILE)) => {
                self.shed();
                open(path)?
            }
            opened => opened?,
        };
        self.blocking_opens.fetch_add(1, Ordering::Relaxed);
        Ok(self.keep((id, generation), file, close_here))
    }

    /// The file of `generation` of block `id`, opened at `path` on this thread unless it is open,
    /// if the kernel resolves `path` from its caches alone (see [`open_without_waiting`]); `None`
    /// if it would wait for the disk, or cannot open the file, which a blocking thread then
    /// opens or fails to. The files it closes to keep its bound close on blocking threads.
    pub(super) fn get_or_open_without_waiting(
        &self,
        id: u128,
        generation: u64,
        path: &Path,
    ) -> Option<Arc<OpenFile>> {
        if let Some(file) = self.get(id, generation) {
            return Some(file);
        }
        let file = self.open_without_waiting(path)?;
        Some(self.keep((id, generation), file, drop))
    }

    /// The file at `path`, opened for reads on this thread if the kernel resolves its path from
    /// its caches alone, without waiting for the disk; `None` if it would wait, cannot open it,
    /// or cannot open files so, as it then never does for this process.
    pub(super) fn open_without_waiting(&self, path: &Path) -> Option<File> {
        if !self.opens_without_waiting.load(Ordering::Relaxed) {
            return None;
        }
        match open_without_waiting(path) {
            Opened::File(file) => Some(file),
            Opened::Waits => None,
            Opened::Unsupported => {
                self.opens_without_waiting.store(false, Ordering::Relaxed);
                None
            }
        }
    }

    /// Stops opening files on calling threads: their file system may wait to open a file whose
    /// path the kernel resolves from its caches, as FUSE and NFS may ask their servers.
    pub(super) fn open_on_blocking_threads(&self) {
        self.opens_without_waiting.store(false, Ordering::Relaxed);
    }

    /// The files opened on blocking threads.
    pub(super) fn blocking_opens(&self) -> u64 {
        self.blocking_opens.load(Ordering::Relaxed)
    }

    /// Notes that a file was opened on a blocking thread outside these files, as an object's
    /// metadata is.
    pub(super) fn opened_blocking(&self) {
        self.blocking_opens.fetch_add(1, Ordering::Relaxed);
    }

    /// Keeps `file`, the file of block `key` just opened, among the open files, closing with
    /// `close` the file it evicts, and `file` itself if it was unlinked meanwhile. A file that
    /// another read opened meanwhile is kept instead, and `file` closed.
    fn keep(&self, key: Key, file: File, close: impl Fn(Arc<OpenFile>)) -> Arc<OpenFile> {
        let file = Arc::new(OpenFile {
            file: ManuallyDrop::new(file),
            runtime: Some(self.runtime.clone()),
            referenced: AtomicBool::new(false),
        });
        let closed = {
            let mut shard = self
                .shard(&key)
                .write()
                .unwrap_or_else(PoisonError::into_inner);
            if let Some(&slot) = shard.slots.get(&key) {
                let kept = Arc::clone(&shard.nodes[slot].value);
                drop(shard);
                close(file);
                return kept;
            }
            if shard.nodes.len() >= shard.capacity {
                shard.evict()
            } else {
                None
            }
            .or(shard.insert(key, Arc::clone(&file)))
        };
        if let Some(closed) = closed {
            close(closed);
        }
        // Deletions unlink a file and then close it. One unlinked before it was put here may have
        // been closed already, so it is closed now rather than kept open, holding disk space.
        if !file.file().metadata().is_ok_and(|stat| stat.nlink() > 0) {
            let closed = self
                .shard(&key)
                .write()
                .unwrap_or_else(PoisonError::into_inner)
                .remove(&key);
            if let Some(closed) = closed {
                close(closed);
            }
        }
        file
    }

    /// Closes the files of `keys`, each once no read uses it.
    pub(super) fn close(&self, keys: impl IntoIterator<Item = Key>) {
        for key in keys {
            let closed = self
                .shard(&key)
                .write()
                .unwrap_or_else(PoisonError::into_inner)
                .remove(&key);
            drop(closed);
        }
    }

    /// Closes a quarter of each shard's files, on this thread as far as no read uses them.
    fn shed(&self) {
        for shard in &self.shards {
            let closed: Vec<_> = {
                let mut shard = shard.write().unwrap_or_else(PoisonError::into_inner);
                let count = shard.nodes.len().div_ceil(4);
                (0..count).filter_map(|_| shard.evict()).collect()
            };
            closed.into_iter().for_each(close_here);
        }
    }

    /// Closes every file, as in a process that has opened none.
    #[cfg(test)]
    pub(super) fn close_all(&self) {
        for shard in &self.shards {
            let closed: Vec<_> = {
                let mut shard = shard.write().unwrap_or_else(PoisonError::into_inner);
                std::iter::from_fn(|| shard.evict()).collect()
            };
            closed.into_iter().for_each(close_here);
        }
    }

    fn shard(&self, key: &Key) -> &Shard {
        // Block keys are hashes already; their low bits pick a file within the shard.
        &self.shards[((key.0 >> 64) as u64 % self.shards.len() as u64) as usize]
    }
}

/// Opens the block file at `path` for reads, without updating its access time where the
/// operating system allows it, so that reads never write its inode.
fn open(path: &Path) -> io::Result<File> {
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::fs::OpenOptionsExt;
        let opened = File::options()
            .read(true)
            .custom_flags(libc::O_NOATIME)
            .open(path);
        // Only the file's owner, or a process that may act as one, opens it so.
        if !matches!(&opened, Err(e) if e.raw_os_error() == Some(libc::EPERM)) {
            return opened;
        }
    }
    File::open(path)
}

/// What an open that does not wait got.
enum Opened {
    File(File),
    /// The open would wait for the disk, or failed: a blocking thread opens the file, or fails to.
    Waits,
    /// The kernel, or a filter of the process's system calls, refuses such opens.
    Unsupported,
}

/// Opens the file at `path` for reads, as [`open`] does, if the kernel resolves every component
/// of the path from its caches: `openat2` with `RESOLVE_CACHED` (Linux 5.12) fails with `EAGAIN`
/// rather than look one up on the disk.
#[cfg(target_os = "linux")]
fn open_without_waiting(path: &Path) -> Opened {
    use std::ffi::CString;
    use std::os::fd::FromRawFd;
    use std::os::unix::ffi::OsStrExt;
    let Ok(path) = CString::new(path.as_os_str().as_bytes()) else {
        return Opened::Waits;
    };
    let open = |flags: libc::c_int| {
        // SAFETY: `open_how` is plain integers, for which zero is a value.
        let mut how: libc::open_how = unsafe { std::mem::zeroed() };
        how.flags = (libc::O_RDONLY | libc::O_CLOEXEC | flags) as u64;
        how.resolve = libc::RESOLVE_CACHED;
        // SAFETY: `path` is a NUL-terminated string and `how` an `open_how` of the size passed,
        // both alive for the call.
        let fd = unsafe {
            libc::syscall(
                libc::SYS_openat2,
                libc::AT_FDCWD,
                path.as_ptr(),
                &how as *const libc::open_how,
                std::mem::size_of::<libc::open_how>(),
            )
        };
        match libc::c_int::try_from(fd) {
            // SAFETY: the descriptor was just opened, and nothing else owns it.
            Ok(fd) if fd >= 0 => Ok(unsafe { File::from_raw_fd(fd) }),
            _ => Err(io::Error::last_os_error().raw_os_error()),
        }
    };
    // Only the file's owner, or a process that may act as one, opens it without access times.
    let opened = match open(libc::O_NOATIME) {
        Err(Some(libc::EPERM)) => open(0),
        opened => opened,
    };
    match opened {
        Ok(file) => Opened::File(file),
        Err(error) => failed(error),
    }
}

/// What an open that does not wait got, as it failed with `error`.
#[cfg(target_os = "linux")]
fn failed(error: Option<libc::c_int>) -> Opened {
    match error {
        // A kernel before 5.12 refuses `RESOLVE_CACHED`, and before 5.6 `openat2`; a filter of the
        // process's system calls may refuse either.
        Some(libc::ENOSYS | libc::EINVAL | libc::E2BIG | libc::EPERM) => Opened::Unsupported,
        // `EAGAIN` if resolving the path would wait; others a blocking thread finds out again.
        _ => Opened::Waits,
    }
}

/// Whether the file system of `dir` opens a regular file for reads without waiting once the
/// kernel resolved its path: the local file systems whose opens read nothing, and overlays of
/// them. Others, such as FUSE and NFS, may ask a server.
#[cfg(target_os = "linux")]
pub(super) fn opens_without_waiting(dir: &Path) -> bool {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;
    let Ok(dir) = CString::new(dir.as_os_str().as_bytes()) else {
        return false;
    };
    let mut stat = std::mem::MaybeUninit::<libc::statfs>::uninit();
    // SAFETY: `dir` is NUL-terminated and `stat` has room for the `statfs` the call fills.
    if unsafe { libc::statfs(dir.as_ptr(), stat.as_mut_ptr()) } != 0 {
        return false;
    }
    // SAFETY: the call succeeded, filling `stat`.
    // The magic numbers of ext4 (and ext2 and ext3), XFS, Btrfs and overlayfs, which libc types
    // apart on each architecture; the kernel's are 32 bits.
    let kind = unsafe { stat.assume_init() }.f_type as u32;
    [0xef53, 0x5846_5342, 0x9123_683e, 0x794c_7630].contains(&kind)
}

/// Opens nothing: off Linux, files are opened on blocking threads.
#[cfg(not(target_os = "linux"))]
fn open_without_waiting(_: &Path) -> Opened {
    Opened::Unsupported
}

/// Closes `file` on this thread if no read uses it, as a blocking thread may.
fn close_here(file: Arc<OpenFile>) {
    if let Some(mut file) = Arc::into_inner(file) {
        file.runtime = None;
    }
}

/// An open block file, which closes when dropped.
pub(super) struct OpenFile {
    file: ManuallyDrop<File>,
    /// The runtime on whose blocking threads the file closes; `None` to close it where it drops.
    runtime: Option<Handle>,
    referenced: AtomicBool,
}

impl OpenFile {
    pub(super) fn file(&self) -> &File {
        &self.file
    }
}

impl Drop for OpenFile {
    fn drop(&mut self) {
        // SAFETY: `file` is not used after this.
        let file = unsafe { ManuallyDrop::take(&mut self.file) };
        match self.runtime.take() {
            Some(runtime) => drop(runtime.spawn_blocking(move || drop(file))),
            None => drop(file),
        }
    }
}

/// Hashes block file keys by the bits of the key's own hash that do not pick its shard.
#[derive(Default)]
struct KeyHasher(u64);

impl Hasher for KeyHasher {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, bytes: &[u8]) {
        for &byte in bytes {
            self.0 = (self.0 ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3);
        }
    }

    fn write_u128(&mut self, id: u128) {
        self.0 ^= id as u64;
    }

    fn write_u64(&mut self, generation: u64) {
        self.0 ^= generation.rotate_left(32);
    }
}

/// No node.
const NIL: usize = usize::MAX;

/// Up to `capacity` values by key, in a list from the most recently used to the least; keys
/// hash with `S`.
struct Lru<K, V, S = std::hash::RandomState> {
    capacity: usize,
    slots: HashMap<K, usize, S>,
    nodes: Vec<Node<K, V>>,
    head: usize,
    tail: usize,
}

struct Node<K, V> {
    key: K,
    value: V,
    prev: usize,
    next: usize,
}

impl<K: Hash + Eq + Clone, V, S: BuildHasher + Default> Lru<K, V, S> {
    fn new(capacity: usize) -> Self {
        Self {
            capacity,
            slots: HashMap::default(),
            nodes: vec![],
            head: NIL,
            tail: NIL,
        }
    }

    /// The value of `key`, which becomes the most recently used.
    fn get(&mut self, key: &K) -> Option<&V> {
        let at = *self.slots.get(key)?;
        self.unlink(at);
        self.push_front(at);
        Some(&self.nodes[at].value)
    }

    /// Puts `value` under `key` as the most recently used; then the value it replaces, or the
    /// least recently used one that leaves to make room.
    fn insert(&mut self, key: K, value: V) -> Option<V> {
        if let Some(&at) = self.slots.get(&key) {
            self.unlink(at);
            self.push_front(at);
            return Some(std::mem::replace(&mut self.nodes[at].value, value));
        }
        self.slots.insert(key.clone(), self.nodes.len());
        self.nodes.push(Node {
            key,
            value,
            prev: NIL,
            next: NIL,
        });
        self.push_front(self.nodes.len() - 1);
        if self.nodes.len() > self.capacity {
            let tail = self.nodes[self.tail].key.clone();
            return self.remove(&tail);
        }
        None
    }

    fn remove(&mut self, key: &K) -> Option<V> {
        let at = self.slots.remove(key)?;
        self.unlink(at);
        let node = self.nodes.swap_remove(at);
        // The last node moved into the place of the removed one.
        if at < self.nodes.len() {
            let (prev, next) = (self.nodes[at].prev, self.nodes[at].next);
            if let Some(slot) = self.slots.get_mut(&self.nodes[at].key) {
                *slot = at;
            }
            match prev {
                NIL => self.head = at,
                prev => self.nodes[prev].next = at,
            }
            match next {
                NIL => self.tail = at,
                next => self.nodes[next].prev = at,
            }
        }
        Some(node.value)
    }

    fn unlink(&mut self, at: usize) {
        let (prev, next) = (self.nodes[at].prev, self.nodes[at].next);
        match prev {
            NIL => self.head = next,
            prev => self.nodes[prev].next = next,
        }
        match next {
            NIL => self.tail = prev,
            next => self.nodes[next].prev = prev,
        }
    }

    fn push_front(&mut self, at: usize) {
        self.nodes[at].prev = NIL;
        self.nodes[at].next = self.head;
        match self.head {
            NIL => self.tail = at,
            head => self.nodes[head].prev = at,
        }
        self.head = at;
    }
}

impl Lru<Key, Arc<OpenFile>, BuildHasherDefault<KeyHasher>> {
    fn evict(&mut self) -> Option<Arc<OpenFile>> {
        while self.tail != NIL {
            let node = &self.nodes[self.tail];
            let key = node.key;
            if !node.value.referenced.swap(false, Ordering::Relaxed) {
                return self.remove(&key);
            }
            self.get(&key);
        }
        None
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::fs;

    use tempfile::TempDir;

    use super::{Lru, NIL, OpenFiles};

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn files_the_kernel_resolves_open_on_the_calling_thread_once_for_a_key() {
        let (_dir, paths) = block_files(1);
        let open = OpenFiles::new(4, tokio::runtime::Handle::current());
        // The file was just made, so its path is in the kernel's caches.
        let file = open
            .get_or_open_without_waiting(id(0), 0, &paths[0])
            .unwrap();
        assert_eq!(open.blocking_opens(), 0);
        // A file of the key that another read opened meanwhile closes, and the first stays.
        let other = fs::File::open(&paths[0]).unwrap();
        let kept = open.keep((id(0), 0), other, drop);
        assert!(std::sync::Arc::ptr_eq(&kept, &file));
        assert!(std::sync::Arc::ptr_eq(&open.get(id(0), 0).unwrap(), &file));
        // A path that names no file is left to a blocking thread, which reports it.
        let missing = paths[0].with_file_name("missing");
        assert!(
            open.get_or_open_without_waiting(id(1), 0, &missing)
                .is_none()
        );
        assert!(open.get_or_open(id(1), 0, &missing).is_err());
        // Opening without waiting stops once unsupported.
        open.open_on_blocking_threads();
        assert!(open.open_without_waiting(&paths[0]).is_none());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn opens_that_would_wait_or_fail_are_left_to_blocking_threads_and_refusals_end_them() {
        use super::{Opened, failed};
        for error in [libc::EAGAIN, libc::ENOENT, libc::EMFILE, libc::EACCES] {
            assert!(matches!(failed(Some(error)), Opened::Waits));
        }
        assert!(matches!(failed(None), Opened::Waits));
        for error in [libc::ENOSYS, libc::EINVAL, libc::E2BIG, libc::EPERM] {
            assert!(matches!(failed(Some(error)), Opened::Unsupported));
        }
    }

    /// `count` block files in a new directory, with their paths.
    fn block_files(count: usize) -> (TempDir, Vec<std::path::PathBuf>) {
        let dir = tempfile::tempdir().unwrap();
        let paths = (0..count)
            .map(|n| {
                let path = dir.path().join(format!("{n}"));
                fs::write(&path, [n as u8]).unwrap();
                path
            })
            .collect();
        (dir, paths)
    }

    /// The key of block file `n`, which falls to shard `n % shards`.
    fn id(n: usize) -> u128 {
        (n as u128) << 64 | 7
    }

    #[tokio::test]
    async fn hits_leave_the_eviction_order_unchanged_until_the_clock_advances() {
        let (_dir, paths) = block_files(3);
        let open = OpenFiles::new(2, tokio::runtime::Handle::current());
        for (n, path) in paths[..2].iter().enumerate() {
            open.get_or_open(id(n), 0, path).unwrap();
        }
        assert!(open.get(id(0), 0).is_some());
        {
            let shard = open.shards[0].read().unwrap();
            assert_eq!(shard.nodes[shard.tail].key, (id(0), 0));
        }
        open.get_or_open(id(2), 0, &paths[2]).unwrap();
        assert!(open.get(id(1), 0).is_none());
        assert!(open.get(id(0), 0).is_some());
        assert!(open.get(id(2), 0).is_some());
    }

    #[tokio::test]
    async fn each_shard_closes_its_own_least_recently_used_files() {
        let (_dir, paths) = block_files(5);
        // Three shards of two files.
        let open = OpenFiles::in_shards_of(6, 2, tokio::runtime::Handle::current());
        assert_eq!(open.shards.len(), 3);
        // Files 0, 3 and 6 fall to shard 0, files 1 and 4 to shard 1.
        for n in [0, 1, 3, 4] {
            open.get_or_open(id(n), 0, &paths[n]).unwrap();
        }
        assert!(open.get(id(0), 0).is_some());
        open.get_or_open(id(6), 0, &paths[2]).unwrap();
        // Shard 0 had no room for file 6: its least recently used, 3, closed; 0 was read last.
        assert!(open.get(id(3), 0).is_none());
        for n in [0, 1, 4, 6] {
            assert!(open.get(id(n), 0).is_some(), "file {n}");
        }
        // A generation of its own is another file.
        assert!(open.get(id(0), 1).is_none());
    }

    #[tokio::test]
    async fn shedding_closes_the_least_recently_used_quarter() {
        let (_dir, paths) = block_files(8);
        let open = OpenFiles::new(8, tokio::runtime::Handle::current());
        for (n, path) in paths.iter().enumerate() {
            open.get_or_open(id(n), 0, path).unwrap();
        }
        assert!(open.get(id(0), 0).is_some());
        open.shed();
        let kept = (0..8)
            .filter(|&n| open.get(id(n), 0).is_some())
            .collect::<Vec<_>>();
        assert_eq!(kept, [0, 3, 4, 5, 6, 7]);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn a_file_unlinked_before_it_is_kept_open_closes() {
        use std::os::fd::AsRawFd;
        let (_dir, paths) = block_files(1);
        // A deletion unlinked the file after it was opened: its descriptor still reads it.
        let opened = fs::File::open(&paths[0]).unwrap();
        fs::remove_file(&paths[0]).unwrap();
        let path = format!("/proc/self/fd/{}", opened.as_raw_fd());
        let open = OpenFiles::new(8, tokio::runtime::Handle::current());
        let file = open.get_or_open(id(0), 0, path.as_ref()).unwrap();
        let mut byte = [0];
        std::os::unix::fs::FileExt::read_exact_at(file.file(), &mut byte, 0).unwrap();
        assert_eq!(byte, [0]);
        assert!(open.get(id(0), 0).is_none());
    }

    /// The keys of `lru` from the most recently used to the least.
    fn order(lru: &Lru<u32, u32>) -> Vec<u32> {
        let mut keys = vec![];
        let mut at = lru.head;
        while at != NIL {
            keys.push(lru.nodes[at].key);
            at = lru.nodes[at].next;
        }
        keys
    }

    #[test]
    fn the_least_recently_used_value_leaves_to_make_room() {
        let mut lru = Lru::new(3);
        for key in 0..3 {
            assert_eq!(lru.insert(key, key * 10), None);
        }
        assert_eq!(lru.get(&0), Some(&0));
        assert_eq!(order(&lru), [0, 2, 1]);
        assert_eq!(lru.insert(3, 30), Some(10));
        assert_eq!(order(&lru), [3, 0, 2]);
        assert_eq!(lru.insert(2, 21), Some(20));
        assert_eq!(order(&lru), [2, 3, 0]);
        assert_eq!(lru.get(&1), None);
    }

    #[test]
    fn removals_keep_the_order_of_the_rest() {
        // A removal moves the last node into the removed one's place.
        let mut lru = Lru::new(8);
        let mut model: Vec<u32> = vec![];
        for step in 0u32..300 {
            let key = step.wrapping_mul(2_654_435_761) % 11;
            match step % 3 {
                0 => {
                    lru.insert(key, key);
                    model.retain(|&k| k != key);
                    model.insert(0, key);
                    model.truncate(8);
                }
                1 => {
                    assert_eq!(lru.get(&key).is_some(), model.contains(&key));
                    if model.contains(&key) {
                        model.retain(|&k| k != key);
                        model.insert(0, key);
                    }
                }
                _ => {
                    assert_eq!(lru.remove(&key).is_some(), model.contains(&key));
                    model.retain(|&k| k != key);
                }
            }
            assert_eq!(order(&lru), model, "step {step}");
        }
    }

    #[test]
    fn without_room_nothing_is_kept() {
        let mut lru: Lru<u32, u32> = Lru::new(0);
        assert_eq!(lru.insert(1, 1), Some(1));
        assert_eq!(lru.get(&1), None);
    }
}
