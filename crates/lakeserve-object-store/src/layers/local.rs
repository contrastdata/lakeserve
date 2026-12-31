#[cfg(unix)]
mod walk;

use std::fmt;
use std::fs::{File, OpenOptions};
use std::io::{ErrorKind, Read, Seek, SeekFrom, Write};
use std::ops::Range;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::SystemTime;

use bytes::Bytes;
use futures::future::{BoxFuture, Shared};
use futures::stream::{self, BoxStream};
use futures::{FutureExt, StreamExt};
use object_store::local::LocalFileSystem;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetRange, GetResult, GetResultPayload, ListResult, MultipartUpload,
    ObjectMeta, ObjectStore, PutMode, PutMultipartOptions, PutOptions, PutPayload, PutResult,
    RenameOptions, Result, UploadPart,
};

/// The most bytes that one call reads in place rather than on a blocking thread: a read that
/// small from the page cache takes less than handing it to another thread and back.
const READ_IN_PLACE: u64 = 1 << 20;

/// Tells of ranges of a file that a read is about to wait for what else to ask the disk for.
pub type Around = Arc<dyn Fn(&[Range<u64>]) -> Vec<Range<u64>> + Send + Sync>;

tokio::task_local! {
    static AROUND: Around;
}

/// `read` of ranges of a local file, which asks the kernel for what `around` tells of them, too, if
/// it waits for the disk. Whether it does, the store learns as it reads: asking the page cache once
/// more before each read would cost the reads that it serves.
pub fn reading_around<R: Future>(around: Around, read: R) -> impl Future<Output = R::Output> {
    AROUND.scope(around, read)
}

/// Local files, read in place by calls that read at most [`READ_IN_PLACE`] bytes of ranges, or
/// more that the page cache holds. A read in place that fails is made again by the local file
/// system, for its error. So is a request for one small range that the page cache does not hold.
///
/// A write is durable when it returns: a put syncs its bytes before they take the object's name
/// and then the directory that names it, and a multipart upload syncs its file and directory when
/// it completes. Directories that a write creates are synced into their parents. A commit to a
/// local warehouse is therefore on disk before it is acknowledged, and a reader never sees a
/// metadata file that a crash could take back. `object_store`'s local file system syncs nothing.
#[derive(Debug, Default)]
pub struct LocalFiles {
    inner: LocalFileSystem,
    reads: Reads,
}

/// The bytes of ranges of a file, or `None` if they could not all be read.
type DiskRead = Shared<BoxFuture<'static, Option<Arc<Vec<Bytes>>>>>;

/// A file and ranges of it.
type ReadKey = (PathBuf, Vec<Range<u64>>);

/// The reads from disk in progress, by file and ranges, which a read of the same ranges of the
/// same file joins: the parts of a range of row groups read the same column chunks at once.
/// Reading them once copies them once, and the disk serves them in large requests rather than
/// the small ones that readers of the same uncached pages at once split them into.
#[derive(Default)]
struct Reads(Mutex<std::collections::HashMap<ReadKey, DiskRead>>);

impl fmt::Debug for Reads {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Reads").finish_non_exhaustive()
    }
}

/// Forgets a read when the last of its readers is done with it or gives it up.
struct Joined<'a> {
    reads: &'a Reads,
    key: ReadKey,
    /// The read, until this reader leaves it.
    read: Option<DiskRead>,
}

impl Drop for Joined<'_> {
    fn drop(&mut self) {
        let mut reads = self.reads.0.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(read) = self.read.take() else {
            return;
        };
        // The map and this reader hold the read: no other reader is waiting for it.
        if reads.get(&self.key).is_some_and(|held| held.ptr_eq(&read))
            && read.strong_count() == Some(2)
        {
            reads.remove(&self.key);
        }
        // Let go while the map is locked: of two readers that leave at once, the second would
        // still count the first, and neither would forget the read.
        drop(read);
        drop(reads);
    }
}

impl Reads {
    /// Reads `ranges` of the file at `path` from disk, or joins a read of them in progress. The
    /// kernel is asked for the ranges `around` them first.
    async fn read(
        &self,
        path: PathBuf,
        ranges: &[Range<u64>],
        around: Vec<Range<u64>>,
    ) -> Option<Vec<Bytes>> {
        let key = (path, ranges.to_vec());
        let read = {
            let mut reads = self.0.lock().unwrap_or_else(PoisonError::into_inner);
            reads
                .entry(key.clone())
                .or_insert_with(|| {
                    let (path, ranges) = key.clone();
                    // Allocated here: memory that many blocking threads allocated, each once in a
                    // while, would stay with them when it is freed.
                    let buffers = buffers(&ranges);
                    let read = move || {
                        let file = open(&path).ok()?;
                        read_ahead(&file, &around);
                        start_ahead(&file, &ranges);
                        read_ranges(file, &ranges, buffers?)
                    };
                    tokio::task::spawn_blocking(read)
                        .map(|read| read.ok().flatten().map(Arc::new))
                        .boxed()
                        .shared()
                })
                .clone()
        };
        let joined = Joined {
            reads: self,
            key,
            read: Some(read.clone()),
        };
        let bytes = read.await;
        drop(joined);
        bytes.map(|bytes| bytes.as_ref().clone())
    }
}

impl LocalFiles {
    pub fn new() -> Self {
        Self::default()
    }

    /// The bytes of `ranges` of the file at `location`, or `None` if they could not all be read.
    fn read_in_place(&self, location: &Path, ranges: &[Range<u64>]) -> Option<Vec<Bytes>> {
        let file = open(&self.inner.path_to_filesystem(location).ok()?).ok()?;
        read_ranges(file, ranges, buffers(ranges)?)
    }

    /// The bytes of `ranges` of the file at `location` if the page cache holds them all.
    fn read_cached(&self, location: &Path, ranges: &[Range<u64>]) -> Cached {
        let path = self.inner.path_to_filesystem(location).ok();
        match path.and_then(|path| open(&path).ok()) {
            Some(file) => cached_ranges(&file, ranges),
            None => Cached::Unknown,
        }
    }

    /// What `options` ask of the file at `location`, if that is at most [`READ_IN_PLACE`] bytes
    /// of a range that the page cache holds. The local file system hands such a read to another
    /// thread twice, once to open the file and once to read it.
    fn get_cached(&self, location: &Path, options: &GetOptions) -> Option<GetResult> {
        let GetOptions {
            if_match: None,
            if_none_match: None,
            if_modified_since: None,
            if_unmodified_since: None,
            range: Some(range),
            version: None,
            head: false,
            ..
        } = options
        else {
            return None;
        };
        let large = |range: &Range<u64>| range.end.saturating_sub(range.start) > READ_IN_PLACE;
        if matches!(range, GetRange::Bounded(range) if large(range)) {
            return None;
        }
        let file = open(&self.inner.path_to_filesystem(location).ok()?).ok()?;
        let metadata = file.metadata().ok().filter(|metadata| metadata.is_file())?;
        let range = range.as_range(metadata.len()).ok()?;
        if large(&range) {
            return None;
        }
        let Cached::Held(mut bytes) = cached_ranges(&file, std::slice::from_ref(&range)) else {
            return None;
        };
        let bytes = bytes.pop()?;
        Some(GetResult {
            payload: GetResultPayload::Stream(stream::once(async { Ok(bytes) }).boxed()),
            meta: object_meta(&metadata, location.clone())?,
            range,
            attributes: Default::default(),
            extensions: Default::default(),
        })
    }
}

/// Opens the file at `path` for reads of ranges, of which the kernel reads no more than is asked for.
/// It takes a long read for the start of a sequential one, and would read as much as two of the
/// disk's largest requests past its end: into the next column, which a query may not read.
fn open(path: &std::path::Path) -> std::io::Result<File> {
    let file = File::open(path)?;
    #[cfg(target_os = "linux")]
    advise(&file, &(0..0), libc::POSIX_FADV_RANDOM);
    Ok(file)
}

/// Tells the kernel how `range` of `file` will be read, or all of it if that is empty.
#[cfg(target_os = "linux")]
fn advise(file: &File, range: &Range<u64>, advice: libc::c_int) {
    use std::os::fd::AsRawFd;
    let (Ok(offset), Ok(len)) = (
        libc::off_t::try_from(range.start),
        libc::off_t::try_from(range.end.saturating_sub(range.start)),
    ) else {
        return;
    };
    // SAFETY: `posix_fadvise` reads only the descriptor, which `file` keeps open. Advice is a
    // hint: a failure leaves the reads that follow to read as they would have.
    unsafe { libc::posix_fadvise(file.as_raw_fd(), offset, len, advice) };
}

/// Ranges of a file as the page cache has them.
#[derive(Debug)]
enum Cached {
    /// It holds the bytes of all of them.
    Held(Vec<Bytes>),
    /// Reading them would wait for the disk.
    Waits,
    /// They cannot be read without perhaps waiting: the file system does not tell, or the read fails.
    Unknown,
}

/// The bytes of `ranges` of `file` if the page cache holds them all, read without waiting for the
/// disk.
#[cfg(target_os = "linux")]
fn cached_ranges(file: &File, ranges: &[Range<u64>]) -> Cached {
    use std::os::fd::AsRawFd;
    let fd = file.as_raw_fd();
    let mut held = Vec::with_capacity(ranges.len());
    for range in ranges {
        let len = range.end.checked_sub(range.start);
        let Some(len) = len.and_then(|len| usize::try_from(len).ok()) else {
            return Cached::Unknown;
        };
        let mut bytes = Vec::<u8>::with_capacity(len);
        let mut read = 0;
        while read < len {
            let iov = libc::iovec {
                // SAFETY: `read < len`, within the capacity of `bytes`.
                iov_base: unsafe { bytes.as_mut_ptr().add(read) }.cast(),
                iov_len: len - read,
            };
            let Ok(offset) = libc::off_t::try_from(range.start + read as u64) else {
                return Cached::Unknown;
            };
            // SAFETY: `iov` addresses the spare capacity of `bytes`, which outlives the call.
            // `RWF_NOWAIT` fails with `EAGAIN` rather than wait for the disk.
            let n = unsafe { libc::preadv2(fd, &iov, 1, offset, libc::RWF_NOWAIT) };
            match usize::try_from(n) {
                // The end of the file: the caller reads again, for the error.
                Ok(0) => return Cached::Unknown,
                Ok(n) => read += n,
                Err(_) if std::io::Error::last_os_error().kind() == ErrorKind::WouldBlock => {
                    return Cached::Waits;
                }
                Err(_) => return Cached::Unknown,
            }
        }
        // SAFETY: the reads above initialized all `len` bytes.
        unsafe { bytes.set_len(len) };
        held.push(Bytes::from(bytes));
    }
    Cached::Held(held)
}

#[cfg(not(target_os = "linux"))]
fn cached_ranges(_file: &File, _ranges: &[Range<u64>]) -> Cached {
    Cached::Unknown
}

/// What the local file system says of a file with `metadata` at `location`.
fn object_meta(metadata: &std::fs::Metadata, location: Path) -> Option<ObjectMeta> {
    #[cfg(unix)]
    let inode = std::os::unix::fs::MetadataExt::ino(metadata);
    #[cfg(not(unix))]
    let inode = 0;
    let size = metadata.len();
    let modified = metadata.modified().ok()?;
    let micros = modified
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or_default()
        .as_micros();
    Some(ObjectMeta {
        location,
        last_modified: modified.into(),
        size,
        e_tag: Some(format!("\"{inode:x}-{micros:x}-{size:x}\"")),
        version: None,
    })
}

/// An empty buffer for each of `ranges` with room for its bytes, or `None` if one ends before it
/// starts.
fn buffers(ranges: &[Range<u64>]) -> Option<Vec<Vec<u8>>> {
    ranges
        .iter()
        .map(|range| {
            let len = usize::try_from(range.end.checked_sub(range.start)?).ok()?;
            Some(Vec::with_capacity(len))
        })
        .collect()
}

/// The bytes of `ranges` of `file`, read into the [`buffers`] for them, or `None` if they could not
/// all be read.
fn read_ranges(mut file: File, ranges: &[Range<u64>], buffers: Vec<Vec<u8>>) -> Option<Vec<Bytes>> {
    ranges
        .iter()
        .zip(buffers)
        .map(|(range, mut bytes)| {
            bytes.resize(usize::try_from(range.end - range.start).ok()?, 0);
            file.seek(SeekFrom::Start(range.start)).ok()?;
            file.read_exact(&mut bytes).ok()?;
            Some(Bytes::from(bytes))
        })
        .collect()
}

/// Ranges with at most as many bytes between them are asked for as one: a request costs a volume
/// that serves some thousands of them a second about as much as so many bytes.
#[cfg(any(target_os = "linux", test))]
const JOINED_GAP: u64 = 64 << 10;

/// `ranges` with those joined that follow one another at most [`JOINED_GAP`] bytes apart.
#[cfg(any(target_os = "linux", test))]
fn joined(ranges: &[Range<u64>]) -> Vec<Range<u64>> {
    let mut joined: Vec<Range<u64>> = vec![];
    for range in ranges {
        match joined.last_mut() {
            Some(last)
                if last.start <= range.start
                    && range.start <= last.end.saturating_add(JOINED_GAP) =>
            {
                last.end = last.end.max(range.end);
            }
            _ => joined.push(range.clone()),
        }
    }
    joined
}

/// The most that the kernel is asked for ahead at once. It takes one of the disk's largest requests
/// from each call and drops the rest: 256 KiB on many network volumes.
#[cfg(target_os = "linux")]
const ASKED_AT_ONCE: u64 = 256 << 10;

/// Starts reading all of `ranges` of `file` into the page cache, where other reads find them.
#[cfg(target_os = "linux")]
fn read_ahead(file: &File, ranges: &[Range<u64>]) {
    for range in joined(ranges) {
        let mut start = range.start;
        while start < range.end {
            let end = range.end.min(start + ASKED_AT_ONCE);
            advise(file, &(start..end), libc::POSIX_FADV_WILLNEED);
            // Where the largest request is half as long, the second half is still to ask for.
            let half = start + ASKED_AT_ONCE / 2;
            if half < end {
                advise(file, &(half..end), libc::POSIX_FADV_WILLNEED);
            }
            start = end;
        }
    }
}

/// Starts reading the first of each of `ranges` of `file`, one of the disk's largest requests. The
/// read of them asks for the rest as it goes, so that scans at once keep the disk busy in turns:
/// if each asked for all it reads, they would all wait for the disk, and then the disk for them.
#[cfg(target_os = "linux")]
fn start_ahead(file: &File, ranges: &[Range<u64>]) {
    for range in joined(ranges) {
        advise(file, &range, libc::POSIX_FADV_WILLNEED);
    }
}

#[cfg(not(target_os = "linux"))]
fn read_ahead(_file: &File, _ranges: &[Range<u64>]) {}

#[cfg(not(target_os = "linux"))]
fn start_ahead(_file: &File, _ranges: &[Range<u64>]) {}

impl fmt::Display for LocalFiles {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "LocalFiles({})", self.inner)
    }
}

#[async_trait::async_trait]
impl ObjectStore for LocalFiles {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        let create = match opts.mode {
            PutMode::Overwrite => false,
            PutMode::Create => true,
            // The local file system's errors for what it does not support.
            PutMode::Update(_) => return self.inner.put_opts(location, payload, opts).await,
        };
        if !opts.attributes.is_empty() {
            return self.inner.put_opts(location, payload, opts).await;
        }
        let path = self.inner.path_to_filesystem(location)?;
        tokio::task::spawn_blocking(move || put_durably(&path, &payload, create))
            .await
            .map_err(|e| generic(format!("put task failed: {e}")))?
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        let dest = self.inner.path_to_filesystem(location)?;
        if let Some(parent) = dest.parent().map(std::path::Path::to_path_buf) {
            tokio::task::spawn_blocking(move || create_dirs_durably(&parent))
                .await
                .map_err(|e| generic(format!("directory task failed: {e}")))??;
        }
        let inner = self.inner.put_multipart_opts(location, opts).await?;
        Ok(Box::new(DurableUpload { inner, dest }))
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        if let Some(result) = self.get_cached(location, &options) {
            return Ok(result);
        }
        self.inner.get_opts(location, options).await
    }

    async fn get_ranges(&self, location: &Path, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        // Ranges that the page cache holds are copied from it, which takes less than handing the
        // read to a blocking thread and back.
        let waits = match self.read_cached(location, ranges) {
            Cached::Held(bytes) => return Ok(bytes),
            Cached::Waits => true,
            Cached::Unknown => false,
        };
        let size = ranges
            .iter()
            .map(|range| range.end.saturating_sub(range.start))
            .sum::<u64>();
        if !waits
            && size <= READ_IN_PLACE
            && let Some(bytes) = self.read_in_place(location, ranges)
        {
            return Ok(bytes);
        }
        // A read that waits for the disk is made once for the readers of the same ranges at once.
        // It asks the kernel for all of its ranges first, however small: read one after another,
        // they would reach the disk as many small requests, each after the one before, and a
        // volume that serves so many requests a second would be busy long before its bandwidth is.
        if (waits || size > READ_IN_PLACE)
            && let Ok(path) = self.inner.path_to_filesystem(location)
        {
            let around = AROUND.try_with(|around| if waits { around(ranges) } else { vec![] });
            let read = self.reads.read(path, ranges, around.unwrap_or_default());
            if let Some(bytes) = read.await {
                return Ok(bytes);
            }
        }
        self.inner.get_ranges(location, ranges).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        self.inner.delete_stream(locations)
    }

    #[cfg(unix)]
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        walk::list(&self.inner, prefix)
    }

    #[cfg(not(unix))]
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.inner.copy_opts(from, to, options).await
    }

    async fn rename_opts(&self, from: &Path, to: &Path, options: RenameOptions) -> Result<()> {
        self.inner.rename_opts(from, to, options).await
    }
}

/// A local multipart upload whose object is on disk, with its name, once it completes. The
/// object takes its name before it is synced, which is safe for what is written in parts: data
/// files, which no reader finds until a commit that follows the upload names them.
#[derive(Debug)]
struct DurableUpload {
    inner: Box<dyn MultipartUpload>,
    dest: PathBuf,
}

#[async_trait::async_trait]
impl MultipartUpload for DurableUpload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        self.inner.put_part(data)
    }

    async fn complete(&mut self) -> Result<PutResult> {
        let result = self.inner.complete().await?;
        let dest = self.dest.clone();
        tokio::task::spawn_blocking(move || -> Result<()> {
            sync_file(
                &File::open(&dest).map_err(|e| io_error(&dest, "open", e))?,
                &dest,
            )?;
            sync_parent(&dest)
        })
        .await
        .map_err(|e| generic(format!("sync task failed: {e}")))??;
        Ok(result)
    }

    async fn abort(&mut self) -> Result<()> {
        self.inner.abort().await
    }
}

/// Writes `payload` to `path` as the local file system does, through a staging file beside it
/// that is renamed (or, with `create`, linked) to `path`, but syncs the staging file first and the
/// directory after, so that `path` never names bytes that are not on disk.
fn put_durably(path: &std::path::Path, payload: &PutPayload, create: bool) -> Result<PutResult> {
    let (mut file, staging) = new_staging_file(path)?;
    let written = payload
        .iter()
        .try_for_each(|bytes| file.write_all(bytes))
        .map_err(|e| io_error(&staging, "write", e))
        .and_then(|()| sync_file(&file, &staging))
        .and_then(|()| {
            file.metadata()
                .map_err(|e| io_error(&staging, "read the metadata of", e))
        });
    let metadata = match written {
        Ok(metadata) => metadata,
        Err(e) => {
            let _ = std::fs::remove_file(&staging);
            return Err(e);
        }
    };
    // Some FUSE file systems upload a file only when it is closed.
    drop(file);
    let published = if create {
        std::fs::hard_link(&staging, path)
    } else {
        std::fs::rename(&staging, path)
    };
    if create || published.is_err() {
        let _ = std::fs::remove_file(&staging);
    }
    match published {
        Ok(()) => {}
        Err(source) if create && source.kind() == ErrorKind::AlreadyExists => {
            return Err(object_store::Error::AlreadyExists {
                path: path.to_string_lossy().into_owned(),
                source: Box::new(source),
            });
        }
        Err(e) => return Err(io_error(path, "name", e)),
    }
    sync_parent(path)?;
    Ok(PutResult {
        e_tag: Some(etag(&metadata)),
        version: None,
        extensions: Default::default(),
    })
}

/// Opens a new staging file `<path>#<n>`, which listings skip, creating its directories durably.
fn new_staging_file(path: &std::path::Path) -> Result<(File, PathBuf)> {
    let mut n = 1u64;
    loop {
        let mut staging = path.as_os_str().to_owned();
        staging.push(format!("#{n}"));
        let staging = PathBuf::from(staging);
        match OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&staging)
        {
            Ok(file) => return Ok((file, staging)),
            Err(e) if e.kind() == ErrorKind::AlreadyExists => n += 1,
            Err(e) if e.kind() == ErrorKind::NotFound => match path.parent() {
                Some(parent) => create_dirs_durably(parent)?,
                None => return Err(io_error(&staging, "create", e)),
            },
            Err(e) => return Err(io_error(&staging, "create", e)),
        }
    }
}

/// Creates `dir` and its missing ancestors, and syncs each into its parent. When `dir` is missing
/// it is synced even if a concurrent writer creates it first.
fn create_dirs_durably(dir: &std::path::Path) -> Result<()> {
    if dir.is_dir() {
        return Ok(());
    }
    let mut missing = vec![dir];
    let mut next = dir.parent();
    while let Some(candidate) = next {
        if candidate.is_dir() {
            break;
        }
        missing.push(candidate);
        next = candidate.parent();
    }
    std::fs::create_dir_all(dir).map_err(|e| io_error(dir, "create the directory", e))?;
    // Outermost first, so that each directory is named on disk before what it holds.
    for created in missing.into_iter().rev() {
        sync_parent(created)?;
    }
    Ok(())
}

/// Syncs the directory that holds `path`, which makes its entry for `path` durable.
fn sync_parent(path: &std::path::Path) -> Result<()> {
    let Some(parent) = path.parent() else {
        return Ok(());
    };
    #[cfg(unix)]
    {
        let dir = File::open(parent).map_err(|e| io_error(parent, "open the directory", e))?;
        sync_file(&dir, parent)
    }
    // Windows cannot open a directory as a file, and orders its directory updates itself.
    #[cfg(not(unix))]
    {
        let _ = parent;
        Ok(())
    }
}

/// Makes the contents of `file` durable: `fsync`, which on macOS reaches the drive but not
/// through its write cache, as `F_FULLFSYNC` (Rust's `sync_all` there) would at many times the
/// cost; SQLite and PostgreSQL make the same choice by default.
fn sync_file(file: &File, path: &std::path::Path) -> Result<()> {
    #[cfg(target_vendor = "apple")]
    let synced = {
        use std::os::fd::AsRawFd;
        // SAFETY: `fsync` reads only the descriptor, which `file` keeps open for the call.
        if unsafe { libc::fsync(file.as_raw_fd()) } == 0 {
            Ok(())
        } else {
            Err(std::io::Error::last_os_error())
        }
    };
    #[cfg(not(target_vendor = "apple"))]
    let synced = file.sync_all();
    synced.map_err(|e| io_error(path, "sync", e))
}

/// A failed write is a generic error, as the local file system reports one: a missing directory
/// or file here is not the missing object that `NotFound` means to callers.
fn io_error(path: &std::path::Path, action: &str, source: std::io::Error) -> object_store::Error {
    generic(format!("cannot {action} {}: {source}", path.display()))
}

fn generic(message: String) -> object_store::Error {
    object_store::Error::Generic {
        store: "LocalFiles",
        source: message.into(),
    }
}

/// The tag the local file system gives an object, from its inode, modification time and size,
/// quoted as object_store 0.14 quotes it.
fn etag(metadata: &std::fs::Metadata) -> String {
    #[cfg(unix)]
    let inode = std::os::unix::fs::MetadataExt::ino(metadata);
    #[cfg(not(unix))]
    let inode = 0u64;
    let size = metadata.len();
    let mtime = metadata
        .modified()
        .ok()
        .and_then(|mtime| mtime.duration_since(SystemTime::UNIX_EPOCH).ok())
        .unwrap_or_default()
        .as_micros();
    format!("\"{inode:x}-{mtime:x}-{size:x}\"")
}

#[cfg(test)]
#[expect(clippy::unwrap_used, clippy::single_range_in_vec_init)]
mod tests {
    #[cfg(target_os = "linux")]
    use std::time::Duration;

    use object_store::ObjectStoreExt;

    use super::*;

    fn file(dir: &std::path::Path, content: &[u8]) -> Path {
        let path = dir.join("data.bin");
        std::fs::write(&path, content).unwrap();
        Path::from_filesystem_path(&path).unwrap()
    }

    #[tokio::test]
    async fn one_small_range_is_what_the_local_file_system_returns() {
        let dir = tempfile::tempdir().unwrap();
        let content: Vec<u8> = (0..3u32 << 20).map(|i| (i % 251) as u8).collect();
        let location = file(dir.path(), &content);
        let files = LocalFiles::new();
        let size = content.len() as u64;
        let in_place = |result: &GetResult| matches!(result.payload, GetResultPayload::Stream(_));
        for (range, small) in [
            (GetRange::Bounded(5..5000), true),
            (GetRange::Bounded(size - 10..size + 10), true),
            (GetRange::Suffix(32 << 10), true),
            (GetRange::Offset(size - 7), true),
            (GetRange::Bounded(0..READ_IN_PLACE + 1), false),
            (GetRange::Offset(1), false),
            (GetRange::Suffix(size), false),
        ] {
            let options = GetOptions::new().with_range(Some(range.clone()));
            let got = files.get_opts(&location, options.clone()).await.unwrap();
            let expected = files.inner.get_opts(&location, options).await.unwrap();
            // A file system may not support reads that never wait.
            #[cfg(target_os = "linux")]
            if matches!(files.read_cached(&location, &[0..1]), Cached::Held(_)) {
                assert_eq!(in_place(&got), small, "{range:?}");
            }
            assert!(small || !in_place(&got), "{range:?}");
            assert_eq!(got.meta, expected.meta);
            assert_eq!(got.range, expected.range);
            let (got, expected) = (got.bytes().await.unwrap(), expected.bytes().await.unwrap());
            assert_eq!(got, expected, "{range:?}");
        }

        // Errors and conditions are the local file system's.
        let past = GetOptions::new().with_range(Some(GetRange::Bounded(size..size + 1)));
        assert!(files.get_opts(&location, past).await.is_err());
        let missing = Path::parse(format!("{location}-missing")).unwrap();
        let range = GetOptions::new().with_range(Some(GetRange::Bounded(0..1)));
        for (location, options) in [
            (&missing, range.clone()),
            (
                &Path::from_filesystem_path(dir.path()).unwrap(),
                range.clone(),
            ),
        ] {
            let error = files.get_opts(location, options).await.unwrap_err();
            assert!(matches!(error, object_store::Error::NotFound { .. }));
        }
        let changed = range.with_if_match(Some("other"));
        let error = files.get_opts(&location, changed).await.unwrap_err();
        assert!(matches!(error, object_store::Error::Precondition { .. }));
    }

    #[tokio::test]
    async fn puts_write_as_the_local_file_system_writes_and_leave_no_staging_files() {
        let dir = tempfile::tempdir().unwrap();
        let files = LocalFiles::new();
        let root = Path::from_filesystem_path(dir.path()).unwrap();
        let location = root
            .clone()
            .join("ns")
            .join("t")
            .join("metadata")
            .join("v1.json");
        let create = PutOptions {
            mode: PutMode::Create,
            ..Default::default()
        };

        let put = files
            .put_opts(&location, PutPayload::from_static(b"one"), create.clone())
            .await
            .unwrap();
        assert_eq!(put.e_tag, files.head(&location).await.unwrap().e_tag);
        let again = files
            .put_opts(&location, PutPayload::from_static(b"two"), create)
            .await
            .unwrap_err();
        assert!(matches!(again, object_store::Error::AlreadyExists { .. }));
        let got = files.get(&location).await.unwrap().bytes().await.unwrap();
        assert_eq!(got.as_ref(), b"one");

        files
            .put(&location, PutPayload::from_static(b"three"))
            .await
            .unwrap();
        let got = files.get(&location).await.unwrap().bytes().await.unwrap();
        assert_eq!(got.as_ref(), b"three");

        let mut upload = files
            .put_multipart(
                &root
                    .clone()
                    .join("ns")
                    .join("t")
                    .join("data")
                    .join("a.parquet"),
            )
            .await
            .unwrap();
        upload
            .put_part(PutPayload::from_static(b"par"))
            .await
            .unwrap();
        upload
            .put_part(PutPayload::from_static(b"quet"))
            .await
            .unwrap();
        upload.complete().await.unwrap();

        let mut names = std::fs::read_dir(dir.path().join("ns/t/metadata"))
            .unwrap()
            .chain(std::fs::read_dir(dir.path().join("ns/t/data")).unwrap())
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect::<Vec<_>>();
        names.sort();
        assert_eq!(names, ["a.parquet", "v1.json"]);
        assert_eq!(
            std::fs::read(dir.path().join("ns/t/data/a.parquet")).unwrap(),
            b"parquet"
        );
    }

    #[tokio::test]
    async fn small_ranges_read_in_place_as_the_local_file_system_reads_them() {
        let dir = tempfile::tempdir().unwrap();
        let content = (0..=255).cycle().take(4 << 20).collect::<Vec<u8>>();
        let location = file(dir.path(), &content);
        let (files, local) = (LocalFiles::new(), LocalFileSystem::new());
        for ranges in [
            vec![0..10, 100..200, 4000..4096],
            vec![0..0],
            vec![1..(1 << 20) + 1],
            vec![0..(2 << 20), (3 << 20)..(4 << 20)],
        ] {
            assert_eq!(
                files.get_ranges(&location, &ranges).await.unwrap(),
                local.get_ranges(&location, &ranges).await.unwrap(),
            );
        }
        assert!(files.read_in_place(&location, &[0..10]).is_some());
        // The file was just written: the page cache holds it, and a large read copies it from
        // there. A range past the end is not read so, and goes to the local file system.
        if cfg!(target_os = "linux") {
            let cached = files.read_cached(&location, &[(1 << 20)..(3 << 20) + 7]);
            if let Cached::Held(cached) = cached {
                assert_eq!(cached[0].as_ref(), &content[(1 << 20)..(3 << 20) + 7]);
            }
            assert!(!matches!(
                files.read_cached(&location, &[(4 << 20) - 1..(4 << 20) + 1]),
                Cached::Held(_)
            ));
        }
    }

    #[test]
    fn ranges_close_to_one_another_are_asked_for_as_one() {
        let gap = JOINED_GAP;
        assert_eq!(
            joined(&[
                0..10,
                10..20,
                20 + gap..30 + gap,
                31 + 2 * gap..40 + 2 * gap
            ]),
            [0..30 + gap, 31 + 2 * gap..40 + 2 * gap]
        );
        assert_eq!(joined(&[50..60, 0..10, 5..7]), [50..60, 0..10]);
        assert!(joined(&[]).is_empty());
    }

    #[cfg(target_os = "linux")]
    /// The pages of `file` that the page cache holds, or is reading.
    #[cfg(target_os = "linux")]
    fn pages_held(file: &File) -> Vec<bool> {
        use std::os::fd::AsRawFd;
        let len = usize::try_from(file.metadata().unwrap().len()).unwrap();
        let mut held = vec![0; len.div_ceil(4096)];
        // SAFETY: the mapping of the open file is only passed on to `mincore`, which writes a byte
        // for each of its pages to `held`, and then unmapped.
        unsafe {
            let (fd, shared) = (file.as_raw_fd(), libc::MAP_SHARED);
            let map = libc::mmap(std::ptr::null_mut(), len, libc::PROT_READ, shared, fd, 0);
            assert_ne!(map, libc::MAP_FAILED);
            assert_eq!(libc::mincore(map, len, held.as_mut_ptr()), 0);
            assert_eq!(libc::munmap(map, len), 0);
        }
        held.iter().map(|page| page & 1 == 1).collect()
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn the_kernel_reads_all_that_is_asked_for_and_no_more() {
        let dir = tempfile::tempdir().unwrap();
        let content = (0..=255).cycle().take(24 << 20).collect::<Vec<u8>>();
        let location = file(dir.path(), &content);
        let files = LocalFiles::new();
        let written = File::open(files.inner.path_to_filesystem(&location).unwrap()).unwrap();
        written.sync_all().unwrap();
        advise(&written, &(0..0), libc::POSIX_FADV_DONTNEED);
        if pages_held(&written).contains(&true) {
            // A file system in memory, or one that keeps its pages.
            return;
        }
        let range = (4 << 20)..(9 << 20);
        let pages = (range.start / 4096) as usize..(range.end / 4096) as usize;

        // Ahead of a read, also more than the disk's largest request.
        read_ahead(&written, std::slice::from_ref(&range));
        let mut held = pages_held(&written);
        for _ in 0..500 {
            if held[pages.clone()].iter().all(|held| *held) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
            held = pages_held(&written);
        }
        assert!(held[pages.clone()].iter().all(|held| *held));

        // A read takes nothing from behind its end, whether or not it asks ahead.
        let ranges = std::slice::from_ref(&range);
        for ahead in [true, false] {
            advise(&written, &(0..0), libc::POSIX_FADV_DONTNEED);
            let read = match ahead {
                true => files.get_ranges(&location, ranges).await.unwrap(),
                false => files.read_in_place(&location, ranges).unwrap(),
            };
            assert_eq!(read[0].as_ref(), &content[4 << 20..9 << 20]);
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert!(!pages_held(&written)[pages.end..].contains(&true));
        }
    }

    #[tokio::test]
    async fn small_ranges_that_the_page_cache_lacks_are_read_from_the_disk() {
        use std::os::fd::AsRawFd;
        let dir = tempfile::tempdir().unwrap();
        let content = (0..=255).cycle().take(4 << 20).collect::<Vec<u8>>();
        let location = file(dir.path(), &content);
        let files = LocalFiles::new();
        let ranges = [5..70_000, (1 << 20)..(1 << 20) + 300_000];
        let written = File::open(files.inner.path_to_filesystem(&location).unwrap()).unwrap();
        written.sync_all().unwrap();
        // SAFETY: reads only the descriptor. A file system in memory keeps the pages, and the
        // ranges are then copied from there.
        unsafe { libc::posix_fadvise(written.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED) };
        let waits = matches!(files.read_cached(&location, &ranges), Cached::Waits);
        let asked = Arc::new(Mutex::new(vec![]));
        let around: Around = {
            let asked = Arc::clone(&asked);
            Arc::new(move |ranges: &[Range<u64>]| {
                asked.lock().unwrap().push(ranges.to_vec());
                vec![3 << 20..4 << 20]
            })
        };
        for _ in 0..2 {
            let read = files.get_ranges(&location, &ranges);
            let read = reading_around(Arc::clone(&around), read).await.unwrap();
            assert_eq!(read[0].as_ref(), &content[5..70_000]);
            assert_eq!(read[1].as_ref(), &content[1 << 20..(1 << 20) + 300_000]);
        }
        // Only the read that waited asked what is around it.
        let expected = if waits { vec![ranges.to_vec()] } else { vec![] };
        assert_eq!(*asked.lock().unwrap(), expected);
        assert!(files.reads.0.lock().unwrap().is_empty());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn readers_that_leave_a_read_at_once_forget_it() {
        let dir = tempfile::tempdir().unwrap();
        let location = file(dir.path(), &[7; 64]);
        let files = Arc::new(LocalFiles::new());
        let path = files.inner.path_to_filesystem(&location).unwrap();
        for round in 0..500 {
            let reads = (0..8).map(|_| {
                let (files, path) = (Arc::clone(&files), path.clone());
                tokio::spawn(async move { files.reads.read(path, &[0..64], vec![]).await })
            });
            for read in futures::future::join_all(reads).await {
                assert_eq!(read.unwrap().unwrap()[0].as_ref(), &[7; 64]);
            }
            assert!(files.reads.0.lock().unwrap().is_empty(), "round {round}");
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn reads_of_the_same_ranges_at_once_share_one_read_and_are_then_forgotten() {
        let dir = tempfile::tempdir().unwrap();
        let content = (0..=255).cycle().take(4 << 20).collect::<Vec<u8>>();
        let location = file(dir.path(), &content);
        let files = Arc::new(LocalFiles::new());
        let path = files.inner.path_to_filesystem(&location).unwrap();
        let ranges = vec![7..(2 << 20), (3 << 20)..(4 << 20)];
        let reads = (0..16).map(|_| {
            let (files, path, ranges) = (Arc::clone(&files), path.clone(), ranges.clone());
            tokio::spawn(async move { files.reads.read(path, &ranges, vec![]).await })
        });
        for read in futures::future::join_all(reads).await {
            let read = read.unwrap().unwrap();
            assert_eq!(read[0].as_ref(), &content[7..(2 << 20)]);
            assert_eq!(read[1].as_ref(), &content[(3 << 20)..]);
        }
        assert!(files.reads.0.lock().unwrap().is_empty());
        // A range past the end is not read, and is forgotten too.
        assert!(
            files
                .reads
                .read(path, &[(4 << 20) - 1..(4 << 20) + 1], vec![])
                .await
                .is_none()
        );
        assert!(files.reads.0.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_read_that_fails_in_place_fails_as_the_local_file_system_fails() {
        let dir = tempfile::tempdir().unwrap();
        let location = file(dir.path(), b"0123456789");
        let files = LocalFiles::new();
        assert!(files.read_in_place(&location, &[5..20]).is_none());
        let error = files.get_ranges(&location, &[5..20]).await.unwrap_err();
        let expected = LocalFileSystem::new()
            .get_ranges(&location, &[5..20])
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), expected.to_string());
        let missing = Path::from_filesystem_path(dir.path())
            .unwrap()
            .join("missing");
        assert!(matches!(
            files.get_ranges(&missing, &[0..1]).await,
            Err(object_store::Error::NotFound { .. })
        ));
        assert_eq!(
            files
                .get(&location)
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap()
                .as_ref(),
            b"0123456789"
        );
    }
}
