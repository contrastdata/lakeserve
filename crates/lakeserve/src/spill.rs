//! Where queries spill and how much: each server spills to directories of its own, which it
//! locks while it runs, so that a server starting removes what stopped servers left without
//! touching the files of servers that share the directory.
//!
//! Servers start together, so the lock that marks a directory as in use appears already held: a
//! server takes the lock on a file of another name and then renames it into place. Cleaning up
//! never makes another server fail: a lock that is held, or a lock file or directory recent
//! enough to be one a server is still setting up, is skipped, and left for a later start.

use std::fs::File;
use std::io;
use std::os::unix::fs::{DirBuilderExt, MetadataExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime};

use datafusion::execution::DiskManager;
use lakeserve_common::config::TemporaryFilesMaxSize;
use lakeserve_storage::{
    AUTO_DISK_PATH, BlockCache, BlockCacheDiskConfig, DISK_SHARE, cache_limit,
};
use log::{debug, info, warn};
use rustix::fs::{FlockOperation, flock};

use crate::config::Config;
use crate::os::{disk_usage, file_system_space, free_space, held_in_memory};

/// The most disk that spill files take in the OS temporary directory, usually on the root volume.
const OS_TEMPORARY_SPILL_BYTES: u64 = 64 << 30;

/// The directory of the OS temporary directory that servers spill to, followed by the user id.
const OS_TEMPORARY_SPILL_DIR: &str = "lakeserve-spill";

/// The prefix of a server's own directory in a spill directory.
const SERVER_DIR_PREFIX: &str = "lakeserve-";

/// The file in a server's directory that the server locks while it runs.
const LOCK_FILE: &str = "lock";

/// What a server names its lock file while it takes the lock, before renaming it to
/// [`LOCK_FILE`]: no other server opens it.
const TAKING_LOCK_FILE: &str = "lock.taking";

/// A directory without its lock file this recently made may be one a server is creating.
const UNLOCKED_GRACE: Duration = Duration::from_secs(60);

/// Makes the names of the directories of servers in one process distinct.
static SERVER_DIRS: AtomicU64 = AtomicU64::new(0);

/// How often the server sizes spilling again from the free space, when it does.
const REFRESH_EVERY: Duration = Duration::from_secs(5);

/// The spill directories of this server, and how to keep their size up to date.
pub(crate) struct SpillPlacement {
    /// What placing found, for the log once the server logs.
    notes: Vec<(log::Level, String)>,
    /// What sizes spilling from the free space, if `runtime.temporary_files.max_size` is `auto`.
    space: Option<SpillSpace>,
    /// The server's directories, and their locks, held while it runs.
    dirs: Vec<(PathBuf, File)>,
    /// The locks on the directories of a block cache at [`AUTO_DISK_PATH`] that outlive the
    /// server, held while it runs.
    _cache_locks: Vec<File>,
}

impl Drop for SpillPlacement {
    /// A server that stops removes its directories, which hold only its lock by then.
    fn drop(&mut self) {
        for (dir, _lock) in self.dirs.drain(..) {
            if let Err(e) = std::fs::remove_dir_all(&dir) {
                debug!("cannot remove the spill directory {}: {e}", dir.display());
            }
        }
    }
}

impl SpillPlacement {
    /// Logs what placing found.
    pub(crate) fn log(&self) {
        for (level, note) in &self.notes {
            log::log!(*level, "{note}");
        }
    }

    /// Keeps the size of `disk`'s spill files up to date with the free space, if it is chosen
    /// from it, while the block cache `cache` fills.
    pub(crate) fn keep_sized(&mut self, disk: Arc<DiskManager>, cache: Arc<BlockCache>) {
        let Some(space) = self.space.take() else {
            return;
        };
        let spawned = std::thread::Builder::new()
            .name("spill-space".to_string())
            .spawn(move || {
                loop {
                    std::thread::sleep(REFRESH_EVERY);
                    let used = disk.used_disk_space();
                    let size = space.size(used, cache.disk_bytes());
                    if size != disk.max_temp_directory_size() {
                        debug!(
                            "queries spill at most {} MiB, {} MiB of it in use",
                            size >> 20,
                            used >> 20
                        );
                        if let Err(e) = disk.set_max_temp_directory_size(size) {
                            warn!("cannot resize spilling: {e}");
                            return;
                        }
                    }
                }
            });
        if let Err(e) = spawned {
            warn!("spilling stays at the size it started with: {e}");
        }
    }
}

/// How often the block cache's limit follows what its disk holds besides it.
const CACHE_LIMIT_EVERY: Duration = Duration::from_secs(1);

/// Keeps the disk space that `cache` may take fitted to its disks (see
/// [`BlockCache::fit_to_disks`]): lower as spill files and other files fill a disk, and higher
/// again once they leave. Each disk keeps a fifth of its space free, so spill files that grow
/// between two checks find room. A warning tells when other files leave the cache less than half
/// of its space, and a note when it has it again: a disk that other files fill keeps the cache
/// at [`MIN_DISK_SIZE`](lakeserve_storage::MIN_DISK_SIZE), and queries then find little of what
/// they read cached, which nothing else shows.
pub(crate) fn keep_cache_limited(cache: Arc<BlockCache>) {
    let Some(capacity) = cache.disk_capacity() else {
        return;
    };
    let spawned = std::thread::Builder::new()
        .name("cache-space".to_string())
        .spawn(move || {
            let mut crowded = false;
            loop {
                if let Some(limit) = cache.fit_to_disks() {
                    debug!(
                        "the block cache takes at most {} MiB, {} MiB of it held",
                        limit >> 20,
                        cache.disk_bytes() >> 20
                    );
                    let now = crowded_out(limit, capacity);
                    if now && !crowded {
                        warn!(
                            "the block cache takes at most {} MiB of its {} MiB: it keeps {}% of \
                             each disk free, and other files fill its disks {:?}, so queries find \
                             little of what they read cached",
                            limit >> 20,
                            capacity >> 20,
                            100 - 10 * DISK_SHARE,
                            cache.disk_dirs(),
                        );
                    } else if crowded && !now {
                        info!(
                            "the block cache takes up to {} MiB of its {} MiB again",
                            limit >> 20,
                            capacity >> 20
                        );
                    }
                    crowded = now;
                }
                std::thread::sleep(CACHE_LIMIT_EVERY);
            }
        });
    if let Err(e) = spawned {
        warn!("the block cache keeps its size whatever its disks hold: {e}");
    }
}

/// Whether other files on its disks leave a block cache that may take `capacity` bytes a `limit`
/// of less than half of them: more than spill files passing through take.
fn crowded_out(limit: u64, capacity: u64) -> bool {
    limit < capacity / 2
}

/// Puts spill files on a local disk: the configured directories, else `spill` beside the block
/// cache's directory, else the OS temporary directory, in a directory of this server's in each.
/// Removes the directories that servers which stopped left there, and with
/// `runtime.temporary_files.max_size` at `auto` sizes spilling from the free space. A block
/// cache at [`AUTO_DISK_PATH`] with no `paths` goes in the first of this server's directories
/// (see [`place_auto_cache`]), before spilling is sized beside it; one with `paths` is in them
/// (see [`choose_cache_dirs`]).
///
/// Spilling to a memory-backed file system frees nothing, so then queries do not spill.
pub(crate) fn place_spill_files(config: &mut Config) -> io::Result<SpillPlacement> {
    let mut notes = Vec::new();
    let auto_cache = choose_cache_dirs(&mut config.block_cache.disk);
    let files = &mut config.app.runtime.temporary_files;
    let cache = &mut config.block_cache.disk;
    let os_temporary = files.paths.is_empty() && cache.path.is_none();
    let mut fallback = None;
    let bases: Vec<PathBuf> = if !files.paths.is_empty() {
        files.paths.iter().map(PathBuf::from).collect()
    } else if let Some(parent) = cache
        .path
        .as_deref()
        .and_then(|path| Path::new(path).parent())
    {
        vec![parent.join("spill")]
    } else {
        // Other users share the OS temporary directory, so the server's base there is private
        // to its user: one that another user made first is not used.
        let temp_dir = std::env::temp_dir();
        let private = if !held_in_memory(&temp_dir) {
            private_disk_temp(&temp_dir)
                .inspect_err(|e| {
                    notes.push((
                        log::Level::Warn,
                        format!("cannot spill to {}: {e}", temp_dir.display()),
                    ));
                })
                .ok()
        } else if cfg!(target_os = "linux")
            && std::env::var_os("TMPDIR").is_none()
            && files.max_size != TemporaryFilesMaxSize::Bytes(0)
            && let Ok((base, dir)) = private_disk_temp(Path::new("/var/tmp"))
        {
            notes.push((
                log::Level::Info,
                format!(
                    "the OS temporary directory {} is held in memory, so queries spill to {}",
                    temp_dir.display(),
                    base.display()
                ),
            ));
            Some((base, dir))
        } else {
            None
        };
        if let Some((base, dir)) = private {
            fallback = Some(dir);
            vec![base]
        } else {
            notes.push((
                log::Level::Warn,
                format!(
                    "no disk-backed temporary directory is available for {}: queries do not spill and \
                     fail when they do not fit; set runtime.temporary_files.paths to directories \
                     on a local disk",
                    temp_dir.display()
                ),
            ));
            files.max_size = TemporaryFilesMaxSize::Bytes(0);
            if auto_cache {
                notes.push((
                    log::Level::Warn,
                    "no disk-backed directory is available for the block cache: reads are not \
                     cached; set block_cache.disk.path to a directory on a local disk"
                        .to_string(),
                ));
            }
            return Ok(SpillPlacement {
                notes,
                space: None,
                dirs: vec![],
                _cache_locks: vec![],
            });
        }
    };
    let mut dirs = Vec::with_capacity(bases.len());
    for base in &bases {
        std::fs::create_dir_all(base)?;
        if held_in_memory(base) {
            notes.push((
                log::Level::Warn,
                format!(
                    "queries spill to {}, which is held in memory",
                    base.display()
                ),
            ));
        }
        notes.extend(remove_stopped(base));
        dirs.push(match fallback.take() {
            Some(dir) => dir,
            None => server_dir(base)?,
        });
    }
    files.paths = dirs
        .iter()
        .map(|(dir, _)| dir.display().to_string())
        .collect();
    let cache_lock = match auto_cache {
        true => {
            let (note, lock) = place_auto_caches(cache, &bases, &dirs);
            notes.push(note);
            lock
        }
        false => vec![],
    };
    let cache = &*cache;
    let space = (files.max_size == TemporaryFilesMaxSize::Auto).then(|| SpillSpace {
        bases: bases.clone(),
        os_temporary,
        cache: cache.clone(),
    });
    if let Some(space) = &space {
        let cache_used = cache
            .path
            .as_deref()
            .and_then(|path| disk_usage(Path::new(path)))
            .map_or(0, |(_, used)| used);
        files.max_size = TemporaryFilesMaxSize::Bytes(space.size(0, cache_used));
    }
    Ok(SpillPlacement {
        notes,
        space,
        dirs,
        _cache_locks: cache_lock,
    })
}

/// Settles the block cache's directories as configured: the directories in `paths` take the
/// place of a `path` that is unset or [`AUTO_DISK_PATH`], the first of them as `path`, and follow
/// a `path` that names a directory. Then whether the server places the cache itself (see
/// [`place_auto_caches`]), as it does at [`AUTO_DISK_PATH`] with no `paths`, `path` then unset.
fn choose_cache_dirs(cache: &mut BlockCacheDiskConfig) -> bool {
    let auto = cache.path.as_deref() == Some(AUTO_DISK_PATH);
    if (auto || cache.path.is_none()) && !cache.paths.is_empty() {
        cache.path = Some(cache.paths.remove(0));
        return false;
    }
    if auto {
        cache.path = None;
    }
    auto
}

/// The least disk space that a block cache at [`AUTO_DISK_PATH`] takes; with less, reads are
/// not cached: a cache of a few GiB holds too few blocks to be read again before they are
/// evicted, and only writes.
const AUTO_MIN_CACHE_BYTES: u64 = 10 << 30;

/// The directory of a block cache at [`AUTO_DISK_PATH`] in the base of the spill directories,
/// which the next server to start there takes over with the blocks in it.
const AUTO_CACHE_DIR: &str = "block-cache";

/// The file in [`AUTO_CACHE_DIR`] that the server using it locks while it runs.
const AUTO_CACHE_LOCK: &str = "lock";

/// Puts a block cache at [`AUTO_DISK_PATH`] in [`AUTO_CACHE_DIR`] in each of `bases`, the bases
/// of this server's spill directories `dirs`, that is on a disk of its own. While another server
/// holds one, the cache keeps a directory of its own in the server's spill directory there
/// instead. The cache takes [`cache_limit`] of each disk, and at most the configured size; below
/// [`AUTO_MIN_CACHE_BYTES`] in all, reads are not cached. While the server runs,
/// [`keep_cache_limited`] keeps it so as the disks fill and empty. Then what it did, for the
/// log, and the locks the server took.
///
/// The cache in a base outlives the server: a server that starts again serves the blocks it
/// finds, each checked against its checksum when first read from the disk. One in a server's own
/// directory goes with it, as spill files do.
fn place_auto_caches(
    cache: &mut BlockCacheDiskConfig,
    bases: &[PathBuf],
    dirs: &[(PathBuf, File)],
) -> ((log::Level, String), Vec<File>) {
    let (mut chosen, mut locks, mut devices) = (Vec::new(), Vec::new(), Vec::new());
    let (mut room, mut held_all, mut free_all) = (0u64, 0u64, 0u64);
    for (at, base) in bases.iter().enumerate() {
        if held_in_memory(base) {
            continue;
        }
        let Some((device, _)) = free_space(base) else {
            continue;
        };
        if devices.contains(&device) {
            continue;
        }
        let (path, lock) = match take_cache_dir(&base.join(AUTO_CACHE_DIR)) {
            Ok(lock) => (base.join(AUTO_CACHE_DIR), Some(lock)),
            Err(_) => match dirs.get(at) {
                Some((dir, _)) => (dir.join(AUTO_CACHE_DIR), None),
                None => continue,
            },
        };
        devices.push(device);
        let held = disk_usage(&path).map_or(0, |(_, used)| used);
        let (disk, free) = file_system_space(base).unwrap_or((0, 0));
        if disk > 0 {
            room = room.saturating_add(cache_limit(disk, free, held, u64::MAX));
        }
        held_all = held_all.saturating_add(held);
        free_all = free_all.saturating_add(free);
        chosen.push((path, lock.is_some()));
        locks.extend(lock);
    }
    if chosen.is_empty() {
        return (
            (
                log::Level::Warn,
                "no disk-backed directory is available for the block cache: reads are not \
                 cached; set block_cache.disk.path to a directory on a local disk"
                    .to_string(),
            ),
            vec![],
        );
    }
    let size = room.min(cache.size);
    if size < AUTO_MIN_CACHE_BYTES {
        return (
            (
                log::Level::Warn,
                format!(
                    "{} MiB free where queries spill, too little for the block cache: reads are \
                     not cached; set block_cache.disk.path to a directory on a local disk",
                    free_all >> 20
                ),
            ),
            vec![],
        );
    }
    // The size stays what is configured, if anything: the cache keeps to its disks as it runs.
    let mut paths = chosen.iter().map(|(path, _)| path.display().to_string());
    cache.path = paths.next();
    cache.paths = paths.collect();
    let kept = match chosen.iter().all(|(_, shared)| *shared) {
        true if held_all > 0 => format!(", where {} MiB of blocks are kept", held_all >> 20),
        true => String::new(),
        false => ", of this server alone where another holds the shared one".to_string(),
    };
    (
        (
            log::Level::Info,
            format!(
                "the block cache takes up to {} MiB in {:?}{kept}",
                size >> 20,
                chosen.iter().map(|(path, _)| path).collect::<Vec<_>>()
            ),
        ),
        locks,
    )
}

/// [`place_auto_caches`] with one base.
#[cfg(test)]
fn place_auto_cache(
    cache: &mut BlockCacheDiskConfig,
    base: &Path,
    dirs: &[(PathBuf, File)],
) -> ((log::Level, String), Vec<File>) {
    place_auto_caches(cache, &[base.to_path_buf()], dirs)
}

/// Creates `dir`, private to this user, and locks it for this server; fails if another server
/// holds it.
fn take_cache_dir(dir: &Path) -> io::Result<File> {
    match std::fs::DirBuilder::new().mode(0o700).create(dir) {
        Ok(()) => {}
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {}
        Err(e) => return Err(e),
    }
    let lock = File::options()
        .create(true)
        .truncate(false)
        .write(true)
        .open(dir.join(AUTO_CACHE_LOCK))?;
    flock(&lock, FlockOperation::NonBlockingLockExclusive)?;
    Ok(lock)
}

/// A private temporary base on disk. Reuse it only if our user owns it and nobody
/// else can modify its contents. Other users share the parent temporary directory.
fn private_disk_temp(parent: &Path) -> io::Result<(PathBuf, (PathBuf, File))> {
    if !parent.is_dir()
        || held_in_memory(parent)
        || free_space(parent).is_none_or(|(_, free)| free == 0)
    {
        return Err(io::Error::other("no disk space for temporary files"));
    }
    let uid = rustix::process::geteuid().as_raw();
    let parent_meta = std::fs::metadata(parent)?;
    if (parent_meta.uid() != 0 && parent_meta.uid() != uid)
        || (parent_meta.mode() & 0o022 != 0 && parent_meta.mode() & 0o1000 == 0)
    {
        return Err(io::Error::other(
            "temporary directory has no protected ownership",
        ));
    }
    let base = parent.join(format!("{OS_TEMPORARY_SPILL_DIR}-{uid}"));
    match std::fs::DirBuilder::new().mode(0o700).create(&base) {
        Ok(()) => {}
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {}
        Err(e) => return Err(e),
    }
    let metadata = std::fs::symlink_metadata(&base)?;
    if !metadata.is_dir() || metadata.uid() != uid || metadata.mode() & 0o777 != 0o700 {
        return Err(io::Error::other("temporary spill base is not private"));
    }
    let dir = server_dir(&base)?;
    Ok((base, dir))
}

/// A new directory of this server's in `base`, and the lock it holds on it while it runs.
fn server_dir(base: &Path) -> io::Result<(PathBuf, File)> {
    let started = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let dir = base.join(format!(
        "{SERVER_DIR_PREFIX}{}-{started:x}-{}",
        std::process::id(),
        SERVER_DIRS.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir(&dir)?;
    // Nobody else opens the file under this name, so the lock is ours at once; renamed, the file
    // keeps it, and others find it held from the moment they can open it.
    let taking = dir.join(TAKING_LOCK_FILE);
    let lock = File::create(&taking)?;
    flock(&lock, FlockOperation::LockExclusive)?;
    std::fs::rename(&taking, dir.join(LOCK_FILE))?;
    Ok((dir, lock))
}

/// Removes the directories in `base` of servers that stopped, which hold no lock; then what it
/// removed and what it left, for the log.
fn remove_stopped(base: &Path) -> Vec<(log::Level, String)> {
    let mut notes = Vec::new();
    let Ok(entries) = std::fs::read_dir(base) else {
        return notes;
    };
    let (mut removed, mut bytes) = (0, 0u64);
    for entry in entries.flatten() {
        let name = entry.file_name();
        let name = name.to_string_lossy();
        let path = entry.path();
        if !entry.file_type().is_ok_and(|kind| kind.is_dir()) {
            continue;
        }
        if !name.starts_with(SERVER_DIR_PREFIX) {
            continue;
        }
        // Held while the directory goes, so that servers cleaning up beside this one skip it.
        let Some(_lock) = stopped(&path) else {
            continue;
        };
        let size = disk_usage(&path).map_or(0, |(_, used)| used);
        match std::fs::remove_dir_all(&path) {
            Ok(()) => {
                removed += 1;
                bytes += size;
            }
            // Another server removed it first.
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => notes.push((
                log::Level::Warn,
                format!(
                    "cannot remove {}, which a stopped server left: {e}",
                    path.display()
                ),
            )),
        }
    }
    if removed > 0 {
        notes.push((
            log::Level::Info,
            format!(
                "removed {removed} spill directories of stopped servers from {}, {} MiB",
                base.display(),
                bytes >> 20
            ),
        ));
    }
    notes
}

/// If the server whose directory `dir` is has stopped, the lock it held, now this server's, or
/// none for a directory without a lock file; `None` if it may run or still be starting.
fn stopped(dir: &Path) -> Option<Option<File>> {
    let older_than = |path: &Path, grace| {
        std::fs::metadata(path)
            .and_then(|metadata| metadata.modified())
            .is_ok_and(|modified| modified.elapsed().is_ok_and(|age| age > grace))
    };
    let path = dir.join(LOCK_FILE);
    match File::open(&path) {
        // Any failure to take the lock, as when its server holds it, means it may run.
        Ok(lock) => flock(&lock, FlockOperation::NonBlockingLockExclusive)
            .is_ok()
            .then_some(Some(lock)),
        // A server that is creating its directory has not made its lock file yet.
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            older_than(dir, UNLOCKED_GRACE).then_some(None)
        }
        Err(_) => None,
    }
}

/// What sizes spilling when `runtime.temporary_files.max_size` is `auto`, as DuckDB does: 90% of
/// the free space of the file systems that spill files go to, and of what the block cache holds
/// on the same one, which gives way to them; in the OS temporary directory, at most
/// [`OS_TEMPORARY_SPILL_BYTES`].
struct SpillSpace {
    bases: Vec<PathBuf>,
    os_temporary: bool,
    cache: BlockCacheDiskConfig,
}

impl SpillSpace {
    /// The size of spill files, which take `used` bytes now, while the block cache takes
    /// `cache_used` bytes of disk. On the cache's disk they may take what the cache holds too,
    /// which gives it way (see [`keep_cache_limited`]).
    fn size(&self, used: u64, cache_used: u64) -> u64 {
        // Each disk's share of what the cache holds, as its directories spread the blocks.
        let cache_disks: Vec<(u64, f64)> = match self.cache.dirs().is_empty() {
            true => vec![],
            false => {
                let sizes = self.cache.disk_sizes().unwrap_or_default();
                let total = sizes.iter().map(|(_, size)| size).sum::<u64>().max(1) as f64;
                sizes
                    .iter()
                    .filter_map(|(dir, size)| {
                        free_space(dir).map(|(device, _)| (device, *size as f64 / total))
                    })
                    .collect()
            }
        };
        let mut devices = Vec::new();
        let mut free = 0u64;
        for base in &self.bases {
            let Some((device, bytes)) = free_space(base) else {
                free = free.saturating_add(OS_TEMPORARY_SPILL_BYTES);
                continue;
            };
            if devices.contains(&device) {
                continue;
            }
            devices.push(device);
            let share: f64 = cache_disks
                .iter()
                .filter(|(cache_device, _)| *cache_device == device)
                .map(|(_, share)| share)
                .sum();
            let bytes = bytes.saturating_add((cache_used as f64 * share) as u64);
            free = free.saturating_add(spill_share(bytes));
        }
        let size = used.saturating_add(free);
        if self.os_temporary {
            size.min(OS_TEMPORARY_SPILL_BYTES)
        } else {
            size
        }
    }
}

/// The share of `free` bytes of a disk that spill files take: 90%, leaving the rest to the rest of
/// the host.
fn spill_share(free: u64) -> u64 {
    free / 10 * 9
}

/// Logs where queries spill and how much, as `place_spill_files` placed them.
pub(crate) fn describe(config: &lakeserve_common::config::AppConfig) -> String {
    let files = &config.runtime.temporary_files;
    match files.max_size {
        TemporaryFilesMaxSize::Bytes(0) => "no spilling".to_string(),
        TemporaryFilesMaxSize::Bytes(bytes) => {
            format!("spilling at most {} MiB to {:?}", bytes >> 20, files.paths)
        }
        TemporaryFilesMaxSize::Auto => format!("spilling to {:?}", files.paths),
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use lakeserve_storage::MIN_DISK_SIZE;

    use super::*;

    /// A fresh directory under the OS temporary directory.
    fn scratch(name: &str) -> PathBuf {
        let dir =
            std::env::temp_dir().join(format!("lakeserve-test-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    /// Makes `path` look last changed `ago`.
    fn backdate(path: &Path, ago: Duration) {
        File::open(path)
            .unwrap()
            .set_modified(SystemTime::now() - ago)
            .unwrap();
    }

    fn space(bases: Vec<PathBuf>, cache: Option<(&Path, u64)>, os_temporary: bool) -> SpillSpace {
        SpillSpace {
            bases,
            os_temporary,
            cache: BlockCacheDiskConfig {
                path: cache.map(|(path, _)| path.display().to_string()),
                size: cache.map_or(100 << 30, |(_, size)| size),
                ..Default::default()
            },
        }
    }

    #[test]
    fn a_cache_is_crowded_out_below_half_its_space() {
        let capacity = 100 << 30;
        assert!(!crowded_out(capacity, capacity));
        assert!(!crowded_out(capacity / 2, capacity));
        assert!(crowded_out(capacity / 2 - 1, capacity));
        assert!(crowded_out(MIN_DISK_SIZE, capacity));
    }

    #[test]
    fn fallback_uses_only_a_private_disk_directory() {
        use std::os::unix::fs::{PermissionsExt, symlink};
        // Beside the test binary, by an absolute path: tests that load the configuration in a
        // jail change the working directory of the process meanwhile.
        let binary = std::env::current_exe().unwrap();
        let parent = binary
            .parent()
            .unwrap()
            .join(format!("spill-fallback-test-{}", std::process::id()));
        std::fs::create_dir_all(&parent).unwrap();
        std::fs::set_permissions(&parent, std::fs::Permissions::from_mode(0o777)).unwrap();
        assert!(private_disk_temp(&parent).is_err());
        std::fs::set_permissions(&parent, std::fs::Permissions::from_mode(0o700)).unwrap();
        let (base, (dir, lock)) = private_disk_temp(&parent).unwrap();
        assert!(dir.starts_with(&base));
        assert_eq!(
            std::fs::metadata(&base).unwrap().permissions().mode() & 0o777,
            0o700
        );
        drop(lock);
        std::fs::set_permissions(&base, std::fs::Permissions::from_mode(0o755)).unwrap();
        assert!(private_disk_temp(&parent).is_err());
        std::fs::remove_dir_all(&base).unwrap();
        symlink(&parent, &base).unwrap();
        assert!(private_disk_temp(&parent).is_err());
        std::fs::remove_dir_all(parent).unwrap();
    }

    #[test]
    fn the_cache_gives_way_to_other_files_and_keeps_a_fifth_of_the_disk_free() {
        const GIB: u64 = 1 << 30;
        // An empty disk of 100 GiB: 80 GiB, or the configured size if less.
        assert_eq!(cache_limit(100 * GIB, 100 * GIB, 0, u64::MAX), 80 * GIB);
        assert_eq!(cache_limit(100 * GIB, 100 * GIB, 0, 50 * GIB), 50 * GIB);
        // What the cache holds does not count against it: holding 60 GiB, it may still have 80.
        assert_eq!(
            cache_limit(100 * GIB, 40 * GIB, 60 * GIB, u64::MAX),
            80 * GIB
        );
        // Spill files of 30 GiB beside 50 GiB of cache: it gives back 30.
        assert_eq!(
            cache_limit(100 * GIB, 20 * GIB, 50 * GIB, u64::MAX),
            50 * GIB
        );
        // Other files fill most of the disk: the cache keeps its least size.
        assert_eq!(cache_limit(100 * GIB, 5 * GIB, 0, u64::MAX), MIN_DISK_SIZE);
    }

    #[test]
    fn spilling_takes_most_of_the_free_space_beside_the_cache() {
        let dir = scratch("spill-size");
        let (spill, cache) = (dir.join("spill"), dir.join("cache"));
        std::fs::create_dir_all(&spill).unwrap();
        std::fs::create_dir_all(&cache).unwrap();
        let free = free_space(&spill).unwrap().1;
        // Without a block cache, 90% of the free space, and what spill files take already.
        let alone = space(vec![spill.clone()], None, false);
        assert!(alone.size(0, 0).abs_diff(free / 10 * 9) < 1 << 30);
        assert!(alone.size(5 << 30, 0).abs_diff(free / 10 * 9 + (5 << 30)) < 1 << 30);
        // What the cache holds on the same disk spill files may take, as it gives way.
        let beside = space(vec![spill.clone()], Some((&cache, free / 2)), false);
        let expected = (free + (1 << 30)) / 10 * 9;
        assert!(beside.size(0, 1 << 30).abs_diff(expected) < 1 << 30);
        // A second directory on the same disk adds nothing.
        let twice = space(
            vec![spill.clone(), cache.clone()],
            Some((&cache, free / 2)),
            false,
        );
        assert!(twice.size(0, 1 << 30).abs_diff(beside.size(0, 1 << 30)) < 1 << 30);
        // The OS temporary directory stays bounded.
        let temporary = space(vec![spill], None, true);
        assert!(temporary.size(0, 0) <= OS_TEMPORARY_SPILL_BYTES);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn an_automatic_cache_outlives_its_server_and_takes_its_share_of_the_disk() {
        let base = scratch("auto-cache");
        let dirs = vec![server_dir(&base).unwrap()];
        let (disk, free) = file_system_space(&base).unwrap();
        // Below the least size, reads are not cached.
        let mut cache = BlockCacheDiskConfig {
            size: 5 << 30,
            ..Default::default()
        };
        let ((level, _), lock) = place_auto_cache(&mut cache, &base, &dirs);
        assert_eq!(level, log::Level::Warn);
        assert!(cache.path.is_none() && lock.is_empty());
        if cache_limit(disk, free, 0, u64::MAX) < 12 << 30 {
            // Too little disk here for the rest.
            std::fs::remove_dir_all(&base).unwrap();
            return;
        }
        // Bounded by the configured size, in the base, which the server locks.
        let configured = || BlockCacheDiskConfig {
            size: 12 << 30,
            ..Default::default()
        };
        let mut cache = configured();
        let ((level, _), lock) = place_auto_cache(&mut cache, &base, &dirs);
        assert_eq!(level, log::Level::Info);
        assert_eq!(cache.size, 12 << 30);
        assert_eq!(
            cache.path.as_deref(),
            Some(base.join(AUTO_CACHE_DIR).to_str().unwrap())
        );
        assert!(!lock.is_empty());
        // A second server meanwhile keeps a cache of its own in its own directory.
        let mut other = configured();
        let ((level, _), other_lock) = place_auto_cache(&mut other, &base, &dirs);
        assert_eq!(level, log::Level::Info);
        assert!(Path::new(other.path.as_deref().unwrap()).starts_with(&dirs[0].0));
        assert!(other_lock.is_empty());
        // Once the first stops, the next server takes the cache and the blocks in it, which
        // count toward its share as space it has.
        std::fs::write(base.join(AUTO_CACHE_DIR).join("block"), vec![0u8; 1 << 20]).unwrap();
        drop(lock);
        let mut cache = BlockCacheDiskConfig {
            size: u64::MAX,
            ..Default::default()
        };
        let ((level, note), lock) = place_auto_cache(&mut cache, &base, &dirs);
        assert_eq!(level, log::Level::Info);
        assert!(!lock.is_empty());
        assert!(note.contains("blocks are kept"), "{note}");
        // Without a size of its own, it has none: it keeps to its disk as it runs.
        assert_eq!(cache.size, u64::MAX);
        std::fs::remove_dir_all(&base).unwrap();
    }

    /// A cache's directories as `path` and `paths` configure them, and whether the server
    /// places it itself.
    fn chosen(path: Option<&str>, paths: &[&str]) -> (Option<String>, Vec<String>, bool) {
        let mut cache = BlockCacheDiskConfig {
            path: path.map(str::to_string),
            paths: paths.iter().copied().map(str::to_string).collect(),
            ..Default::default()
        };
        let auto = choose_cache_dirs(&mut cache);
        (cache.path, cache.paths, auto)
    }

    #[test]
    fn directories_in_paths_take_the_place_of_an_automatic_or_unset_path() {
        let (a, b) = ("/disk/a".to_string(), "/disk/b".to_string());
        // `auto` alone: the server places the cache.
        assert_eq!(chosen(Some(AUTO_DISK_PATH), &[]), (None, vec![], true));
        // No directory at all: no cache.
        assert_eq!(chosen(None, &[]), (None, vec![], false));
        // `paths` with `path` unset, or `auto` as coordinators and workers have by default: the
        // cache is in `paths` alone.
        for path in [None, Some(AUTO_DISK_PATH)] {
            assert_eq!(
                chosen(path, &["/disk/a", "/disk/b"]),
                (Some(a.clone()), vec![b.clone()], false)
            );
        }
        // A `path` of its own comes first, before `paths`.
        assert_eq!(
            chosen(Some("/disk/c"), &["/disk/a", "/disk/b"]),
            (Some("/disk/c".to_string()), vec![a, b], false)
        );
        assert_eq!(
            chosen(Some("/disk/c"), &[]),
            (Some("/disk/c".to_string()), vec![], false)
        );
        // A directory named twice holds blocks once.
        let cache = BlockCacheDiskConfig {
            path: Some("/disk/c".to_string()),
            paths: ["/disk/a", "/disk/c", "/disk/a/"]
                .map(str::to_string)
                .to_vec(),
            ..Default::default()
        };
        assert_eq!(
            cache.dirs(),
            [PathBuf::from("/disk/c"), PathBuf::from("/disk/a")]
        );
    }

    #[test]
    fn a_coordinator_or_worker_keeps_the_paths_it_is_given() {
        let base = scratch("cache-paths");
        let mut config = crate::config::tests::load();
        config.block_cache.disk.path = Some(AUTO_DISK_PATH.to_string());
        config.block_cache.disk.paths = ["a", "b"]
            .iter()
            .map(|name| base.join(name).display().to_string())
            .collect();
        config.app.runtime.temporary_files.paths = vec![];
        let placement = place_spill_files(&mut config).unwrap();
        let disk = &config.block_cache.disk;
        assert_eq!(
            (disk.path.as_deref(), disk.paths.as_slice()),
            (
                base.join("a").to_str(),
                [base.join("b").display().to_string()].as_slice()
            ),
            "{:?}",
            placement.notes
        );
        // Queries spill beside the first directory.
        let spill = &config.app.runtime.temporary_files.paths;
        assert!(!spill.is_empty());
        assert!(
            spill
                .iter()
                .all(|path| Path::new(path).starts_with(base.join("spill")))
        );
        drop(placement);
        std::fs::remove_dir_all(&base).unwrap();
    }

    #[test]
    fn a_server_removes_what_stopped_servers_left_and_nothing_of_running_ones() {
        let base = scratch("spill-dirs");
        // A server that runs, and one that stopped with a file left.
        let (running, _lock) = server_dir(&base).unwrap();
        let (stopped_dir, lock) = server_dir(&base).unwrap();
        std::fs::write(stopped_dir.join("left"), vec![0u8; 4096]).unwrap();
        drop(lock);
        let notes = remove_stopped(&base);
        assert!(running.exists());
        assert!(!stopped_dir.exists());
        assert_eq!(notes.len(), 1, "{notes:?}");
        std::fs::remove_dir_all(&base).unwrap();
    }

    #[test]
    fn servers_that_start_together_on_one_base_all_start() {
        const SERVERS: usize = 24;
        const ROUNDS: usize = 100;
        let base = scratch("spill-together");
        let start = std::sync::Barrier::new(SERVERS);
        let mut failures = vec![];
        let mut held = vec![];
        for _ in 0..ROUNDS {
            let started: Vec<io::Result<(PathBuf, File)>> = std::thread::scope(|scope| {
                let threads: Vec<_> = (0..SERVERS)
                    .map(|_| {
                        scope.spawn(|| {
                            start.wait();
                            // What each server does as it starts: clean up, then take its own.
                            remove_stopped(&base);
                            server_dir(&base)
                        })
                    })
                    .collect();
                threads.into_iter().map(|t| t.join().unwrap()).collect()
            });
            for result in started {
                match result {
                    Ok((dir, lock)) => held.push((dir, lock)),
                    Err(e) => failures.push(e.to_string()),
                }
            }
            // No server removed another's directory while it ran.
            assert!(held.iter().all(|(dir, _)| dir.join(LOCK_FILE).exists()));
            // Half of them stop, and the next remove their directories together.
            held.truncate(held.len() / 2);
        }
        assert!(
            failures.is_empty(),
            "{} failed to start: {:?}",
            failures.len(),
            &failures[..failures.len().min(3)]
        );
        // What the stopped servers left goes; what the running ones use stays.
        remove_stopped(&base);
        assert_eq!(std::fs::read_dir(&base).unwrap().count(), held.len());
        drop(held);
        std::fs::remove_dir_all(&base).unwrap();
    }

    #[test]
    fn a_directory_being_made_is_left_alone_until_it_is_old() {
        let base = scratch("spill-new");
        let making = base.join(format!("{SERVER_DIR_PREFIX}1-1"));
        std::fs::create_dir(&making).unwrap();
        // One that stopped as it took its lock, under the name it takes it by.
        File::create(making.join(TAKING_LOCK_FILE)).unwrap();
        remove_stopped(&base);
        assert!(making.exists());
        backdate(&making, UNLOCKED_GRACE * 2);
        remove_stopped(&base);
        assert!(!making.exists());
        std::fs::remove_dir_all(&base).unwrap();
    }

    #[test]
    fn a_server_that_stopped_just_now_is_removed_by_a_later_start() {
        let base = scratch("spill-later");
        let (dir, lock) = server_dir(&base).unwrap();
        drop(lock);
        remove_stopped(&base);
        assert!(!dir.exists());
        std::fs::remove_dir_all(&base).unwrap();
    }
}
