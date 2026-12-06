//! The file operations a journal needs, behind a trait so that tests can fail them and lose
//! what was never synced.

use std::fmt;
use std::fs::{File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::Path;

/// A file of a journal directory.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct DirEntry {
    pub(crate) name: String,
    pub(crate) len: u64,
    pub(crate) is_dir: bool,
}

/// A file open for appending.
pub(crate) trait AppendFile: Send {
    fn write_all(&mut self, data: &[u8]) -> io::Result<()>;

    /// Makes everything written so far durable.
    fn sync(&mut self) -> io::Result<()>;
}

pub(crate) trait FileSystem: fmt::Debug + Send + Sync + 'static {
    /// Creates `dir` and its missing ancestors, each durably named in its parent.
    fn create_dir_all(&self, dir: &Path) -> io::Result<()>;

    fn read_dir(&self, dir: &Path) -> io::Result<Vec<DirEntry>>;

    fn read(&self, path: &Path) -> io::Result<Vec<u8>>;

    /// Reads exactly `len` bytes at `offset`.
    fn read_at(&self, path: &Path, offset: u64, len: usize) -> io::Result<Vec<u8>>;

    /// Opens `path` for appending: a new file when `create` is set, an existing one otherwise.
    /// A new file's name is durable only after [`sync_dir`](FileSystem::sync_dir).
    fn open_append(&self, path: &Path, create: bool) -> io::Result<Box<dyn AppendFile>>;

    /// Cuts `path` to `len` bytes and syncs it.
    fn truncate(&self, path: &Path, len: u64) -> io::Result<()>;

    /// Removes a file. The removal is durable only after [`sync_dir`](FileSystem::sync_dir).
    fn remove_file(&self, path: &Path) -> io::Result<()>;

    /// Removes a directory and what it holds.
    fn remove_dir_all(&self, dir: &Path) -> io::Result<()>;

    /// Makes the names in `dir` durable.
    fn sync_dir(&self, dir: &Path) -> io::Result<()>;

    /// Takes the exclusive lock that `path` stands for, held until the guard drops. Fails when
    /// another holder has it.
    fn lock(&self, path: &Path) -> io::Result<Box<dyn Send + Sync>>;

    /// Whether calls block on a device, and so belong on a blocking thread.
    fn blocking(&self) -> bool {
        true
    }
}

/// The local file system.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct LocalFs;

impl FileSystem for LocalFs {
    fn create_dir_all(&self, dir: &Path) -> io::Result<()> {
        if dir.is_dir() {
            return Ok(());
        }
        let mut missing = vec![dir];
        let mut next = dir.parent();
        while let Some(candidate) = next {
            if candidate.as_os_str().is_empty() || candidate.is_dir() {
                break;
            }
            missing.push(candidate);
            next = candidate.parent();
        }
        std::fs::create_dir_all(dir)?;
        // Outermost first, so that each directory is named on disk before what it holds.
        for created in missing.into_iter().rev() {
            if let Some(parent) = created.parent().filter(|p| !p.as_os_str().is_empty()) {
                self.sync_dir(parent)?;
            }
        }
        Ok(())
    }

    fn read_dir(&self, dir: &Path) -> io::Result<Vec<DirEntry>> {
        let mut entries = Vec::new();
        for entry in std::fs::read_dir(dir)? {
            let entry = entry?;
            let metadata = entry.metadata()?;
            if let Ok(name) = entry.file_name().into_string() {
                entries.push(DirEntry {
                    name,
                    len: metadata.len(),
                    is_dir: metadata.is_dir(),
                });
            }
        }
        Ok(entries)
    }

    fn read(&self, path: &Path) -> io::Result<Vec<u8>> {
        std::fs::read(path)
    }

    fn read_at(&self, path: &Path, offset: u64, len: usize) -> io::Result<Vec<u8>> {
        let mut file = File::open(path)?;
        file.seek(SeekFrom::Start(offset))?;
        let mut data = vec![0; len];
        file.read_exact(&mut data)?;
        Ok(data)
    }

    fn open_append(&self, path: &Path, create: bool) -> io::Result<Box<dyn AppendFile>> {
        let file = OpenOptions::new()
            .append(true)
            .create_new(create)
            .open(path)?;
        Ok(Box::new(LocalFile(file)))
    }

    fn truncate(&self, path: &Path, len: u64) -> io::Result<()> {
        let file = OpenOptions::new().write(true).open(path)?;
        file.set_len(len)?;
        sync_file(&file)
    }

    fn remove_file(&self, path: &Path) -> io::Result<()> {
        std::fs::remove_file(path)
    }

    fn remove_dir_all(&self, dir: &Path) -> io::Result<()> {
        std::fs::remove_dir_all(dir)
    }

    fn sync_dir(&self, dir: &Path) -> io::Result<()> {
        #[cfg(unix)]
        {
            sync_file(&File::open(dir)?)
        }
        // Windows cannot open a directory as a file, and orders its directory updates itself.
        #[cfg(not(unix))]
        {
            let _ = dir;
            Ok(())
        }
    }

    fn lock(&self, path: &Path) -> io::Result<Box<dyn Send + Sync>> {
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(path)?;
        match file.try_lock() {
            Ok(()) => Ok(Box::new(file)),
            Err(std::fs::TryLockError::WouldBlock) => Err(io::Error::new(
                io::ErrorKind::ResourceBusy,
                "another process holds the lock",
            )),
            Err(std::fs::TryLockError::Error(e)) => Err(e),
        }
    }
}

struct LocalFile(File);

impl AppendFile for LocalFile {
    fn write_all(&mut self, data: &[u8]) -> io::Result<()> {
        self.0.write_all(data)
    }

    fn sync(&mut self) -> io::Result<()> {
        sync_file(&self.0)
    }
}

/// Makes the contents of `file` durable, as `lakeserve-object-store` does for local files:
/// `fsync`, which on macOS reaches the drive but not through its write cache, as `F_FULLFSYNC`
/// (Rust's `sync_all` there) would at many times the cost; SQLite and PostgreSQL make the same
/// choice by default.
fn sync_file(file: &File) -> io::Result<()> {
    #[cfg(target_vendor = "apple")]
    {
        use std::os::fd::AsRawFd;
        // SAFETY: `fsync` reads only the descriptor, which `file` keeps open for the call.
        if unsafe { libc::fsync(file.as_raw_fd()) } == 0 {
            Ok(())
        } else {
            Err(io::Error::last_os_error())
        }
    }
    #[cfg(not(target_vendor = "apple"))]
    {
        file.sync_all()
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn local_files_append_truncate_and_read_back() {
        let root = tempfile::tempdir().unwrap();
        let fs = LocalFs;
        let dir = root.path().join("a").join("b");
        fs.create_dir_all(&dir).unwrap();
        fs.create_dir_all(&dir).unwrap();
        let path = dir.join("file");
        let mut file = fs.open_append(&path, true).unwrap();
        file.write_all(b"hello ").unwrap();
        file.write_all(b"world").unwrap();
        file.sync().unwrap();
        fs.sync_dir(&dir).unwrap();
        assert!(fs.open_append(&path, true).is_err());
        assert_eq!(fs.read(&path).unwrap(), b"hello world");
        assert_eq!(fs.read_at(&path, 6, 5).unwrap(), b"world");
        assert!(fs.read_at(&path, 6, 6).is_err());
        fs.truncate(&path, 5).unwrap();
        let mut file = fs.open_append(&path, false).unwrap();
        file.write_all(b"!").unwrap();
        assert_eq!(fs.read(&path).unwrap(), b"hello!");
        assert_eq!(
            fs.read_dir(&dir).unwrap(),
            vec![DirEntry {
                name: "file".to_string(),
                len: 6,
                is_dir: false
            }]
        );
        fs.remove_file(&path).unwrap();
        assert!(fs.read_dir(&dir).unwrap().is_empty());
    }

    #[test]
    fn a_lock_is_exclusive_until_its_guard_drops() {
        let root = tempfile::tempdir().unwrap();
        let fs = LocalFs;
        let path = root.path().join("LOCK");
        let guard = fs.lock(&path).unwrap();
        assert_eq!(
            fs.lock(&path).err().map(|e| e.kind()),
            Some(io::ErrorKind::ResourceBusy)
        );
        drop(guard);
        assert!(fs.lock(&path).is_ok());
    }
}
