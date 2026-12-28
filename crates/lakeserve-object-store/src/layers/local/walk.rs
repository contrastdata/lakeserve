//! Listing local files with one `stat` per file.
//!
//! `object_store` 0.14 finds each file's metadata by its whole path, four times over, and takes
//! the path through a URL and back. A query over a hundred files lists them each time it runs, on
//! one thread, before it plans anything. Here a directory entry says what it is, and one `stat`
//! relative to the open directory gives the rest. What is listed, in what order, and with which
//! tags is the same: caches of footers, pages and plans compare them.
//!
//! One thing differs. `object_store` leaves out a file whose metadata it cannot read, whatever the
//! reason, such as every file of a directory that may be read but not searched; a query then
//! answers without them. Here only a file that is gone is left out: any other error is the
//! listing's.

use std::collections::VecDeque;
use std::fs::{DirEntry, Metadata, ReadDir};
use std::io::ErrorKind;
use std::os::unix::fs::MetadataExt;
use std::path::PathBuf;

use futures::StreamExt;
use futures::stream::BoxStream;
use object_store::local::LocalFileSystem;
use object_store::path::{DELIMITER, Path};
use object_store::{ObjectMeta, ObjectStore, Result};

use super::{etag, generic, io_error};

/// The files that one blocking task lists before it passes them on, as in `object_store`.
const CHUNK: usize = 1024;

/// The files under `prefix`, as `inner` lists them: to the first error, if one comes.
pub(super) fn list(
    inner: &LocalFileSystem,
    prefix: Option<&Path>,
) -> BoxStream<'static, Result<ObjectMeta>> {
    // Without a runtime to block on, and for a prefix that no file could have, such as the root
    // or a staging file's name, `object_store` lists.
    let root = prefix.filter(|_| tokio::runtime::Handle::try_current().is_ok());
    let root = root.and_then(|prefix| {
        let path = inner.path_to_filesystem(prefix).ok()?;
        let location = Path::from_absolute_path(&path).ok()?;
        Some((path, location))
    });
    let Some((path, root)) = root else {
        return inner.list(prefix);
    };
    let state = (Some(Walk::new(path, root)), VecDeque::new());
    futures::stream::unfold(state, |(mut walk, mut listed)| async move {
        loop {
            match listed.pop_front() {
                Some(Ok(file)) => return Some((Ok(file), (walk, listed))),
                Some(Err(e)) => return Some((Err(e), (None, VecDeque::new()))),
                None => {}
            }
            let mut rest = walk.take()?;
            let chunk = tokio::task::spawn_blocking(move || {
                let files = rest.by_ref().take(CHUNK).collect::<VecDeque<_>>();
                // The walk ended if it did not fill the chunk: no other task need find out.
                let rest = (files.len() == CHUNK).then_some(rest);
                (files, rest)
            });
            match chunk.await {
                Ok((files, rest)) => (listed, walk) = (files, rest),
                Err(e) => {
                    let error = generic(format!("list task failed: {e}"));
                    return Some((Err(error), (None, VecDeque::new())));
                }
            }
        }
    })
    .boxed()
}

/// A directory being listed.
struct Directory {
    path: PathBuf,
    location: Path,
    entries: ReadDir,
}

/// The files under a directory, depth first, each directory's entries in the order it has them.
struct Walk {
    /// The directory to begin with, until it is opened.
    root: Option<(PathBuf, Path)>,
    /// The directories being listed, each inside the one before.
    open: Vec<Directory>,
}

impl Walk {
    fn new(path: PathBuf, location: Path) -> Self {
        Self {
            root: Some((path, location)),
            open: vec![],
        }
    }

    /// Lists the directory at `path` next. One that is gone has no files.
    fn enter(&mut self, path: PathBuf, location: Path) -> Result<()> {
        match std::fs::read_dir(&path) {
            Ok(entries) => {
                self.open.push(Directory {
                    path,
                    location,
                    entries,
                });
                Ok(())
            }
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
            Err(e) => Err(io_error(&path, "list", e)),
        }
    }

    /// The file that `entry` of the last open directory is, if it is one that is listed; a
    /// directory is entered.
    fn visit(&mut self, entry: &DirEntry) -> Result<Option<ObjectMeta>> {
        // From the directory itself, on file systems that keep it there.
        let kind = match entry.file_type() {
            Ok(kind) => kind,
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(io_error(&entry.path(), "read the type of", e)),
        };
        let metadata = if kind.is_symlink() {
            let path = entry.path();
            let metadata = match std::fs::metadata(&path) {
                Ok(metadata) => metadata,
                // A link that leads nowhere is not listed.
                Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
                Err(e) => return Err(io_error(&path, "follow", e)),
            };
            if metadata.is_dir() && self.is_open(&metadata) {
                return Err(generic(format!(
                    "cannot list {}: it links to a directory that holds it",
                    path.display()
                )));
            }
            Some(metadata)
        } else {
            None
        };
        let is_dir = metadata.as_ref().map_or(kind.is_dir(), Metadata::is_dir);
        let is_file = metadata.as_ref().map_or(kind.is_file(), Metadata::is_file);
        if is_dir {
            let path = entry.path();
            // Only the files' names must be locations: this one may hold none.
            let location = self.location(entry).unwrap_or_default();
            self.enter(path, location)?;
            return Ok(None);
        }
        if !is_file {
            return Ok(None);
        }
        let location = self.location(entry)?;
        if !is_listed(&location) {
            return Ok(None);
        }
        let metadata = match metadata.map_or_else(|| entry.metadata(), Ok) {
            Ok(metadata) => metadata,
            // A file that is gone by now is not listed.
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(io_error(&entry.path(), "read the metadata of", e)),
        };
        let modified = metadata
            .modified()
            .map_err(|e| io_error(&entry.path(), "read the modification time of", e))?;
        Ok(Some(ObjectMeta {
            location,
            last_modified: modified.into(),
            size: metadata.len(),
            e_tag: Some(etag(&metadata)),
            version: None,
        }))
    }

    /// The location of `entry` of the last open directory.
    fn location(&self, entry: &DirEntry) -> Result<Path> {
        let name = entry.file_name();
        if let (Some(name), Some(directory)) = (name.to_str(), self.open.last())
            && !directory.location.as_ref().is_empty()
            && let Ok(location) = Path::parse(format!("{}{DELIMITER}{name}", directory.location))
        {
            return Ok(location);
        }
        // A name that is not Unicode or has characters that locations may not: its error.
        Ok(Path::from_absolute_path(entry.path())?)
    }

    /// Whether the directory of `metadata` is being listed.
    fn is_open(&self, metadata: &Metadata) -> bool {
        self.open.iter().any(|directory| {
            std::fs::metadata(&directory.path)
                .is_ok_and(|open| (open.dev(), open.ino()) == (metadata.dev(), metadata.ino()))
        })
    }
}

impl Iterator for Walk {
    type Item = Result<ObjectMeta>;

    fn next(&mut self) -> Option<Self::Item> {
        if let Some((path, location)) = self.root.take()
            && let Err(e) = self.enter(path.clone(), location)
        {
            // A prefix that names a file has no files under it.
            let is_other = std::fs::metadata(&path).is_ok_and(|metadata| !metadata.is_dir());
            return (!is_other).then_some(Err(e));
        }
        loop {
            let directory = self.open.last_mut()?;
            let file = match directory.entries.next() {
                None => {
                    self.open.pop();
                    continue;
                }
                Some(Ok(entry)) => self.visit(&entry).transpose(),
                Some(Err(e)) => Some(Err(io_error(&directory.path, "list", e))),
            };
            if file.is_some() {
                return file;
            }
        }
    }
}

/// Whether the local file system lists a file of this name: not a staging file `<name>#<n>`.
fn is_listed(location: &Path) -> bool {
    location.filename().is_some_and(|name| {
        name.split_once('#').is_none_or(|(_, suffix)| {
            suffix.is_empty() || !suffix.bytes().all(|byte| byte.is_ascii_digit())
        })
    })
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests;
