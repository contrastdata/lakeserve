//! Write-through: the blocks of objects that this process uploads, kept so that the reads that
//! follow, such as the next query over a table that a write just committed, find them without
//! fetching them back.
//!
//! A block's key names the object's size and entity tag, which the store gives only once the
//! upload completes, so a multipart upload writes the files of its blocks, with their checksums,
//! in the cache's directory as its parts go out, and once the store confirms the object, the
//! files are renamed into place: the bytes are written to the disk once, and the blocks are
//! cached when the upload completes. A single put stages its payload the same way. Blocks that
//! reads fetched meanwhile are kept as fetched.

use std::collections::HashMap;
use std::io;
use std::path::{Path as FsPath, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use object_store::path::Path;
use object_store::{ObjectMeta, ObjectStoreExt, PutPayload};
use tokio::task::JoinHandle;

use super::files::{BlockFiles, BlockWriter, WrittenBlock};
use super::store::BlockCacheObjectStore;
use super::{BLOCK_SIZE, Unit, keep_meta, lock};

/// The subdirectory of the cache's directory that holds staged uploads, emptied when the cache
/// opens.
pub(super) const STAGING_DIR: &str = "staging";
/// The bytes of an upload's parts that wait to be written at most: an upload whose parts the
/// disk falls further behind is not written through, so that staging holds little memory.
const MAX_WAITING: u64 = 32 << 20;

/// The staged uploads of a cache, and their bound: an upload that would exceed it is not
/// written through.
#[derive(Debug)]
pub(super) struct Staging {
    dir: PathBuf,
    staged: AtomicU64,
    limit: u64,
    /// The location keys of the uploads being written through, each with its token: a later
    /// write to the location takes it away, so that the upload never makes the cache learn a
    /// version that the location no longer holds.
    pending: Mutex<HashMap<String, u64>>,
    next_token: AtomicU64,
}

impl Staging {
    /// The staging of the cache in `dir`, holding at most `limit` bytes, without the staged
    /// files an earlier process left.
    pub(super) fn open(dir: &FsPath, limit: u64) -> io::Result<Self> {
        let dir = dir.join(STAGING_DIR);
        match std::fs::remove_dir_all(&dir) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
        std::fs::create_dir_all(&dir)?;
        Ok(Self {
            dir,
            staged: AtomicU64::new(0),
            limit,
            pending: Mutex::default(),
            next_token: AtomicU64::new(0),
        })
    }

    /// Notes that the upload just written to `location` is being written through; its token.
    fn begin(&self, location: &str) -> u64 {
        let token = self.next_token.fetch_add(1, Ordering::Relaxed);
        lock(&self.pending).insert(location.to_string(), token);
        token
    }

    /// Notes a write to `location`, which an upload being written through no longer is.
    pub(super) fn written(&self, location: &str) {
        lock(&self.pending).remove(location);
    }

    /// Ends the write-through of `token` to `location`, calling `learn` while no write to the
    /// location can intervene, unless one did since the upload.
    fn end<T>(&self, location: &str, token: u64, learn: impl FnOnce() -> T) -> Option<T> {
        let mut pending = lock(&self.pending);
        match pending.get(location) {
            Some(&current) if current == token => {
                pending.remove(location);
                Some(learn())
            }
            _ => None,
        }
    }

    /// Takes `bytes` of the bound, if it has them.
    fn take(&self, bytes: u64) -> bool {
        if self.staged.fetch_add(bytes, Ordering::Relaxed) + bytes > self.limit {
            self.staged.fetch_sub(bytes, Ordering::Relaxed);
            return false;
        }
        true
    }

    fn give_back(&self, bytes: u64) {
        self.staged.fetch_sub(bytes, Ordering::Relaxed);
    }
}

/// The blocks of one upload, written as its parts go out.
#[derive(Debug)]
pub(super) struct StagedUpload {
    staging: Arc<Staging>,
    /// Sends the parts to the task that writes the blocks, until the upload stops staging.
    parts: Option<std::sync::mpsc::Sender<PutPayload>>,
    writer: Option<JoinHandle<io::Result<Vec<WrittenBlock>>>>,
    /// The bytes of the parts sent that the writer has not written yet.
    waiting: Arc<AtomicU64>,
    /// The bytes the parts held, staged or not.
    len: u64,
    /// The bytes taken of the staging bound.
    taken: u64,
}

impl StagedUpload {
    /// Starts staging an upload.
    pub(super) fn start(staging: &Arc<Staging>) -> Self {
        let (parts, received) = std::sync::mpsc::channel::<PutPayload>();
        let dir = staging.dir.clone();
        let waiting = Arc::new(AtomicU64::new(0));
        let written = Arc::clone(&waiting);
        // The parts are the upload's: those the writer frees last count toward its query.
        let writer = tokio::task::spawn_blocking(lakeserve_memory::inheriting(move || {
            write_blocks(&dir, &received, &written)
        }));
        Self {
            staging: Arc::clone(staging),
            parts: Some(parts),
            writer: Some(writer),
            waiting,
            len: 0,
            taken: 0,
        }
    }

    /// Stages the next part, unless the staging bound is spent or the disk is too far behind,
    /// in which case the upload is not written through.
    pub(super) fn append(&mut self, part: &PutPayload) {
        let len = part.content_length() as u64;
        self.len += len;
        if self.parts.is_none() {
            return;
        }
        if self.waiting.fetch_add(len, Ordering::Relaxed) + len > MAX_WAITING.max(len) {
            self.abandon();
            return;
        }
        if !self.staging.take(len) {
            self.abandon();
            return;
        }
        self.taken += len;
        let sent = self
            .parts
            .as_ref()
            .is_some_and(|parts| parts.send(part.clone()).is_ok());
        if !sent {
            self.abandon();
        }
    }

    /// Stops staging: the upload is not written through, and its blocks are deleted.
    pub(super) fn abandon(&mut self) {
        self.parts = None;
        self.writer = None;
    }

    /// The upload's blocks, once every part is written, if all were.
    async fn finish(mut self) -> Option<StagedBlocks> {
        // The writer ends once it has written the parts sent before.
        self.parts.take()?;
        let blocks = match self.writer.take()?.await {
            Ok(Ok(blocks)) => blocks,
            Ok(Err(e)) => {
                log::debug!("cannot stage an upload for the block cache: {e}");
                return None;
            }
            Err(_) => return None,
        };
        Some(StagedBlocks {
            blocks,
            len: self.len,
            staging: Arc::clone(&self.staging),
            taken: std::mem::take(&mut self.taken),
        })
    }
}

impl Drop for StagedUpload {
    fn drop(&mut self) {
        self.abandon();
        self.staging.give_back(self.taken);
    }
}

/// Writes the parts that `received` gives as the files of the blocks they hold, in `dir`, until
/// the upload stops sending.
fn write_blocks(
    dir: &FsPath,
    received: &std::sync::mpsc::Receiver<PutPayload>,
    waiting: &AtomicU64,
) -> io::Result<Vec<WrittenBlock>> {
    let (mut blocks, mut current) = (Vec::new(), None::<BlockWriter>);
    while let Ok(part) = received.recv() {
        let len = part.content_length() as u64;
        for chunk in &part {
            let mut rest = &chunk[..];
            while !rest.is_empty() {
                let block = match &mut current {
                    Some(block) => block,
                    None => current.insert(BlockWriter::create(dir)?),
                };
                let take = rest.len().min((BLOCK_SIZE - block.size()) as usize);
                block.append(&rest[..take])?;
                rest = &rest[take..];
                if block.size() == BLOCK_SIZE
                    && let Some(full) = current.take()
                {
                    blocks.push(full.finish()?);
                }
            }
        }
        waiting.fetch_sub(len, Ordering::Relaxed);
    }
    if let Some(last) = current {
        blocks.push(last.finish()?);
    }
    Ok(blocks)
}

/// The blocks of a completed upload, deleted with the value unless adopted.
struct StagedBlocks {
    blocks: Vec<WrittenBlock>,
    len: u64,
    staging: Arc<Staging>,
    taken: u64,
}

impl Drop for StagedBlocks {
    fn drop(&mut self) {
        self.staging.give_back(self.taken);
    }
}

impl BlockCacheObjectStore {
    /// Files the blocks of the object that this process uploaded to `location` from `upload`,
    /// in the background: the object as the store has it now, which a read learns the same
    /// way, so that its blocks carry the size and entity tag that later fetches ask for.
    ///
    /// The object must be the one the upload made, of `e_tag`, the entity tag that the store
    /// gave the upload, and no write to the location may have followed.
    pub(super) fn write_through(
        &self,
        location: &Path,
        upload: StagedUpload,
        e_tag: Option<String>,
    ) {
        let (Some(files), Some(staging), Some(e_tag)) =
            (self.cache.files.clone(), self.cache.staging.clone(), e_tag)
        else {
            return;
        };
        let store = self.clone();
        let location = location.clone();
        let token = staging.begin(&self.location_key(&location));
        self.cache.runtime.spawn(async move {
            let started = Instant::now();
            let key = store.location_key(&location);
            let Some(staged) = upload.finish().await else {
                staging.end(&key, token, || ());
                return;
            };
            let meta = match store.inner.head(&location).await {
                Ok(meta) if meta.size == staged.len && meta.e_tag.as_ref() == Some(&e_tag) => meta,
                Ok(meta) => {
                    log::debug!(
                        "not writing {location} through: the store has {} bytes ({:?}), the \
                         upload {} ({e_tag})",
                        meta.size,
                        meta.e_tag,
                        staged.len
                    );
                    staging.end(&key, token, || ());
                    return;
                }
                Err(e) => {
                    log::debug!("not writing {location} through: {e}");
                    staging.end(&key, token, || ());
                    return;
                }
            };
            let size = meta.size;
            let filed = {
                let location = location.clone();
                tokio::task::spawn_blocking(move || {
                    store.adopt_blocks(&files, &staging, token, &location, &meta, staged)
                })
                .await
                .unwrap_or_default()
            };
            log::debug!(
                "wrote {filed} of {size} bytes of {location} through in {:?}",
                started.elapsed()
            );
        });
    }
}

impl BlockCacheObjectStore {
    /// Files the staged blocks of the object `meta` under `location` in place, but those that
    /// the cache holds or fetches; returns the bytes filed. Blocking.
    fn adopt_blocks(
        &self,
        files: &Arc<BlockFiles>,
        staging: &Staging,
        token: u64,
        location: &Path,
        meta: &ObjectMeta,
        mut staged: StagedBlocks,
    ) -> u64 {
        let key = self.location_key(location);
        // A write that followed the upload makes the cache forget the location, which the
        // upload must not undo.
        let Some(object) = staging.end(&key, token, || self.cache.observe(&key, meta)) else {
            log::debug!("not writing {location} through: it was written again");
            return 0;
        };
        if !object.is_version_of(meta) {
            return 0;
        }
        keep_meta(files, &object);
        let mut filed = 0;
        for (n, block) in (0u64..).zip(std::mem::take(&mut staged.blocks)) {
            let expected = (meta.size - n * BLOCK_SIZE).min(BLOCK_SIZE);
            if u64::from(block.size) != expected {
                log::debug!("not writing {location} through: its blocks do not match the store");
                return filed;
            }
            let id = Unit::Block.key(&object.key, n);
            if lock(&self.cache.fetching).contains_key(&id) {
                continue;
            }
            let size = u64::from(block.size);
            if files.adopt(id, block) {
                filed += size;
            }
        }
        filed
    }
}
