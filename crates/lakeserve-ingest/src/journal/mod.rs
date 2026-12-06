//! One table's journal: a directory of segment files, each a run of checksummed frames.
//!
//! A segment is named after the sequence of its first frame, and sequences are consecutive
//! across the segments of a journal. A segment is synced before the next one is created, so
//! only the last segment can end in a torn write. Calls block on the disk: the table's writer
//! runs them on a blocking thread.

mod frame;
#[cfg(test)]
mod tests;

use std::collections::BTreeMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

pub use frame::HEADER_LEN;
use frame::{Decoded, FrameHeader, KIND_ARROW_IPC};
use thiserror::Error;

use crate::fs::{AppendFile, FileSystem};

const SEGMENT_SUFFIX: &str = ".seg";
/// A commit group is handed to the file in writes of about this size.
const WRITE_BYTES: usize = 1 << 20;

#[derive(Debug, Error)]
pub enum JournalError {
    #[error("cannot {action} {}: {source}", path.display())]
    Io {
        action: &'static str,
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    /// Damage that a torn write does not explain. Starting anyway would drop acknowledged rows.
    #[error(
        "journal segment {} is damaged at byte {offset}: {reason}. No file was changed. Restore the \
         segment, or discard the table's journal and send its unpublished rows again",
        path.display()
    )]
    Corrupt {
        path: PathBuf,
        offset: u64,
        reason: String,
    },
    #[error(
        "journal segment {} holds {what} at byte {offset}, which this version cannot read. Use a \
         version that can, and leave the journal as it is",
        path.display()
    )]
    Unsupported {
        path: PathBuf,
        offset: u64,
        what: String,
    },
    /// The table lost commits that the journal already trimmed: it was replaced or rolled back.
    #[error(
        "the journal in {} starts at sequence {first}, but the table's committed sequence is \
         {committed}: the table was replaced or rolled back after its journal was trimmed. \
         Discard the table's journal to ingest into the table as it is now",
        dir.display()
    )]
    Behind {
        dir: PathBuf,
        first: u64,
        committed: u64,
    },
    #[error("the journal failed and is not repaired yet: {0}")]
    Poisoned(String),
}

fn io_error(action: &'static str, path: &Path) -> impl FnOnce(io::Error) -> JournalError {
    move |source| JournalError::Io {
        action,
        path: path.to_path_buf(),
        source,
    }
}

/// Where a frame is in the journal.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct FrameRef {
    pub(crate) sequence: u64,
    pub(crate) rows: u32,
    /// The segment, by the sequence of its first frame.
    pub(crate) segment: u64,
    pub(crate) offset: u64,
    pub(crate) payload_len: u32,
}

impl FrameRef {
    /// The bytes the frame takes in its segment.
    pub(crate) fn stored_bytes(&self) -> u64 {
        HEADER_LEN as u64 + u64::from(self.payload_len)
    }
}

/// What opening a journal found.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Recovery {
    /// The frames above the committed sequence, in order.
    pub(crate) frames: Vec<FrameRef>,
    /// Bytes of torn tail cut from the last segment.
    pub(crate) truncated_bytes: u64,
    /// Whole frames within that tail. No sync covered them, so none was acknowledged in
    /// [`SyncMode::Group`](crate::SyncMode::Group).
    pub(crate) discarded_frames: u64,
    /// Segments deleted because every frame in them was committed.
    pub(crate) deleted_segments: u64,
}

/// What the journal did since the counters were last taken.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Counters {
    pub(crate) segments_created: u64,
    pub(crate) segments_deleted: u64,
    pub(crate) syncs: u64,
    pub(crate) bytes_written: u64,
}

#[derive(Clone, Copy, Debug)]
struct Checkpoint {
    segment: Option<u64>,
    len: u64,
    next_sequence: u64,
}

pub(crate) struct Journal {
    fs: Arc<dyn FileSystem>,
    dir: PathBuf,
    segment_bytes: u64,
    /// The length of every segment, by the sequence of its first frame. The last one is open.
    segments: BTreeMap<u64, u64>,
    active: Option<Box<dyn AppendFile>>,
    next_sequence: u64,
    /// The highest sequence that a completed sync covers.
    synced_through: u64,
    dirty: bool,
    /// The end of the last group that was written whole: where a repair cuts the journal.
    checkpoint: Checkpoint,
    poisoned: Option<String>,
    scratch: Vec<u8>,
    counters: Counters,
}

pub(crate) fn segment_path(dir: &Path, first_sequence: u64) -> PathBuf {
    dir.join(format!("{first_sequence:020}{SEGMENT_SUFFIX}"))
}

fn segment_id(name: &str) -> Option<u64> {
    let digits = name.strip_suffix(SEGMENT_SUFFIX)?;
    (digits.len() == 20 && digits.bytes().all(|b| b.is_ascii_digit()))
        .then(|| digits.parse().ok())
        .flatten()
}

fn list_segments(fs: &dyn FileSystem, dir: &Path) -> Result<Vec<u64>, JournalError> {
    let mut ids: Vec<u64> = fs
        .read_dir(dir)
        .map_err(io_error("list", dir))?
        .iter()
        .filter(|entry| !entry.is_dir)
        .filter_map(|entry| segment_id(&entry.name))
        .collect();
    ids.sort_unstable();
    Ok(ids)
}

impl Journal {
    /// Opens the journal in `dir`, creating it when missing, for a table whose committed
    /// sequence is `committed` (0 when it has none).
    ///
    /// Segments wholly at or below `committed` are deleted unread. The rest are checked frame
    /// by frame. Damage in a segment before the last, or damage in the last segment followed by
    /// a frame that records a sync of the damaged sequence, fails without changing a file. Any
    /// other damage in the last segment is a torn write: the segment is cut there. When no
    /// frame above `committed` is left the journal restarts at `committed + 1`.
    pub(crate) fn open(
        fs: Arc<dyn FileSystem>,
        dir: PathBuf,
        segment_bytes: u64,
        committed: u64,
    ) -> Result<(Self, Recovery), JournalError> {
        fs.create_dir_all(&dir)
            .map_err(io_error("create the directory", &dir))?;
        let mut recovery = Recovery::default();
        let mut counters = Counters::default();
        let mut ids = list_segments(fs.as_ref(), &dir)?;
        let floor = committed.saturating_add(1);
        while ids.len() >= 2 && ids[1] <= floor {
            remove_segment(fs.as_ref(), &dir, ids.remove(0))?;
            recovery.deleted_segments += 1;
            counters.segments_deleted += 1;
        }
        if let Some(&first) = ids.first()
            && first > floor
        {
            return Err(JournalError::Behind {
                dir,
                first,
                committed,
            });
        }

        let mut segments = BTreeMap::new();
        let mut next = ids.first().copied().unwrap_or(floor);
        for (i, &id) in ids.iter().enumerate() {
            let last = i + 1 == ids.len();
            let path = segment_path(&dir, id);
            if id != next {
                return Err(JournalError::Corrupt {
                    path,
                    offset: 0,
                    reason: format!(
                        "the segment before it ends at sequence {}: a segment is missing",
                        next.saturating_sub(1)
                    ),
                });
            }
            let data = fs.read(&path).map_err(io_error("read", &path))?;
            let mut offset = 0;
            while offset < data.len() {
                let reason = match frame::decode(&data[offset..]) {
                    Decoded::Frame { header, .. } if header.sequence == next => {
                        if header.sequence > committed {
                            recovery.frames.push(FrameRef {
                                sequence: header.sequence,
                                rows: header.rows,
                                segment: id,
                                offset: offset as u64,
                                payload_len: header.payload_len,
                            });
                        }
                        next = next.saturating_add(1);
                        offset += header.frame_len();
                        continue;
                    }
                    Decoded::Frame { .. } => "frame out of sequence",
                    Decoded::Damaged(reason) => reason,
                    Decoded::Unsupported(what) => {
                        return Err(JournalError::Unsupported {
                            path,
                            offset: offset as u64,
                            what,
                        });
                    }
                };
                let corrupt = |reason: String| JournalError::Corrupt {
                    path: path.clone(),
                    offset: offset as u64,
                    reason,
                };
                if !last {
                    return Err(corrupt(format!(
                        "{reason}, in a segment that was synced before the next one was created"
                    )));
                }
                let later = frame::find_frames(&data[offset + 1..]);
                if let Some(proof) = later
                    .iter()
                    .find(|h| h.sequence >= next && h.synced_through >= next)
                {
                    return Err(corrupt(format!(
                        "{reason}, and frame {} after it was written when sequence {next} was \
                         already synced",
                        proof.sequence
                    )));
                }
                fs.truncate(&path, offset as u64)
                    .map_err(io_error("truncate", &path))?;
                recovery.truncated_bytes = (data.len() - offset) as u64;
                recovery.discarded_frames = later.len() as u64;
                break;
            }
            segments.insert(id, offset as u64);
        }
        if !segments.is_empty() {
            // A segment may have been created just before a crash, its name never synced: no
            // frame in it is acknowledged before the directory holds the name durably.
            fs.sync_dir(&dir)
                .map_err(io_error("sync the directory", &dir))?;
        }

        let mut journal = Self {
            fs,
            dir,
            segment_bytes,
            segments,
            active: None,
            next_sequence: next,
            synced_through: next.saturating_sub(1),
            dirty: false,
            checkpoint: Checkpoint {
                segment: None,
                len: 0,
                next_sequence: next,
            },
            poisoned: None,
            scratch: Vec::new(),
            counters,
        };
        let stale = next <= committed;
        match journal
            .segments
            .last_key_value()
            .map(|(&id, &len)| (id, len))
        {
            Some((id, len)) if !stale => {
                let path = segment_path(&journal.dir, id);
                let mut file = journal
                    .fs
                    .open_append(&path, false)
                    .map_err(io_error("open", &path))?;
                if len > 0 {
                    // The tail may have reached the file without a sync: nothing above it is
                    // acknowledged before it is durable.
                    file.sync().map_err(io_error("sync", &path))?;
                    journal.counters.syncs += 1;
                }
                journal.active = Some(file);
            }
            _ => {
                // Every frame left is committed, and the committed sequence may be ahead of
                // them (a journal that lost its unsynced tail, or was restored from a copy).
                for id in std::mem::take(&mut journal.segments).into_keys() {
                    remove_segment(journal.fs.as_ref(), &journal.dir, id)?;
                    journal.counters.segments_deleted += 1;
                    recovery.deleted_segments += 1;
                }
                recovery.frames.clear();
                journal.next_sequence = floor;
                journal.synced_through = committed;
            }
        }
        journal.checkpoint = journal.position();
        Ok((journal, recovery))
    }

    fn position(&self) -> Checkpoint {
        let (segment, len) = match self.segments.last_key_value() {
            Some((&id, &len)) => (Some(id), len),
            None => (None, 0),
        };
        Checkpoint {
            segment,
            len,
            next_sequence: self.next_sequence,
        }
    }

    /// Writes one frame per payload, each with its row count, as one commit group, and syncs
    /// them when `sync` is set. On an error the journal is poisoned until [`Journal::repair`]
    /// cuts the group off: none of its frames may be acknowledged.
    pub(crate) fn write_group(
        &mut self,
        frames: &[(&[u8], u32)],
        sync: bool,
    ) -> Result<Vec<FrameRef>, JournalError> {
        if let Some(reason) = &self.poisoned {
            return Err(JournalError::Poisoned(reason.clone()));
        }
        let written = self.write_frames(frames).and_then(|refs| {
            if sync {
                self.sync_active()?;
            }
            Ok(refs)
        });
        match written {
            Ok(refs) => {
                self.checkpoint = self.position();
                Ok(refs)
            }
            Err(error) => {
                self.poisoned = Some(error.to_string());
                Err(error)
            }
        }
    }

    fn write_frames(&mut self, frames: &[(&[u8], u32)]) -> Result<Vec<FrameRef>, JournalError> {
        let mut refs = Vec::with_capacity(frames.len());
        self.scratch.clear();
        for &(payload, rows) in frames {
            let frame_len = (HEADER_LEN + payload.len()) as u64;
            let open = self
                .segments
                .last_key_value()
                .filter(|_| self.active.is_some())
                .map(|(&id, &len)| (id, len))
                .filter(|&(_, len)| len == 0 || len + frame_len <= self.segment_bytes);
            let (segment, offset) = match open {
                Some(position) => position,
                None => {
                    self.flush()?;
                    self.rotate()?;
                    (self.next_sequence, 0)
                }
            };
            let header = FrameHeader {
                kind: KIND_ARROW_IPC,
                payload_len: payload.len() as u32,
                rows,
                sequence: self.next_sequence,
                synced_through: self.synced_through,
            };
            self.scratch
                .extend_from_slice(&frame::encode_header(&header, payload));
            self.scratch.extend_from_slice(payload);
            self.segments.insert(segment, offset + frame_len);
            refs.push(FrameRef {
                sequence: header.sequence,
                rows,
                segment,
                offset,
                payload_len: header.payload_len,
            });
            self.next_sequence += 1;
            if self.scratch.len() >= WRITE_BYTES {
                self.flush()?;
            }
        }
        self.flush()?;
        Ok(refs)
    }

    fn active_path(&self) -> PathBuf {
        let id = self.segments.last_key_value().map_or(0, |(&id, _)| id);
        segment_path(&self.dir, id)
    }

    fn flush(&mut self) -> Result<(), JournalError> {
        if self.scratch.is_empty() {
            return Ok(());
        }
        let path = self.active_path();
        let Some(file) = self.active.as_mut() else {
            return Err(JournalError::Poisoned("no open segment".to_string()));
        };
        self.dirty = true;
        file.write_all(&self.scratch)
            .map_err(io_error("write", &path))?;
        self.counters.bytes_written += self.scratch.len() as u64;
        self.scratch.clear();
        Ok(())
    }

    /// Syncs the open segment, which only frames below `next_sequence` have reached.
    fn sync_active(&mut self) -> Result<(), JournalError> {
        let path = self.active_path();
        if let Some(file) = self.active.as_mut() {
            file.sync().map_err(io_error("sync", &path))?;
            self.counters.syncs += 1;
        }
        self.dirty = false;
        self.synced_through = self.next_sequence.saturating_sub(1);
        Ok(())
    }

    /// Closes the open segment, synced in every sync mode so that only the last segment can
    /// hold a torn write, and creates the next one.
    fn rotate(&mut self) -> Result<(), JournalError> {
        if self.active.is_some() && self.dirty {
            self.sync_active()?;
        }
        self.active = None;
        let path = segment_path(&self.dir, self.next_sequence);
        let file = self
            .fs
            .open_append(&path, true)
            .map_err(io_error("create", &path))?;
        self.fs
            .sync_dir(&self.dir)
            .map_err(io_error("sync the directory", &self.dir))?;
        self.segments.insert(self.next_sequence, 0);
        self.active = Some(file);
        self.counters.segments_created += 1;
        Ok(())
    }

    /// Syncs what was written since the last sync.
    pub(crate) fn sync(&mut self) -> Result<(), JournalError> {
        if let Some(reason) = &self.poisoned {
            return Err(JournalError::Poisoned(reason.clone()));
        }
        if !self.dirty {
            return Ok(());
        }
        self.sync_active().inspect_err(|error| {
            self.poisoned = Some(error.to_string());
        })
    }

    /// Brings a poisoned journal back to the end of its last whole group: deletes the segments
    /// the failed group created, cuts the segment it wrote to, and syncs. The frames of the
    /// failed group were never acknowledged, and their sequences are used again.
    pub(crate) fn repair(&mut self) -> Result<(), JournalError> {
        if self.poisoned.is_none() {
            return Ok(());
        }
        self.active = None;
        self.scratch.clear();
        let checkpoint = self.checkpoint;
        let mut created: Vec<u64> = list_segments(self.fs.as_ref(), &self.dir)?
            .into_iter()
            .filter(|&id| checkpoint.segment.is_none_or(|kept| id > kept))
            .collect();
        // Newest first: a crash part-way leaves no gap between segments.
        created.reverse();
        for id in created {
            remove_segment(self.fs.as_ref(), &self.dir, id)?;
            self.segments.remove(&id);
        }
        self.segments
            .retain(|&id, _| checkpoint.segment.is_some_and(|kept| id <= kept));
        if let Some(id) = checkpoint.segment {
            let path = segment_path(&self.dir, id);
            self.fs
                .truncate(&path, checkpoint.len)
                .map_err(io_error("truncate", &path))?;
            self.counters.syncs += 1;
            self.active = Some(
                self.fs
                    .open_append(&path, false)
                    .map_err(io_error("open", &path))?,
            );
            self.segments.insert(id, checkpoint.len);
        }
        self.next_sequence = checkpoint.next_sequence;
        self.synced_through = checkpoint.next_sequence.saturating_sub(1);
        self.dirty = false;
        self.poisoned = None;
        Ok(())
    }

    /// Whether [`Journal::trim`] would delete a segment.
    pub(crate) fn has_trimmable(&self, committed: u64) -> bool {
        self.poisoned.is_none()
            && self
                .segments
                .keys()
                .nth(1)
                .is_some_and(|&second| second <= committed.saturating_add(1))
    }

    /// Deletes the segments whose frames are all at or below `committed`, oldest first, each
    /// removal synced before the next: a crash leaves no gap between the segments that remain.
    /// The open segment stays. Returns how many were deleted.
    pub(crate) fn trim(&mut self, committed: u64) -> Result<u64, JournalError> {
        let mut deleted = 0;
        while self.has_trimmable(committed) {
            let Some((&id, _)) = self.segments.first_key_value() else {
                break;
            };
            remove_segment(self.fs.as_ref(), &self.dir, id)?;
            self.segments.remove(&id);
            self.counters.segments_deleted += 1;
            deleted += 1;
        }
        Ok(deleted)
    }

    /// The sequence the next frame gets.
    pub(crate) fn next_sequence(&self) -> u64 {
        self.next_sequence
    }

    pub(crate) fn synced_through(&self) -> u64 {
        self.synced_through
    }

    /// Whether frames were written that no sync covers yet.
    pub(crate) fn is_dirty(&self) -> bool {
        self.dirty
    }

    pub(crate) fn is_poisoned(&self) -> bool {
        self.poisoned.is_some()
    }

    /// The bytes of all segments.
    pub(crate) fn bytes(&self) -> u64 {
        self.segments.values().sum()
    }

    pub(crate) fn segment_count(&self) -> u64 {
        self.segments.len() as u64
    }

    pub(crate) fn take_counters(&mut self) -> Counters {
        std::mem::take(&mut self.counters)
    }
}

fn remove_segment(fs: &dyn FileSystem, dir: &Path, id: u64) -> Result<(), JournalError> {
    let path = segment_path(dir, id);
    match fs.remove_file(&path) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(io_error("remove", &path)(error)),
    }
    fs.sync_dir(dir)
        .map_err(io_error("sync the directory", dir))
}

/// Reads the payload of a frame back from its segment, checked as when the journal opened.
pub(crate) fn read_payload(
    fs: &dyn FileSystem,
    dir: &Path,
    frame: &FrameRef,
) -> Result<Vec<u8>, JournalError> {
    let path = segment_path(dir, frame.segment);
    let mut data = fs
        .read_at(&path, frame.offset, frame.stored_bytes() as usize)
        .map_err(io_error("read", &path))?;
    match frame::decode(&data) {
        Decoded::Frame { header, .. }
            if header.sequence == frame.sequence && header.payload_len == frame.payload_len =>
        {
            data.drain(..HEADER_LEN);
            Ok(data)
        }
        Decoded::Frame { .. } => Err(JournalError::Corrupt {
            path,
            offset: frame.offset,
            reason: format!("the frame is not sequence {}", frame.sequence),
        }),
        Decoded::Damaged(reason) => Err(JournalError::Corrupt {
            path,
            offset: frame.offset,
            reason: format!("{reason}, in a frame that was whole when the journal opened"),
        }),
        Decoded::Unsupported(what) => Err(JournalError::Unsupported {
            path,
            offset: frame.offset,
            what,
        }),
    }
}
