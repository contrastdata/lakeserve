//! One table's durable journal: a directory of segment files (`<first_seq:020>.seg`), each a
//! sequence of CRC-32 checksummed frames written and synced in commit groups directly on `std::fs`.
//!
//! Frame layout (little-endian, 36-byte header + payload):
//! - `0..4`: magic `LSJ1`
//! - `4..6`: format version (`1`)
//! - `6`: payload kind (`1` = Arrow IPC stream)
//! - `7`: reserved (`0`)
//! - `8..12`: payload length (`u32`)
//! - `12..16`: row count (`u32`)
//! - `16..24`: frame sequence (`u64`)
//! - `24..32`: highest sequence covered by a completed sync when written (`u64`)
//! - `32..36`: CRC-32 of bytes `0..32` and the payload

use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use thiserror::Error;

const MAGIC: [u8; 4] = *b"LSJ1";
const VERSION: u16 = 1;
const KIND_ARROW_IPC: u8 = 1;
const SEGMENT_SUFFIX: &str = ".seg";
const WRITE_BYTES: usize = 1 << 20;

/// The bytes of a frame header.
pub const HEADER_LEN: usize = 36;
const CHECKED: usize = HEADER_LEN - 4;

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
        "journal segment {} is damaged at byte {offset}: {reason}. No file was changed. Restore \
         the segment, or discard the table's journal and send its unpublished rows again",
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

/// Makes the contents of `file` durable (`fsync` on Apple platforms rather than `F_FULLFSYNC`,
/// matching SQLite/PostgreSQL and `lakeserve-object-store`).
fn sync_file(file: &File) -> io::Result<()> {
    #[cfg(target_vendor = "apple")]
    {
        use std::os::fd::AsRawFd;
        // SAFETY: `fsync` only reads the descriptor kept open by `file`.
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

/// Makes directory entries in `dir` durable.
pub(crate) fn sync_dir(dir: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        sync_file(&File::open(dir)?)
    }
    #[cfg(not(unix))]
    {
        let _ = dir;
        Ok(())
    }
}

/// Creates `dir` and missing ancestors, syncing each newly created parent directory.
pub(crate) fn create_dir_all_synced(dir: &Path) -> io::Result<()> {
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
    for created in missing.into_iter().rev() {
        if let Some(parent) = created.parent().filter(|p| !p.as_os_str().is_empty()) {
            sync_dir(parent)?;
        }
    }
    Ok(())
}

/// Acquires an exclusive lock on `path`, held until the returned `File` drops.
pub(crate) fn lock_file(path: &Path) -> io::Result<File> {
    let file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(path)?;
    match file.try_lock() {
        Ok(()) => Ok(file),
        Err(std::fs::TryLockError::WouldBlock) => Err(io::Error::new(
            io::ErrorKind::ResourceBusy,
            "another process holds the lock",
        )),
        Err(std::fs::TryLockError::Error(e)) => Err(e),
    }
}

fn truncate_and_sync(path: &Path, len: u64) -> io::Result<()> {
    let file = OpenOptions::new().write(true).open(path)?;
    file.set_len(len)?;
    sync_file(&file)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct FrameHeader {
    kind: u8,
    payload_len: u32,
    rows: u32,
    sequence: u64,
    synced_through: u64,
}

impl FrameHeader {
    fn frame_len(&self) -> usize {
        HEADER_LEN + self.payload_len as usize
    }
}

fn checksum(header: &[u8], payload: &[u8]) -> u32 {
    let mut crc = crc32fast::Hasher::new();
    crc.update(header);
    crc.update(payload);
    crc.finalize()
}

fn encode_header(header: &FrameHeader, payload: &[u8]) -> [u8; HEADER_LEN] {
    let mut bytes = [0u8; HEADER_LEN];
    bytes[..4].copy_from_slice(&MAGIC);
    bytes[4..6].copy_from_slice(&VERSION.to_le_bytes());
    bytes[6] = header.kind;
    bytes[8..12].copy_from_slice(&header.payload_len.to_le_bytes());
    bytes[12..16].copy_from_slice(&header.rows.to_le_bytes());
    bytes[16..24].copy_from_slice(&header.sequence.to_le_bytes());
    bytes[24..32].copy_from_slice(&header.synced_through.to_le_bytes());
    let crc = checksum(&bytes[..CHECKED], payload);
    bytes[CHECKED..].copy_from_slice(&crc.to_le_bytes());
    bytes
}

enum Decoded {
    Frame(FrameHeader),
    Damaged(&'static str),
    Unsupported(String),
}

fn decode_frame(bytes: &[u8]) -> Decoded {
    let Some((header, rest)) = bytes.split_first_chunk::<HEADER_LEN>() else {
        return Decoded::Damaged("incomplete frame header");
    };
    if header[..4] != MAGIC {
        return Decoded::Damaged("no frame magic");
    }
    let payload_len = u32::from_le_bytes([header[8], header[9], header[10], header[11]]);
    let Some(payload) = rest.get(..payload_len as usize) else {
        return Decoded::Damaged("incomplete frame payload");
    };
    let crc = u32::from_le_bytes([header[32], header[33], header[34], header[35]]);
    if checksum(&header[..CHECKED], payload) != crc {
        return Decoded::Damaged("frame checksum mismatch");
    }
    let version = u16::from_le_bytes([header[4], header[5]]);
    if version != VERSION {
        return Decoded::Unsupported(format!("frame format version {version}"));
    }
    if header[6] != KIND_ARROW_IPC || header[7] != 0 {
        return Decoded::Unsupported(format!("frame kind {} with flags {}", header[6], header[7]));
    }
    let u64_at = |at: usize| {
        let mut value = [0u8; 8];
        value.copy_from_slice(&header[at..at + 8]);
        u64::from_le_bytes(value)
    };
    Decoded::Frame(FrameHeader {
        kind: header[6],
        payload_len,
        rows: u32::from_le_bytes([header[12], header[13], header[14], header[15]]),
        sequence: u64_at(16),
        synced_through: u64_at(24),
    })
}

/// Scans `bytes` for intact frames after a damaged position so recovery can distinguish a torn
/// unsynced tail from mid-file corruption of an already-synced frame.
fn find_frames(bytes: &[u8]) -> Vec<FrameHeader> {
    let mut found = Vec::new();
    let mut at = 0;
    while let Some(pos) = bytes[at..].windows(MAGIC.len()).position(|w| w == MAGIC) {
        let start = at + pos;
        match decode_frame(&bytes[start..]) {
            Decoded::Frame(header) => {
                found.push(header);
                at = start + header.frame_len();
            }
            Decoded::Damaged(_) | Decoded::Unsupported(_) => at = start + 1,
        }
    }
    found
}

/// Where a frame lives in the journal.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct FrameRef {
    pub(crate) sequence: u64,
    pub(crate) rows: u32,
    pub(crate) segment: u64,
    pub(crate) offset: u64,
    pub(crate) payload_len: u32,
}

impl FrameRef {
    pub(crate) fn stored_bytes(&self) -> u64 {
        HEADER_LEN as u64 + u64::from(self.payload_len)
    }
}

/// What opening a journal found.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Recovery {
    pub(crate) frames: Vec<FrameRef>,
    pub(crate) truncated_bytes: u64,
    pub(crate) discarded_frames: u64,
    pub(crate) deleted_segments: u64,
}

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
    dir: PathBuf,
    segment_bytes: u64,
    segments: BTreeMap<u64, u64>,
    active: Option<File>,
    next_sequence: u64,
    synced_through: u64,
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

fn list_segments(dir: &Path) -> Result<Vec<u64>, JournalError> {
    let mut ids = Vec::new();
    for entry in std::fs::read_dir(dir).map_err(io_error("list", dir))? {
        let entry = entry.map_err(io_error("list", dir))?;
        let meta = entry.metadata().map_err(io_error("stat", &entry.path()))?;
        if meta.is_dir() {
            continue;
        }
        if let Ok(name) = entry.file_name().into_string()
            && let Some(id) = segment_id(&name)
        {
            ids.push(id);
        }
    }
    ids.sort_unstable();
    Ok(ids)
}

impl Journal {
    /// Opens or creates the journal in `dir` for a table whose committed sequence is `committed`.
    pub(crate) fn open(
        dir: PathBuf,
        segment_bytes: u64,
        committed: u64,
    ) -> Result<(Self, Recovery), JournalError> {
        create_dir_all_synced(&dir).map_err(io_error("create the directory", &dir))?;
        let mut recovery = Recovery::default();
        let mut counters = Counters::default();
        let mut ids = list_segments(&dir)?;
        let floor = committed.saturating_add(1);
        while ids.len() >= 2 && ids[1] <= floor {
            remove_segment(&dir, ids.remove(0))?;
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
            let data = std::fs::read(&path).map_err(io_error("read", &path))?;
            let mut offset = 0;
            while offset < data.len() {
                let reason = match decode_frame(&data[offset..]) {
                    Decoded::Frame(header) if header.sequence == next => {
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
                    Decoded::Frame(_) => "frame out of sequence",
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
                let later = find_frames(&data[offset + 1..]);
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
                truncate_and_sync(&path, offset as u64).map_err(io_error("truncate", &path))?;
                recovery.truncated_bytes = (data.len() - offset) as u64;
                recovery.discarded_frames = later.len() as u64;
                break;
            }
            segments.insert(id, offset as u64);
        }
        if !segments.is_empty() {
            sync_dir(&dir).map_err(io_error("sync the directory", &dir))?;
        }

        let mut journal = Self {
            dir,
            segment_bytes,
            segments,
            active: None,
            next_sequence: next,
            synced_through: next.saturating_sub(1),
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
                let file = OpenOptions::new()
                    .append(true)
                    .open(&path)
                    .map_err(io_error("open", &path))?;
                if len > 0 {
                    sync_file(&file).map_err(io_error("sync", &path))?;
                    journal.counters.syncs += 1;
                }
                journal.active = Some(file);
            }
            _ => {
                for id in std::mem::take(&mut journal.segments).into_keys() {
                    remove_segment(&journal.dir, id)?;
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

    /// Writes `frames` as one commit group and syncs them before returning. On error the journal
    /// is poisoned until [`Journal::repair`] truncates back to the last checkpoint.
    pub(crate) fn write_group(
        &mut self,
        frames: &[(&[u8], u32)],
    ) -> Result<Vec<FrameRef>, JournalError> {
        if let Some(reason) = &self.poisoned {
            return Err(JournalError::Poisoned(reason.clone()));
        }
        let written = self.write_frames(frames).and_then(|refs| {
            self.sync_active()?;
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
                .extend_from_slice(&encode_header(&header, payload));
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
        file.write_all(&self.scratch)
            .map_err(io_error("write", &path))?;
        self.counters.bytes_written += self.scratch.len() as u64;
        self.scratch.clear();
        Ok(())
    }

    fn sync_active(&mut self) -> Result<(), JournalError> {
        let path = self.active_path();
        if let Some(file) = self.active.as_mut() {
            sync_file(file).map_err(io_error("sync", &path))?;
            self.counters.syncs += 1;
        }
        self.synced_through = self.next_sequence.saturating_sub(1);
        Ok(())
    }

    fn rotate(&mut self) -> Result<(), JournalError> {
        if self.active.is_some() {
            self.sync_active()?;
        }
        self.active = None;
        let path = segment_path(&self.dir, self.next_sequence);
        let file = OpenOptions::new()
            .append(true)
            .create_new(true)
            .open(&path)
            .map_err(io_error("create", &path))?;
        sync_dir(&self.dir).map_err(io_error("sync the directory", &self.dir))?;
        self.segments.insert(self.next_sequence, 0);
        self.active = Some(file);
        self.counters.segments_created += 1;
        Ok(())
    }

    /// Truncates back to the end of the last completed commit group after a write/sync failure.
    pub(crate) fn repair(&mut self) -> Result<(), JournalError> {
        if self.poisoned.is_none() {
            return Ok(());
        }
        self.active = None;
        self.scratch.clear();
        let checkpoint = self.checkpoint;
        let mut created: Vec<u64> = list_segments(&self.dir)?
            .into_iter()
            .filter(|&id| checkpoint.segment.is_none_or(|kept| id > kept))
            .collect();
        created.reverse();
        for id in created {
            remove_segment(&self.dir, id)?;
            self.segments.remove(&id);
        }
        self.segments
            .retain(|&id, _| checkpoint.segment.is_some_and(|kept| id <= kept));
        if let Some(id) = checkpoint.segment {
            let path = segment_path(&self.dir, id);
            truncate_and_sync(&path, checkpoint.len).map_err(io_error("truncate", &path))?;
            self.counters.syncs += 1;
            self.active = Some(
                OpenOptions::new()
                    .append(true)
                    .open(&path)
                    .map_err(io_error("open", &path))?,
            );
            self.segments.insert(id, checkpoint.len);
        }
        self.next_sequence = checkpoint.next_sequence;
        self.synced_through = checkpoint.next_sequence.saturating_sub(1);
        self.poisoned = None;
        Ok(())
    }

    pub(crate) fn has_trimmable(&self, committed: u64) -> bool {
        self.poisoned.is_none()
            && self
                .segments
                .keys()
                .nth(1)
                .is_some_and(|&second| second <= committed.saturating_add(1))
    }

    pub(crate) fn trim(&mut self, committed: u64) -> Result<u64, JournalError> {
        let mut deleted = 0;
        while self.has_trimmable(committed) {
            let Some((&id, _)) = self.segments.first_key_value() else {
                break;
            };
            remove_segment(&self.dir, id)?;
            self.segments.remove(&id);
            self.counters.segments_deleted += 1;
            deleted += 1;
        }
        Ok(deleted)
    }

    pub(crate) fn next_sequence(&self) -> u64 {
        self.next_sequence
    }

    pub(crate) fn synced_through(&self) -> u64 {
        self.synced_through
    }

    pub(crate) fn is_poisoned(&self) -> bool {
        self.poisoned.is_some()
    }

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

fn remove_segment(dir: &Path, id: u64) -> Result<(), JournalError> {
    let path = segment_path(dir, id);
    match std::fs::remove_file(&path) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(io_error("remove", &path)(error)),
    }
    sync_dir(dir).map_err(io_error("sync the directory", dir))
}

/// Reads and verifies the payload of `frame` back from its segment file.
pub(crate) fn read_payload(dir: &Path, frame: &FrameRef) -> Result<Vec<u8>, JournalError> {
    let path = segment_path(dir, frame.segment);
    let mut file = File::open(&path).map_err(io_error("open", &path))?;
    file.seek(SeekFrom::Start(frame.offset))
        .map_err(io_error("seek", &path))?;
    let mut data = vec![0u8; frame.stored_bytes() as usize];
    file.read_exact(&mut data)
        .map_err(io_error("read", &path))?;
    match decode_frame(&data) {
        Decoded::Frame(header)
            if header.sequence == frame.sequence && header.payload_len == frame.payload_len =>
        {
            data.drain(..HEADER_LEN);
            Ok(data)
        }
        Decoded::Frame(_) => Err(JournalError::Corrupt {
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

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn round_trip_rotation_trim_and_reopen() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("tbl");
        // Small segment_bytes forces rotation after every frame.
        let (mut journal, rec) = Journal::open(dir.clone(), (HEADER_LEN + 8) as u64, 0).unwrap();
        assert!(rec.frames.is_empty());

        let r1 = journal.write_group(&[(b"hello", 2)]).unwrap();
        let r2 = journal.write_group(&[(b"world", 3)]).unwrap();
        let r3 = journal.write_group(&[(b"third", 1)]).unwrap();
        assert_eq!(journal.segment_count(), 3);
        assert_eq!(read_payload(&dir, &r1[0]).unwrap(), b"hello");
        assert_eq!(read_payload(&dir, &r2[0]).unwrap(), b"world");
        assert_eq!(read_payload(&dir, &r3[0]).unwrap(), b"third");

        assert_eq!(journal.trim(2).unwrap(), 2);
        assert_eq!(journal.segment_count(), 1);
        drop(journal);

        // Reopen at committed = 2 recovers sequence 3.
        let (_, rec) = Journal::open(dir.clone(), (HEADER_LEN + 8) as u64, 2).unwrap();
        assert_eq!(rec.frames.len(), 1);
        assert_eq!(rec.frames[0].sequence, 3);

        // Reopening with committed = 1 fails with Behind because segments 1..2 were trimmed.
        assert!(matches!(
            Journal::open(dir, (HEADER_LEN + 8) as u64, 1),
            Err(JournalError::Behind {
                first: 3,
                committed: 1,
                ..
            })
        ));
    }

    #[test]
    fn torn_tail_is_truncated_while_synced_corruption_fails() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("tbl");
        let (mut journal, _) = Journal::open(dir.clone(), 4096, 0).unwrap();
        let r1 = journal.write_group(&[(b"first", 1)]).unwrap();
        let _r2 = journal.write_group(&[(b"second", 2)]).unwrap();
        drop(journal);

        // Append torn bytes to the last segment: recovery truncates them cleanly.
        let seg = segment_path(&dir, 1);
        let orig_len = std::fs::metadata(&seg).unwrap().len();
        {
            let mut file = OpenOptions::new().append(true).open(&seg).unwrap();
            file.write_all(b"LSJ1partial").unwrap();
        }
        let (_, rec) = Journal::open(dir.clone(), 4096, 0).unwrap();
        assert_eq!(rec.frames.len(), 2);
        assert_eq!(rec.truncated_bytes, 11);
        assert_eq!(std::fs::metadata(&seg).unwrap().len(), orig_len);

        // Flip a byte in frame 1 while frame 2 records `synced_through >= 1`: must report Corrupt!
        let mut bytes = std::fs::read(&seg).unwrap();
        bytes[r1[0].offset as usize + HEADER_LEN] ^= 0xff;
        std::fs::write(&seg, &bytes).unwrap();
        assert!(matches!(
            Journal::open(dir, 4096, 0),
            Err(JournalError::Corrupt { .. })
        ));
    }

    #[test]
    fn lock_file_is_exclusive() {
        let root = tempfile::tempdir().unwrap();
        let lock = root.path().join("LOCK");
        let guard = lock_file(&lock).unwrap();
        assert_eq!(
            lock_file(&lock).unwrap_err().kind(),
            io::ErrorKind::ResourceBusy
        );
        drop(guard);
        assert!(lock_file(&lock).is_ok());
    }
}
