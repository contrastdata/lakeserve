//! Reads of data blocks from the caches of the other servers of a cluster.
//!
//! The servers of a cluster place each range of a data file on one owner, whose cache holds it.
//! A server that misses a block of a range that another server owns asks that server for it before
//! it asks the object store: the owner reads it through its own cache, fetching it from the store
//! once if it does not hold it yet, and the asking server uses the bytes without caching them, so
//! that the cluster keeps one copy of each block and fetches it from the store once, as
//! cooperative caches do (Dahlin et al., "Cooperative Caching", OSDI 1994; WarpStream's
//! distributed mmap, Alluxio's worker reads).
//!
//! The store stays the source of truth: a server reads only the version of the object it knows,
//! checking size and, when both know it, entity tag as for local reads. It reads from the store
//! when no peer is known to own the block, the owner fails or answers with other bytes than
//! asked, or answers later than the store would. A slow owner then costs a request to the store,
//! made alongside the one to the owner (a hedged request; Dean and Barroso, "The Tail at Scale",
//! 2013), not a wait. An owner that would make a read wait, because it neither holds the bytes nor
//! has room to fetch them at once, or because the bytes it is sending that reader already would
//! hold them past the time the reader waits for them, declines it, and the reader fetches the
//! bytes itself without waiting, as a sibling cache answers a miss (the Internet Cache Protocol, RFC 2186; Wessels and
//! Claffy, 1998).
//!
//! Every server that scans a file reads its footer, and keeps it, with page indexes and other
//! small reads, in its own cache. On its first read of one it asks a server that read the file
//! before for the slices that server holds ([`PeerReads::read_slice`]): on a cluster, a worker
//! that read the range, or else the coordinator that planned the scan. Neither fetches them for
//! it, and the store answers for what they do not hold.

use std::fmt;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use futures::future::BoxFuture;
use object_store::path::Path;

/// Why a read from a peer did not return its bytes.
pub type PeerReadError = Box<dyn std::error::Error + Send + Sync>;

/// A read of a range of a version of an object from the server that owns it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PeerRead {
    /// The scheme and authority of the object's store, such as `s3://bucket`.
    pub scope: Arc<str>,
    pub location: Path,
    /// The size the peer must match.
    pub size: u64,
    /// The reader may know only the size from the plan.
    pub e_tag: Option<String>,
    /// The bytes to read, within the object.
    pub range: Range<u64>,
    /// How long the reader waits for bytes the peer holds before it asks the store as well, if
    /// it does: a peer that could not send them by then declines the read.
    pub budget: Option<Duration>,
}

/// How an owner answers a read of blocks at once: with the bytes its cache holds, by fetching
/// them from the store at once, by declining it, when it could do neither without waiting, or as
/// unable to serve it at all, as without a disk cache.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PeerStatus {
    Held,
    Fetching,
    Busy,
    Unable,
}

/// The error of a read that its owner declined: the reader fetches the bytes itself, at once, and
/// keeps asking the owner.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PeerDeclined;

impl fmt::Display for PeerDeclined {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the owner could not serve the read without waiting")
    }
}

impl std::error::Error for PeerDeclined {}

#[derive(Debug)]
pub struct PeerNotHeld;

impl fmt::Display for PeerNotHeld {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("peer does not hold the requested blocks")
    }
}

impl std::error::Error for PeerNotHeld {}

/// A peer's first answer to a read: whether its cache holds the bytes, or fetches them from the
/// store first, and then the bytes.
pub struct PeerAnswer {
    pub held: bool,
    /// The entity tag of the version it holds the bytes of, if it knows one that the reader did not
    /// name.
    pub e_tag: Option<String>,
    pub bytes: BoxFuture<'static, Result<Bytes, PeerReadError>>,
}

impl fmt::Debug for PeerAnswer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PeerAnswer")
            .field("held", &self.held)
            .finish_non_exhaustive()
    }
}

/// A read from a peer: its first answer, once the peer gives it, and whether the reader keeps
/// what it takes.
pub struct PeerReply {
    pub answer: BoxFuture<'static, Result<PeerAnswer, PeerReadError>>,
    /// Whether the reader caches the bytes at once, as it caches its own reads of the store: they
    /// are of a range it owns, which the peer held, as a worker that owned it before does. A
    /// reader otherwise keeps a block only when it reads it from a peer again.
    pub keep: bool,
}

impl fmt::Debug for PeerReply {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PeerReply")
            .field("keep", &self.keep)
            .finish_non_exhaustive()
    }
}

/// Where a cache reads the blocks of ranges that other servers own: the cluster's directory of
/// owners and its transport.
pub trait PeerReads: Send + Sync + fmt::Debug {
    /// The read of `read` from the server that owns its bytes, if a server other than this one is
    /// known to, or that holds them, of a range this one owns; `None` if none is, for the cache to
    /// read them from the store.
    fn read(&self, read: PeerRead) -> Option<PeerReply>;

    /// Ask a previous reader of this file, or the planner of its scan, for a small cached slice
    /// only.
    fn read_slice(&self, _read: PeerRead) -> Option<PeerReply> {
        None
    }
}

/// The blocks that reads took from peers once lately, by key: a block read from a peer again is
/// kept, as a second request admits an object to a CDN's cache (Maggs and Sitaraman, "Algorithmic
/// Nuggets in Content Delivery", 2015) and TinyLFU's doorkeeper admits only what it saw before
/// (Einziger et al., 2017). What a reader takes once stays with its owner alone; what it keeps
/// reading is read from its own disk.
#[derive(Debug, Default)]
pub(super) struct Doorkeeper {
    current: std::collections::HashSet<u128>,
    previous: std::collections::HashSet<u128>,
}

/// The blocks each generation of the doorkeeper remembers: 128 GiB of blocks.
const DOORKEEPER_GENERATION: usize = 1 << 16;

impl Doorkeeper {
    /// Whether block `id` was read from a peer lately, remembering that it was now.
    pub(super) fn seen_again(&mut self, id: u128) -> bool {
        if self.current.contains(&id) {
            return true;
        }
        let seen = self.previous.contains(&id);
        if self.current.len() >= DOORKEEPER_GENERATION {
            self.previous = std::mem::take(&mut self.current);
        }
        self.current.insert(id);
        seen
    }
}

/// The time to first byte that a store's requests are taken to need before the cache measured
/// its own: an S3 GET's, 20 to 30 ms.
const STORE_FIRST_BYTE: Duration = Duration::from_millis(30);

/// The bytes per second that one request to a store delivers: AWS measures 85 to 90 MB/s of an
/// S3 connection ("Performance guidelines for Amazon S3").
pub(super) const STORE_REQUEST_BYTES_PER_SECOND: f64 = 90e6;

/// The time to a store request's first byte, as the cache measured it.
pub(super) fn store_first_byte(first_byte: Option<Duration>) -> Duration {
    first_byte.unwrap_or(STORE_FIRST_BYTE)
}

/// How long a request to the store takes for `bytes`, after a first byte of `first_byte` if the
/// cache measured it: how long a read waits for a peer that holds them before it asks the store
/// as well.
pub(super) fn store_time(first_byte: Option<Duration>, bytes: u64) -> Duration {
    store_first_byte(first_byte)
        + Duration::from_secs_f64(bytes as f64 / STORE_REQUEST_BYTES_PER_SECOND)
}

/// What the cache's reads from peers, and its serving of theirs, did.
#[derive(Debug, Default)]
pub(super) struct PeerCounters {
    /// Reads asked of peers.
    pub(super) reads: AtomicU64,
    /// Bytes that peers returned and reads used.
    pub(super) read_bytes: AtomicU64,
    /// Of those, bytes of blocks read from peers again, which the cache kept.
    pub(super) admitted_bytes: AtomicU64,
    /// Reads that failed, or returned other bytes than asked, and went to the store.
    pub(super) failed: AtomicU64,
    /// Reads their owner declined, which went to the store at once.
    pub(super) declined: AtomicU64,
    /// Reads that a peer had not answered within a store request's time, and that asked the
    /// store as well.
    pub(super) hedged: AtomicU64,
    /// Of those, reads that the store answered first.
    pub(super) store_won: AtomicU64,
    /// Reads served to peers, their bytes, and the microseconds from asking the cache for them to
    /// their last byte.
    pub(super) served: AtomicU64,
    pub(super) served_bytes: AtomicU64,
    pub(super) served_micros: AtomicU64,
    pub(super) served_cpu_nanos: AtomicU64,
    pub(super) fetching_reads: AtomicU64,
    pub(super) fetching_read_bytes: AtomicU64,
    pub(super) fetching_read_micros: AtomicU64,

    /// Peers' reads declined: those it could serve only after the reads it serves, or fetches,
    /// make room.
    pub(super) refused: AtomicU64,
    /// Of those, reads of blocks it held that it declined because the bytes it sends that peer
    /// already would hold them past the reader's budget.
    pub(super) refused_late: AtomicU64,
    /// Of the reads asked of peers, those of slices of small reads, and of these, those their
    /// peer held, answered in time.
    pub(super) slice_reads: AtomicU64,
    pub(super) slice_held_reads: AtomicU64,
    /// Reads of data their peer held, answered in time: their bytes, and the microseconds from
    /// asking to the last byte.
    pub(super) held_reads: AtomicU64,
    pub(super) held_read_bytes: AtomicU64,
    pub(super) held_read_micros: AtomicU64,
}

impl PeerCounters {
    pub(super) fn add(counter: &AtomicU64, value: u64) {
        counter.fetch_add(value, Ordering::Relaxed);
    }
}

/// What the cache's reads from peers, and its serving of theirs, did since it started.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct PeerReadStats {
    pub reads: u64,
    pub read_bytes: u64,
    pub admitted_bytes: u64,
    pub failed: u64,
    pub declined: u64,
    pub hedged: u64,
    pub store_won: u64,
    pub served: u64,
    pub served_bytes: u64,
    pub served_micros: u64,
    pub served_cpu_nanos: u64,
    pub fetching_reads: u64,
    pub fetching_read_bytes: u64,
    pub fetching_read_micros: u64,
    pub memory_samples: u64,
    pub memory_bytes: u64,
    pub memory_nanos: u64,
    pub disk_reads: u64,
    pub disk_bytes: u64,
    pub disk_nanos: u64,

    pub refused: u64,
    pub refused_late: u64,
    pub slice_reads: u64,
    pub slice_held_reads: u64,
    pub held_reads: u64,
    pub held_read_bytes: u64,
    pub held_read_micros: u64,
}

impl PeerCounters {
    pub(super) fn stats(&self) -> PeerReadStats {
        let get = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        PeerReadStats {
            reads: get(&self.reads),
            read_bytes: get(&self.read_bytes),
            admitted_bytes: get(&self.admitted_bytes),
            failed: get(&self.failed),
            declined: get(&self.declined),
            hedged: get(&self.hedged),
            store_won: get(&self.store_won),
            served: get(&self.served),
            served_bytes: get(&self.served_bytes),
            served_micros: get(&self.served_micros),
            served_cpu_nanos: get(&self.served_cpu_nanos),
            fetching_reads: get(&self.fetching_reads),
            fetching_read_bytes: get(&self.fetching_read_bytes),
            fetching_read_micros: get(&self.fetching_read_micros),

            refused: get(&self.refused),
            refused_late: get(&self.refused_late),
            slice_reads: get(&self.slice_reads),
            slice_held_reads: get(&self.slice_held_reads),
            held_reads: get(&self.held_reads),
            held_read_bytes: get(&self.held_read_bytes),
            held_read_micros: get(&self.held_read_micros),
            ..Default::default()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_block_is_kept_when_read_from_a_peer_again() {
        let mut doorkeeper = Doorkeeper::default();
        assert!(!doorkeeper.seen_again(1));
        assert!(doorkeeper.seen_again(1));
        assert!(!doorkeeper.seen_again(2));
        // Remembered for two generations.
        for id in 10..10 + DOORKEEPER_GENERATION as u128 {
            doorkeeper.seen_again(id);
        }
        assert!(doorkeeper.seen_again(2));
    }

    #[test]
    fn a_store_request_takes_its_first_byte_then_its_bytes_at_one_connections_rate() {
        assert_eq!(store_time(None, 0), STORE_FIRST_BYTE);
        let measured = Duration::from_millis(12);
        let time = store_time(Some(measured), 9_000_000);
        assert_eq!(time, measured + Duration::from_millis(100));
    }
}
