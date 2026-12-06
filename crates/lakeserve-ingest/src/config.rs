//! The settings of ingest.

use std::path::PathBuf;
use std::time::Duration;

use crate::error::{IngestError, Result};
use crate::journal::HEADER_LEN;

/// When an append is acknowledged relative to the sync of its journal frame.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SyncMode {
    /// One sync per commit group, before any append of the group is acknowledged.
    #[default]
    Group,
    /// Appends are acknowledged once written. The journal is synced at this interval, so a
    /// power loss can lose the acknowledged rows of one interval. A killed process loses none.
    Interval(Duration),
    /// Appends are acknowledged once written, and the journal is synced only when a segment
    /// fills and at shutdown. A power loss can lose the acknowledged rows of a segment.
    Off,
}

/// The settings of an [`Ingest`](crate::Ingest) service. The byte limits are per table.
#[derive(Clone, Debug)]
pub struct IngestConfig {
    /// The directory that holds one journal directory per table: `<data-dir>/ingest`.
    pub dir: PathBuf,
    pub sync: SyncMode,
    /// A journal segment is closed once it holds this many bytes.
    pub segment_bytes: u64,
    /// The largest Arrow IPC encoding of one append.
    pub max_append_bytes: u64,
    /// The most bytes one commit group writes before it syncs.
    pub max_group_bytes: u64,
    /// A table is published once it buffers this many rows,
    pub publish_rows: u64,
    /// or this many bytes of encoded batches,
    pub publish_bytes: u64,
    /// or once its oldest buffered append is this old.
    pub publish_age: Duration,
    /// The most bytes of encoded batches in one publication. One append is always published
    /// whole, also when it is larger.
    pub max_publish_bytes: u64,
    /// Under hard pressure a table is published once its oldest buffered append is this old,
    /// or once it buffers `max_publish_bytes`: fewer, larger commits leave maintenance fewer
    /// files to merge, while what queries see stays at most this far behind. Never shorter
    /// than `publish_age`.
    pub throttled_publish_age: Duration,
    /// The least time between the starts of two commits to one table.
    pub min_commit_interval: Duration,
    /// The commit-rate budget shared by all tables.
    pub max_commits_per_second: u32,
    /// The wait before the first retry of a failed publication. It doubles with each failure,
    pub retry_backoff_min: Duration,
    /// up to this.
    pub retry_backoff_max: Duration,
    /// The most bytes of journal frames that wait for publication. Past it appends are refused
    /// as busy. The directory can hold one segment more: a segment is deleted when all of its
    /// frames are published and a later segment exists.
    pub max_journal_bytes: u64,
    /// The longest an append waits for publication before more are refused as busy, while the
    /// table publishes: not while stop pressure pauses publication or publication fails. A
    /// saturated table otherwise fills its journal, and what queries see falls as far behind as
    /// `max_journal_bytes` takes to publish. At least `throttled_publish_age` (or `publish_age`
    /// if longer) plus `publish_age`.
    pub max_publish_lag: Duration,
    /// The most bytes of encoded batches in memory: half for appends that wait for the disk,
    /// past which appends are refused as busy, and half for journaled frames kept for
    /// publication, past which frames are read back from the journal when they are published.
    pub max_buffered_bytes: u64,
    /// How often a table paused by stop pressure asks its gate again.
    pub gate_poll_interval: Duration,
    /// A cached table schema older than this is read again before a publication.
    pub schema_max_age: Duration,
    /// How long `shutdown` lets the tables publish what they buffer.
    pub shutdown_timeout: Duration,
}

impl IngestConfig {
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        Self {
            dir: dir.into(),
            sync: SyncMode::Group,
            segment_bytes: 64 << 20,
            max_append_bytes: 64 << 20,
            max_group_bytes: 16 << 20,
            publish_rows: 100_000,
            publish_bytes: 32 << 20,
            publish_age: Duration::from_secs(1),
            max_publish_bytes: 128 << 20,
            throttled_publish_age: Duration::from_secs(4),
            min_commit_interval: Duration::from_millis(250),
            max_commits_per_second: 100,
            retry_backoff_min: Duration::from_millis(100),
            retry_backoff_max: Duration::from_secs(30),
            max_journal_bytes: 4 << 30,
            max_buffered_bytes: 256 << 20,
            max_publish_lag: Duration::from_secs(6),
            gate_poll_interval: Duration::from_millis(250),
            schema_max_age: Duration::from_secs(5),
            shutdown_timeout: Duration::from_secs(5),
        }
    }

    /// `max_publish_lag`, or the longest a publication may wait to start, plus `publish_age`.
    pub(crate) fn publish_lag_bound(&self) -> Duration {
        self.max_publish_lag
            .max(self.throttled_publish_age.max(self.publish_age) + self.publish_age)
    }

    pub fn validate(&self) -> Result<()> {
        let invalid = |message: &str| Err(IngestError::Config(message.to_string()));
        if self.segment_bytes <= HEADER_LEN as u64 {
            return invalid("segment_bytes must hold more than a frame header");
        }
        if self.max_append_bytes == 0 || self.max_append_bytes > u64::from(u32::MAX) {
            return invalid("max_append_bytes must be between 1 byte and 4 GiB");
        }
        if self.max_group_bytes == 0 {
            return invalid("max_group_bytes must be positive");
        }
        if self.publish_rows == 0 || self.publish_bytes == 0 {
            return invalid("publish_rows and publish_bytes must be positive");
        }
        if self.max_publish_bytes < self.publish_bytes {
            return invalid("max_publish_bytes must be at least publish_bytes");
        }
        if self.max_commits_per_second == 0 {
            return invalid("max_commits_per_second must be positive");
        }
        if self.retry_backoff_min.is_zero() || self.retry_backoff_max < self.retry_backoff_min {
            return invalid("retry_backoff_min must be positive and at most retry_backoff_max");
        }
        if self.max_journal_bytes < self.max_append_bytes.saturating_add(HEADER_LEN as u64) {
            return invalid("max_journal_bytes must hold an append of max_append_bytes");
        }
        if self.max_buffered_bytes / 2 < self.max_append_bytes {
            return invalid("max_buffered_bytes must be at least twice max_append_bytes");
        }
        if self.gate_poll_interval.is_zero() {
            return invalid("gate_poll_interval must be positive");
        }
        if matches!(self.sync, SyncMode::Interval(interval) if interval.is_zero()) {
            return invalid(
                "the sync interval must be positive: use SyncMode::Group to sync every group",
            );
        }
        Ok(())
    }
}
