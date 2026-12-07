//! The settings of ingest.

use std::path::PathBuf;
use std::time::Duration;

use crate::error::{IngestError, Result};
use crate::journal::HEADER_LEN;

/// The settings of an [`Ingest`](crate::Ingest) service. Byte limits are per table.
#[derive(Clone, Debug)]
pub struct IngestConfig {
    /// Directory holding one journal directory per table (`<data-dir>/ingest`).
    pub dir: PathBuf,
    /// A journal segment is closed once it holds this many bytes.
    pub segment_bytes: u64,
    /// Largest Arrow IPC encoding of one append.
    pub max_append_bytes: u64,
    /// Most bytes one commit group writes before syncing.
    pub max_group_bytes: u64,
    /// Publish once a table buffers this many rows,
    pub publish_rows: u64,
    /// or this many bytes of encoded batches,
    pub publish_bytes: u64,
    /// or once its oldest buffered append is this old.
    pub publish_age: Duration,
    /// Most bytes of encoded batches in one publication (one append is always published whole).
    pub max_publish_bytes: u64,
    /// Under hard pressure a table is published at this interval or `max_publish_bytes`.
    pub throttled_publish_age: Duration,
    /// Minimum time between the starts of two commits to one table.
    pub min_commit_interval: Duration,
    /// Commit-rate budget shared by all tables.
    pub max_commits_per_second: u32,
    /// Minimum retry backoff for a failed publication,
    pub retry_backoff_min: Duration,
    /// capped at this duration.
    pub retry_backoff_max: Duration,
    /// Most bytes of unpublished journal frames per table before refusing appends as busy.
    pub max_journal_bytes: u64,
    /// Longest an append waits for publication before more are refused as busy.
    pub max_publish_lag: Duration,
    /// Most bytes of appends waiting in memory for the journal writer per table.
    pub max_buffered_bytes: u64,
    /// How often a table paused by stop pressure polls its gate.
    pub gate_poll_interval: Duration,
    /// A cached table schema older than this is refreshed before publishing.
    pub schema_max_age: Duration,
    /// How long `shutdown` lets tables flush buffered rows.
    pub shutdown_timeout: Duration,
}

impl IngestConfig {
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        Self {
            dir: dir.into(),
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

    /// `max_publish_lag`, or the longest a publication may wait to start plus `publish_age`.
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
        if self.max_buffered_bytes < self.max_append_bytes {
            return invalid("max_buffered_bytes must be at least max_append_bytes");
        }
        if self.gate_poll_interval.is_zero() {
            return invalid("gate_poll_interval must be positive");
        }
        Ok(())
    }
}
