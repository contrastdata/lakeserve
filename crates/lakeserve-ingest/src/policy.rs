//! The server's defaults and the overrides in the table metadata bound by a statement.
//! No catalog lookup, and no process-wide cache of settings to invalidate on ALTER TABLE.

use std::time::Duration;

use tokio::time::Instant;

use crate::BufferOptions;

/// When a group of compatible statements may start its commit. Sizes are Arrow bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BatchPolicy {
    /// With a wait, the oldest pending statement starts the clock, even on an idle table.
    /// Otherwise the server spaces commits from the end of the previous one.
    pub wait: Option<Duration>,
    pub bytes: usize,
    pub statements: usize,
    /// None lets a busy table prepare files at the server threshold. An
    /// explicit zero keeps file production and publication in a single job.
    pub write_bytes: Option<usize>,
    /// The table's share of the server buffer, including the commit in progress.
    pub buffer_bytes: usize,
}

impl BufferOptions {
    pub(crate) fn default_policy(&self) -> BatchPolicy {
        BatchPolicy {
            wait: None,
            bytes: self.commit_size,
            statements: usize::MAX,
            write_bytes: None,
            buffer_bytes: self.max_size,
        }
    }

    /// Read just the table properties that affect admission and batching. A misspelt value
    /// must not silently turn off a limit. Tables may lower, never raise, the server bound.
    pub fn for_table(&self, properties: &[(String, String)]) -> Result<BatchPolicy, String> {
        let mut policy = self.default_policy();
        let mut explicit_bytes = false;
        for (key, value) in properties {
            let value = value.trim();
            let positive = || {
                value
                    .parse::<usize>()
                    .ok()
                    .filter(|n| *n != 0)
                    .ok_or_else(|| format!("{key} must be a positive integer"))
            };
            match key.as_str() {
                "lakeserve.ingest.batch-wait-ms" => {
                    let ms = value
                        .parse::<u64>()
                        .map_err(|_| format!("{key} must be a nonnegative integer"))?;
                    policy.wait = Some(Duration::from_millis(ms));
                }
                "lakeserve.ingest.batch-bytes" => {
                    policy.bytes = positive()?;
                    explicit_bytes = true;
                }
                "lakeserve.ingest.write-bytes" => {
                    policy.write_bytes = Some(
                        value
                            .parse()
                            .map_err(|_| format!("{key} must be a nonnegative integer"))?,
                    );
                }
                "lakeserve.ingest.batch-statements" => policy.statements = positive()?,
                "lakeserve.ingest.buffer-bytes" => {
                    policy.buffer_bytes = positive()?.min(self.max_size)
                }
                _ => {}
            }
        }
        // A table that sets its own flush triggers gets exactly those triggers.
        // Opting into early encoding makes the byte trigger on publication optional.
        match policy.write_bytes {
            None if explicit_bytes || policy.statements != usize::MAX || policy.wait.is_some() => {
                policy.write_bytes = Some(0);
            }
            Some(n) if n > 0 && !explicit_bytes => policy.bytes = usize::MAX,
            _ => {}
        }
        if policy.buffer_bytes < self.max_size && policy.bytes != usize::MAX {
            policy.bytes = policy.bytes.min(policy.buffer_bytes);
        }
        Ok(policy)
    }
}

impl BatchPolicy {
    pub(crate) fn write_threshold(self) -> usize {
        match self.write_bytes {
            Some(0) | None => self.bytes,
            Some(bytes) => bytes.min(self.buffer_bytes).min(self.bytes),
        }
    }

    /// Which clock to run while this group fills. Time spent behind another commit counts
    /// towards the table's wait. Compaction pressure can extend either clock.
    pub(crate) fn deadline(
        self,
        first: Instant,
        last_commit: Option<Instant>,
        interval: Duration,
        extra: Duration,
        ready: bool,
    ) -> Option<Instant> {
        if ready {
            // A full group can skip the batching delay. It must still respect
            // maintenance pressure even when the table has no explicit wait.
            return last_commit.map(|last| last + extra);
        }
        match self.wait {
            Some(wait) => Some((first + wait).max(last_commit.unwrap_or(first)) + extra),
            None => last_commit.map(|last| last + interval + extra),
        }
    }
}

/// A clock for successive full writer jobs on one table. An idle or
/// acknowledgement-limited client never waits for another job. Overlap lets
/// us amortize the catalog swap, within the server's existing interval.
pub(crate) struct Cadence {
    window: Duration,
    limit: Duration,
}

impl Cadence {
    pub(crate) fn new(interval: Duration) -> Self {
        Self {
            window: interval / 2,
            limit: interval,
        }
    }

    pub(crate) fn deadline(&self, first: Instant) -> Instant {
        first + self.window
    }

    pub(crate) fn observe(&mut self, overlap: bool) {
        let minimum = Duration::from_millis(50).min(self.limit);
        self.window = if overlap {
            self.window.saturating_add(self.window / 2).min(self.limit)
        } else {
            self.window / 2
        }
        .max(minimum);
    }
}
