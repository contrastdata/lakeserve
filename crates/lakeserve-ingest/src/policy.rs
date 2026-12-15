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
    /// The table's share of the server buffer, including the commit in progress.
    pub buffer_bytes: usize,
}

impl BufferOptions {
    pub(crate) fn default_policy(&self) -> BatchPolicy {
        BatchPolicy {
            wait: None,
            bytes: self.commit_size,
            statements: usize::MAX,
            buffer_bytes: self.max_size,
        }
    }

    /// Read just the table properties that affect admission and batching. A misspelt value
    /// must not silently turn off a limit. Tables may lower, never raise, the server bound.
    pub fn for_table(&self, properties: &[(String, String)]) -> Result<BatchPolicy, String> {
        let mut policy = self.default_policy();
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
                "lakeserve.ingest.batch-bytes" => policy.bytes = positive()?,
                "lakeserve.ingest.batch-statements" => policy.statements = positive()?,
                "lakeserve.ingest.buffer-bytes" => {
                    policy.buffer_bytes = positive()?.min(self.max_size)
                }
                _ => {}
            }
        }
        if policy.buffer_bytes < self.max_size {
            policy.bytes = policy.bytes.min(policy.buffer_bytes);
        }
        Ok(policy)
    }
}

impl BatchPolicy {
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
            // A full group need not wait for more rows. With a table window it still
            // respects the minimum spacing imposed by maintenance, even under saturation.
            return self.wait.and(last_commit).map(|last| last + extra);
        }
        match self.wait {
            Some(wait) => Some((first + wait).max(last_commit.unwrap_or(first)) + extra),
            None => last_commit.map(|last| last + interval + extra),
        }
    }
}
