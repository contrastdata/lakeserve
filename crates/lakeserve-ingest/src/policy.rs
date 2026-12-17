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
            write_bytes: (!self.adaptive || self.commit_size == 0).then_some(0),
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
            Some(n) if n > 0 => {
                policy.wait.get_or_insert(self.interval);
                if !explicit_bytes {
                    policy.bytes = usize::MAX;
                }
            }
            _ => {}
        }
        // A staged snapshot can span more than one buffer's worth of input.
        // Only the physical writer has to fit.
        if policy.buffer_bytes < self.max_size && matches!(policy.write_bytes, None | Some(0)) {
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

    /// How much fitted input would fill files at the observed compression
    /// and fanout? Only chase files below Iceberg's usual rewrite threshold.
    /// The configured trigger is the floor. At most double it and never spend
    /// the half-buffer kept for concurrent producers.
    pub(crate) fn writer_target(
        self,
        input: usize,
        files: usize,
        encoded: u64,
        unfilled_target: Option<u64>,
    ) -> usize {
        let base = self.write_threshold();
        let Some(target) = unfilled_target else {
            return base;
        };
        let cap = base.saturating_mul(2).min(self.buffer_bytes / 2);
        if self.write_bytes.is_some() || cap <= base || files == 0 || encoded == 0 {
            return base;
        }
        let mean = encoded.div_ceil(files as u64);
        if mean >= target - target / 4 {
            return base;
        }
        let estimated = (input as u128 * u128::from(target)).div_ceil(u128::from(mean));
        estimated.clamp(base as u128, cap as u128) as usize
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

/// One clock per table. Following ClickHouse's adaptive async insert timeout,
/// the window grows on frequent arrivals and shrinks when both arrivals and
/// flushes are far apart. Each update applies to the next publication.
pub(crate) struct Cadence {
    pub(crate) last_commit: Option<Instant>,
    pub(crate) interval: Duration,
    window: Duration,
    burst: Duration,
}

impl Cadence {
    pub(crate) const MAX_BURST: Duration = Duration::from_millis(20);
    pub(crate) const MIN_WINDOW: Duration = Duration::from_millis(50);

    pub(crate) fn new(interval: Duration) -> Self {
        Self {
            last_commit: None,
            interval,
            window: (interval / 2).max(Self::MIN_WINDOW.min(interval)),
            burst: Duration::ZERO,
        }
    }

    /// Require evidence of independent producers and time for a second
    /// writer to fill at the rate of the first.
    pub(crate) fn publication_deadline(&self, first: Instant) -> Option<Instant> {
        (first < self.last_commit? && first.elapsed() < self.window / 2)
            .then(|| first + self.window)
    }

    /// When clients wake up together after a reply, give their requests a
    /// chance to form one file. Stop at the first quiet gap or a fixed cap
    /// measured from the previous commit. Never spend more than that commit cost.
    pub(crate) fn burst_end(&self, latest: Instant, quiet: Option<Instant>) -> Option<Instant> {
        let last = self.last_commit?;
        let end = latest.max(last) + Duration::from_millis(2);
        // A slow stream would spend the entire burst waiting for a gap.
        let quiet = quiet.filter(|at| *at <= latest + self.burst);
        Some(quiet.unwrap_or(end).max(end).min(last + self.burst))
    }

    pub(crate) fn observe(
        &mut self,
        first: Instant,
        started: Instant,
        end: Instant,
        gap: Option<Duration>,
    ) {
        let minimum = Self::MIN_WINDOW.min(self.interval);
        if let Some(last) = self.last_commit {
            let gap = gap.unwrap_or_else(|| first.saturating_duration_since(last));
            let reduced = (self.window / 2).max(minimum);
            if gap < minimum {
                self.window = self
                    .window
                    .saturating_add(self.window / 2)
                    .min(self.interval);
            } else if gap >= reduced && end - last >= reduced {
                self.window = reduced;
            }
        }
        self.last_commit = Some(end);
        self.burst = (end - started).min(Self::MAX_BURST).min(self.interval);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_automatic_window_grows_and_shrinks_within_the_configured_interval() {
        for millis in [0, 10, 500] {
            let limit = Duration::from_millis(millis);
            let mut cadence = Cadence::new(limit);
            let mut now = Instant::now();
            let min = Cadence::MIN_WINDOW.min(limit);
            assert_eq!(cadence.window, (limit / 2).max(min));
            for _ in 0..10 {
                cadence.observe(now, now, now, Some(Duration::ZERO));
            }
            assert_eq!(cadence.window, limit);
            // A gap between arrivals alone cannot lower the window.
            cadence.observe(now, now, now, Some(limit));
            assert_eq!(cadence.window, limit);
            for _ in 0..10 {
                now += limit;
                cadence.observe(now, now, now, None);
            }
            assert_eq!(cadence.window, min);
        }
    }
}
