//! Configuration of the policy and the scheduler. Every field has a default; the server maps
//! its own `maintenance.*` settings onto these.

use std::time::Duration;

use crate::error::{MaintenanceError, Result};

const MIB: u64 = 1 << 20;

/// Thresholds and budgets of the compaction policy. Sizes that depend on a table's target file
/// size are given relative to it, so that one configuration fits tables of any target.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PolicyConfig {
    /// Target data file size of a table that does not set `write.target-file-size-bytes`.
    /// Default: 512 MiB, the table property's own default.
    pub default_target_file_size_bytes: u64,
    /// A file at or above this share of the target is full (L2) and is not rewritten again
    /// unless deletes hollow it out. Default: 75, the share below which Iceberg's own rewrite
    /// calls a file too small.
    pub full_file_percent: u8,
    /// The target divided by this is the smallest L1 file; smaller files are L0. Also the
    /// most L1 files a partition holds before they are merged into full files. Default: 16.
    pub l1_fanout: u32,
    /// L0 files in one partition that schedule a merge even before they add up to an L1
    /// file. Default: 32.
    pub l0_soft_files: u32,
    /// An L0 merge only takes files that together are at least this many times the largest
    /// of them, so that every rewrite multiplies the size of the file a row lives in.
    /// Default: 4.
    pub similar_size_ratio: u32,
    /// Files below full size in one partition that raise hard pressure. Default: 128.
    pub hard_small_files: u32,
    /// Bytes below full size in one partition that raise hard pressure, in target file
    /// sizes. Default: 8.
    pub hard_small_bytes_targets: u32,
    /// The hard thresholds of files below full size, expirable snapshots and excess manifests
    /// times this are ceilings: past one pressure is `Stop`, at which ingest stops publishing.
    /// Bytes below full size have no ceiling: reads open files, whatever their size. Between the hard threshold and the ceiling ingest only
    /// publishes less often, in larger commits. Default: 4.
    pub stop_multiple: u32,
    /// The most files one pass reads. Default: 512.
    pub max_rewrite_files: u32,
    /// The most bytes one pass reads. Raised to twice the target for a table whose target is
    /// larger than half of it. Default: 2 GiB.
    pub max_rewrite_bytes: u64,
    /// The most files an L0 pass reads, so that the pass takes seconds however many L0 files
    /// wait: a long pass lets more of them pile up behind it. Default: 64.
    pub max_l0_rewrite_files: u32,
    /// The most bytes an L0 pass reads, for the same reason. Raised to twice the smallest L1
    /// file, so that a pass can always make one, and never above `max_rewrite_bytes`.
    /// Default: 256 MiB.
    pub max_l0_rewrite_bytes: u64,
    /// A file is rewritten for its deletes when this share of its rows is deleted.
    /// Default: 30.
    pub delete_ratio_percent: u8,
    /// A file is rewritten for its deletes when this many delete files apply to it.
    /// Default: 8.
    pub delete_file_threshold: u32,
    /// A partition with no new file for this long is settled: its small files are merged
    /// without waiting for a threshold. Default: 10 minutes.
    pub settle_after: Duration,
    /// As `similar_size_ratio`, for settling. Default: 2.
    pub settle_ratio: u32,
    /// Whether rewrites of a table that declares a sort order use the `sort` strategy.
    /// Default: true.
    pub sort_ordered_tables: bool,
    /// Snapshots older than this are expired when the table does not set
    /// `history.expire.max-snapshot-age-ms`. Default: 5 days, the table property's own
    /// default.
    pub snapshot_max_age: Duration,
    /// The most snapshots a table keeps when it does not set
    /// `history.expire.max-snapshot-age-ms`: the snapshots older than its newest
    /// `max_snapshots` are expired before they reach `snapshot_max_age`, so that a table
    /// committing every second does not grow its metadata without bound. A table that sets
    /// its own age is not capped. Default: 500.
    pub max_snapshots: u32,
    /// No snapshot younger than this is expired, whatever the table's properties say, so
    /// that a running query keeps its files. Default: 5 minutes.
    pub snapshot_grace: Duration,
    /// Snapshots kept whatever their age, when the table does not set
    /// `history.expire.min-snapshots-to-keep`. Default: 1.
    pub min_snapshots_to_keep: u32,
    /// Expirable snapshots that schedule an expiry. Default: 100.
    pub soft_expirable_snapshots: u32,
    /// Expirable snapshots that raise hard pressure. Default: 5000.
    pub hard_expirable_snapshots: u32,
    /// Manifest size of a table that does not set `commit.manifest.target-size-bytes`.
    /// Default: 8 MiB.
    pub manifest_target_size_bytes: u64,
    /// Manifests that schedule a manifest rewrite, when they are also at least twice as
    /// many as their bytes need. Default: 200, above the 100 at which a commit merges
    /// manifests itself, so that this only acts when that merge is off or behind.
    pub soft_manifests: u32,
    /// Manifests beyond what their bytes need that raise hard pressure. Default: 1000.
    pub hard_excess_manifests: u32,
}

impl Default for PolicyConfig {
    fn default() -> Self {
        Self {
            default_target_file_size_bytes: 512 * MIB,
            full_file_percent: 75,
            l1_fanout: 16,
            l0_soft_files: 32,
            similar_size_ratio: 4,
            hard_small_files: 128,
            hard_small_bytes_targets: 8,
            stop_multiple: 4,
            max_rewrite_files: 512,
            max_rewrite_bytes: 2048 * MIB,
            max_l0_rewrite_files: 64,
            max_l0_rewrite_bytes: 256 * MIB,
            delete_ratio_percent: 30,
            delete_file_threshold: 8,
            settle_after: Duration::from_secs(10 * 60),
            settle_ratio: 2,
            sort_ordered_tables: true,
            snapshot_max_age: Duration::from_secs(5 * 24 * 60 * 60),
            max_snapshots: 500,
            snapshot_grace: Duration::from_secs(5 * 60),
            min_snapshots_to_keep: 1,
            soft_expirable_snapshots: 100,
            hard_expirable_snapshots: 5000,
            manifest_target_size_bytes: 8 * MIB,
            soft_manifests: 200,
            hard_excess_manifests: 1000,
        }
    }
}

impl PolicyConfig {
    /// Checks the relations the policy relies on. The two hard file thresholds must be far
    /// enough above the soft ones that a partition under hard pressure always has a pass to
    /// run.
    pub fn validate(&self) -> Result<()> {
        let invalid = |message: &str| Err(MaintenanceError::InvalidConfig(message.to_string()));
        if self.default_target_file_size_bytes == 0 || self.manifest_target_size_bytes == 0 {
            return invalid("target sizes must be positive");
        }
        if !(1..=100).contains(&self.full_file_percent) {
            return invalid("full_file_percent must be between 1 and 100");
        }
        if !(1..=100).contains(&self.delete_ratio_percent) || self.delete_file_threshold == 0 {
            return invalid("delete thresholds must be positive and the ratio at most 100");
        }
        if self.l1_fanout < 2 || self.l0_soft_files < 2 {
            return invalid("l1_fanout and l0_soft_files must be at least 2");
        }
        if self.similar_size_ratio < 2 || self.settle_ratio < 2 {
            return invalid("similar_size_ratio and settle_ratio must be at least 2");
        }
        if u64::from(self.hard_small_files)
            < u64::from(self.l0_soft_files) + u64::from(self.l1_fanout)
        {
            return invalid("hard_small_files must be at least l0_soft_files + l1_fanout");
        }
        if u64::from(self.hard_small_bytes_targets)
            < 1 + u64::from(self.l0_soft_files.div_ceil(self.l1_fanout))
        {
            return invalid(
                "hard_small_bytes_targets must be at least 1 + l0_soft_files / l1_fanout",
            );
        }
        if self.max_rewrite_files < self.l0_soft_files.max(self.l1_fanout) {
            return invalid("max_rewrite_files must cover l0_soft_files and l1_fanout");
        }
        if self.max_rewrite_bytes == 0 || self.max_l0_rewrite_bytes == 0 {
            return invalid("max_rewrite_bytes and max_l0_rewrite_bytes must be positive");
        }
        if self.max_l0_rewrite_files < self.l0_soft_files {
            return invalid("max_l0_rewrite_files must cover l0_soft_files");
        }
        if self.stop_multiple < 2 {
            return invalid("stop_multiple must be at least 2");
        }
        if self.max_snapshots == 0 {
            return invalid("max_snapshots must be positive");
        }
        if self.soft_expirable_snapshots == 0
            || self.soft_expirable_snapshots > self.hard_expirable_snapshots
        {
            return invalid("soft_expirable_snapshots must be positive and at most the hard one");
        }
        if self.soft_manifests < 2 || self.hard_excess_manifests == 0 {
            return invalid("soft_manifests must be at least 2 and hard_excess_manifests positive");
        }
        Ok(())
    }
}

/// How the scheduler paces its work.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchedulerConfig {
    /// Actions that run at once, over all tables, side passes included. Default: 2.
    pub max_concurrent_jobs: usize,
    /// Whether a table whose action runs may run an L0 pass beside it, over files that
    /// action does not read: a long rewrite then does not hold back the merges that keep
    /// the table's file count down. Default: true.
    pub side_passes: bool,
    /// How often the table list is refreshed and tables with new commits are looked at.
    /// Default: 60 seconds.
    pub sweep_interval: Duration,
    /// How often a table with no reported commit is looked at anyway, for commits made
    /// outside the server and for debt that only time creates. Default: 10 minutes.
    pub idle_recheck_interval: Duration,
    /// The least time between two looks at a table that reported commits ask for.
    /// Default: 1 second.
    pub min_check_interval: Duration,
    /// Wait after a first failure. Each further failure doubles it. Default: 1 second.
    pub backoff_base: Duration,
    /// The longest wait after a failure. Default: 5 minutes.
    pub backoff_max: Duration,
    /// Conflicts in a row that are retried at once on fresh state. The next one backs off
    /// like a failure. Default: 3.
    pub max_conflict_retries: u32,
    /// How long shutdown waits for running actions before it cancels them. Default: 5
    /// seconds.
    pub shutdown_grace: Duration,
    /// Runs kept per table in the status. Default: 8.
    pub recent_runs: usize,
    /// Seed of the backoff jitter. `None` seeds from the system. Default: `None`.
    pub jitter_seed: Option<u64>,
}

impl Default for SchedulerConfig {
    fn default() -> Self {
        Self {
            max_concurrent_jobs: 2,
            side_passes: true,
            sweep_interval: Duration::from_secs(60),
            idle_recheck_interval: Duration::from_secs(10 * 60),
            min_check_interval: Duration::from_secs(1),
            backoff_base: Duration::from_secs(1),
            backoff_max: Duration::from_secs(5 * 60),
            max_conflict_retries: 3,
            shutdown_grace: Duration::from_secs(5),
            recent_runs: 8,
            jitter_seed: None,
        }
    }
}

impl SchedulerConfig {
    pub fn validate(&self) -> Result<()> {
        let invalid = |message: &str| Err(MaintenanceError::InvalidConfig(message.to_string()));
        if self.max_concurrent_jobs == 0 {
            return invalid("max_concurrent_jobs must be positive");
        }
        if self.sweep_interval.is_zero() || self.idle_recheck_interval.is_zero() {
            return invalid("sweep_interval and idle_recheck_interval must be positive");
        }
        if self.backoff_base.is_zero() || self.backoff_base > self.backoff_max {
            return invalid("backoff_base must be positive and at most backoff_max");
        }
        Ok(())
    }
}

/// Everything [`crate::Scheduler::start`] needs.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MaintenanceConfig {
    pub policy: PolicyConfig,
    pub scheduler: SchedulerConfig,
}

impl MaintenanceConfig {
    pub fn validate(&self) -> Result<()> {
        self.policy.validate()?;
        self.scheduler.validate()
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn defaults_are_valid() {
        MaintenanceConfig::default().validate().unwrap();
    }

    #[test]
    fn hard_thresholds_must_leave_room_for_a_pass() {
        let config = PolicyConfig {
            hard_small_files: 40,
            ..PolicyConfig::default()
        };
        assert!(config.validate().is_err());
        let config = PolicyConfig {
            hard_small_bytes_targets: 2,
            ..PolicyConfig::default()
        };
        assert!(config.validate().is_err());
        let config = PolicyConfig {
            max_rewrite_files: 8,
            ..PolicyConfig::default()
        };
        assert!(config.validate().is_err());
        let config = PolicyConfig {
            max_l0_rewrite_files: 8,
            ..PolicyConfig::default()
        };
        assert!(config.validate().is_err());
        let config = PolicyConfig {
            stop_multiple: 1,
            ..PolicyConfig::default()
        };
        assert!(config.validate().is_err());
    }

    #[test]
    fn scheduler_limits_are_checked() {
        let config = SchedulerConfig {
            max_concurrent_jobs: 0,
            ..SchedulerConfig::default()
        };
        assert!(config.validate().is_err());
        let config = SchedulerConfig {
            backoff_base: Duration::from_secs(600),
            ..SchedulerConfig::default()
        };
        assert!(config.validate().is_err());
    }
}
