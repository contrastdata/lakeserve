//! The numbers that maintenance and insert backpressure go by, as one named policy that a
//! table's properties can override.

use std::collections::HashMap;
use std::time::Duration;

use serde::Serialize;

/// The table property that says Lakeserve maintains the table: `true` to maintain it. It is set
/// when the table is created, and only tables that set it are maintained or pushed back on.
pub const MAINTAINED_PROPERTY: &str = "lakeserve.maintenance.enabled";
/// Opt out of workload-driven rewrites without turning off compaction.
pub const RECLUSTER_PROPERTY: &str = "lakeserve.maintenance.recluster";
/// Iceberg's target size of the data files of a table.
pub const TARGET_FILE_SIZE: &str = "write.target-file-size-bytes";
/// Iceberg's age past which a snapshot expires.
pub const MAX_SNAPSHOT_AGE_MS: &str = "history.expire.max-snapshot-age-ms";
/// Iceberg's count of snapshots of a branch that never expire.
pub const MIN_SNAPSHOTS_TO_KEEP: &str = "history.expire.min-snapshots-to-keep";
/// Iceberg's switch for deleting files that no snapshot reaches; snapshots of a table that turns
/// it off are not expired.
pub const GC_ENABLED: &str = "gc.enabled";

/// The prefix of the table properties that override the policy.
const PREFIX: &str = "lakeserve.maintenance.";

const MIB: u64 = 1 << 20;
const DEFAULT_TARGET_FILE_SIZE: u64 = 512 * MIB;
const DEFAULT_MAX_SNAPSHOT_AGE: Duration = Duration::from_secs(5 * 24 * 60 * 60);

/// Whether a table with `properties` is maintained by Lakeserve.
pub fn is_maintained(properties: &HashMap<String, String>) -> bool {
    properties
        .get(MAINTAINED_PROPERTY)
        .is_some_and(|value| value.trim().eq_ignore_ascii_case("true"))
}

/// How a table is maintained and how inserts into it are pushed back on. [`Policy::default`]
/// is the server's; [`Policy::for_table`] reads a table's overrides, each a table property
/// `lakeserve.maintenance.<name>` named in the field's documentation. A value that does not
/// parse leaves the default.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Policy {
    /// The size of the files a compaction writes: `write.target-file-size-bytes`, 512 MiB
    /// unless the table sets it.
    pub target_file_size: u64,
    /// The size from which size-based compaction leaves a file alone, Iceberg's
    /// `min-file-size-bytes`: 75% of the target unless set (`min-file-size-bytes`).
    pub min_file_size: u64,
    /// Recluster overlapping files after repeated selective reads (`recluster`).
    pub recluster: bool,
    /// The most files one compaction reads, as ClickHouse merges at most 100 parts at once
    /// (`max-files-per-compaction`).
    pub max_files_per_run: usize,
    /// The most bytes one compaction reads, which bounds how long it runs
    /// (`max-bytes-per-compaction`).
    pub max_bytes_per_run: u64,
    /// A run of files may be merged only if its size is at least `base` times its largest
    /// file's (`base`). Higher than ClickHouse's 5, as rewriting Parquet to object storage costs
    /// more per byte than merging parts on a local disk.
    pub base: f64,
    /// The base that urgency lowers `base` to (`min-base`).
    pub min_base: f64,
    /// The bytes added to the size of every file when runs are weighed, so that tiny files are
    /// not free to keep or to merge (`file-cost-bytes`).
    pub file_cost: u64,
    /// The unfinished files of a partition from which the base starts falling, and at which it
    /// reaches `min_base` (`urgent-files-from`, `urgent-files-to`).
    pub urgent_files: (usize, usize),
    /// The age of the youngest file of a run from which the base starts falling, and at which
    /// it reaches `min_base` (`urgent-age-from-ms`, `urgent-age-to-ms`).
    pub urgent_age: (Duration, Duration),
    /// How long a partition must have had no append for any run of it to be merged, so that a
    /// partition that stops receiving writes converges to few files (`idle-after-ms`).
    pub idle_after: Duration,
    /// The mergeable unfinished files of a partition at which inserts into the table slow down:
    /// the interval between their commits grows (`slow-inserts-files`).
    pub slow_files: usize,
    /// The mergeable unfinished files of a partition at which inserts are rejected with a hint
    /// to retry (`reject-inserts-files`).
    pub reject_files: usize,
    /// The interval added between insert commits just below `reject_files`; it grows linearly
    /// from nothing at `slow_files` (`slow-inserts-max-delay-ms`).
    pub max_insert_delay: Duration,
    /// How long a rejected insert is told to wait before it retries (`reject-retry-after-ms`).
    pub reject_retry_after: Duration,
    /// The most snapshots a table keeps however young they are, so that a table that commits
    /// every second does not grow its metadata without bound (`max-snapshots`).
    pub max_snapshots: usize,
    /// `history.expire.max-snapshot-age-ms`: 5 days unless the table sets it.
    pub max_snapshot_age: Duration,
    /// `gc.enabled`: whether snapshots may be expired at all.
    pub gc_enabled: bool,
    /// How often snapshots are expired by age when the count is under `max_snapshots`
    /// (`expire-interval-ms`).
    pub expire_interval: Duration,
    pub orphan_interval: Duration,
    /// The share of the table's rows that its statistics may not reflect before they are
    /// computed again (`stats-changed-ratio`).
    pub stats_changed_ratio: f64,
    /// The least time between two computations of a table's statistics
    /// (`stats-min-interval-ms`).
    pub stats_min_interval: Duration,
    /// The delete files of a partition, or the share of its rows they delete, from which its
    /// data files are rewritten without the deleted rows (`delete-files`, `delete-ratio`).
    pub delete_files: usize,
    pub delete_ratio: f64,
    /// The least time between two rewrites of a table's files for their deletes
    /// (`delete-min-interval-ms`).
    pub delete_min_interval: Duration,
}

impl Default for Policy {
    fn default() -> Self {
        Self {
            target_file_size: DEFAULT_TARGET_FILE_SIZE,
            min_file_size: DEFAULT_TARGET_FILE_SIZE / 4 * 3,
            recluster: true,
            max_files_per_run: 100,
            max_bytes_per_run: 4 << 30,
            base: 8.0,
            min_base: 2.0,
            file_cost: 4 * MIB,
            urgent_files: (16, 64),
            urgent_age: (Duration::from_secs(10), Duration::from_secs(60 * 60)),
            idle_after: Duration::from_secs(60 * 60),
            slow_files: 150,
            reject_files: 300,
            max_insert_delay: Duration::from_secs(2),
            reject_retry_after: Duration::from_secs(10),
            max_snapshots: 500,
            max_snapshot_age: DEFAULT_MAX_SNAPSHOT_AGE,
            gc_enabled: true,
            expire_interval: Duration::from_secs(60 * 60),
            orphan_interval: Duration::from_secs(24 * 60 * 60),
            stats_changed_ratio: 0.1,
            stats_min_interval: Duration::from_secs(5 * 60),
            delete_files: 16,
            delete_ratio: 0.3,
            delete_min_interval: Duration::from_secs(10 * 60),
        }
    }
}

impl Policy {
    /// The policy of a table with `properties`: the default with the table's overrides.
    pub fn for_table(properties: &HashMap<String, String>) -> Self {
        Self::default().with_properties(properties)
    }

    /// This policy with the overrides of a table with `properties`.
    pub fn with_properties(mut self, properties: &HashMap<String, String>) -> Self {
        let get = |name: &str| properties.get(name).map(|value| value.trim());
        let own = |name: &str| get(&format!("{PREFIX}{name}"));
        let number = |name: &str, default| {
            own(name)
                .and_then(|value| value.parse::<f64>().ok())
                .filter(|value| value.is_finite() && *value >= 0.0)
                .unwrap_or(default)
        };
        let ms = |name: &str| {
            own(name)
                .and_then(|value| value.parse::<u64>().ok())
                .map(Duration::from_millis)
        };
        let target = get(TARGET_FILE_SIZE)
            .and_then(|value| value.parse::<u64>().ok())
            .filter(|size| *size > 0);
        if let Some(target) = target {
            self.target_file_size = target;
            self.min_file_size = target - target.div_ceil(4);
        }
        set(&mut self.min_file_size, own("min-file-size-bytes"));
        self.min_file_size = self.min_file_size.min(self.target_file_size - 1);
        if let Some(enabled) = get(RECLUSTER_PROPERTY) {
            if enabled.eq_ignore_ascii_case("false") {
                self.recluster = false;
            } else if enabled.eq_ignore_ascii_case("true") {
                self.recluster = true;
            }
        }
        set(&mut self.max_files_per_run, own("max-files-per-compaction"));
        self.max_files_per_run = self.max_files_per_run.max(2);
        set(&mut self.max_bytes_per_run, own("max-bytes-per-compaction"));
        self.base = number("base", self.base);
        self.min_base = number("min-base", self.min_base);
        self.base = self.base.max(1.0);
        self.min_base = self.min_base.clamp(1.0, self.base);
        set(&mut self.file_cost, own("file-cost-bytes"));
        set(&mut self.urgent_files.0, own("urgent-files-from"));
        set(&mut self.urgent_files.1, own("urgent-files-to"));
        self.urgent_files.1 = self.urgent_files.1.max(self.urgent_files.0);
        if let Some(from) = ms("urgent-age-from-ms") {
            self.urgent_age.0 = from;
        }
        if let Some(to) = ms("urgent-age-to-ms") {
            self.urgent_age.1 = to;
        }
        self.urgent_age.1 = self.urgent_age.1.max(self.urgent_age.0);
        if let Some(idle) = ms("idle-after-ms") {
            self.idle_after = idle;
        }
        set(&mut self.slow_files, own("slow-inserts-files"));
        set(&mut self.reject_files, own("reject-inserts-files"));
        self.reject_files = self.reject_files.max(self.slow_files);
        if let Some(delay) = ms("slow-inserts-max-delay-ms") {
            self.max_insert_delay = delay;
        }
        if let Some(retry) = ms("reject-retry-after-ms") {
            self.reject_retry_after = retry;
        }
        set(&mut self.max_snapshots, own("max-snapshots"));
        self.max_snapshots = self.max_snapshots.max(1);
        if let Some(age) = get(MAX_SNAPSHOT_AGE_MS).and_then(|value| value.parse::<u64>().ok()) {
            self.max_snapshot_age = Duration::from_millis(age);
        }
        if let Some(enabled) = get(GC_ENABLED) {
            self.gc_enabled = enabled.eq_ignore_ascii_case("true");
        }
        if let Some(interval) = ms("expire-interval-ms") {
            self.expire_interval = interval;
        }
        if let Some(interval) = ms("orphan-interval-ms").filter(|interval| !interval.is_zero()) {
            self.orphan_interval = interval;
        }
        self.stats_changed_ratio = number("stats-changed-ratio", self.stats_changed_ratio);
        if let Some(interval) = ms("stats-min-interval-ms") {
            self.stats_min_interval = interval;
        }
        set(&mut self.delete_files, own("delete-files"));
        let ratio = number("delete-ratio", self.delete_ratio);
        if ratio > 0.0 && ratio <= 1.0 {
            self.delete_ratio = ratio;
        }
        if let Some(interval) = ms("delete-min-interval-ms") {
            self.delete_min_interval = interval;
        }
        self
    }

    /// Whether a data file of `size` bytes is unfinished: below the size at which a file is
    /// done.
    pub fn unfinished(&self, size: u64) -> bool {
        size < self.min_file_size
    }
}

fn set<T: std::str::FromStr>(field: &mut T, value: Option<&str>) {
    if let Some(value) = value.and_then(|value| value.parse().ok()) {
        *field = value;
    }
}
