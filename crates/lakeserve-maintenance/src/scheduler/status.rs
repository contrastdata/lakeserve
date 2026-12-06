use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use crate::action::{Action, Outcome};
use crate::policy::{Debt, PlanKey, Pressure, Reason};
use crate::table::TableId;

macro_rules! metrics {
    ($($(#[$doc:meta])* $name:ident,)*) => {
        /// Counters over the scheduler's lifetime, all tables together.
        #[derive(Debug, Default)]
        pub struct Metrics {
            $($(#[$doc])* pub $name: AtomicU64,)*
        }

        /// The value of every counter of [`Metrics`] at one moment.
        #[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
        pub struct MetricsSnapshot {
            $($(#[$doc])* pub $name: u64,)*
        }

        impl Metrics {
            pub fn snapshot(&self) -> MetricsSnapshot {
                MetricsSnapshot {
                    $($name: self.$name.load(Ordering::Relaxed),)*
                }
            }
        }
    };
}

metrics! {
    /// Table states read.
    state_reads,
    /// Table states that could not be read.
    state_read_failures,
    /// Listings of the tables under maintenance that failed.
    table_list_failures,
    /// Actions started.
    actions_started,
    /// Of those, L0 passes started beside a table's running action.
    side_actions_started,
    /// Actions that committed.
    actions_succeeded,
    /// Actions that failed, conflicts aside.
    actions_failed,
    /// Actions that lost to a concurrent change of the table.
    conflicts,
    /// Actions that committed without lowering the table's debt.
    stalls,
    /// Data files that rewrites replaced.
    rewritten_data_files,
    /// Data files that rewrites wrote.
    added_data_files,
    /// Bytes of the data files that rewrites replaced.
    rewritten_bytes,
    /// Delete files that rewrites removed.
    removed_delete_files,
    /// Snapshots expired, counted by their manifest lists.
    expired_snapshots,
    /// Manifests that manifest rewrites replaced.
    rewritten_manifests,
    /// Commits reported through `notify_commit`.
    notified_commits,
    /// Data files of those commits.
    notified_files,
    /// Bytes of those files.
    notified_bytes,
    /// Times a table's pressure rose to hard.
    hard_pressure_raised,
    /// Times a table's pressure rose to stop.
    stop_pressure_raised,
}

impl Metrics {
    pub(super) fn add(counter: &AtomicU64, value: u64) {
        counter.fetch_add(value, Ordering::Relaxed);
    }
}

/// What the scheduler is doing with a table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    /// Nothing is due.
    Idle,
    /// Due, waiting for a free slot.
    Queued,
    /// Its state is being read or an action is running.
    Running,
    /// Waiting after a failure.
    Backoff,
}

/// How a run ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunResult {
    Done(Outcome),
    /// Committed, but the table's debt is no lower. The action's key is set aside for a
    /// while.
    NoProgress(Outcome),
    Conflict(String),
    Failed(String),
}

/// One action the scheduler ran.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunRecord {
    pub reason: Reason,
    pub action: Action,
    /// Data files and bytes the policy expected the action to read.
    pub input_files: u64,
    pub input_bytes: u64,
    /// Milliseconds since the epoch.
    pub started_at_ms: i64,
    pub duration: Duration,
    pub result: RunResult,
    /// Whether it ran beside another action of the table.
    pub side: bool,
}

/// Counters of one table since the scheduler started.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TableCounters {
    pub state_reads: u64,
    pub actions: u64,
    /// Of those, L0 passes beside another action.
    pub side_actions: u64,
    pub conflicts: u64,
    pub failures: u64,
    pub stalls: u64,
    pub rewritten_data_files: u64,
    pub added_data_files: u64,
    /// Bytes of data files that rewrites replaced.
    pub rewritten_bytes: u64,
    pub notified_commits: u64,
    pub notified_files: u64,
    /// Bytes of data files that reported commits appended.
    pub notified_bytes: u64,
}

impl TableCounters {
    /// Bytes written per byte appended: one for the append itself plus the rewrites. `None`
    /// before any reported append. Appends that were not reported are not counted, so this
    /// overstates the factor for a table that is also written outside the server.
    pub fn write_amplification(&self) -> Option<f64> {
        (self.notified_bytes > 0)
            .then(|| 1.0 + self.rewritten_bytes as f64 / self.notified_bytes as f64)
    }
}

/// One table in a [`Status`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableStatus {
    pub table: TableId,
    pub pressure: Pressure,
    pub phase: Phase,
    /// The table's tiers and debt at the last read of its state.
    pub debt: Option<Debt>,
    /// When that read finished, in milliseconds since the epoch.
    pub checked_at_ms: Option<i64>,
    /// Failures in a row.
    pub consecutive_failures: u32,
    pub last_error: Option<String>,
    /// Work set aside because it committed without progress.
    pub blocked: Vec<PlanKey>,
    /// The latest runs, newest first.
    pub recent_runs: Vec<RunRecord>,
    pub counters: TableCounters,
}

/// The scheduler at one moment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Status {
    /// Tables whose state is being read or whose action is running.
    pub running: usize,
    pub tables: Vec<TableStatus>,
}

impl Status {
    pub fn table(&self, table: &TableId) -> Option<&TableStatus> {
        self.tables.iter().find(|status| &status.table == table)
    }
}
