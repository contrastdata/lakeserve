//! What maintenance should do next to a table: the backlog it has and the actions that are due,
//! most pressing first.

use std::time::Duration;

use serde::Serialize;

use crate::compaction::{Run, select};
use crate::counts::TableFileCounts;
use crate::policy::Policy;
use crate::pressure::{PressureLevel, partition_pressure};

/// The least time between two expiries that the count of snapshots asks for.
const EXPIRE_FOR_COUNT_INTERVAL: Duration = Duration::from_secs(60);

/// One maintenance action on a table.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "snake_case", tag = "action")]
pub enum Action {
    /// `rewrite_data_files` over exactly the files of these runs, into files of the target
    /// size, sorted in the table's sort order when it has one.
    Compact {
        runs: Vec<Run>,
    },
    /// `rewrite_data_files` of the data files with too many deletes, in the named partitions,
    /// and the removal of the delete files that no longer apply.
    RemoveDeletes {
        partitions: Vec<String>,
    },
    /// `expire_snapshots` by the table's retention, and of the snapshots older than
    /// `older_than_ms` if set, as the cap on their count asks.
    ExpireSnapshots {
        older_than_ms: Option<i64>,
    },
    /// `compute_table_stats` of the current snapshot.
    ComputeStats,
    RemoveOrphanFiles,
}

impl Action {
    /// A short name of the kind of action, for status and metrics.
    pub fn kind(&self) -> &'static str {
        match self {
            Action::Compact { .. } => "compact",
            Action::RemoveDeletes { .. } => "remove_deletes",
            Action::ExpireSnapshots { .. } => "expire_snapshots",
            Action::ComputeStats => "compute_stats",
            Action::RemoveOrphanFiles => "remove_orphan_files",
        }
    }
}

/// When maintenance last ran the actions whose runs are spaced out, in milliseconds since the
/// epoch; kept by the scheduler and forgotten on restart.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct LastRuns {
    pub expire_ms: Option<i64>,
    pub stats_ms: Option<i64>,
    pub deletes_ms: Option<i64>,
    pub orphan_ms: Option<i64>,
}

/// The maintenance a table is behind on.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct Backlog {
    pub partitions: usize,
    pub data_files: u64,
    pub unfinished_files: usize,
    /// The unfinished files that compactions could merge.
    pub mergeable_files: usize,
    pub unfinished_bytes: u64,
    /// The most mergeable files of one partition, by which inserts are pushed back on.
    pub peak_mergeable_files: usize,
    pub pressure: Option<PressureLevel>,
    pub snapshots: usize,
    pub delete_files: u64,
    pub stale_statistics: bool,
}

/// What maintenance should do next to a table.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct Plan {
    pub backlog: Backlog,
    /// The actions that are due, the next one first.
    pub actions: Vec<Action>,
}

impl Plan {
    /// The next action, if any is due.
    pub fn next(&self) -> Option<&Action> {
        self.actions.first()
    }
}

/// What maintenance should do next to the table of `counts` at `now_ms`, by `policy`, given
/// when it last ran the actions that are spaced out.
pub fn plan(counts: &TableFileCounts, policy: &Policy, now_ms: i64, last: &LastRuns) -> Plan {
    let elapsed = |at: Option<i64>, interval: Duration| {
        at.is_none_or(|at| {
            u64::try_from(now_ms.saturating_sub(at)).unwrap_or(0)
                >= u64::try_from(interval.as_millis()).unwrap_or(u64::MAX)
        })
    };
    let pressure = counts
        .partitions
        .values()
        .map(|partition| partition_pressure(partition, policy))
        .max();
    let stale_statistics = counts.records > 0
        && (!counts.statistics.present
            || counts.statistics.unreflected_rows > 0
                && counts.statistics.unreflected_rows as f64
                    >= policy.stats_changed_ratio * counts.records as f64);
    let backlog = Backlog {
        partitions: counts.partitions.size(),
        data_files: counts.data_files().0,
        unfinished_files: counts.unfinished_files(),
        mergeable_files: counts
            .partitions
            .values()
            .map(|p| p.mergeable(policy))
            .sum(),
        unfinished_bytes: counts
            .partitions
            .values()
            .map(|p| p.unfinished_bytes())
            .sum(),
        peak_mergeable_files: counts
            .partitions
            .values()
            .map(|p| p.mergeable(policy))
            .max()
            .unwrap_or(0),
        pressure,
        snapshots: counts.snapshots.len(),
        delete_files: counts.delete_files(),
        stale_statistics,
    };
    let mut actions = vec![];
    let runs = select(counts, policy, now_ms);
    let compaction = (!runs.is_empty()).then_some(Action::Compact { runs });
    if pressure >= Some(PressureLevel::Compact)
        && let Some(compaction) = &compaction
    {
        actions.push(compaction.clone());
    }
    if let Some(expiry) = expiry(counts, policy, now_ms, last) {
        actions.push(expiry);
    }
    if counts.maintained
        && policy.gc_enabled
        && elapsed(
            Some(last.orphan_ms.unwrap_or_default()),
            policy.orphan_interval,
        )
    {
        actions.push(Action::RemoveOrphanFiles);
    }
    if stale_statistics && elapsed(last.stats_ms, policy.stats_min_interval) {
        actions.push(Action::ComputeStats);
    }
    if let Some(compaction) = compaction
        && !actions.contains(&compaction)
    {
        actions.push(compaction);
    }
    let deletes: Vec<String> = counts
        .partitions
        .values()
        .filter(|partition| {
            partition.delete_files > 0
                && (partition.delete_files >= policy.delete_files as u64
                    || partition.records > 0
                        && partition.deleted_records as f64
                            >= policy.delete_ratio * partition.records as f64)
        })
        .map(|partition| partition.name.clone())
        .collect();
    if !deletes.is_empty() && elapsed(last.deletes_ms, policy.delete_min_interval) {
        actions.push(Action::RemoveDeletes {
            partitions: deletes,
        });
    }
    Plan { backlog, actions }
}

/// The expiry that is due, if any: as soon as the table holds more snapshots than the cap, by a
/// tenth, and otherwise every [`Policy::expire_interval`] once a snapshot is past the age the
/// table keeps them for.
fn expiry(
    counts: &TableFileCounts,
    policy: &Policy,
    now_ms: i64,
    last: &LastRuns,
) -> Option<Action> {
    if !policy.gc_enabled || counts.snapshots.len() <= 1 {
        return None;
    }
    let since_last = last
        .expire_ms
        .map(|at| Duration::from_millis(u64::try_from(now_ms.saturating_sub(at)).unwrap_or(0)));
    let slack = policy.max_snapshots / 10;
    if counts.snapshots.len() > policy.max_snapshots.saturating_add(slack)
        && since_last.is_none_or(|since| since >= EXPIRE_FOR_COUNT_INTERVAL)
    {
        let history = counts.history();
        let older_than_ms = history
            .get(policy.max_snapshots - 1)
            .map(|snapshot| snapshot.timestamp_ms);
        return Some(Action::ExpireSnapshots { older_than_ms });
    }
    let cutoff = now_ms
        .saturating_sub(i64::try_from(policy.max_snapshot_age.as_millis()).unwrap_or(i64::MAX));
    let aged = counts
        .snapshots
        .iter()
        .any(|snapshot| snapshot.timestamp_ms < cutoff && Some(snapshot.id) != counts.snapshot_id);
    (aged && since_last.is_none_or(|since| since >= policy.expire_interval)).then_some(
        Action::ExpireSnapshots {
            older_than_ms: None,
        },
    )
}
