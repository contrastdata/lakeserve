//! How inserts into a maintained table wait for its compaction: by partition, counting only the
//! unfinished files that a compaction could merge, so that a table with many partitions of one
//! small file each is no backlog at all.

use std::time::Duration;

use serde::Serialize;

use crate::counts::{PartitionFiles, TableFileCounts};
use crate::policy::Policy;

/// The backlog of one partition, in three levels past none.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PressureLevel {
    None,
    /// The partition has enough unfinished files that maintenance compacts it before anything
    /// else of the table: as many as [`Policy::urgent_files`] starts from.
    Compact,
    /// Inserts slow down: the interval between their commits grows.
    Slow,
    /// Inserts are rejected with a hint to retry.
    Reject,
}

/// What an insert into a table does about its backlog of compaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum InsertPressure {
    None,
    /// The next commit to the table waits this much longer than it otherwise would.
    Slow {
        extra_interval: Duration,
    },
    /// The insert is rejected; the client should retry after this long.
    Reject {
        retry_after: Duration,
    },
}

/// The pressure level of a partition.
pub fn partition_pressure(partition: &PartitionFiles, policy: &Policy) -> PressureLevel {
    pressure_level(partition.mergeable(policy), policy)
}

pub(crate) fn pressure_level(mergeable: usize, policy: &Policy) -> PressureLevel {
    if mergeable == 0 {
        PressureLevel::None
    } else if mergeable >= policy.reject_files {
        PressureLevel::Reject
    } else if mergeable >= policy.slow_files {
        PressureLevel::Slow
    } else if mergeable > policy.urgent_files.0 {
        PressureLevel::Compact
    } else {
        PressureLevel::None
    }
}

/// What an insert into the table of `counts` does about the most backlogged of its partitions.
/// Tables that Lakeserve does not maintain are never pushed back on.
pub fn insert_pressure(counts: &TableFileCounts, policy: &Policy) -> InsertPressure {
    if !counts.maintained {
        return InsertPressure::None;
    }
    let mergeable = counts
        .partitions
        .values()
        .map(|partition| partition.mergeable(policy))
        .max()
        .unwrap_or(0);
    if mergeable == 0 {
        return InsertPressure::None;
    }
    if mergeable >= policy.reject_files {
        return InsertPressure::Reject {
            retry_after: policy.reject_retry_after,
        };
    }
    if mergeable < policy.slow_files {
        return InsertPressure::None;
    }
    let span = (policy.reject_files - policy.slow_files).max(1) as f64;
    let share = ((mergeable - policy.slow_files + 1) as f64 / span).min(1.0);
    InsertPressure::Slow {
        extra_interval: policy.max_insert_delay.mul_f64(share),
    }
}
