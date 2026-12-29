//! Which files of a table to compact next, modeled on ClickHouse's `SimpleMergeSelector`.
//!
//! Within one partition the candidates are contiguous runs, by data sequence number, of the
//! files below the size at which a file is done, at most [`Policy::max_files_per_run`] files
//! and [`Policy::max_bytes_per_run`] bytes. A run may be merged only if it is balanced: its
//! size is at least `base` times that of its largest file, with [`Policy::file_cost`] added to
//! the size of every file so that tiny files are not free. Urgency lowers `base` towards
//! [`Policy::min_base`] as the partition's unfinished files grow in number and as the youngest
//! file of the run ages, and once the partition has had no append for [`Policy::idle_after`]
//! any run may be merged, so that a partition that stops receiving writes converges to few
//! files. Prefer one pass when an idle partition's unfinished files fit the run limits and
//! total at most [`Policy::min_file_size`]. Otherwise take the run that rewrites the fewest
//! bytes per file removed.

use std::time::Duration;

use serde::Serialize;

use crate::counts::{PartitionFiles, PartitionId, TableFileCounts};
use crate::policy::Policy;
use crate::pressure::partition_pressure;

/// A run of files of one partition to merge into files of the target size.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Run {
    pub partition: PartitionId,
    pub partition_name: String,
    pub paths: Vec<String>,
    pub bytes: u64,
    /// The files the merge writes.
    pub outputs: usize,
    /// The bytes rewritten per file removed, with the cost of every file added: lower is
    /// better.
    pub score: f64,
}

impl Run {
    /// The files that the merge removes: those it reads less those it writes.
    pub fn removes(&self) -> usize {
        self.paths.len().saturating_sub(self.outputs)
    }
}

/// The base that runs of a partition with `unfinished` files, whose youngest file is `age`
/// old, must reach: `base` lowered linearly towards `min_base` by the more urgent of the two.
pub fn effective_base(policy: &Policy, unfinished: usize, age: Duration) -> f64 {
    let (from, to) = policy.urgent_files;
    let by_count = if unfinished <= from {
        0.0
    } else if unfinished >= to || to == from {
        1.0
    } else {
        (unfinished - from) as f64 / (to - from) as f64
    };
    let (from, to) = policy.urgent_age;
    let by_age = if age <= from {
        0.0
    } else if age >= to || to == from {
        1.0
    } else {
        (age - from).as_secs_f64() / (to - from).as_secs_f64()
    };
    let urgency = by_count.max(by_age);
    policy.base - (policy.base - policy.min_base) * urgency
}

/// Whether a partition whose newest append was at `last_append_ms` has been idle at `now_ms`
/// for long enough that any run of it may be merged.
pub fn idle(policy: &Policy, last_append_ms: Option<i64>, now_ms: i64) -> bool {
    last_append_ms.is_none_or(|last| {
        u64::try_from(now_ms.saturating_sub(last)).unwrap_or(0)
            >= u64::try_from(policy.idle_after.as_millis()).unwrap_or(u64::MAX)
    })
}

/// The best run of `partition` to merge at `now_ms`, if any may be merged.
pub fn select_in_partition(
    id: &PartitionId,
    partition: &PartitionFiles,
    policy: &Policy,
    now_ms: i64,
) -> Option<Run> {
    let files = &partition.unfinished;
    if files.len() < 2 {
        return None;
    }
    let idle = idle(policy, partition.last_append_ms, now_ms);
    let cost = policy.file_cost as f64;
    let target = policy.target_file_size.max(1);
    let mut best: Option<(f64, usize, usize, u64, usize)> = None;
    'runs: for start in 0..files.len() - 1 {
        let mut bytes = 0u64;
        let mut largest = 0u64;
        let mut youngest = i64::MIN;
        for end in start..files.len() {
            let file = &files[end];
            let count = end - start + 1;
            if count > policy.max_files_per_run
                || bytes.saturating_add(file.size) > policy.max_bytes_per_run && count > 1
            {
                break;
            }
            bytes = bytes.saturating_add(file.size);
            largest = largest.max(file.size);
            youngest = youngest.max(file.added_ms);
            if count < 2 {
                continue;
            }
            let outputs = usize::try_from(bytes.div_ceil(target))
                .unwrap_or(usize::MAX)
                .max(1);
            if outputs >= count {
                continue;
            }
            let weighed = bytes as f64 + cost * count as f64;
            if !idle {
                let age = Duration::from_millis(
                    u64::try_from(now_ms.saturating_sub(youngest)).unwrap_or(0),
                );
                let base = effective_base(policy, files.len(), age);
                if weighed < base * (largest as f64 + cost) {
                    continue;
                }
            }
            let score = weighed / (count - outputs) as f64;
            let candidate = (score, start, end, bytes, outputs);
            // If even the whole idle run is at or below the completion threshold,
            // a cheaper partial merge would leave another small file to rewrite.
            if idle && count == files.len() && bytes <= policy.min_file_size {
                best = Some(candidate);
                break 'runs;
            }
            if best.is_none_or(|(best_score, ..)| score < best_score) {
                best = Some(candidate);
            }
        }
    }
    let (score, start, end, bytes, outputs) = best?;
    Some(Run {
        partition: id.clone(),
        partition_name: partition.name.clone(),
        paths: files[start..=end]
            .iter()
            .map(|file| file.path.clone())
            .collect(),
        bytes,
        outputs,
        score,
    })
}

/// The runs of the table to merge together at `now_ms`: the best run of each partition that has
/// one, best first, as many as fit in [`Policy::max_bytes_per_run`] together. One action then
/// keeps up with a table whose commits each write to many partitions.
pub fn select(counts: &TableFileCounts, policy: &Policy, now_ms: i64) -> Vec<Run> {
    let mut runs: Vec<_> = counts
        .partitions
        .iter()
        .filter_map(|(id, partition)| {
            let run = select_in_partition(id, partition, policy, now_ms)?;
            Some((partition_pressure(partition, policy), run))
        })
        .collect();
    runs.sort_by(|(pa, a), (pb, b)| pb.cmp(pa).then_with(|| a.score.total_cmp(&b.score)));
    let mut bytes = 0u64;
    let mut chosen = vec![];
    for (_, run) in runs {
        if !chosen.is_empty() && bytes.saturating_add(run.bytes) > policy.max_bytes_per_run {
            continue;
        }
        bytes = bytes.saturating_add(run.bytes);
        chosen.push(run);
    }
    chosen
}
