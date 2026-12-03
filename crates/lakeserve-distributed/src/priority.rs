//! Query priorities: a query whose scans read much runs in the background, at a lower OS priority
//! than the others, so that short queries keep their latency beside it.

use std::sync::Arc;

use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::physical_plan::ExecutionPlan;
use lakeserve_common_datafusion::scan::parquet_scan;

/// The priority a query runs at, on the coordinator and on its workers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum QueryPriority {
    Interactive,
    Background,
}

impl QueryPriority {
    /// The priority of `plan`: in the background if its scans read more than
    /// `scan_bytes_threshold` bytes.
    pub(crate) fn of(plan: &Arc<dyn ExecutionPlan>, scan_bytes_threshold: u64) -> Self {
        if scanned_bytes(plan) > scan_bytes_threshold {
            Self::Background
        } else {
            Self::Interactive
        }
    }
}

/// The bytes of the files that a plan's scans read.
fn scanned_bytes(plan: &Arc<dyn ExecutionPlan>) -> u64 {
    let mut bytes = 0;
    let _ = plan.apply(|node| {
        if let Some((config, _)) = parquet_scan(node) {
            bytes += config
                .file_groups
                .iter()
                .flat_map(|group| group.iter())
                .map(|file| match &file.range {
                    Some(range) => (range.end - range.start).max(0) as u64,
                    None => file.object_meta.size,
                })
                .sum::<u64>();
        }
        Ok(TreeNodeRecursion::Continue)
    });
    bytes
}

#[cfg(test)]
mod tests {
    use datafusion::datasource::listing::PartitionedFile;

    use super::*;
    use crate::test::parquet_scan_of;

    /// A scan of files of `sizes` bytes, the last read only for its first MiB.
    fn scan(sizes: &[u64]) -> Arc<dyn ExecutionPlan> {
        let mut files: Vec<PartitionedFile> = sizes
            .iter()
            .enumerate()
            .map(|(i, &size)| PartitionedFile::new(format!("f{i}.parquet"), size))
            .collect();
        if let Some(last) = files.last_mut() {
            *last = last.clone().with_range(0, 1 << 20);
        }
        parquet_scan_of(files, None)
    }

    #[test]
    fn a_query_reading_more_than_the_threshold_runs_in_the_background() {
        // The last file is read for its first MiB only.
        assert_eq!(scanned_bytes(&scan(&[1000, 5 << 30])), 1000 + (1 << 20));
        let of = |sizes: &[u64]| QueryPriority::of(&scan(sizes), 1 << 30);
        assert_eq!(of(&[512 << 20, 5 << 30]), QueryPriority::Interactive);
        assert_eq!(of(&[1 << 30, 1 << 20, 0]), QueryPriority::Background);
    }
}
