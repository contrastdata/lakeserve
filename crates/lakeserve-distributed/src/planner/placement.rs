//! Placing a leaf stage's splits on the workers that cache them.
//!
//! A leaf stage whose scans read their files in groups of buckets places whole groups instead:
//! group `i` of every scan on the same worker, which reads all the groups' files and none of the
//! others'.

use std::cmp::Ordering;
use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use datafusion::common::Result;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfigBuilder};
use datafusion::datasource::source::DataSourceExec;
use datafusion::physical_plan::ExecutionPlan;
use lakeserve_common_datafusion::scan::{MAX_PLANNED_FILES, PlannedReads};
use lakeserve_common_datafusion::utils::plan::node_id;
use lakeserve_mesh::WorkerInfo;
use lakeserve_mesh::proto::{PlannedFile, PlannedRead};

use super::StagePlanner;
use super::qualify::{
    PartitionedScan, bytes_before_pruning, key_groups, replicated_scan_bytes, scan_files,
};
use super::split::{
    Split, by_owned_bytes, divide_splits, group_splits, ranked_workers, split_files,
};
use super::write::writer_partitions;
use crate::load::LOAD_BOUND;
use crate::parts::free_scans;

/// A task ships what planning read of its files only within this many bytes, which a lookup that
/// planning narrowed to a few files stays within.
const MAX_PLANNED_BYTES: usize = 4 << 20;

/// A leaf stage's splits assigned to one worker.
pub(super) struct Assignment {
    pub(super) worker: usize,
    /// Splits by scan node.
    pub(super) splits: BTreeMap<usize, Vec<Split>>,
    /// The bucket groups the worker reads of every scan, if the scans read their files in such
    /// groups.
    pub(super) groups: Option<Vec<usize>>,
    /// The workers to rerun on, in order.
    pub(super) fallbacks: Vec<usize>,
}

impl Assignment {
    pub(super) fn split_count(&self) -> usize {
        self.splits.values().map(Vec::len).sum()
    }

    pub(super) fn bytes(&self) -> u64 {
        self.splits.values().flatten().map(|s| s.bytes).sum()
    }

    /// The files of the splits, each with the object store URL of its scan in `urls`.
    pub(super) fn files<'a>(
        &'a self,
        urls: &'a BTreeMap<usize, &'a str>,
    ) -> impl Iterator<Item = (&'a str, &'a PartitionedFile)> {
        self.splits.iter().flat_map(move |(scan, splits)| {
            let url = urls[scan];
            splits.iter().map(move |split| (url, &split.file))
        })
    }
}

impl StagePlanner<'_> {
    /// Assigns the splits of a leaf stage's partitioned scans to workers: each on its own, or
    /// those of a bucket group of every scan together.
    pub(super) fn place_leaf(&self, partitioned: &[PartitionedScan<'_>]) -> Vec<Assignment> {
        let units: Vec<Unit> = match key_groups(partitioned).flatten() {
            Some(count) => (0..count)
                .map(|group| Unit {
                    group: Some(group),
                    splits: partitioned
                        .iter()
                        .flat_map(|scan| {
                            split_files(scan.config.file_groups[group].iter())
                                .into_iter()
                                .map(|split| (scan.node, split))
                        })
                        .collect(),
                })
                .filter(|unit| !unit.splits.is_empty())
                .collect(),
            None => partitioned
                .iter()
                .flat_map(|scan| {
                    let mut splits = split_files(scan_files(scan.config));
                    // A scan that join pruning cut is divided at row groups until its splits
                    // could fill the workers' cores: fewer, whole ranges would leave workers
                    // idle. Each piece keeps its range's place.
                    let cores: usize = self.workers.iter().map(|w| w.cores as usize).sum();
                    if self.options.join_pruning_placement
                        && bytes_before_pruning(scan.config).is_some()
                        && splits.len() < cores
                    {
                        let before = splits.len();
                        splits = divide_splits(splits, cores);
                        log::debug!(
                            "join pruning: a pruned scan's {before} ranges divided into {}",
                            splits.len()
                        );
                    }
                    splits.into_iter().map(|split| Unit {
                        group: None,
                        splits: vec![(scan.node, split)],
                    })
                })
                .collect(),
        };
        // A scan that join pruning cut weighs what its join sees, as its own filter would have
        // cut it: as much as before pruning.
        let bytes: u64 = partitioned
            .iter()
            .map(|scan| {
                bytes_before_pruning(scan.config)
                    .filter(|_| self.options.join_pruning_placement)
                    .unwrap_or_else(|| replicated_scan_bytes(scan.config, &scan_files(scan.config)))
            })
            .sum();
        let count = units.len();
        let single = bytes <= self.options.single_worker_threshold;
        let assignments = assign(self.workers, units, single);
        log::debug!(
            "query {}: placed {count} units of {bytes} bytes (single {single}) as {:?}",
            self.query.id,
            assignments
                .iter()
                .map(|a| (
                    self.workers[a.worker].id.as_str(),
                    a.split_count(),
                    a.bytes()
                ))
                .collect::<Vec<_>>()
        );
        assignments
    }

    /// The leaf stage with each partitioned scan reading only the assigned splits, in
    /// `scan_partitions_per_core` partitions per core of the worker, or one per core in a stage
    /// that writes, dividing splits at row groups to fill them; or, if it reads bucket groups, in
    /// its groups with those of other workers empty. A scan whose partitions the plan fixes, such
    /// as the build side of a collected join, keeps as many as it was planned with.
    ///
    /// A writing stage's writers take its rows round-robin from all of the scan's partitions at
    /// once, and each partition holds the bytes and pages of the row group it decodes, which no
    /// reservation counts, while the writers encode slower than the scan decodes: in more
    /// partitions than cores, a worker would hold far more than its memory budget.
    pub(super) fn with_splits(
        &self,
        stage: &Arc<dyn ExecutionPlan>,
        partitioned: &[PartitionedScan<'_>],
        assignment: Assignment,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let per_core = match writer_partitions(stage)? {
            Some(_) => 1,
            None => self.options.scan_partitions_per_core,
        };
        let partitions = self.workers[assignment.worker].cores as usize * per_core;
        let free = free_scans(stage)?;
        let mut splits = assignment.splits;
        Arc::clone(stage)
            .transform_up(|node| {
                let id = node_id(&node);
                let Some(scan) = partitioned.iter().find(|scan| scan.node == id) else {
                    return Ok(Transformed::no(node));
                };
                let partitions = match free.iter().any(|free| Arc::ptr_eq(free, &node)) {
                    true => partitions,
                    false => scan.config.file_groups.len().max(1),
                };
                // A worker reads none of a scan whose splits all went elsewhere.
                let mine = splits.remove(&id).unwrap_or_default();
                let groups = match &assignment.groups {
                    Some(groups) => (0..scan.config.file_groups.len())
                        .map(|group| match groups.contains(&group) {
                            true => scan.config.file_groups[group].clone(),
                            false => FileGroup::new(vec![]),
                        })
                        .collect(),
                    None => group_splits(divide_splits(mine, partitions), partitions),
                };
                let config = FileScanConfigBuilder::from(scan.config.clone())
                    .with_file_groups(groups)
                    .build();
                Ok(Transformed::yes(
                    DataSourceExec::from_data_source(config) as Arc<dyn ExecutionPlan>
                ))
            })
            .map(|t| t.data)
    }
}

/// What placement assigns to one worker: a split, or the splits of a bucket group of every scan.
struct Unit {
    group: Option<usize>,
    /// Splits with their scan nodes.
    splits: Vec<(usize, Split)>,
}

impl Unit {
    fn bytes(&self) -> u64 {
        self.splits.iter().map(|(_, s)| s.bytes).sum()
    }

    /// The split that ranks the workers for the unit, the largest.
    fn largest(&self) -> Option<&Split> {
        self.splits
            .iter()
            .map(|(_, s)| s)
            .min_by(|a, b| largest_first(a, b))
    }
}

/// Assigns units to workers by rendezvous hashing of their largest splits with bounded loads,
/// largest first.
///
/// A unit goes to the highest-ranked worker whose bytes stay within [`LOAD_BOUND`] of its cores'
/// share, so that no worker holds up the query while placement changes little with the
/// membership. A `single` worker takes all its ranges together.
fn assign(workers: &[WorkerInfo], mut units: Vec<Unit>, single: bool) -> Vec<Assignment> {
    let rank = |unit: &Unit| match unit.largest() {
        Some(split) => ranked_workers(
            workers,
            split.file.object_meta.location.as_ref(),
            split.range,
        ),
        None => (0..workers.len()).collect(),
    };
    let total: u64 = units.iter().map(Unit::bytes).sum();
    let largest = units.iter().max_by_key(|unit| unit.bytes());
    let single = single.then(|| {
        by_owned_bytes(
            workers,
            units
                .iter()
                .flat_map(|unit| unit.splits.iter().map(|(_, s)| s)),
        )
        .into_iter()
        .map(|(w, _)| w)
        .collect::<Vec<_>>()
    });
    let caps = load_caps(workers, total, largest.map_or(0, Unit::bytes));
    units.sort_by(|a, b| {
        b.bytes()
            .cmp(&a.bytes())
            .then_with(|| match (a.largest(), b.largest()) {
                (Some(a), Some(b)) => largest_first(a, b),
                _ => Ordering::Equal,
            })
    });
    let mut load = vec![0u64; workers.len()];
    let mut assignments: Vec<Assignment> = (0..workers.len())
        .map(|worker| Assignment {
            worker,
            splits: BTreeMap::new(),
            groups: None,
            fallbacks: vec![],
        })
        .collect();
    for unit in units {
        let bytes = unit.bytes();
        let (ranking, owner) = match &single {
            Some(ranking) => (ranking.clone(), ranking[0]),
            None => {
                let ranking = rank(&unit);
                let owner = ranking
                    .iter()
                    .copied()
                    .find(|&w| load[w] + bytes <= caps[w])
                    .unwrap_or(ranking[0]);
                (ranking, owner)
            }
        };
        load[owner] += bytes;
        let assignment = &mut assignments[owner];
        if assignment.fallbacks.is_empty() {
            assignment.fallbacks = ranking;
        }
        if let Some(group) = unit.group {
            assignment.groups.get_or_insert_default().push(group);
        }
        for (scan, split) in unit.splits {
            assignment.splits.entry(scan).or_default().push(split);
        }
    }
    assignments.retain(|a| !a.splits.is_empty());
    assignments
}

/// The most bytes each worker takes of `total`: its cores' share within [`LOAD_BOUND`], and at
/// least the `largest` split.
fn load_caps(workers: &[WorkerInfo], total: u64, largest: u64) -> Vec<u64> {
    let all_cores: usize = workers.iter().map(|w| w.cores as usize).sum();
    workers
        .iter()
        .map(|w| {
            let share = total as f64 * f64::from(w.cores) / all_cores as f64;
            ((share * LOAD_BOUND) as u64).max(largest)
        })
        .collect()
}

/// Orders splits by size, largest first, then by file and range so that placement is stable.
fn largest_first(a: &Split, b: &Split) -> Ordering {
    b.bytes
        .cmp(&a.bytes)
        .then_with(|| {
            a.file
                .object_meta
                .location
                .cmp(&b.file.object_meta.location)
        })
        .then_with(|| a.range.cmp(&b.range))
}

/// What planning read of `files`, each with the URL of the object store it is read through, for
/// the worker to start from; nothing if they are more than a lookup reads.
pub(super) fn planned_files<'a>(
    files: impl IntoIterator<Item = (&'a str, &'a PartitionedFile)>,
) -> Vec<PlannedFile> {
    let mut seen = HashSet::new();
    let files = files
        .into_iter()
        .filter_map(|(url, file)| Some((url, file, file.extensions.get::<PlannedReads>()?)))
        .filter(|(_, file, _)| seen.insert(file.object_meta.location.as_ref()))
        .collect::<Vec<_>>();
    if files.len() > MAX_PLANNED_FILES {
        return vec![];
    }
    let mut planned = vec![];
    let mut bytes = 0;
    for (url, file, reads) in files {
        let metadata = match reads.encode_metadata() {
            Ok(metadata) => metadata,
            Err(e) => {
                log::debug!(
                    "cannot encode the metadata of {}: {e}",
                    file.object_meta.location
                );
                continue;
            }
        };
        bytes += metadata.len() + reads.reads.iter().map(|(_, b)| b.len()).sum::<usize>();
        if bytes > MAX_PLANNED_BYTES {
            return vec![];
        }
        let meta = &file.object_meta;
        planned.push(PlannedFile {
            url: url.to_string(),
            location: meta.location.as_ref().to_string(),
            size: meta.size,
            last_modified_nanos: meta.last_modified.timestamp_nanos_opt().unwrap_or_default(),
            e_tag: meta.e_tag.clone(),
            metadata,
            reads: reads
                .reads
                .iter()
                .map(|(range, data)| PlannedRead {
                    start: range.start,
                    data: data.to_vec(),
                })
                .collect(),
        });
    }
    planned
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test::worker;

    fn split(path: &str, bytes: u64) -> Unit {
        let file = PartitionedFile::new(path, bytes).with_range(0, bytes as i64);
        Unit {
            group: None,
            splits: vec![(
                0,
                Split {
                    file,
                    range: 0,
                    bytes,
                },
            )],
        }
    }

    #[test]
    fn splits_beyond_a_workers_bound_go_to_the_next_of_their_ranking() {
        let workers = [worker("a", 4), worker("b", 4)];
        let splits: Vec<_> = (0..64).map(|i| split(&format!("f{i}"), 100)).collect();
        let assignments = assign(&workers, splits, false);
        // Each worker's share of 6400 bytes is 3200, bounded at 4000.
        let bytes: Vec<u64> = assignments.iter().map(Assignment::bytes).collect();
        assert_eq!(bytes.iter().sum::<u64>(), 6400);
        assert!(bytes.iter().all(|&b| b <= 4000), "{bytes:?}");
        // For a single worker, the owner of the largest split takes them all.
        let splits: Vec<_> = (0..64).map(|i| split(&format!("f{i}"), 100)).collect();
        assert_eq!(assign(&workers, splits, true).len(), 1);
    }
}
