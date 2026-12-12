//! Which scans of a leaf stage are steered as they run (see [`crate::steer`]), and the pieces
//! each task's plan holds of them, the coordinator the rest.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use datafusion::common::Result;
use datafusion::physical_plan::ExecutionPlan;
use lakeserve_common_datafusion::scan::{Steered, parquet_scan};
use lakeserve_common_datafusion::utils::plan::node_id;

use super::StagePlanner;
use super::placement::Assignment;
use super::qualify::PartitionedScan;
use super::split::{Split, divide_splits, range_read};
use super::write::writer_partitions;
use crate::parts::free_scans;
use crate::steer::broker::{PlannedRead, PlannedTask, Priors, hold_back};
use crate::steer::files::PieceKey;
use crate::steer::{ScanBroker, TaskSteering};

/// How many more pieces than streams a scan's tasks must hold, together, for any to move: with
/// fewer, every stream reads its own and nothing waits in a queue.
const MIN_PIECES_PER_STREAM: f64 = 1.25;

/// The steered scans of a leaf stage, for its tasks.
#[derive(Debug, Default)]
pub(super) struct LeafSteering {
    /// By assignment: the steered scans' nodes, each with the task the assignment is of it.
    pub(super) marks: Vec<BTreeMap<usize, Steered>>,
    /// By assignment: what its task's request tells of each steered scan.
    pub(super) tasks: Vec<Vec<TaskSteering>>,
}

impl LeafSteering {
    fn none(assignments: usize) -> Self {
        Self {
            marks: vec![BTreeMap::new(); assignments],
            tasks: vec![vec![]; assignments],
        }
    }
}

impl StagePlanner<'_> {
    /// Steers the scans of a leaf stage that may be: those that read their pieces in any order
    /// and any number of partitions, in a stage of several tasks that writes nothing and reads
    /// no bucket groups, with enough bytes per task and pieces per stream for a piece to be
    /// worth moving. Each assignment's splits of a steered scan become the pieces its plan
    /// holds; the coordinator holds the rest, its tail.
    pub(super) fn steer_leaf(
        &self,
        stage: &Arc<dyn ExecutionPlan>,
        partitioned: &[PartitionedScan<'_>],
        assignments: &mut [Assignment],
    ) -> Result<LeafSteering> {
        let mut steering = LeafSteering::none(assignments.len());
        let Some(config) = self.config else {
            return Ok(steering);
        };
        if !self.options.dynamic_scans
            || assignments.len() < 2
            || assignments.iter().any(|a| a.groups.is_some())
            || writer_partitions(stage)?.is_some()
        {
            return Ok(steering);
        }
        let free = free_scans(stage)?;
        for scan in partitioned {
            let Some(node) = free.iter().find(|free| node_id(free) == scan.node) else {
                continue;
            };
            if parquet_scan(node).is_none() || scan.config.shared_file_order(config).is_none() {
                continue;
            }
            // The pieces each task would read: its splits, divided as its plan would divide them.
            let mut pieces = vec![];
            for assignment in assignments.iter() {
                let cores = self.workers[assignment.worker].cores as usize;
                let partitions = (cores * self.options.scan_partitions_per_core).max(1);
                let mine = assignment
                    .splits
                    .get(&scan.node)
                    .cloned()
                    .unwrap_or_default();
                let divided = divide_splits(mine, partitions);
                let streams = partitions.min(divided.len()).max(1);
                pieces.push((divided, streams));
            }
            let reading: Vec<&(Vec<_>, usize)> =
                pieces.iter().filter(|(p, _)| !p.is_empty()).collect();
            if reading.len() < 2 {
                continue;
            }
            let bytes: u64 = reading.iter().flat_map(|(p, _)| p).map(|s| s.bytes).sum();
            let count: usize = reading.iter().map(|(p, _)| p.len()).sum();
            let streams: usize = reading.iter().map(|(_, s)| s).sum();
            if bytes / (reading.len() as u64) < self.options.dynamic_scans_min_bytes
                || (count as f64) <= MIN_PIECES_PER_STREAM * streams as f64
            {
                continue;
            }
            let id = self.query.cluster.brokers().next_scan();
            // The range each piece reads, for the locality of the workers it goes to.
            let mut reads = HashMap::new();
            let mut planned = vec![];
            let mut tasks = vec![];
            for (index, (divided, streams)) in pieces.into_iter().enumerate() {
                if divided.is_empty() {
                    continue;
                }
                let task = planned.len() as u32;
                let tag = Steered { scan: id, task };
                let assignment = &mut assignments[index];
                let sized = divided.into_iter().map(|split| {
                    let bytes = split.bytes;
                    (split, bytes)
                });
                let (kept, tail) =
                    hold_back(sized.collect(), streams, self.options.dynamic_scans_tail);
                let mut kept: Vec<_> = kept.into_iter().map(|(split, _)| split).collect();
                for split in &mut kept {
                    split.file.extensions.insert(tag);
                }
                let tail: Vec<Split> = tail
                    .into_iter()
                    .map(|mut split| {
                        split.file.extensions.insert(tag);
                        split
                    })
                    .collect();
                for split in kept.iter().chain(&tail) {
                    reads.insert(PieceKey::of(&split.file), range_read(split));
                }
                let tail = tail.into_iter().map(|split| split.file).collect();
                planned.push(PlannedTask {
                    worker: self.workers[assignment.worker].id.clone(),
                    streams,
                    up_front: kept.iter().map(|split| split.file.clone()).collect(),
                    tail,
                });
                assignment.splits.insert(scan.node, kept);
                steering.marks[index].insert(scan.node, tag);
                tasks.push((index, task));
            }
            // A piece moved to another worker reads from its owner's cache when the workers read
            // one another's, as every task of the stage knows the owners of its ranges.
            let peer_reads = super::split::reads_peers(
                self.options.peer_cache_reads,
                self.workers,
                std::iter::once(scan.config.object_store_url.as_str()),
            );
            let (cold_us, cold_slowdown) = crate::steer::model::cold_costs(
                self.options.dynamic_scans_cold_us as f64,
                self.options.dynamic_scans_cold_percent as f64 / 100.0,
                peer_reads,
            );
            let reads: Vec<_> = reads.into_iter().collect();
            let holders = self.query.cluster.locality().holders(
                reads
                    .iter()
                    .map(|(_, read)| (read.location.as_str(), read.range, read.columns.as_ref())),
            );
            let reads = reads
                .into_iter()
                .zip(holders)
                .map(|((key, read), holders)| {
                    let owner_held = peer_reads
                        && holders != 0
                        && super::split::owner_of(self.workers, &read.location, read.range)
                            .is_some_and(|index| {
                                holders & crate::locality::worker_bit(&self.workers[index].id) != 0
                            });
                    (
                        key,
                        PlannedRead {
                            read,
                            holders,
                            owner_held,
                        },
                    )
                })
                .collect();
            let priors = Priors {
                store_costs: (
                    self.options.dynamic_scans_cold_us as f64,
                    self.options.dynamic_scans_cold_percent as f64 / 100.0,
                ),
                rate: self.options.dynamic_scans_prior_rate as f64,
                cold_us,
                cold_slowdown,
            };
            let broker = ScanBroker::new(
                &self.query.cluster,
                Arc::clone(&self.query.id),
                id,
                scan.config.object_store_url.as_str().to_string(),
                priors,
                planned,
                reads,
            );
            log::debug!(
                "query {}: scan {} steered as scan {id}: {count} pieces of {bytes} bytes over {} \
                 tasks of {streams} streams",
                self.query.id,
                scan.node,
                tasks.len()
            );
            for (index, task) in tasks {
                steering.tasks[index].push(TaskSteering {
                    broker: Arc::clone(&broker),
                    task,
                    producer: None,
                });
            }
        }
        Ok(steering)
    }
}
