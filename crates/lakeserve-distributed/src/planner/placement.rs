//! Placing a leaf stage's splits on the workers that cache them.
//!
//! A leaf stage whose scans read their files in groups of buckets places whole groups instead:
//! group `i` of every scan on the same worker, which reads all the groups' files and none of the
//! others'.

mod timing;

use std::cmp::Ordering;
use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{Result, plan_err};
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfig, FileScanConfigBuilder};
use datafusion::datasource::source::DataSourceExec;
use datafusion::physical_plan::ExecutionPlan;
use lakeserve_common_datafusion::scan::{
    MAX_PLANNED_FILES, PlannedReads, Steered, is_scoped_store_url, parquet_scan,
};
use lakeserve_common_datafusion::utils::plan::node_id;
use lakeserve_mesh::WorkerInfo;
use lakeserve_mesh::proto::{PlannedFile, PlannedRead};

use super::qualify::{
    ExtensionScan, PartitionedScan, bytes_before_pruning, key_groups, read_column_names,
    replicated_scan_bytes, scan_files,
};
use super::split::{
    Split, divide_splits, group_splits, ranked_workers, reading, split_files,
    weighted_ranked_workers,
};
use super::write::writer_partitions;
use super::{StagePlanner, Weighing, whole_or_spread};
use crate::parts::{free_scans, reads_in_any_order};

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
    /// The seconds the worker is estimated to take on its splits when idle, if placement weighed
    /// the stage.
    pub(super) expected: Option<f64>,
}

impl Assignment {
    pub(super) fn split_count(&self) -> usize {
        self.splits.values().map(Vec::len).sum()
    }

    pub(super) fn bytes(&self) -> u64 {
        self.splits.values().flatten().map(|s| s.bytes).sum()
    }

    /// What the assigned splits read of their file ranges.
    pub(super) fn reads(&self) -> std::sync::Arc<[crate::locality::RangeRead]> {
        super::split::reads(self.splits.values().flatten())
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

/// The bytes a placement put on the worker that each unit's range prefers when no worker is
/// loaded, its rendezvous owner, and on others: a unit on another worker is read, and cached,
/// where other placements of its range do not look for it.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PlacedBytes {
    pub(crate) owner: u64,
    pub(crate) other: u64,
}

/// What placing the split stages of one cut of a plan did, for [`Placements`] once the cut is
/// the one that runs.
///
/// [`Placements`]: crate::placements::Placements
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct FanoutStats {
    pub(crate) placed: PlacedBytes,
    pub(crate) stages: u64,
    /// Of the stages, those that shedding workers took less of.
    pub(crate) shed: u64,
}

pub(super) struct ExtensionTask {
    pub(super) worker: usize,
    pub(super) fallbacks: Vec<usize>,
    pub(super) units: usize,
    pub(super) bytes: u64,
    pub(super) plan: Arc<dyn ExecutionPlan>,
}

impl StagePlanner<'_> {
    /// Balance indivisible units by cost, preferring a stable worker for each locality key.
    /// Unit `i` of every scan goes to the same worker, near where the first scan's prefers.
    /// Preserve partition order when rebuilding the scans, irrespective of placement order.
    pub(super) fn place_extension(
        &self,
        stage: &Arc<dyn ExecutionPlan>,
        scans: &[ExtensionScan<'_>],
    ) -> Result<Vec<ExtensionTask>> {
        let [first, rest @ ..] = scans else {
            return plan_err!("expected a provider's scan");
        };
        // What a worker reads of all the scans with each unit.
        let mut units = first.scan.units().to_vec();
        for scan in rest {
            if scan.scan.units().len() != units.len() {
                return plan_err!("scans of one stage have different units");
            }
            for (unit, other) in units.iter_mut().zip(scan.scan.units()) {
                unit.bytes = unit.bytes.saturating_add(other.bytes);
                unit.rows = unit.rows.zip(other.rows).map(|(a, b)| a.saturating_add(b));
            }
        }
        let work = self.row_work(stage).unwrap_or_default();
        let cost = |i: usize| work.weight(&units[i]);
        let mut order: Vec<_> = (0..units.len()).collect();
        order.sort_unstable_by_key(|&i| (std::cmp::Reverse((cost(i), units[i].rows)), i));
        let total = order
            .iter()
            .fold(0u64, |sum, &i| sum.saturating_add(cost(i)));
        let bound = super::split::load_bound(self.options.fanout_load_bound, false);
        let caps = load_caps(
            self.workers,
            self.shares.as_deref(),
            bound,
            total,
            cost(order[0]),
        );
        let even = load_caps(
            self.workers,
            self.shares.as_deref(),
            1.0,
            total,
            cost(order[0]),
        );
        let mut load = vec![0u64; self.workers.len()];
        let mut assigned = vec![vec![]; self.workers.len()];
        let mut stats = self.fanout_stats.borrow_mut();
        stats.stages += 1;
        for i in order {
            let unit = &units[i];
            let ranking = ranked_workers(self.workers, &unit.locality, 0);
            let worker = by_share(&ranking, &load, &caps, &even, cost(i));
            let placed = if worker == ranking[0] {
                &mut stats.placed.owner
            } else {
                &mut stats.placed.other
            };
            *placed = placed.saturating_add(unit.bytes);
            load[worker] = load[worker].saturating_add(cost(i));
            assigned[worker].push(i);
        }
        drop(stats);
        let mut tasks = vec![];
        for (worker, mut indices) in assigned.into_iter().enumerate() {
            let Some(&largest) = indices.first() else {
                continue;
            };
            let mut fallbacks = ranked_workers(self.workers, &units[largest].locality, 0);
            fallbacks.retain(|&w| w != worker);
            indices.sort_unstable();
            let subsets = scans
                .iter()
                .map(|scan| self.with_units(*scan, &indices))
                .collect::<Result<Vec<_>>>()?;
            let plan = Arc::clone(stage)
                .transform_up(|node| {
                    let scan = scans.iter().position(|scan| Arc::ptr_eq(&node, scan.node));
                    Ok(match scan {
                        Some(scan) => Transformed::yes(Arc::clone(&subsets[scan])),
                        None => Transformed::no(node),
                    })
                })?
                .data;
            tasks.push(ExtensionTask {
                worker,
                fallbacks,
                units: indices.len(),
                bytes: indices
                    .iter()
                    .fold(0u64, |sum, &i| sum.saturating_add(units[i].bytes)),
                plan,
            });
        }
        Ok(tasks)
    }

    /// The scan reading only these units, checked to be otherwise the same.
    fn with_units(
        &self,
        scan: ExtensionScan<'_>,
        indices: &[usize],
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let subset = scan.scan.with_units(indices)?;
        let Some(crate::ExecutionPlacement::Scan(selected)) =
            self.query.cluster.codecs().placement(subset.as_ref())
        else {
            return plan_err!("provider returned a nonportable scan for assigned units");
        };
        let units = scan.scan.units();
        if subset.name() != scan.node.name()
            || subset.schema() != scan.node.schema()
            || subset.properties().output_ordering() != scan.node.properties().output_ordering()
            || !selected
                .units()
                .iter()
                .eq(indices.iter().map(|&i| &units[i]))
        {
            return plan_err!(
                "{} changed its schema, order or assigned units",
                scan.node.name()
            );
        }
        Ok(subset)
    }

    /// Assigns the splits of a leaf stage's partitioned scans to workers: each on its own, or
    /// those of a bucket group of every scan together. A stage that `writes` is placed by cores
    /// alone: its writers' partitions follow its assignments' bytes.
    pub(super) fn place_leaf(
        &self,
        partitioned: &[PartitionedScan<'_>],
        writes: bool,
    ) -> Vec<Assignment> {
        let groups = key_groups(partitioned).flatten();
        let units: Vec<Unit> = match groups {
            Some(count) => (0..count)
                .map(|group| Unit {
                    group: Some(group),
                    splits: partitioned
                        .iter()
                        .flat_map(|scan| {
                            let columns = read_column_names(scan.config);
                            reading(split_files(scan.config.file_groups[group].iter()), &columns)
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
                    let columns = read_column_names(scan.config);
                    let mut splits = reading(split_files(scan_files(scan.config)), &columns);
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
        // A stage small enough for one worker runs whole on one, or spread over the owners of its
        // ranges, whichever is estimated to cost less.
        let small = bytes <= self.options.single_worker_threshold;
        let stores = partitioned
            .iter()
            .map(|scan| scan.config.object_store_url.as_str());
        let peer_reads =
            super::split::reads_peers(self.options.peer_cache_reads, self.workers, stores);
        let saved = self.single_scan.borrow();
        let scan = match partitioned {
            [leaf] if groups.is_none() && !writes => saved
                .as_ref()
                .filter(|scan| scan.scan_node == Some(leaf.node)),
            _ => None,
        };
        let cpu = scan.and_then(|scan| scan.measured);
        let enough = count >= MIN_UNITS_PER_WORKER * self.workers.len();
        let super::Weighed { ranking, idle, .. } = match small {
            true if let Some(scan) = scan => super::Weighed {
                idle: scan.idle.clone(),
                ..super::Weighed::default()
            },
            true => whole_or_spread(
                &self.query.cluster,
                units.iter().flat_map(|unit| {
                    unit.splits
                        .iter()
                        .map(|(_, split)| (split, super::Read::default()))
                }),
                bytes,
                1,
                self.workers,
                self.options,
                Weighing::Place,
                peer_reads,
                None,
            ),
            false => super::Weighed::default(),
        };
        let ranking: Option<Vec<usize>> =
            ranking.map(|ranking| ranking.into_iter().map(|(worker, _)| worker).collect());
        let single = ranking.is_some();
        // A loaded worker sheds whole units: too few, and one unit is too large a part of the stage.
        // A small scan uses the cost that predicted the spread of this very leaf.
        let shares = match writes || (small && cpu.is_none()) || !enough {
            true => None,
            false => self.shares.as_deref(),
        };
        // Eligible S3 scans use the same finish-time comparison as steering,
        // including on balanced hosts. A configured bound remains authoritative.
        let enough_work = if small { cpu.is_some() } else { enough };
        let schedule = if !writes
            && !single
            && enough_work
            && peer_reads
            && self.options.fanout_load_bound == 0.0
            && units.first().is_some_and(|unit| unit.group.is_none())
            && partitioned
                .iter()
                .all(|scan| !is_scoped_store_url(&scan.config.object_store_url))
        {
            Some(timing::Schedule::new(
                &self.query.cluster,
                self.workers,
                self.options,
                shares,
                cpu.map(|cpu| (units.iter().map(Unit::bytes).sum(), cpu)),
                bytes,
                count,
            ))
        } else {
            None
        };
        let shares = shares.filter(|_| !small || schedule.is_some());
        let shed = shares.is_some() || schedule.as_ref().is_some_and(|s| s.early);
        let (mut assignments, placed) = if let Some(schedule) = schedule {
            schedule.assign(self.workers, units)
        } else {
            assign(
                self.workers,
                units,
                ranking,
                shares,
                super::split::load_bound(self.options.fanout_load_bound, peer_reads),
            )
        };
        for assignment in &mut assignments {
            assignment.expected = idle
                .get(assignment.worker)
                .copied()
                .filter(|&expected| expected > 0.0);
        }
        if !single {
            let mut stats = self.fanout_stats.borrow_mut();
            stats.placed.owner += placed.owner;
            stats.placed.other += placed.other;
            stats.stages += 1;
            stats.shed += u64::from(shed);
        }
        log::debug!(
            "query {}: placed {count} units of {bytes} bytes (single {single}, shares {shares:?}) \
             as {:?}",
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
    /// its groups with those of other workers empty. A scan that the stage repeats is read in up to
    /// as many partitions, its files as planned. A scan whose partitions the plan fixes, such as
    /// the input of a partitioned join, keeps as many as it was planned with.
    ///
    /// A writing stage's writers take its rows round-robin from all of the scan's partitions at
    /// once, and each partition holds the bytes and pages of the row group it decodes, which no
    /// reservation counts, while the writers encode slower than the scan decodes: in more
    /// partitions than cores, a worker would hold far more than its memory budget.
    #[cfg(test)]
    pub(super) fn with_splits(
        &self,
        stage: &Arc<dyn ExecutionPlan>,
        partitioned: &[PartitionedScan<'_>],
        assignment: Assignment,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.with_steered_splits(stage, partitioned, assignment, &BTreeMap::new())
    }

    /// As [`Self::with_splits`], with the scans of `steered` reading the pieces their
    /// assignment holds as they are: [`Self::steer_leaf`] divided them already.
    pub(super) fn with_steered_splits(
        &self,
        stage: &Arc<dyn ExecutionPlan>,
        partitioned: &[PartitionedScan<'_>],
        assignment: Assignment,
        steered: &BTreeMap<usize, Steered>,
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
                let free = free.iter().any(|free| Arc::ptr_eq(free, &node));
                let Some(scan) = partitioned.iter().find(|scan| scan.node == id) else {
                    // A scan that the stage repeats waits for its store file after file, as one
                    // it splits does, and reads as many files at once.
                    let wider = match parquet_scan(&node) {
                        Some((config, _)) if free => in_more_groups(config, partitions),
                        _ => None,
                    };
                    return Ok(match wider {
                        Some(config) => Transformed::yes(DataSourceExec::from_data_source(config)),
                        None => Transformed::no(node),
                    });
                };
                let partitions = match free {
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
                    None if steered.contains_key(&id) => group_splits(mine, partitions),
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

/// `config` with its files, or ranges of files, in up to `groups` file groups of similar size;
/// `None` if it has as many groups already or no file to put in another, or if its groups keep an
/// order, a partitioning or a limit.
fn in_more_groups(config: &FileScanConfig, groups: usize) -> Option<FileScanConfig> {
    let files = scan_files(config);
    let filled = config.file_groups.iter().filter(|g| !g.is_empty()).count();
    if filled >= groups || files.len() <= filled || !reads_in_any_order(config) {
        return None;
    }
    let splits = files
        .into_iter()
        .map(|file| Split {
            file: file.clone(),
            range: 0,
            bytes: file.effective_size(),
            columns: Arc::new([]),
        })
        .collect();
    Some(
        FileScanConfigBuilder::from(config.clone())
            .with_file_groups(group_splits(splits, groups))
            .build(),
    )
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

/// The fewest units per worker a stage must have for loaded workers to shed some of them.
const MIN_UNITS_PER_WORKER: usize = 4;

fn sort_units(units: &mut [Unit]) {
    units.sort_by(|a, b| {
        b.bytes()
            .cmp(&a.bytes())
            .then_with(|| match (a.largest(), b.largest()) {
                (Some(a), Some(b)) => largest_first(a, b),
                _ => Ordering::Equal,
            })
    });
}

struct Placement {
    assignments: Vec<Assignment>,
    placed: PlacedBytes,
}

impl Placement {
    fn new(workers: &[WorkerInfo]) -> Self {
        let assignments = (0..workers.len())
            .map(|worker| Assignment {
                worker,
                splits: BTreeMap::new(),
                groups: None,
                fallbacks: vec![],
                expected: None,
            })
            .collect();
        Self {
            assignments,
            placed: PlacedBytes::default(),
        }
    }

    fn push(
        &mut self,
        unit: Unit,
        worker: usize,
        home: usize,
        ranking: impl FnOnce(&Unit) -> Vec<usize>,
    ) {
        let bytes = unit.bytes();
        if home == worker {
            self.placed.owner += bytes;
        } else {
            self.placed.other += bytes;
        }
        let assignment = &mut self.assignments[worker];
        if assignment.fallbacks.is_empty() {
            assignment.fallbacks = ranking(&unit);
        }
        if let Some(group) = unit.group {
            assignment.groups.get_or_insert_default().push(group);
        }
        for (scan, split) in unit.splits {
            assignment.splits.entry(scan).or_default().push(split);
        }
    }

    fn finish(mut self) -> (Vec<Assignment>, PlacedBytes) {
        self.assignments
            .retain(|assignment| !assignment.splits.is_empty());
        (self.assignments, self.placed)
    }
}

/// Assigns units to workers by rendezvous hashing of their largest splits with bounded loads,
/// largest first.
///
/// A unit goes to the highest-ranked worker whose bytes stay within `bound` of its cores' share,
/// so that no worker holds up the query while placement changes little with the membership. A
/// worker with a share below 1 in `shares` ([`Shares`]) sheds: its bound shrinks by its share,
/// and weighted rendezvous hashing, weighted by the shares, ranks it lower for a subset of the
/// ranges it owns, the same whatever the query, which go to their next worker. The others' bounds stay as they
/// are, so a unit that no worker of its ranking has room for stays with its owner. Given a
/// `single` ranking of the workers, its first takes all the ranges together.
///
/// [`Shares`]: crate::shedding::Shares
fn assign(
    workers: &[WorkerInfo],
    mut units: Vec<Unit>,
    single: Option<Vec<usize>>,
    shares: Option<&[f64]>,
    bound: f64,
) -> (Vec<Assignment>, PlacedBytes) {
    // The owner when no worker is loaded, and the ranking placement follows.
    let rank = |unit: &Unit| match unit.largest() {
        Some(split) => {
            let path = split.file.object_meta.location.as_ref();
            let unweighted = ranked_workers(workers, path, split.range);
            let ranking = match shares {
                Some(shares) => weighted_ranked_workers(workers, path, split.range, shares),
                None => unweighted.clone(),
            };
            (unweighted, ranking)
        }
        None => {
            let all: Vec<usize> = (0..workers.len()).collect();
            (all.clone(), all)
        }
    };
    let total: u64 = units.iter().map(Unit::bytes).sum();
    let largest = units.iter().max_by_key(|unit| unit.bytes());
    let largest = largest.map_or(0, Unit::bytes);
    let caps = load_caps(workers, shares, bound, total, largest);
    let even = load_caps(workers, shares, 1.0, total, largest);
    sort_units(&mut units);
    let mut load = vec![0u64; workers.len()];
    let mut placement = Placement::new(workers);
    let mut place = |unit: Unit, worker: usize, ranking: Vec<usize>, load: &mut [u64]| {
        load[worker] += unit.bytes();
        placement.push(unit, worker, ranking[0], |_| ranking);
    };
    match (&single, shares) {
        (Some(ranking), _) => {
            for unit in units {
                place(unit, ranking[0], ranking.clone(), &mut load);
            }
        }
        (None, None) => {
            for unit in units {
                let (unweighted, _) = rank(&unit);
                let bytes = unit.bytes();
                let owner = by_share(&unweighted, &load, &caps, &even, bytes);
                place(unit, owner, unweighted, &mut load);
            }
        }
        // Units that stay with their owner first, so that what loaded workers shed goes only
        // where there is room besides what each worker owns.
        (None, Some(_)) => {
            let mut shed = vec![];
            for unit in units {
                let (unweighted, ranking) = rank(&unit);
                let owner = unweighted[0];
                match ranking[0] == owner && load[owner] + unit.bytes() <= caps[owner] {
                    true => place(unit, owner, unweighted, &mut load),
                    false => shed.push((unit, unweighted, ranking)),
                }
            }
            for (unit, unweighted, ranking) in shed {
                // What no worker has room for stays with its owner: shedding never piles more
                // than their bound on the others.
                let owner = ranking
                    .iter()
                    .copied()
                    .find(|&w| load[w] + unit.bytes() <= caps[w])
                    .unwrap_or(unweighted[0]);
                place(unit, owner, unweighted, &mut load);
            }
        }
    }
    placement.finish()
}

/// The worker that takes a unit of `bytes`: the first of `ranking` that has room for all of it
/// within its cap, or for half of it within its `even` share, its cap at a bound of 1.
///
/// Rounding to the nearest unit keeps one that is a few bytes over an even share from moving to
/// another worker. A bound over 1 has that room already: rounding up from its caps too would let
/// a worker of a stage of few units take one more than the bound allows. A unit that fits nowhere
/// goes where it ends least over a cap.
fn by_share(ranking: &[usize], load: &[u64], caps: &[u64], even: &[u64], bytes: u64) -> usize {
    ranking
        .iter()
        .copied()
        .find(|&w| {
            load[w].saturating_add(bytes) <= caps[w] || load[w].saturating_add(bytes / 2) <= even[w]
        })
        .unwrap_or_else(|| least_over(ranking, load, caps, bytes))
}

/// The worker of `ranking` that a unit of `bytes`, which none has room for, takes least far over
/// its cap, as a share of the cap: what each worker runs ends the stage in proportion to it. The
/// first of the ranking among equals, which caches the unit.
fn least_over(ranking: &[usize], load: &[u64], caps: &[u64], bytes: u64) -> usize {
    let over = |w: usize| load[w].saturating_add(bytes) as f64 / caps[w].max(1) as f64;
    ranking
        .iter()
        .copied()
        .min_by(|&a, &b| over(a).total_cmp(&over(b)))
        .unwrap_or(0)
}

/// The placement used to weigh a spread. Use the same schedule that
/// will place the leaf, so a byte bound does not imply extra peer reads
/// that the finish-time comparison would have avoided.
#[derive(Clone, Copy)]
pub(super) enum Distribution<'a> {
    Bytes(f64),
    Timed {
        cluster: &'a crate::cluster::Cluster,
        options: &'a lakeserve_execution::options::DistributedOptions,
        cpu: f64,
    },
}

pub(super) fn spread_owners(
    workers: &[WorkerInfo],
    splits: &[&Split],
    distribution: Distribution<'_>,
) -> Vec<usize> {
    let units = splits
        .iter()
        .enumerate()
        .map(|(i, &split)| Unit {
            group: None,
            splits: vec![(i, split.clone())],
        })
        .collect();
    let mut owners = vec![0; splits.len()];
    let assignments = match distribution {
        Distribution::Bytes(bound) => assign(workers, units, None, None, bound),
        Distribution::Timed {
            cluster,
            options,
            cpu,
        } => {
            let bytes = splits.iter().map(|s| s.bytes).sum();
            let shares = (options.fanout_load_aware
                && splits.len() >= MIN_UNITS_PER_WORKER * workers.len())
            .then(|| cluster.shares().of(workers))
            .flatten();
            timing::Schedule::new(
                cluster,
                workers,
                options,
                shares.as_deref(),
                Some((bytes, cpu)),
                bytes,
                splits.len(),
            )
            .assign(workers, units)
        }
    };
    for assignment in assignments.0 {
        for &i in assignment.splits.keys() {
            owners[i] = assignment.worker;
        }
    }
    owners
}

/// The most bytes each worker takes of `total`: its cores' share within `bound`, times its share
/// in `shares` if given, and at least the `largest` split.
fn load_caps(
    workers: &[WorkerInfo],
    shares: Option<&[f64]>,
    bound: f64,
    total: u64,
    largest: u64,
) -> Vec<u64> {
    let all_cores: usize = workers.iter().map(|w| w.cores as usize).sum();
    workers
        .iter()
        .enumerate()
        .map(|(i, w)| {
            let share = total as f64 * f64::from(w.cores) / all_cores.max(1) as f64;
            let reduced = shares
                .and_then(|shares| shares.get(i).copied())
                .unwrap_or(1.0)
                .min(1.0);
            // A bound below 1, or not a number, would leave no worker room for its own share.
            ((share * bound.max(1.0) * reduced) as u64).max(largest)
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
                    columns: std::sync::Arc::new([]),
                },
            )],
        }
    }

    pub(super) fn ranges(count: usize, bytes: u64) -> Vec<Unit> {
        (0..count)
            .map(|i| split(&format!("s3://b/t/f{i}"), bytes))
            .collect()
    }

    fn bytes_by_worker(assignments: &[Assignment], workers: usize) -> Vec<u64> {
        let mut bytes = vec![0; workers];
        for a in assignments {
            bytes[a.worker] += a.bytes();
        }
        bytes
    }

    fn owners(assignments: &[Assignment]) -> BTreeMap<String, usize> {
        assignments
            .iter()
            .flat_map(|a| {
                a.splits
                    .values()
                    .flatten()
                    .map(move |s| (s.file.object_meta.location.to_string(), a.worker))
            })
            .collect()
    }

    #[test]
    fn equal_weights_rank_as_unweighted_rendezvous_hashing() {
        let workers = [
            worker("a", 16),
            worker("b", 16),
            worker("c", 16),
            worker("d", 16),
        ];
        for i in 0..2000 {
            let path = format!("s3://b/t/f{i}");
            assert_eq!(
                weighted_ranked_workers(&workers, &path, 3, &[1.0; 4]),
                ranked_workers(&workers, &path, 3)
            );
            assert_eq!(
                weighted_ranked_workers(&workers, &path, 3, &[0.5; 4]),
                ranked_workers(&workers, &path, 3)
            );
        }
    }

    #[test]
    fn a_loaded_worker_gives_up_a_nested_set_of_ranges_each_to_its_next_worker() {
        let workers = [
            worker("a", 16),
            worker("b", 16),
            worker("c", 16),
            worker("d", 16),
        ];
        let owned = |weight: f64| -> Vec<(usize, usize)> {
            (0..4000)
                .map(|i| {
                    let path = format!("s3://b/t/f{i}");
                    let weighted =
                        weighted_ranked_workers(&workers, &path, 0, &[weight, 1.0, 1.0, 1.0]);
                    let unweighted = ranked_workers(&workers, &path, 0);
                    // The others keep their relative order.
                    let others =
                        |r: &[usize]| r.iter().copied().filter(|&w| w != 0).collect::<Vec<_>>();
                    assert_eq!(others(&weighted), others(&unweighted));
                    (weighted[0], unweighted[0])
                })
                .collect()
        };
        let (full, three_quarters, half) = (owned(1.0), owned(0.75), owned(0.5));
        for i in 0..full.len() {
            // What a keeps at half it keeps at three quarters, and that it owned unweighted.
            if half[i].0 == 0 {
                assert_eq!(three_quarters[i].0, 0);
            }
            if three_quarters[i].0 == 0 {
                assert_eq!(full[i].0, 0);
            }
            // A range a gave up goes to its next worker, as it would were a gone.
            assert_eq!(full[i].0, full[i].1);
        }
        // Its share of the ranges follows its weight: w / (w + 3).
        let share = |owned: &[(usize, usize)]| {
            owned.iter().filter(|(o, _)| *o == 0).count() as f64 / owned.len() as f64
        };
        assert!((share(&full) - 0.25).abs() < 0.03, "{}", share(&full));
        assert!((share(&three_quarters) - 0.75 / 3.75).abs() < 0.03);
        assert!((share(&half) - 0.5 / 3.5).abs() < 0.03);
    }

    #[test]
    fn a_loaded_worker_takes_a_share_by_its_weight_and_keeps_its_own_ranges() {
        let workers = [
            worker("a", 16),
            worker("b", 16),
            worker("c", 16),
            worker("d", 16),
        ];
        let (idle, idle_placed) = assign(&workers, ranges(256, 64 << 20), None, None, 1.25);
        let weights = [0.5, 1.0, 1.0, 1.0];
        let (loaded, placed) = assign(&workers, ranges(256, 64 << 20), None, Some(&weights), 1.25);
        let total = 256u64 * (64 << 20);
        assert_eq!(idle_placed.owner + idle_placed.other, total);
        assert_eq!(placed.owner + placed.other, total);
        let bytes = bytes_by_worker(&loaded, 4);
        // a's share is 8 of the 56 weighted cores, within its bound.
        let a_share = total as f64 * 8.0 / 56.0;
        assert!((bytes[0] as f64) <= a_share * 1.25, "{bytes:?}");
        assert!((bytes[0] as f64) >= a_share * 0.75, "{bytes:?}");
        // Every range a keeps loaded, it had idle.
        let (idle_owners, loaded_owners) = (owners(&idle), owners(&loaded));
        for (path, worker) in &loaded_owners {
            if *worker == 0 {
                assert_eq!(idle_owners[path], 0, "{path}");
            }
        }
        // What moved, moved off a: the other workers keep what they had.
        let moved = loaded_owners
            .iter()
            .filter(|(path, worker)| idle_owners[*path] != **worker)
            .filter(|(path, _)| idle_owners[*path] != 0)
            .count();
        assert!(
            moved <= 256 / 20,
            "{moved} ranges moved between unloaded workers"
        );
        assert!(placed.other > idle_placed.other);
    }

    #[test]
    fn a_tighter_bound_balances_the_workers_more_evenly() {
        let workers = [
            worker("a", 16),
            worker("b", 16),
            worker("c", 16),
            worker("d", 16),
        ];
        let spread = |bound| {
            let (assignments, placed) = assign(&workers, ranges(64, 64 << 20), None, None, bound);
            let bytes = bytes_by_worker(&assignments, 4);
            (bytes.iter().copied().max().unwrap_or(0), placed.other)
        };
        let (loose, loose_other) = spread(1.25);
        let (tight, tight_other) = spread(1.0);
        assert_eq!(tight, 16 * (64 << 20));
        assert!(tight <= loose);
        assert!(tight_other >= loose_other);
    }

    #[test]
    fn units_of_nearly_a_shares_fraction_each_split_evenly_under_a_tight_bound() {
        let workers = [
            worker("a", 16),
            worker("b", 16),
            worker("c", 16),
            worker("d", 16),
        ];
        // Eight units, two per worker's share, one a little larger than the rest: as a scan of
        // eight files of a few row groups each.
        let mut units = ranges(8, 120 << 20);
        units[0].splits[0].1.bytes += 3 << 20;
        let (assignments, _) = assign(&workers, units, None, None, 1.0);
        let counts: Vec<usize> = (0..4)
            .map(|w| {
                assignments
                    .iter()
                    .find(|a| a.worker == w)
                    .map_or(0, Assignment::split_count)
            })
            .collect();
        assert_eq!(counts, [2, 2, 2, 2]);
    }

    #[test]
    fn a_looser_bound_is_not_rounded_up() {
        let workers = [worker("a", 8), worker("b", 8)];
        // Four units of a small table, over every way that rendezvous hashing owns them.
        for set in 0..64 {
            let units: Vec<Unit> = [90u64, 90, 70, 70]
                .iter()
                .enumerate()
                .map(|(i, &bytes)| split(&format!("s3://b/t/{set}/f{i}"), bytes))
                .collect();
            let (assignments, _) = assign(&workers, units, None, None, 1.25);
            let bytes = bytes_by_worker(&assignments, workers.len());
            // At most 1.25 of the even 160, not half a unit more.
            assert!(bytes.iter().all(|&b| b <= 200), "set {set}: {bytes:?}");
        }
    }

    #[test]
    fn units_the_others_have_no_room_for_stay_with_their_owner() {
        let workers = [
            worker("a", 16),
            worker("b", 16),
            worker("c", 16),
            worker("d", 16),
        ];
        let total = 256u64 * (64 << 20);
        let (idle, _) = assign(&workers, ranges(256, 64 << 20), None, None, 1.25);
        let weights = [0.5, 0.5, 1.0, 1.0];
        let (loaded, _) = assign(&workers, ranges(256, 64 << 20), None, Some(&weights), 1.25);
        let bytes = bytes_by_worker(&loaded, 4);
        // The unloaded workers take no more than their own bound: shedding never piles on.
        for w in [2, 3] {
            assert!(bytes[w] as f64 <= total as f64 / 4.0 * 1.25, "{bytes:?}");
        }
        // The loaded workers shed what the others had room for, and kept the rest.
        assert_eq!(bytes.iter().sum::<u64>(), total);
        assert!(bytes[0] + bytes[1] < bytes_by_worker(&idle, 4)[..2].iter().sum::<u64>());
        // Every unit that moved went to an unloaded worker.
        let (idle_owners, loaded_owners) = (owners(&idle), owners(&loaded));
        for (path, worker) in &loaded_owners {
            if idle_owners[path] != *worker {
                assert!(*worker >= 2, "{path} moved to a loaded worker");
            }
        }
    }

    #[test]
    fn splits_beyond_a_workers_bound_go_to_the_next_of_their_ranking() {
        let workers = [worker("a", 4), worker("b", 4)];
        let splits: Vec<_> = (0..64).map(|i| split(&format!("f{i}"), 100)).collect();
        let (assignments, _) = assign(&workers, splits, None, None, 1.25);
        // Each worker's share of 6400 bytes is 3200, bounded at 4000.
        let bytes: Vec<u64> = assignments.iter().map(Assignment::bytes).collect();
        assert_eq!(bytes.iter().sum::<u64>(), 6400);
        assert!(bytes.iter().all(|&b| b <= 4000), "{bytes:?}");
        // For a single worker, the owner of the largest split takes them all.
        let splits: Vec<_> = (0..64).map(|i| split(&format!("f{i}"), 100)).collect();
        assert_eq!(
            assign(&workers, splits, Some(vec![1, 0]), None, 1.25)
                .0
                .len(),
            1
        );
    }
}
