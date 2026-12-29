use lakeserve_execution::options::DistributedOptions;
use lakeserve_mesh::WorkerInfo;
use lakeserve_mesh::proto::WorkerRouting;

use super::{Assignment, PlacedBytes, Placement, Unit, by_share, ranked_workers, sort_units};
use crate::locality::{ReadLocality, worker_bit};
use crate::planner::split::{owner_of, previous_holder};
use crate::steer::model::{Access, Priors, move_gain, serving_seconds};

pub(super) struct Schedule<'a> {
    locality: &'a ReadLocality,
    queues: Vec<Queue>,
    uniform: bool,
    /// Decoded bytes of this projection, before any join pruning.
    projected: u64,
    pub(super) early: bool,
}

struct Queue {
    worker: u64,
    priors: Priors,
    fetching: (f64, f64),
    streams: f64,
    busy: f64,
    end: f64,
    serve_us_per_byte: f64,
}

impl Queue {
    fn cost(&self, bytes: u64, columns: &[u64], peer: u64) -> f64 {
        let speed = self.priors.speed(self.priors.rate);
        let cost = columns
            .iter()
            .map(|&holders| {
                let access = Access::for_reader(holders, self.worker, || holders & peer != 0);
                // Only a previous read gives evidence that the owner
                // could already be fetching the column. A first read
                // waits for the store even if it goes through a peer.
                let miss = if peer != 0 && holders != 0 {
                    self.fetching
                } else {
                    self.priors.store_costs
                };
                speed.for_access(access, miss).cold_us(bytes)
            })
            .sum::<f64>();
        cost / (columns.len() as f64 * self.streams)
    }
}

fn capacity(share: f64, report: Option<&WorkerRouting>) -> f64 {
    let Some((busy, own)) =
        report.and_then(|worker| worker.cpu_busy_permille.zip(worker.process_busy_permille))
    else {
        return 1.0;
    };
    let external = f64::from(busy.saturating_sub(own)) / 1000.0;
    if external >= crate::shedding::MIN_LEAD {
        share.max(1.0 - external)
    } else {
        1.0
    }
}

// A first scan can warm a large part of the cache during the shedding
// hold. Use external CPU for that split only with complete reports and
// a clear majority of workers free of such pressure. This does not start
// shedding, reserve queue delays or change shuffle ownership.
fn external_pressure<'a>(
    workers: &[WorkerInfo],
    report_for: impl Fn(&WorkerInfo) -> Option<&'a WorkerRouting>,
) -> bool {
    let mut busy = 0;
    for worker in workers {
        let report = report_for(worker);
        if report.is_none_or(|r| r.cpu_busy_permille.is_none() || r.process_busy_permille.is_none())
        {
            return false;
        }
        busy += usize::from(capacity(0.25, report) < 1.0);
    }
    busy > 0 && busy * 2 < workers.len()
}

// Keep the same layout when the demand lead changes with our own work
// but other processes keep the same share of the CPU. Below half
// capacity, a quarter step can double a worker's load. Halve the
// step there, keeping the same floor as shedding.
fn scan_share(constrained: bool, report: Option<&WorkerRouting>) -> f64 {
    if constrained {
        let free = capacity(0.25, report);
        let steps = if free < 0.5 { 8.0 } else { 4.0 };
        (free * steps).round() / steps
    } else {
        1.0
    }
}

// A burst of our own tasks can trip shedding while the workers still
// have all their cores. Replaying those delays on every new scan would
// move warm ranges for a queue that can drain before we start.
fn capacity_reduced<'a>(
    workers: &[WorkerInfo],
    shares: Option<&[f64]>,
    report_for: impl Fn(&WorkerInfo) -> Option<&'a WorkerRouting>,
) -> bool {
    shares.is_some_and(|shares| {
        workers
            .iter()
            .zip(shares)
            .any(|(worker, &share)| capacity(share, report_for(worker)) < 1.0)
    })
}

/// A core runs several scan streams. Divide its measured rate between them so
/// that the sum of the local pieces' costs on an idle worker is CPU time / cores.
fn scan_priors(options: &DistributedOptions, work: Option<(u64, f64)>) -> Priors {
    let mut priors = Priors::new(options, true);
    if let Some((bytes, cpu)) = work
        && bytes > 0
        && cpu > 0.0
        && priors.measure_rate
    {
        priors.rate = bytes as f64 / (cpu * options.scan_partitions_per_core.max(1) as f64);
    }
    priors
}

// With less than one piece per scan stream, a split by total bytes
// cannot count on parallel reads evening out the cost of a large piece.
// Keep pricing those pieces individually under sustained pressure.
fn fills_streams(workers: &[WorkerInfo], per_core: usize, pieces: usize) -> bool {
    let cores: usize = workers.iter().map(|w| w.cores as usize).sum();
    pieces >= cores.saturating_mul(per_core)
}

impl<'a> Schedule<'a> {
    pub(super) fn new(
        cluster: &'a crate::cluster::Cluster,
        workers: &[WorkerInfo],
        options: &DistributedOptions,
        shares: Option<&[f64]>,
        work: Option<(u64, f64)>,
        projected: u64,
        pieces: usize,
    ) -> Self {
        let reports = cluster.routing();
        let report_for =
            |worker: &WorkerInfo| reports.get(&worker.id).map(|report| &*report.routing);
        let constrained = capacity_reduced(workers, shares, report_for);
        let splittable = work.is_none()
            && options.fanout_load_aware
            && fills_streams(workers, options.scan_partitions_per_core, pieces);
        // Check even during another worker's release hold. The external
        // load may have moved before the old worker gets its share back.
        let early = splittable && external_pressure(workers, report_for);
        let priors = scan_priors(options, work);
        let queues = workers
            .iter()
            .enumerate()
            .zip(cluster.recent(workers))
            .map(|((index, worker), recent)| {
                let report = report_for(worker);
                let busy = report
                    .and_then(|worker| worker.cpu_demand_permille.or(worker.cpu_busy_permille))
                    .map_or(1.0, |load| f64::from(load.min(1000)) / 1000.0);
                let streams = f64::from(worker.cores) * options.scan_partitions_per_core as f64;
                let share = shares.map_or(1.0, |s| s[index]);
                let wait = if constrained && recent.running > 0.0 && !recent.delays.is_empty() {
                    recent.delays.iter().sum::<f64>() / recent.delays.len() as f64
                        * recent.wait_scale()
                } else {
                    0.0
                };
                let available = if splittable {
                    scan_share(early || share < 1.0, report)
                } else {
                    capacity(share, report)
                };
                let sample = report.and_then(|worker| worker.scan_timings);
                let priors = priors.observed(sample);
                let sample = sample.unwrap_or_default();
                Queue {
                    worker: worker_bit(&worker.id),
                    priors,
                    fetching: priors.through_owner(sample),
                    streams: (streams * available).max(1.0),
                    busy,
                    end: wait * 1e6,
                    serve_us_per_byte: serving_seconds(sample) * 1e6
                        / f64::from(worker.cores.max(1)),
                }
            })
            .collect();
        Self {
            locality: cluster.locality(),
            queues,
            uniform: work.is_none() && (!constrained || splittable),
            projected,
            early,
        }
    }

    /// Equal work per byte and empty queues have an equal finish time
    /// when split in proportion to available streams. Keep that layout
    /// across projections unless a different reader can avoid a store
    /// request, or serving a cached range would cost the owner as much
    /// CPU as scanning the range itself.
    fn proportional(
        &self,
        workers: &[WorkerInfo],
        units: &[Unit],
        readers: &[Vec<u64>],
    ) -> Option<Vec<(usize, usize)>> {
        if !self.uniform
            || self.queues.iter().any(|q| q.end > 0.0)
            || self
                .queues
                .windows(2)
                .any(|pair| pair[0].priors.rate != pair[1].priors.rate)
        {
            return None;
        }
        let stable = self.split_by_capacity(workers, units, readers);
        for ((unit, columns), &(worker, owner)) in units.iter().zip(readers).zip(&stable) {
            let split = &unit.splits[0].1;
            let local = columns.iter().fold(u64::MAX, |all, column| all & column);
            let reader = &self.queues[worker];
            if local != 0 && local & reader.worker == 0 {
                let owner = &self.queues[owner];
                // The owner's blocks are available to the reader too.
                // A slow transfer or a costly serving thread can still
                // justify changing the layout of the stage.
                if local & owner.worker == 0 {
                    return None;
                }
                let scan = owner.cost(split.bytes, columns, 0);
                let serve = owner.serve_us_per_byte * split.bytes as f64;
                let transfer = reader.cost(split.bytes, columns, owner.worker)
                    - reader.priors.speed(reader.priors.rate).warm_us(split.bytes) / reader.streams;
                if serve.max(transfer) >= scan {
                    return None;
                }
            }
        }
        Some(stable)
    }

    fn split_by_capacity(
        &self,
        workers: &[WorkerInfo],
        units: &[Unit],
        readers: &[Vec<u64>],
    ) -> Vec<(usize, usize)> {
        let total: u64 = units.iter().map(Unit::bytes).sum();
        let largest = units.first().map_or(0, Unit::bytes);
        let streams: f64 = self.queues.iter().map(|q| q.streams).sum();
        let cores: f64 = workers.iter().map(|w| f64::from(w.cores)).sum();
        let caps: Vec<_> = workers
            .iter()
            .map(|w| ((total as f64 * f64::from(w.cores) / cores) as u64).max(largest))
            .collect();
        let mut load = vec![0; workers.len()];
        let mut stable = Vec::with_capacity(units.len());
        for unit in units {
            let split = &unit.splits[0].1;
            let rank = ranked_workers(
                workers,
                split.file.object_meta.location.as_ref(),
                split.range,
            );
            let worker = by_share(&rank, &load, &caps, &caps, split.bytes);
            load[worker] += split.bytes;
            stable.push((worker, rank[0]));
        }
        // Reserve the balanced layout first. Reducing a cap during that
        // pass would let displaced pieces crowd out other workers' own
        // ranges. Move only the surplus, largest pieces first.
        if self
            .queues
            .iter()
            .zip(workers)
            .any(|(q, w)| q.streams * cores < streams * f64::from(w.cores))
        {
            let targets: Vec<_> = self
                .queues
                .iter()
                .map(|q| ((total as f64 * q.streams / streams) as u64).max(largest))
                .collect();
            let warm = stable
                .iter()
                .zip(readers)
                .all(|(&(w, _), cs)| cs.iter().all(|c| c & self.queues[w].worker != 0));
            for (((worker, _), unit), columns) in stable.iter_mut().zip(units).zip(readers) {
                let src = *worker;
                let bytes = unit.bytes();
                if targets[src] >= caps[src] || load[src] - bytes / 2 <= targets[src] {
                    continue;
                }
                let split = &unit.splits[0].1;
                let rank = ranked_workers(
                    workers,
                    split.file.object_meta.location.as_ref(),
                    split.range,
                );
                let dest = by_share(&rank, &load, &targets, &targets, bytes);
                // A fully warm layout can finish a narrow projection before
                // a new reader could fetch a missing block. Compare one
                // store wait against the saving from moving the entire
                // surplus, in decoded bytes at the scan rate.
                if warm && columns.iter().any(|c| c & self.queues[dest].worker == 0) {
                    let home = &self.queues[src];
                    let gain = (caps[src] - targets[src]) as f64 / total.max(1) as f64
                        * home.priors.speed(home.priors.rate).warm_us(self.projected)
                        / home.streams;
                    if gain < home.priors.store_costs.0 {
                        continue;
                    }
                }
                if (load[dest] + bytes) as f64 / self.queues[dest].streams
                    < load[src] as f64 / self.queues[src].streams
                {
                    load[src] -= bytes;
                    load[dest] += bytes;
                    *worker = dest;
                }
            }
        }
        stable
    }

    pub(super) fn assign(
        mut self,
        workers: &[WorkerInfo],
        mut units: Vec<Unit>,
    ) -> (Vec<Assignment>, PlacedBytes) {
        sort_units(&mut units);
        let mut placement = Placement::new(workers);
        let readers = self.locality.readers(units.iter().map(|unit| {
            let split = &unit.splits[0].1;
            (
                split.file.object_meta.location.as_ref(),
                split.range,
                split.columns.as_ref(),
            )
        }));
        if let Some(stable) = self.proportional(workers, &units, &readers) {
            for (unit, (worker, owner)) in units.into_iter().zip(stable) {
                placement.push(unit, worker, owner, |unit| {
                    let split = &unit.splits[0].1;
                    ranked_workers(
                        workers,
                        split.file.object_meta.location.as_ref(),
                        split.range,
                    )
                });
            }
            return placement.finish();
        }
        let mut reservations = Vec::with_capacity(units.len());
        for (unit, columns) in units.into_iter().zip(readers) {
            let split = &unit.splits[0].1;
            let owner = owner_of(
                workers,
                split.file.object_meta.location.as_ref(),
                split.range,
            )
            .unwrap_or(0);
            let held = columns.iter().fold(u64::MAX, |all, column| all & column);
            let source = if held & self.queues[owner].worker != 0 || held == 0 {
                owner
            } else {
                previous_holder(
                    workers,
                    split.file.object_meta.location.as_ref(),
                    split.range,
                    owner,
                    held,
                )
                .unwrap_or(owner)
            };
            let home = &mut self.queues[source];
            let cost = home.cost(split.bytes, &columns, 0);
            home.end += cost;
            reservations.push((unit, owner, source, columns, cost));
        }
        for (unit, owner, source, columns, cost) in reservations {
            let mut destination = source;
            let mut best_gain = 0.0;
            let mut best_cost = cost;
            let mut best_service = 0.0;
            let home = &self.queues[source];
            for (index, queue) in self.queues.iter().enumerate() {
                if queue.end >= self.queues[source].end {
                    continue;
                }
                let peer = if index == owner { source } else { owner };
                let away = queue.cost(unit.splits[0].1.bytes, &columns, self.queues[peer].worker);
                // A range moved to an existing reader needs no serving work.
                // The transfer takes CPU on the peer and delays its other jobs.
                let missing = columns.iter().filter(|&&c| c & queue.worker == 0).count();
                let server = &self.queues[peer];
                let service =
                    server.serve_us_per_byte * unit.splits[0].1.bytes as f64 * missing as f64
                        / columns.len() as f64;
                // The destination and any third worker serving it must
                // finish ahead of the source by the queue margin. Check
                // the work removed from the source against the margin
                // on this range: no single range in a long queue could
                // otherwise save two percent of the queue by itself.
                let finish = if peer != source && service > 0.0 {
                    (queue.end + away).max(server.end + service)
                } else {
                    queue.end + away
                };
                let retained = if peer == source { service } else { 0.0 };
                let extra = away - cost * home.streams / queue.streams;
                let penalty = service * server.busy;
                if move_gain(cost, retained + penalty, extra, queue.busy) <= 0.0 {
                    continue;
                }
                // Once the move pays for itself on the source, prefer
                // the earliest net finish elsewhere. Capping the gain
                // at one range's cost would tie the destinations of a
                // long queue and ignore the work they add to busy peers.
                let gain = move_gain(home.end, finish + penalty, extra, queue.busy);
                if gain > best_gain {
                    destination = index;
                    best_gain = gain;
                    best_cost = away;
                    best_service = service;
                }
            }
            if destination != source {
                self.queues[source].end -= cost;
                self.queues[destination].end += best_cost;
                let peer = if destination == owner { source } else { owner };
                self.queues[peer].end += best_service;
            }
            placement.push(unit, destination, owner, |unit| {
                let split = &unit.splits[0].1;
                ranked_workers(
                    workers,
                    split.file.object_meta.location.as_ref(),
                    split.range,
                )
            });
        }
        placement.finish()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use lakeserve_mesh::proto::ScanTimings;

    use super::{DistributedOptions, *};
    use crate::planner::placement::tests::ranges;
    use crate::planner::split::{RANGE_BYTES, range_read};
    use crate::test::worker;

    fn idle_queue(id: &str) -> Queue {
        let priors = Priors::new(&DistributedOptions::default(), true);
        Queue {
            worker: worker_bit(id),
            priors,
            fetching: priors.store_costs,
            streams: 4.0,
            busy: 1.0,
            end: 0.0,
            serve_us_per_byte: 0.0,
        }
    }

    fn run(counts: [usize; 2], relocated: bool, adjust: impl FnOnce(&mut [Queue])) -> [usize; 2] {
        let workers = [worker("a", 1), worker("b", 1)];
        let locality = ReadLocality::default();
        let mut queues: Vec<_> = workers
            .iter()
            .map(|worker| idle_queue(&worker.id))
            .collect();
        assert_ne!(queues[0].worker, queues[1].worker);
        adjust(&mut queues);
        let mut remaining = counts;
        let mut expected = BTreeSet::new();
        let mut units = Vec::new();
        for unit in ranges(4 * counts.iter().sum::<usize>() + 100, RANGE_BYTES) {
            let split = &unit.splits[0].1;
            let location = split.file.object_meta.location.to_string();
            let owner = ranked_workers(&workers, &location, split.range)[0];
            if remaining[owner] == 0 {
                continue;
            }
            remaining[owner] -= 1;
            expected.insert(location);
            let reader = if relocated { 1 - owner } else { owner };
            locality.record(&workers[reader].id, &[range_read(split)]);
            units.push(unit);
        }
        assert_eq!(remaining, [0, 0]);
        let schedule = Schedule {
            locality: &locality,
            queues,
            uniform: false,
            projected: u64::MAX,
            early: false,
        };
        let (assignments, placed) = schedule.assign(&workers, units);
        let mut result = [0; 2];
        let mut moved = 0;
        for assignment in assignments {
            let first = &assignment.splits[&0][0];
            assert_eq!(
                assignment.fallbacks,
                ranked_workers(
                    &workers,
                    first.file.object_meta.location.as_ref(),
                    first.range
                )
            );
            for split in &assignment.splits[&0] {
                let location = split.file.object_meta.location.as_ref();
                assert!(expected.remove(location));
                if owner_of(&workers, location, split.range) != Some(assignment.worker) {
                    moved += split.bytes;
                }
                result[assignment.worker] += 1;
            }
        }
        assert!(expected.is_empty());
        assert_eq!(placed.other, moved);
        if relocated {
            assert_eq!(placed.owner, 0);
        }
        assert_eq!(
            placed.other + placed.owner,
            counts.iter().sum::<usize>() as u64 * RANGE_BYTES
        );
        result
    }

    #[test]
    fn an_unobserved_shared_read_splits_by_cores_despite_different_first_bytes() {
        let workers = [worker("a", 1), worker("b", 3)];
        let locality = ReadLocality::default();
        let mut queues = vec![idle_queue("a"), idle_queue("b")];
        queues[1].streams = 12.0;
        queues[1].priors.store_costs.0 = 10_000_000.0;
        let schedule = Schedule {
            locality: &locality,
            queues,
            uniform: true,
            projected: u64::MAX,
            early: false,
        };
        let (assignments, _) = schedule.assign(&workers, ranges(40, RANGE_BYTES));
        let mut counts = [0; 2];
        for task in assignments {
            counts[task.worker] = task.splits[&0].len();
        }
        assert_eq!(counts, [10, 30]);
    }

    #[test]
    fn keep_a_warm_split_only_while_its_local_costs_tie() -> Result<(), &'static str> {
        let workers = [worker("a", 1), worker("b", 1)];
        let locality = ReadLocality::default();
        let mut schedule = Schedule {
            locality: &locality,
            queues: vec![idle_queue("a"), idle_queue("b")],
            uniform: true,
            projected: u64::MAX,
            early: false,
        };
        let mut units = ranges(20, RANGE_BYTES);
        sort_units(&mut units);
        let cold = vec![vec![0]; units.len()];
        let split = schedule
            .proportional(&workers, &units, &cold)
            .ok_or("cold split missing")?;
        let mut warm = vec![vec![worker_bit("a") | worker_bit("b")]; units.len()];
        assert_eq!(
            schedule.proportional(&workers, &units, &warm),
            Some(split.clone())
        );
        warm[0].push(schedule.queues[1 - split[0].0].worker);
        assert_eq!(schedule.proportional(&workers, &units, &warm), None);
        warm[0].push(0);
        assert_eq!(schedule.proportional(&workers, &units, &warm), Some(split));
        schedule.queues[1].priors.rate /= 2.0;
        assert_eq!(schedule.proportional(&workers, &units, &warm), None);
        Ok(())
    }

    #[test]
    fn affordable_owner_hits_keep_a_split_stable_across_projections() -> Result<(), &'static str> {
        let workers = [worker("a", 1), worker("b", 1)];
        let locality = ReadLocality::default();
        let mut schedule = Schedule {
            locality: &locality,
            queues: vec![idle_queue("a"), idle_queue("b")],
            uniform: true,
            projected: u64::MAX,
            early: false,
        };
        schedule.queues[1].streams = 2.0;
        let units = ranges(60, RANGE_BYTES);
        let cold = vec![vec![0]; units.len()];
        let split = schedule
            .proportional(&workers, &units, &cold)
            .ok_or("cold split missing")?;
        assert_eq!(split.iter().filter(|(w, _)| *w == 1).count(), 20);
        let held: Vec<_> = split
            .iter()
            .map(|&(_, owner)| vec![schedule.queues[owner].worker])
            .collect();
        assert_eq!(schedule.proportional(&workers, &units, &held), Some(split));
        schedule.uniform = false;
        assert_eq!(schedule.proportional(&workers, &units, &cold), None);
        assert_eq!(schedule.proportional(&workers, &units, &held), None);
        schedule.uniform = true;
        for q in &mut schedule.queues {
            q.serve_us_per_byte = 0.01;
        }
        assert_eq!(schedule.proportional(&workers, &units, &held), None);
        schedule.queues[0].end = 100_000.0;
        assert_eq!(schedule.proportional(&workers, &units, &cold), None);
        Ok(())
    }

    #[test]
    fn prices_only_the_columns_missing_from_each_cache() {
        let queue = idle_queue("a");
        let peer = worker_bit("b");
        let local = queue.cost(RANGE_BYTES, &[queue.worker], peer);
        let remote = queue.cost(RANGE_BYTES, &[peer], peer);
        let store = queue.cost(RANGE_BYTES, &[0], peer);
        let mixed = queue.cost(RANGE_BYTES, &[queue.worker | peer, peer, 0], peer);
        assert!(local < remote && remote < store);
        assert_eq!(mixed, (local + remote + store) / 3.0);
    }

    #[test]
    fn routing_an_unread_column_through_a_peer_cannot_avoid_a_store_read() {
        let mut queue = idle_queue("a");
        queue.fetching = (4_000.0, 1.5);
        let peer = worker_bit("b");
        let cold = queue.cost(RANGE_BYTES, &[0], 0);
        assert_eq!(queue.cost(RANGE_BYTES, &[0], peer), cold);
        let fetching = queue.cost(RANGE_BYTES, &[worker_bit("c")], peer);
        assert!(queue.cost(RANGE_BYTES, &[peer], peer) < fetching && fetching < cold);
    }

    #[test]
    fn scan_streams_share_the_measured_cpu_cost_unless_the_rate_is_explicit() {
        let mut options = DistributedOptions::default();
        let sample = Some((256 << 20, 2.0));
        let per_core = options.scan_partitions_per_core as f64;
        let costs = scan_priors(&options, sample);
        assert_eq!(costs.rate * per_core, (128 << 20) as f64);
        assert_eq!(scan_priors(&options, None), Priors::new(&options, true));
        options.dynamic_scans_prior_rate = 42 << 20;
        assert_eq!(scan_priors(&options, sample), Priors::new(&options, true));
    }

    #[test]
    fn early_placement_needs_a_complete_and_uneven_external_load_signal() {
        let workers = [worker("a", 1), worker("b", 1), worker("c", 1)];
        let busy = WorkerRouting {
            cpu_busy_permille: Some(900),
            process_busy_permille: Some(400),
            ..Default::default()
        };
        let own = WorkerRouting {
            process_busy_permille: Some(900),
            ..busy.clone()
        };
        let reports = |w: &WorkerInfo| Some(if w.id == "a" { &busy } else { &own });
        assert!(external_pressure(&workers, reports));
        assert!(!external_pressure(&workers[..2], reports));
        assert!(!external_pressure(&workers, |_| Some(&own)));
        assert!(!external_pressure(&workers, |_| Some(&busy)));
        assert!(!external_pressure(&workers, |w| if w.id == "c" {
            None
        } else {
            reports(w)
        }));
    }

    #[test]
    fn a_weighted_split_needs_enough_pieces_for_the_scan_streams() {
        let workers = [worker("a", 2), worker("b", 4), worker("c", 3)];
        assert!(!fills_streams(&workers, 4, 35));
        assert!(fills_streams(&workers, 4, 36));
        assert!(fills_streams(&workers, 1, 9));
        assert!(!fills_streams(&workers, usize::MAX, 36));
    }

    #[test]
    fn unmeasured_scans_ignore_small_cpu_fluctuations() {
        let report = |busy| WorkerRouting {
            cpu_busy_permille: Some(busy),
            process_busy_permille: Some(300),
            ..Default::default()
        };
        assert_eq!(scan_share(false, Some(&report(800))), 1.0);
        assert_eq!(scan_share(true, None), 1.0);
        assert_eq!(scan_share(true, Some(&report(300))), 1.0);
        assert_eq!(scan_share(true, Some(&report(710))), 0.5);
        assert_eq!(scan_share(true, Some(&report(780))), 0.5);
        assert_eq!(scan_share(true, Some(&report(820))), 0.5);
        assert_eq!(scan_share(true, Some(&report(600))), 0.75);
        assert_eq!(scan_share(true, Some(&report(910))), 0.375);
        assert_eq!(scan_share(true, Some(&report(940))), 0.375);
        assert_eq!(scan_share(true, Some(&report(1000))), 0.25);
    }

    #[test]
    fn a_warm_projection_only_moves_when_the_saved_work_pays_for_a_miss() {
        let workers = [worker("a", 1), worker("b", 1)];
        let locality = ReadLocality::default();
        let mut schedule = Schedule {
            locality: &locality,
            queues: vec![idle_queue("a"), idle_queue("b")],
            uniform: true,
            projected: 1 << 20,
            early: false,
        };
        let units = ranges(60, RANGE_BYTES);
        let cold = vec![vec![0]; units.len()];
        let original = schedule.split_by_capacity(&workers, &units, &cold);
        let warm: Vec<_> = original
            .iter()
            .map(|&(w, _)| vec![schedule.queues[w].worker])
            .collect();
        schedule.queues[0].streams /= 2.0;
        let reduced = schedule.split_by_capacity(&workers, &units, &cold);
        assert_ne!(reduced, original);
        assert_eq!(
            schedule.split_by_capacity(&workers, &units, &warm),
            original
        );
        let replicated = vec![vec![worker_bit("a") | worker_bit("b")]; units.len()];
        assert_eq!(
            schedule.split_by_capacity(&workers, &units, &replicated),
            reduced
        );
        schedule.projected = 60 * RANGE_BYTES;
        assert_eq!(schedule.split_by_capacity(&workers, &units, &warm), reduced);
    }

    #[test]
    fn only_the_busy_worker_gives_up_ranges() -> Result<(), &'static str> {
        let workers = [worker("a", 1), worker("b", 1), worker("c", 1)];
        let locality = ReadLocality::default();
        let mut schedule = Schedule {
            locality: &locality,
            queues: vec![idle_queue("a"), idle_queue("b"), idle_queue("c")],
            uniform: true,
            projected: u64::MAX,
            early: false,
        };
        let units = ranges(60, RANGE_BYTES);
        let cold = vec![vec![0]; units.len()];
        let layout = |s: &Schedule<'_>| {
            s.proportional(&workers, &units, &cold)
                .ok_or("missing split")
        };
        let original = layout(&schedule)?;
        for busy in 0..3 {
            schedule.queues[busy].streams = 2.0;
            let moved = layout(&schedule)?;
            let mut counts = [0; 3];
            for (&(before, owner), &(after, actual_owner)) in original.iter().zip(&moved) {
                assert_eq!(owner, actual_owner);
                assert!(before == busy || before == after);
                counts[after] += 1;
            }
            let mut expected = [24; 3];
            expected[busy] = 12;
            assert_eq!(counts, expected);
            schedule.queues[busy].streams = 4.0;
            assert_eq!(layout(&schedule)?, original);
        }
        Ok(())
    }

    #[test]
    fn only_external_pressure_on_a_shedding_worker_reserves_delay() {
        let workers = [worker("a", 4), worker("b", 4)];
        let shares = Some([0.5, 1.0].as_slice());
        let own = WorkerRouting {
            cpu_demand_permille: Some(1600),
            cpu_busy_permille: Some(900),
            process_busy_permille: Some(900),
            ..Default::default()
        };
        let external = WorkerRouting {
            cpu_busy_permille: Some(900),
            process_busy_permille: Some(400),
            ..Default::default()
        };
        assert!(!capacity_reduced(&workers, None, |_| Some(&external)));
        assert!(!capacity_reduced(&workers, shares, |_| None));
        assert!(!capacity_reduced(&workers, shares, |w| Some(
            if w.id == "a" { &own } else { &external }
        )));
        assert!(capacity_reduced(&workers, shares, |w| Some(
            if w.id == "a" { &external } else { &own }
        )));
    }

    #[test]
    fn capacity_counts_the_cpu_that_the_worker_is_already_getting() {
        let report = WorkerRouting {
            cpu_busy_permille: Some(800),
            process_busy_permille: Some(300),
            ..Default::default()
        };
        assert_eq!(capacity(0.25, Some(&report)), 0.5);
        assert_eq!(capacity(0.75, Some(&report)), 0.75);
        assert_eq!(capacity(1.0, Some(&report)), 1.0);
    }

    #[test]
    fn the_workers_own_queries_and_missing_reports_do_not_trigger_replacement() {
        let mut report = WorkerRouting {
            cpu_busy_permille: Some(870),
            process_busy_permille: Some(865),
            cpu_demand_permille: Some(1500),
            ..Default::default()
        };
        assert_eq!(capacity(0.25, Some(&report)), 1.0);
        report.process_busy_permille = None;
        assert_eq!(capacity(0.25, Some(&report)), 1.0);
        assert_eq!(capacity(0.25, None), 1.0);
    }

    #[test]
    fn keeps_balanced_ranges_home_and_only_pays_for_a_peer_that_finishes_sooner() {
        assert_eq!(run([4, 4], false, |_| {}), [4, 4]);
        assert_eq!(run([5, 3], false, |_| {}), [4, 4]);
        let slow = run([5, 3], false, |queues| {
            queues[1].priors = queues[1].priors.observed(Some(ScanTimings {
                held_read_us: 50_000,
                held_bytes_per_second: 32 << 20,
                store_first_byte_us: 50_000,
                ..Default::default()
            }));
        });
        assert_eq!(slow, [5, 3]);
    }

    #[test]
    fn equal_savings_favor_the_earliest_free_reader() {
        let workers = [worker("a", 1), worker("b", 1), worker("c", 1)];
        let locality = ReadLocality::default();
        let mut queues = vec![idle_queue("a"), idle_queue("b"), idle_queue("c")];
        let units = ranges(1, RANGE_BYTES);
        let split = &units[0].splits[0].1;
        let owner = ranked_workers(
            &workers,
            split.file.object_meta.location.as_ref(),
            split.range,
        )[0];
        for worker in &workers {
            locality.record(&worker.id, &[range_read(split)]);
        }
        // Only one range remains assignable. Either move will leave
        // its owner finishing last with a full second already queued.
        queues[owner].end = 1_000_000.0;
        let first = usize::from(owner == 0);
        let last = 3 - owner - first;
        queues[first].end = 100_000.0;
        let schedule = Schedule {
            locality: &locality,
            queues,
            uniform: false,
            projected: u64::MAX,
            early: false,
        };
        let (assignments, _) = schedule.assign(&workers, units);
        assert_eq!(assignments[0].worker, last);
    }

    #[test]
    fn reuses_an_existing_reader_after_ownership_changes() {
        assert_eq!(run([4, 4], true, |_| {}), [4, 4]);
    }

    #[test]
    fn moving_the_last_piece_does_not_help_when_serving_it_keeps_the_owner_busy() {
        let stay = run([5, 3], false, |queues| queues[0].serve_us_per_byte = 0.01);
        assert_eq!(stay, [5, 3]);
    }

    #[test]
    fn a_long_queue_can_still_give_ranges_to_an_idle_worker() {
        // Each range saves less than the margin on the entire queue.
        // Together they let a peer finish a substantial part of the scan.
        let [home, away] = run([100, 0], false, |_| {});
        assert!(away > 30 && home >= away);
        assert_eq!(run([100, 100], false, |_| {}), [100, 100]);
    }

    #[test]
    fn respects_work_already_queued_and_reduced_capacity() {
        assert!(run([4, 4], false, |queues| queues[0].end = 500_000.0)[0] < 4);
        assert!(run([4, 4], false, |queues| queues[1].streams = 1.0)[1] < 4);
    }
}
