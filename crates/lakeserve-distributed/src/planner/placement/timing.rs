use lakeserve_execution::options::DistributedOptions;
use lakeserve_mesh::WorkerInfo;
use lakeserve_mesh::proto::WorkerRouting;

use super::{Assignment, PlacedBytes, Placement, StagePlanner, Unit, ranked_workers, sort_units};
use crate::locality::{ReadLocality, worker_bit};
use crate::planner::split::{owner_of, previous_holder};
use crate::steer::model::{Access, Priors, move_gain};

pub(super) struct Schedule<'a> {
    locality: &'a ReadLocality,
    queues: Vec<Queue>,
}

struct Queue {
    worker: u64,
    priors: Priors,
    streams: f64,
    busy: f64,
    end: f64,
}

impl Queue {
    fn cost(&self, bytes: u64, columns: &[u64], peer: u64) -> f64 {
        let speed = self.priors.speed(self.priors.rate);
        let cost = columns
            .iter()
            .map(|&holders| {
                let access = Access::for_reader(holders, self.worker, || holders & peer != 0);
                speed
                    .for_access(access, self.priors.store_costs)
                    .cold_us(bytes)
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

/// A core runs several scan streams. Divide its measured rate between them so
/// that the sum of the local pieces' costs on an idle worker is CPU time / cores.
fn scan_priors(options: &DistributedOptions, work: Option<(u64, f64)>) -> Priors {
    let mut priors = Priors::new(options, true);
    if let Some((bytes, cpu)) = work
        && bytes > 0
        && cpu > 0.0
        && options.dynamic_scans_prior_rate
            == DistributedOptions::default().dynamic_scans_prior_rate
    {
        priors.rate = bytes as f64 / (cpu * options.scan_partitions_per_core.max(1) as f64);
    }
    priors
}

impl<'a> Schedule<'a> {
    pub(super) fn for_load(
        planner: &'a StagePlanner<'_>,
        shares: &[f64],
        work: Option<(u64, f64)>,
    ) -> Option<Self> {
        let cluster = &planner.query.cluster;
        let reports = cluster.routing();
        let report_for =
            |worker: &WorkerInfo| reports.get(&worker.id).map(|report| &*report.routing);
        if !planner
            .workers
            .iter()
            .zip(shares)
            .any(|(worker, &share)| share < 1.0 && capacity(share, report_for(worker)) < 1.0)
        {
            return None;
        }
        let priors = scan_priors(planner.options, work);
        let queues = planner
            .workers
            .iter()
            .enumerate()
            .zip(cluster.recent(planner.workers))
            .map(|((index, worker), recent)| {
                let report = report_for(worker);
                let busy = report
                    .and_then(|worker| worker.cpu_demand_permille.or(worker.cpu_busy_permille))
                    .map_or(1.0, |load| f64::from(load.min(1000)) / 1000.0);
                let streams =
                    f64::from(worker.cores) * planner.options.scan_partitions_per_core as f64;
                let wait = if recent.running > 0.0 && !recent.delays.is_empty() {
                    recent.delays.iter().sum::<f64>() / recent.delays.len() as f64
                        * recent.wait_scale()
                } else {
                    0.0
                };
                Queue {
                    worker: worker_bit(&worker.id),
                    priors: priors.observed(report.and_then(|worker| worker.scan_timings)),
                    streams: (streams * capacity(shares[index], report)).max(1.0),
                    busy,
                    end: wait * 1e6,
                }
            })
            .collect();
        Some(Self {
            locality: cluster.locality(),
            queues,
        })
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
            for (index, queue) in self.queues.iter().enumerate() {
                if queue.end >= self.queues[source].end {
                    continue;
                }
                let peer = if index == owner { source } else { owner };
                let away = queue.cost(unit.splits[0].1.bytes, &columns, self.queues[peer].worker);
                let gain = move_gain(
                    self.queues[source].end,
                    queue.end + away,
                    away - cost * self.queues[source].streams / queue.streams,
                    queue.busy,
                );
                if gain > best_gain {
                    destination = index;
                    best_gain = gain;
                    best_cost = away;
                }
            }
            if destination != source {
                self.queues[source].end -= cost;
                self.queues[destination].end += best_cost;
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

    fn run(counts: [usize; 2], relocated: bool, adjust: impl FnOnce(&mut [Queue])) -> [usize; 2] {
        let workers = [worker("a", 1), worker("b", 1)];
        let locality = ReadLocality::default();
        let mut queues: Vec<_> = workers
            .iter()
            .map(|worker| Queue {
                worker: worker_bit(&worker.id),
                priors: Priors::new(&DistributedOptions::default(), true),
                streams: 4.0,
                busy: 1.0,
                end: 0.0,
            })
            .collect();
        assert_ne!(queues[0].worker, queues[1].worker);
        adjust(&mut queues);
        let mut remaining = counts;
        let mut expected = BTreeSet::new();
        let mut units = Vec::new();
        for unit in ranges(100, RANGE_BYTES) {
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
    fn prices_only_the_columns_missing_from_each_cache() {
        let queue = Queue {
            worker: worker_bit("a"),
            priors: Priors::new(&DistributedOptions::default(), true),
            streams: 4.0,
            busy: 1.0,
            end: 0.0,
        };
        let peer = worker_bit("b");
        let local = queue.cost(RANGE_BYTES, &[queue.worker], peer);
        let remote = queue.cost(RANGE_BYTES, &[peer], peer);
        let store = queue.cost(RANGE_BYTES, &[0], peer);
        let mixed = queue.cost(RANGE_BYTES, &[queue.worker | peer, peer, 0], peer);
        assert!(local < remote && remote < store);
        assert_eq!(mixed, (local + remote + store) / 3.0);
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
            }));
        });
        assert_eq!(slow, [5, 3]);
    }

    #[test]
    fn reuses_an_existing_reader_after_ownership_changes() {
        assert_eq!(run([4, 4], true, |_| {}), [4, 4]);
    }

    #[test]
    fn respects_work_already_queued_and_reduced_capacity() {
        assert!(run([4, 4], false, |queues| queues[0].end = 500_000.0)[0] < 4);
        assert!(run([4, 4], false, |queues| queues[1].streams = 1.0)[1] < 4);
    }
}
