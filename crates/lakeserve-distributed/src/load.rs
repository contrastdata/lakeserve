//! Running work per worker, and where single-worker queries go: consistent hashing with bounded
//! loads, where a worker keeps its queries while it has cores for them.
//!
//! A worker that serves several coordinators reports to each the work the others run on it, but
//! the others' latest work reaches a coordinator only with the worker's next report, up to
//! [`REPORT_GAP`] and a round trip later. Coordinators that receive a burst of queries at once all
//! see the same idle cores on the same preferred worker, so each claims only its share of them
//! until a report shows what the others claimed meanwhile, as Join-Idle-Queue gives each idle
//! server to one dispatcher. Each keeps its reserved share of the cores regardless.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use lakeserve_mesh::{RoutingReport, WorkerInfo};
use tokio::sync::watch;

/// How far over its cores' share of the work a worker may be loaded before work goes to the next
/// worker of its ranking.
pub(crate) const LOAD_BOUND: f64 = 1.25;

/// How long failed work still counts on its worker, so that a failing worker does not look idle.
const FAILED_HOLD: Duration = Duration::from_secs(1);

/// The least time between a worker's reports to a coordinator, which gathers a burst of changes
/// into one report.
pub(crate) const REPORT_GAP: Duration = Duration::from_millis(10);

/// Running work by worker id, in cores: a fan-out task uses all of its worker's cores; a
/// single-worker query counts as one.
#[derive(Debug, Default)]
pub(crate) struct WorkerLoad {
    counts: Mutex<Counts>,
    changes: watch::Sender<()>,
}

#[derive(Debug, Default)]
struct Counts {
    running: HashMap<String, usize>,
    /// By shared worker, what this coordinator may start there before its next report.
    claims: HashMap<String, Claim>,
}

/// What a coordinator may claim of a shared worker's cores on one report from it.
#[derive(Debug, Clone, Copy)]
struct Claim {
    /// When the report arrived.
    report: Instant,
    /// When the coordinator first read it. Only a report that arrives [`REPORT_GAP`] later ends
    /// the claim: the first work of a burst makes an idle worker report at once, before the work
    /// that other coordinators placed at the same time reaches it.
    opened: Instant,
    /// The coordinator's running work there when it first read the report, which the other
    /// coordinators' reports of about the same time include.
    seen: usize,
    /// Its share of the cores the report left idle, at least one while any is idle.
    idle_share: usize,
}

impl WorkerLoad {
    fn counts(&self) -> MutexGuard<'_, Counts> {
        self.counts.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn watch(&self) -> watch::Receiver<()> {
        self.changes.subscribe()
    }

    /// On a shared worker, this counter is keyed by the coordinator that submitted the task.
    pub(crate) fn excluding(&self, coordinator: &str) -> u32 {
        let other: usize = self
            .counts()
            .running
            .iter()
            .filter(|(id, _)| id.as_str() != coordinator)
            .map(|(_, count)| count)
            .sum();
        u32::try_from(other).unwrap_or(u32::MAX)
    }

    fn changed(&self) {
        if self.changes.receiver_count() > 0 {
            self.changes.send_replace(());
        }
    }

    /// Snapshot of the occupied cores used by single-worker placement. Take
    /// the lock once and include work started here since the last report.
    pub(crate) fn running_on(
        &self,
        workers: &[WorkerInfo],
        reports: &HashMap<String, RoutingReport>,
    ) -> Vec<usize> {
        let counts = self.counts();
        workers
            .iter()
            .map(|worker| {
                counts.running.get(&worker.id).copied().unwrap_or(0)
                    + reports
                        .get(&worker.id)
                        .map_or(0, |r| r.routing.other_running as usize)
            })
            .collect()
    }

    /// Counts `weight` as running on `worker` until the returned guard is dropped.
    pub(crate) fn start(self: &Arc<Self>, worker: &str, weight: usize) -> Running {
        *self.counts().running.entry(worker.to_string()).or_default() += weight;
        self.changed();
        Running {
            load: Arc::clone(self),
            worker: worker.to_string(),
            weight,
        }
    }

    /// Picks the first worker of `ranking` that is live and within its bound, and counts a
    /// single-worker query on it.
    ///
    /// A worker is within its bound while its load is below its share of the running work times
    /// [`LOAD_BOUND`], or below its floor. Without a recent report from a shared worker, the floor
    /// is this coordinator's reserved share of its cores. With one, the floor is all of its cores
    /// while this coordinator runs fewer queries there than its reserved share, or than it ran
    /// when it read the report plus its share of the cores the report left idle. `now` opens the
    /// claims on reports read for the first time. A worker with a share below 1 in `shares`, in
    /// the order of `live` ([`Shares`]), counts as that share of its cores.
    ///
    /// [`Shares`]: crate::shedding::Shares
    pub(crate) fn start_single<'a>(
        self: &Arc<Self>,
        ranking: impl IntoIterator<Item = &'a String>,
        live: &[WorkerInfo],
        reports: &HashMap<String, RoutingReport>,
        shares: Option<&[f64]>,
        now: Instant,
    ) -> Option<(String, Running)> {
        let share = |worker: &WorkerInfo| {
            shares
                .and_then(|shares| {
                    let i = live.iter().position(|w| w.id == worker.id)?;
                    shares.get(i).copied()
                })
                .unwrap_or(1.0)
        };
        let candidates: Vec<&WorkerInfo> = ranking
            .into_iter()
            .filter_map(|id| live.iter().find(|w| &w.id == id))
            .collect();
        let mut counts = self.counts();
        let Counts {
            running, claims, ..
        } = &mut *counts;
        claims.retain(|id, claim| {
            reports.get(id).is_some_and(|report| {
                report.received == claim.report || report.received < claim.opened + REPORT_GAP
            })
        });
        let mine = |worker: &WorkerInfo| running.get(&worker.id).copied().unwrap_or(0);
        let load = |worker: &WorkerInfo| {
            mine(worker)
                + reports
                    .get(&worker.id)
                    .map_or(0, |report| report.routing.other_running as usize)
        };
        // A loaded worker's cores, as many as it has room for.
        let cores_of = |worker: &WorkerInfo| {
            ((f64::from(worker.cores) * share(worker)).ceil() as usize).max(1)
        };
        let total = candidates.iter().copied().map(load).sum::<usize>() + 1;
        let total_cores: usize = candidates.iter().copied().map(cores_of).sum();
        let mut chosen = None;
        for worker in candidates {
            let cores = cores_of(worker);
            let reserved = (cores / worker.coordinators as usize).max(1);
            let floor = match reports.get(&worker.id) {
                Some(report) if worker.coordinators > 1 => {
                    let claim = claims.entry(worker.id.clone()).or_insert_with(|| Claim {
                        report: report.received,
                        opened: now,
                        seen: mine(worker),
                        idle_share: cores
                            .saturating_sub(load(worker))
                            .div_ceil(worker.coordinators as usize),
                    });
                    if mine(worker) < reserved.max(claim.seen + claim.idle_share) {
                        cores
                    } else {
                        0
                    }
                }
                // Without fresh feedback keep the reservation of each coordinator; a worker that
                // serves only this one reserves all its cores for it.
                _ => reserved,
            };
            let share = (total * cores) as f64 / total_cores as f64;
            if load(worker) < floor.max((share * LOAD_BOUND).ceil() as usize) {
                chosen = Some(worker.id.clone());
                break;
            }
        }
        // The share bounds add up to more than the load, so some candidate is within its bound.
        let chosen = chosen?;
        *running.entry(chosen.clone()).or_default() += 1;
        drop(counts);
        let guard = Running {
            load: Arc::clone(self),
            worker: chosen.clone(),
            weight: 1,
        };
        Some((chosen, guard))
    }
}

/// Work counted as running on a worker while it lives.
pub(crate) struct Running {
    load: Arc<WorkerLoad>,
    worker: String,
    weight: usize,
}

impl Running {
    /// Keeps the work counted for a while after it failed.
    pub(crate) fn hold_after_failure(self) {
        tokio::spawn(async move {
            tokio::time::sleep(FAILED_HOLD).await;
            drop(self);
        });
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        let mut counts = self.load.counts();
        if let Some(load) = counts.running.get_mut(&self.worker) {
            *load = load.saturating_sub(self.weight);
            if *load == 0 {
                counts.running.remove(&self.worker);
            }
        }
        drop(counts);
        self.load.changed();
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use lakeserve_mesh::proto::WorkerRouting;

    use super::*;
    use crate::test::worker;

    fn ids(ids: &[&str]) -> Vec<String> {
        ids.iter().map(|id| id.to_string()).collect()
    }

    fn report(other_running: u32, received: Instant) -> RoutingReport {
        RoutingReport {
            received,
            routing: Arc::new(WorkerRouting {
                other_running,
                ..Default::default()
            }),
        }
    }

    /// Worker `a` and a much larger `b`, each serving `coordinators`, whose share bounds stay
    /// below their floors for bursts of up to `a`'s cores.
    fn shared_pair(cores: u32, coordinators: u32) -> [WorkerInfo; 2] {
        let shared = |id, cores| WorkerInfo {
            coordinators,
            ..worker(id, cores)
        };
        [shared("a", cores), shared("b", 64)]
    }

    #[test]
    fn coordinators_bursting_together_claim_a_shared_workers_idle_cores_once() {
        for (cores, coordinators) in [(8, 2), (8, 3), (8, 4), (16, 4), (2, 4), (1, 2), (4, 1)] {
            let live = shared_pair(cores, coordinators);
            let ranking = ids(&["a", "b"]);
            // Every coordinator read the same reports of idle workers just before its burst, so
            // none of them sees what the others start.
            let now = Instant::now();
            let reports =
                HashMap::from([("a".into(), report(0, now)), ("b".into(), report(0, now))]);
            let mut on_a = 0;
            let mut held = vec![];
            for _ in 0..coordinators {
                let load = Arc::new(WorkerLoad::default());
                for _ in 0..cores {
                    let (worker, running) = load
                        .start_single(&ranking, &live, &reports, None, now)
                        .unwrap();
                    on_a += usize::from(worker == "a");
                    held.push(running);
                }
            }
            // Each takes the larger of its reserved share and its share of the idle cores, so
            // together they fill a's cores and exceed them by less than one query each.
            let (cores, coordinators) = (cores as usize, coordinators as usize);
            assert_eq!(
                on_a,
                coordinators * cores.div_ceil(coordinators),
                "{cores} cores, {coordinators} coordinators"
            );
            assert!((cores..cores + coordinators).contains(&on_a));
        }
    }

    #[test]
    fn a_lone_coordinator_takes_a_shared_worker_whole_as_reports_confirm_its_claims() {
        let live = shared_pair(8, 2);
        let ranking = ids(&["a", "b"]);
        let load = Arc::new(WorkerLoad::default());
        let start = Instant::now();
        // Places queries until one goes elsewhere.
        let fill = |reports: &HashMap<String, RoutingReport>, now, held: &mut Vec<Running>| loop {
            let (worker, running) = load
                .start_single(&ranking, &live, reports, None, now)
                .unwrap();
            if worker != "a" {
                return;
            }
            held.push(running);
        };
        let mut on_a = vec![];
        let mut held = vec![];
        for epoch in 0..5 {
            // Each report shows the other coordinator idle and so confirms this one's claims.
            let received = start + epoch * REPORT_GAP;
            let reports = HashMap::from([
                ("a".into(), report(0, received)),
                ("b".into(), report(0, received)),
            ]);
            fill(&reports, received, &mut held);
            on_a.push(held.len());
            if epoch == 2 {
                // Work that ends within a claim frees its cores for this coordinator again.
                held.truncate(3);
                fill(&reports, received, &mut held);
                assert_eq!(held.len(), 7);
            }
        }
        // Its reserved half, then half of each report's idle cores.
        assert_eq!(on_a, [4, 6, 7, 8, 8]);
        // A claim ends with the reports: without one the reservation applies.
        let (worker, _running) = load
            .start_single(&ranking, &live, &HashMap::new(), None, Instant::now())
            .unwrap();
        assert_eq!(worker, "b");
        assert!(load.counts().claims.is_empty());
    }

    #[test]
    fn a_report_sent_as_a_burst_starts_does_not_renew_its_claims() {
        let live = shared_pair(8, 2);
        let ranking = ids(&["a", "b"]);
        let load = Arc::new(WorkerLoad::default());
        let start = Instant::now();
        let reports = |received| {
            HashMap::from([
                ("a".into(), report(0, received)),
                ("b".into(), report(0, received)),
            ])
        };
        let place = |reports: &HashMap<String, RoutingReport>, now| {
            load.start_single(&ranking, &live, reports, None, now)
                .unwrap()
        };
        let mut held: Vec<_> = (0..4).map(|_| place(&reports(start), start)).collect();
        assert!(held.iter().all(|(worker, _)| worker == "a"));
        // The first of these queries made the idle worker report at once, before the other
        // coordinator's burst reached it: the report still shows it idle.
        let early = start + REPORT_GAP / 4;
        assert_eq!(place(&reports(early), early).0, "b");
        // The worker's next report, which shows the other coordinator idle still, renews it.
        let next = start + REPORT_GAP;
        held.push(place(&reports(next), next));
        assert_eq!(held[4].0, "a");
    }

    #[test]
    fn single_worker_queries_stay_with_their_worker_while_it_has_cores_for_them() {
        let load = Arc::new(WorkerLoad::default());
        let live = [
            worker("a", 4),
            worker("b", 4),
            worker("c", 4),
            worker("d", 4),
        ];
        let ranking = ids(&["c", "a", "d", "b"]);
        let mut queries = vec![];
        for _ in 0..4 {
            let (worker, running) = load
                .start_single(&ranking, &live, &HashMap::new(), None, Instant::now())
                .unwrap();
            assert_eq!(worker, "c");
            queries.push(running);
        }
        // The fifth exceeds c's cores and, with 5 running over 16 cores, its share x 1.25 = 2.
        let (worker, running) = load
            .start_single(&ranking, &live, &HashMap::new(), None, Instant::now())
            .unwrap();
        assert_eq!(worker, "a");
        queries.push(running);
        // Fan-out work elsewhere raises everyone's share: c takes more again.
        let fanout: Vec<_> = ["a", "b", "d"].iter().map(|w| load.start(w, 4)).collect();
        // 17 running and 1 more over 16 cores: c's share x 1.25 = ceil(5.6) = 6 > 4.
        assert_eq!(
            load.start_single(&ranking, &live, &HashMap::new(), None, Instant::now())
                .unwrap()
                .0,
            "c"
        );
        drop((queries, fanout));
        assert!(load.counts().running.is_empty());
    }

    #[test]
    fn a_coordinator_keeps_its_share_of_a_worker_that_serves_several() {
        let load = Arc::new(WorkerLoad::default());
        let shared = |id| WorkerInfo {
            coordinators: 4,
            ..worker(id, 8)
        };
        let live = [shared("a"), shared("b"), shared("c"), shared("d")];
        let ranking = ids(&["c", "a", "d", "b"]);
        // Four coordinators share c's eight cores: this one sends it two queries.
        let held: Vec<_> = (0..2)
            .map(|_| {
                load.start_single(&ranking, &live, &HashMap::new(), None, Instant::now())
                    .unwrap()
            })
            .collect();
        assert!(held.iter().all(|(worker, _)| worker == "c"));
        assert_eq!(
            load.start_single(&ranking, &live, &HashMap::new(), None, Instant::now())
                .unwrap()
                .0,
            "a"
        );
    }

    #[test]
    fn shared_capacity_counts_other_coordinators_once_and_releases_on_drop() {
        let live = [worker("a", 4), worker("b", 4)];
        let ranking = ids(&["a", "b"]);
        let reports = HashMap::from([("a".into(), report(4, Instant::now()))]);
        let load = Arc::new(WorkerLoad::default());
        assert_eq!(
            load.start_single(&ranking, &live, &reports, None, Instant::now())
                .unwrap()
                .0,
            "b"
        );
        assert_eq!(
            load.start_single(&ranking, &live, &HashMap::new(), None, Instant::now())
                .unwrap()
                .0,
            "a"
        );
        let foreign = load.start("coordinator-a", 4);
        let mine = load.start("coordinator-b", 1);
        assert_eq!(load.excluding("coordinator-b"), 4);
        assert_eq!(load.excluding("coordinator-a"), 1);
        drop(foreign);
        assert_eq!(load.excluding("coordinator-b"), 0);
        drop(mine);
    }

    #[test]
    fn departed_workers_are_skipped_and_none_left_places_nothing() {
        let load = Arc::new(WorkerLoad::default());
        let ranking = ids(&["gone", "b"]);
        let live = [worker("b", 8)];
        assert_eq!(
            load.start_single(&ranking, &live, &HashMap::new(), None, Instant::now())
                .unwrap()
                .0,
            "b"
        );
        assert!(
            load.start_single(&ranking, &[], &HashMap::new(), None, Instant::now())
                .is_none()
        );
    }

    #[test]
    fn a_shedding_worker_has_room_for_fewer_single_worker_queries() {
        let live = [worker("a", 16), worker("b", 16)];
        let ranking = ids(&["a", "b"]);
        let placed_on_a = |shares: Option<&[f64]>| {
            let load = Arc::new(WorkerLoad::default());
            let held: Vec<_> = (0..16)
                .map(|_| {
                    load.start_single(&ranking, &live, &HashMap::new(), shares, Instant::now())
                        .unwrap()
                })
                .collect();
            held.iter().filter(|(w, _)| w == "a").count()
        };
        assert_eq!(placed_on_a(None), 16);
        assert_eq!(placed_on_a(Some(&[0.5, 1.0])), 8);
        assert_eq!(placed_on_a(Some(&[0.75, 1.0])), 12);
    }

    #[tokio::test(start_paused = true)]
    async fn failed_work_counts_for_a_while() {
        let load = Arc::new(WorkerLoad::default());
        load.start("a", 8).hold_after_failure();
        tokio::task::yield_now().await;
        assert_eq!(load.counts().running.get("a"), Some(&8));
        tokio::time::sleep(FAILED_HOLD * 2).await;
        assert!(load.counts().running.is_empty());
    }
}
