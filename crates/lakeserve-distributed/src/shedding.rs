//! Which workers shed: a worker whose CPU has stayed much busier than the other workers' takes a
//! smaller share of the work placed on the workers, until it has stayed well below that for a
//! while.
//!
//! The workers report how busy their CPU is ([`WorkerRouting::cpu_busy_permille`]), whatever keeps
//! it busy: this coordinator's queries, another coordinator's, another program, or a slow host.
//! Counting this coordinator's running work instead would not do: a fan-out task counts as all of
//! its worker's cores however small, a single-worker query as one however heavy, and neither sees
//! what runs outside, so the counts move with every small query while the CPU stays even.
//!
//! Busy time stops at all of the CPU, so under load, with the median near it, no worker could lead
//! by much: the workers also report their CPU's demand
//! ([`WorkerRouting::cpu_demand_permille`]), which adds the tasks that waited for a CPU and so
//! goes on beyond a busy CPU, as Lakeserve's threads do behind another program that keeps its
//! cores. It is about the busy share wherever little waits. The lead is the demand's where every
//! worker that reports reports it, and the busy share's otherwise, so that a worker that cannot
//! count waits, which would read lightest when it is the busiest, is not compared with those that
//! can.
//!
//! A worker's lead over the median decides its [`Shares`] in coarse steps ([`STEPS`]), entered
//! only after the lead has held for [`SHED_HOLD`] and left only after it has stayed
//! [`RELEASE_MARGIN`] lower for the release hold. Load spread about evenly moves nothing, so the
//! ranges each worker caches stay put. Work that a shedding worker gives up makes it less busy,
//! which may end its shedding and bring the work back: a worker that sheds again soon after it
//! took its share back waits twice as long, up to [`MAX_RELEASE_HOLD`], before the next release.
//!
//! Single-worker queries go by the coordinators' counts of running work, which hold the work the
//! coordinators place, so for them only a worker that sheds for other work has less room
//! ([`Shares::uncounted`]): one whose own process would not lead the median by a step.
//!
//! [`WorkerRouting::cpu_busy_permille`]: lakeserve_mesh::proto::WorkerRouting::cpu_busy_permille
//! [`WorkerRouting::cpu_demand_permille`]: lakeserve_mesh::proto::WorkerRouting::cpu_demand_permille

use std::collections::HashMap;
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

use lakeserve_mesh::proto::WorkerRouting;
use lakeserve_mesh::{RoutingReport, WorkerInfo};

/// The shares a worker takes, smallest last, with how much busier than the median its CPU must be,
/// as a share of its CPU time, to take each: about a quarter more, almost a half, and two thirds,
/// as when it is nearly saturated while the others idle, or when its tasks want two thirds of its
/// CPU beyond what the median worker's do. A quarter is the floor, so that no worker is ever taken
/// out.
const STEPS: [(f64, f64); 3] = [(0.75, 0.25), (0.5, 0.45), (0.25, 0.65)];

pub(crate) const MIN_LEAD: f64 = STEPS[0].1;

/// How far below its entry a worker's lead must fall for it to take a larger share again.
const RELEASE_MARGIN: f64 = 0.10;

/// How long a lead must hold before its worker takes a smaller share; the workers average their
/// busy time over about two seconds before that.
const SHED_HOLD: Duration = Duration::from_secs(3);

/// How long a worker's lead must have stayed lower before it takes a larger share again: longer
/// than shedding, so that the ranges it gave up stay cached where they went.
const RELEASE_HOLD: Duration = Duration::from_secs(10);

/// The longest a release waits for a worker that keeps shedding again soon after its releases.
const MAX_RELEASE_HOLD: Duration = Duration::from_secs(120);

/// How soon after a release shedding again counts as the release having come too early.
const FLAP_WINDOW: Duration = Duration::from_secs(60);

/// The share of its cores' share of placed work that each worker takes: 1, or less for a worker
/// that sheds.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct Shares(HashMap<String, Share>);

/// A worker's share, and whether its own process keeps it busy enough to shed by itself.
#[derive(Debug, Clone, Copy, PartialEq)]
struct Share {
    share: f64,
    own: bool,
}

impl Shares {
    /// The shares of `workers`, in their order; `None` if every one takes its full share.
    pub(crate) fn of(&self, workers: &[WorkerInfo]) -> Option<Vec<f64>> {
        self.select(workers, |_| true)
    }

    /// The shares of `workers` that shed for work the coordinators do not count, in their order,
    /// and 1 for the others; `None` if every one takes its full share. A worker whose own process
    /// leads the median by a step is busy with the coordinators' work, which their running counts
    /// hold already.
    pub(crate) fn uncounted(&self, workers: &[WorkerInfo]) -> Option<Vec<f64>> {
        self.select(workers, |share| !share.own)
    }

    fn select(&self, workers: &[WorkerInfo], keep: impl Fn(&Share) -> bool) -> Option<Vec<f64>> {
        let shares: Vec<f64> = workers
            .iter()
            .map(|w| {
                self.0
                    .get(&w.id)
                    .filter(|share| keep(share))
                    .map_or(1.0, |share| share.share)
            })
            .collect();
        shares.iter().any(|&share| share < 1.0).then_some(shares)
    }
}

/// Each worker's shedding state, kept by a coordinator across its queries.
#[derive(Debug, Default)]
pub(crate) struct Shedding(Mutex<HashMap<String, Shed>>);

impl Shedding {
    /// The workers' shares at `now`, from how busy `reports` say their CPUs are. `members` are
    /// all the workers placement may use, the same for every caller, so that the median, and each
    /// worker's state, do not depend on the query. A worker that reports nothing takes its full
    /// share and does not count in the median; with fewer than two reports nobody sheds.
    pub(crate) fn shares(
        &self,
        members: &[WorkerInfo],
        reports: &HashMap<String, RoutingReport>,
        now: Instant,
    ) -> Shares {
        let permille = |worker: &WorkerInfo, field: fn(&WorkerRouting) -> Option<u32>| {
            let report = reports.get(&worker.id)?;
            Some(f64::from(field(&report.routing)?) / 1000.0)
        };
        let busy: Vec<Option<f64>> = members
            .iter()
            .map(|worker| permille(worker, |r| r.cpu_busy_permille))
            .collect();
        let demand: Vec<Option<f64>> = members
            .iter()
            .map(|worker| permille(worker, |r| r.cpu_demand_permille))
            .collect();
        let (load, signal) = match busy
            .iter()
            .zip(&demand)
            .all(|(b, d)| b.is_none() || d.is_some())
        {
            true => (&demand, "demand"),
            false => (&busy, "busy share"),
        };
        let mut sheds = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        sheds.retain(|id, _| members.iter().any(|w| &w.id == id));
        let Some(median) = median(load.iter().flatten().copied().collect()) else {
            return Shares::default();
        };
        Shares(
            members
                .iter()
                .zip(load.iter().zip(&busy))
                .map(|(worker, (load, busy))| {
                    let shed = sheds.entry(worker.id.clone()).or_default();
                    let before = shed.share;
                    let own = permille(worker, |r| r.process_busy_permille);
                    if shed.update(load.map_or(0.0, |load| load - median), now) {
                        log::info!(
                            "placement: worker {} takes {} of its share from now (was {before}): \
                             its CPU's {} is {:.0}% ({:.0}% busy, {:.0}% by the worker itself) \
                             against a median of {:.0}%",
                            worker.id,
                            shed.share,
                            signal,
                            load.unwrap_or(0.0) * 100.0,
                            busy.unwrap_or(0.0) * 100.0,
                            own.unwrap_or(0.0) * 100.0,
                            median * 100.0
                        );
                    }
                    let share = Share {
                        share: shed.share,
                        own: own.is_some_and(|own| own - median >= STEPS[0].1),
                    };
                    (worker.id.clone(), share)
                })
                .collect(),
        )
    }
}

/// The median of at least two values.
fn median(mut values: Vec<f64>) -> Option<f64> {
    if values.len() < 2 {
        return None;
    }
    values.sort_by(f64::total_cmp);
    let mid = values.len() / 2;
    Some(match values.len() % 2 {
        1 => values[mid],
        _ => (values[mid - 1] + values[mid]) / 2.0,
    })
}

/// One worker's share, the share its lead has called for since an instant, which it moves to
/// once that has held long enough, and how long its next release waits.
#[derive(Debug, Clone, Copy)]
struct Shed {
    share: f64,
    pending: Option<(f64, Instant)>,
    release_hold: Duration,
    /// When the worker last took its full share back.
    released: Option<Instant>,
}

impl Default for Shed {
    fn default() -> Self {
        Self {
            share: 1.0,
            pending: None,
            release_hold: RELEASE_HOLD,
            released: None,
        }
    }
}

impl Shed {
    /// The share a worker whose CPU is busier than the median by `lead` calls for, from its share
    /// now: each step at its lead, and back above it only once the lead is [`RELEASE_MARGIN`]
    /// below.
    fn called_for(&self, lead: f64) -> f64 {
        STEPS
            .iter()
            .rev()
            .find(|(share, enter)| {
                lead >= *enter || (self.share <= *share && lead >= enter - RELEASE_MARGIN)
            })
            .map_or(1.0, |(share, _)| *share)
    }

    /// Moves to the share `lead` calls for at `now` once shares on the same side of its own have
    /// been called for long enough: a lead that wavers between two steps still moves it, to the
    /// one called for last. Whether the share changed.
    fn update(&mut self, lead: f64, now: Instant) -> bool {
        let target = self.called_for(lead);
        if target == self.share {
            self.pending = None;
            return false;
        }
        let shedding = target < self.share;
        let since = match self.pending {
            Some((pending, since)) if (pending < self.share) == shedding => since,
            _ => now,
        };
        self.pending = Some((target, since));
        let hold = match shedding {
            true => SHED_HOLD,
            false => self.release_hold,
        };
        if now.saturating_duration_since(since) < hold {
            return false;
        }
        if shedding && self.share >= 1.0 {
            // Shedding again soon after the last release: that release came too early.
            self.release_hold = match self.released {
                Some(at) if now.saturating_duration_since(at) < FLAP_WINDOW => {
                    (self.release_hold * 2).min(MAX_RELEASE_HOLD)
                }
                _ => RELEASE_HOLD,
            };
        }
        if target >= 1.0 {
            self.released = Some(now);
        }
        self.share = target;
        self.pending = None;
        true
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::test::worker;

    fn busy(permille: &[u32], received: Instant) -> HashMap<String, RoutingReport> {
        permille
            .iter()
            .enumerate()
            .map(|(i, &p)| {
                let report = RoutingReport {
                    received,
                    routing: Arc::new(WorkerRouting {
                        cpu_busy_permille: Some(p),
                        ..Default::default()
                    }),
                };
                (format!("w{i}"), report)
            })
            .collect()
    }

    fn busy_own(permille: &[(u32, u32)], received: Instant) -> HashMap<String, RoutingReport> {
        permille
            .iter()
            .enumerate()
            .map(|(i, &(busy, own))| {
                let report = RoutingReport {
                    received,
                    routing: Arc::new(WorkerRouting {
                        cpu_busy_permille: Some(busy),
                        process_busy_permille: Some(own),
                        ..Default::default()
                    }),
                };
                (format!("w{i}"), report)
            })
            .collect()
    }

    /// Reports of how busy each worker is and, where given, its CPU's demand, in thousandths.
    fn busy_demand(
        permille: &[(u32, Option<u32>)],
        received: Instant,
    ) -> HashMap<String, RoutingReport> {
        permille
            .iter()
            .enumerate()
            .map(|(i, &(busy, demand))| {
                let report = RoutingReport {
                    received,
                    routing: Arc::new(WorkerRouting {
                        cpu_busy_permille: Some(busy),
                        cpu_demand_permille: demand,
                        ..Default::default()
                    }),
                };
                (format!("w{i}"), report)
            })
            .collect()
    }

    fn four() -> Vec<WorkerInfo> {
        (0..4).map(|i| worker(&format!("w{i}"), 16)).collect()
    }

    fn at(start: Instant, millis: u64) -> Instant {
        start + Duration::from_millis(millis)
    }

    #[test]
    fn a_worker_sheds_in_steps_and_takes_its_share_back_only_well_below() {
        let shed = |share| Shed {
            share,
            ..Shed::default()
        };
        assert_eq!(shed(1.0).called_for(0.1), 1.0);
        assert_eq!(shed(1.0).called_for(0.2), 1.0);
        assert_eq!(shed(1.0).called_for(0.3), 0.75);
        assert_eq!(shed(1.0).called_for(0.5), 0.5);
        assert_eq!(shed(1.0).called_for(0.7), 0.25);
        assert_eq!(shed(0.25).called_for(0.6), 0.25);
        assert_eq!(shed(0.25).called_for(0.5), 0.5);
        // Within the margin below its entry, a worker keeps the share it has.
        assert_eq!(shed(0.75).called_for(0.2), 0.75);
        assert_eq!(shed(0.75).called_for(0.1), 1.0);
        assert_eq!(shed(0.5).called_for(0.4), 0.5);
        assert_eq!(shed(0.5).called_for(0.3), 0.75);
        assert_eq!(shed(0.5).called_for(0.0), 1.0);
    }

    #[test]
    fn a_cpu_that_stays_much_busier_than_the_median_sheds() {
        let shedding = Shedding::default();
        let workers = four();
        let start = Instant::now();
        let shares = |permille: &[u32], s: u64| {
            shedding
                .shares(&workers, &busy(permille, start), at(start, s * 1000))
                .of(&workers)
        };
        // Only once its lead has held.
        assert_eq!(shares(&[900, 400, 450, 380], 0), None);
        assert_eq!(shares(&[900, 400, 450, 380], 2), None);
        assert_eq!(
            shares(&[900, 400, 450, 380], 3),
            Some(vec![0.5, 1.0, 1.0, 1.0])
        );
        // Its lead falls back within the margin: it keeps its share.
        assert_eq!(
            shares(&[800, 400, 450, 380], 20),
            Some(vec![0.5, 1.0, 1.0, 1.0])
        );
        // Then below it: three quarters, but only after the longer hold of a release.
        assert_eq!(
            shares(&[700, 400, 450, 380], 21),
            Some(vec![0.5, 1.0, 1.0, 1.0])
        );
        assert_eq!(
            shares(&[700, 400, 450, 380], 31),
            Some(vec![0.75, 1.0, 1.0, 1.0])
        );
        // Even: its full share again.
        assert_eq!(
            shares(&[450, 400, 450, 380], 32),
            Some(vec![0.75, 1.0, 1.0, 1.0])
        );
        assert_eq!(shares(&[450, 400, 450, 380], 42), None);
    }

    #[test]
    fn under_load_a_worker_whose_cpu_others_want_far_beyond_it_sheds() {
        let workers = four();
        let start = Instant::now();
        // The median worker is 85% busy: busy shares alone cannot lead by a step.
        let saturated = [1000, 850, 850, 860];
        let busy_only = Shedding::default();
        let shares = |shedding: &Shedding, reports: &HashMap<String, RoutingReport>, s: u64| {
            shedding
                .shares(&workers, reports, at(start, s * 1000))
                .of(&workers)
        };
        let reports = busy(&saturated, start);
        assert_eq!(shares(&busy_only, &reports, 0), None);
        assert_eq!(shares(&busy_only, &reports, 10), None);
        // Twelve threads of another program on the first worker's sixteen cores leave a third of
        // its CPU's worth of them waiting beside the worker's own work: it sheds half.
        let with_demand = Shedding::default();
        let reports = busy_demand(
            &[
                (1000, Some(1320)),
                (850, Some(850)),
                (850, Some(850)),
                (860, Some(860)),
            ],
            start,
        );
        assert_eq!(shares(&with_demand, &reports, 0), None);
        assert_eq!(
            shares(&with_demand, &reports, 3),
            Some(vec![0.5, 1.0, 1.0, 1.0])
        );
        // As others' demand falls back to about the CPU, the worker takes its share back.
        let reports = busy_demand(
            &[
                (1000, Some(1000)),
                (850, Some(850)),
                (850, Some(850)),
                (860, Some(860)),
            ],
            start,
        );
        assert_eq!(
            shares(&with_demand, &reports, 4),
            Some(vec![0.5, 1.0, 1.0, 1.0])
        );
        assert_eq!(shares(&with_demand, &reports, 15), None);
    }

    #[test]
    fn workers_that_all_want_more_cpu_than_they_have_shed_nothing() {
        let shedding = Shedding::default();
        let workers = four();
        let start = Instant::now();
        let reports = busy_demand(
            &[
                (1000, Some(1600)),
                (1000, Some(1500)),
                (1000, Some(1550)),
                (1000, Some(1500)),
            ],
            start,
        );
        for s in [0, 5, 30] {
            assert_eq!(
                shedding
                    .shares(&workers, &reports, at(start, s * 1000))
                    .of(&workers),
                None
            );
        }
    }

    #[test]
    fn demand_counts_only_where_every_reporting_worker_gives_it() {
        let workers = four();
        let start = Instant::now();
        // One worker cannot count waits: all are compared by their busy shares, so the others'
        // demands, beyond a busy CPU, do not make it look lightest.
        let shedding = Shedding::default();
        let reports = busy_demand(
            &[
                (1000, Some(1750)),
                (850, None),
                (850, Some(850)),
                (860, Some(860)),
            ],
            start,
        );
        for s in [0, 5, 30] {
            assert_eq!(
                shedding
                    .shares(&workers, &reports, at(start, s * 1000))
                    .of(&workers),
                None
            );
        }
        // Below saturation, demand is the busy share, and moves workers as the busy share does.
        let by_busy = Shedding::default();
        let by_demand = Shedding::default();
        let trace: [[u32; 4]; 6] = [
            [900, 400, 450, 380],
            [900, 400, 450, 380],
            [950, 300, 450, 380],
            [700, 400, 450, 380],
            [450, 400, 450, 380],
            [450, 400, 450, 380],
        ];
        for (i, permille) in trace.iter().enumerate() {
            let now = at(start, i as u64 * 4000);
            let with = permille.map(|p| (p, Some(p)));
            assert_eq!(
                by_busy.shares(&workers, &busy(permille, start), now),
                by_demand.shares(&workers, &busy_demand(&with, start), now),
            );
        }
    }

    #[test]
    fn a_lead_that_wavers_between_two_steps_still_moves_its_worker() {
        let shedding = Shedding::default();
        let workers = four();
        let start = Instant::now();
        // About 0.45 ahead: three quarters and half called for by turns.
        for i in 0..8u64 {
            let lead = if i % 2 == 0 { 880 } else { 840 };
            let shares = shedding
                .shares(
                    &workers,
                    &busy(&[lead, 400, 420, 380], start),
                    at(start, 500 * i),
                )
                .of(&workers);
            match i {
                0..6 => assert_eq!(shares, None, "{i}"),
                _ => assert!(shares.is_some_and(|s| s[0] < 1.0), "{i}"),
            }
        }
    }

    #[test]
    fn spells_shorter_than_the_hold_and_mild_imbalance_move_nothing() {
        let shedding = Shedding::default();
        let workers = four();
        let start = Instant::now();
        // Busy and idle by turns, never for the hold.
        for i in 0..20 {
            let permille: &[u32] = match i % 2 {
                0 => &[950, 400, 400, 400],
                _ => &[400, 400, 400, 400],
            };
            let shares = shedding.shares(&workers, &busy(permille, start), at(start, i * 1500));
            assert_eq!(shares.of(&workers), None);
        }
        // A lasting lead of about ten points, as at a mild skew, never sheds.
        for i in 0..20 {
            let mild = busy(&[550, 430, 470, 430], start);
            let shares = shedding.shares(&workers, &mild, at(start, 30_000 + i * 1000));
            assert_eq!(shares.of(&workers), None);
        }
    }

    #[test]
    fn a_worker_that_sheds_again_soon_after_a_release_waits_longer_for_the_next() {
        let shedding = Shedding::default();
        let workers = four();
        let start = Instant::now();
        let (hot, calm) = (&[800, 400, 420, 380][..], &[420, 400, 420, 380][..]);
        // Sheds, then is released after the first hold of a release.
        let mut t = 0;
        let mut step = |permille: &[u32], seconds: u64| {
            t += seconds * 1000;
            shedding
                .shares(&workers, &busy(permille, start), at(start, t))
                .of(&workers)
                .is_some()
        };
        assert!(!step(hot, 0));
        assert!(step(hot, 3));
        assert!(step(calm, 1));
        assert!(!step(calm, 10));
        // Busy again within the window: shed, and this release waits twice as long.
        assert!(!step(hot, 1));
        assert!(step(hot, 3));
        assert!(step(calm, 1));
        assert!(step(calm, 10));
        assert!(!step(calm, 10));
        // After a calm spell longer than the window, a release waits as at first.
        assert!(!step(calm, 70));
        assert!(!step(hot, 1));
        assert!(step(hot, 3));
        assert!(step(calm, 1));
        assert!(!step(calm, 10));
    }

    #[test]
    fn only_a_worker_shedding_for_other_work_has_less_room_for_single_worker_queries() {
        let workers = four();
        let start = Instant::now();
        let shed = |permille: &[(u32, u32)]| {
            let shedding = Shedding::default();
            let reports = busy_own(permille, start);
            shedding.shares(&workers, &reports, start);
            shedding.shares(&workers, &reports, at(start, 3000))
        };
        // Another program keeps w0 busy: both kinds of placement give it less.
        let outside = shed(&[(900, 200), (400, 380), (450, 430), (380, 360)]);
        assert_eq!(outside.of(&workers), Some(vec![0.5, 1.0, 1.0, 1.0]));
        assert_eq!(outside.uncounted(&workers), Some(vec![0.5, 1.0, 1.0, 1.0]));
        // Its own process keeps it as busy: the counts of running work hold that already.
        let own = shed(&[(900, 880), (400, 380), (450, 430), (380, 360)]);
        assert_eq!(own.of(&workers), Some(vec![0.5, 1.0, 1.0, 1.0]));
        assert_eq!(own.uncounted(&workers), None);
    }

    #[test]
    fn workers_that_report_nothing_take_their_full_share() {
        let shedding = Shedding::default();
        let workers = four();
        let start = Instant::now();
        let mut reports = busy(&[950, 300, 300], start);
        for s in [0, 5, 10] {
            assert_eq!(
                shedding
                    .shares(&workers, &reports, at(start, s * 1000))
                    .of(&workers),
                (s >= 3).then_some(vec![0.5, 1.0, 1.0, 1.0])
            );
        }
        // One report alone has no median to lead.
        reports.remove("w1");
        reports.remove("w2");
        let shedding = Shedding::default();
        for s in [0, 5, 10] {
            let shares = shedding.shares(&workers, &reports, at(start, s * 1000));
            assert_eq!(shares.of(&workers), None);
        }
    }
}
