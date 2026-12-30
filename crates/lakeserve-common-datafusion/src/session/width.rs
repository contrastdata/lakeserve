//! Choosing the partitions of a repeated reduction by the time its runs take, in the manner of
//! SQL Server's feedback on the degree of parallelism.
//!
//! On a machine of many cores the planner reads a large local reduction in fewer partitions than
//! there are cores, by a rule on its rows. What the rule weighs, the cost of an exchange between
//! many partitions against cores left idle, also depends on the machine and on what the query
//! does with its rows. So a query that runs again, while no other does, takes turns between the
//! partitions of the rule and one per core, twice each. It then keeps the rule's unless the
//! others were faster by [`MARGIN`], and times the way not taken again every [`RECHECK_EVERY`]
//! runs. The first run of a query, and those beside others, are planned by the rule.

use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Instant;

use crate::history::{MARGIN, RECHECK_EVERY};

/// How the planning in progress is to size reductions, and whether it had any to size.
#[derive(Debug)]
struct Sizing {
    full: bool,
    lowered: AtomicBool,
}

tokio::task_local! {
    static SIZING: Arc<Sizing>;
}

/// `planning` run with a partition per core for the reductions that the planner would read in
/// fewer, if `full`. Also returns whether it has such a reduction.
pub async fn sized<F: Future>(full: bool, planning: F) -> (F::Output, bool) {
    let sizing = Arc::new(Sizing {
        full,
        lowered: AtomicBool::new(false),
    });
    let planned = SIZING.scope(Arc::clone(&sizing), planning).await;
    (planned, sizing.lowered.load(Ordering::Relaxed))
}

/// Called by the planner where its rule lowers the partitions of a reduction: whether to.
pub fn lowers_partitions() -> bool {
    SIZING
        .try_with(|sizing| {
            sizing.lowered.store(true, Ordering::Relaxed);
            !sizing.full
        })
        .unwrap_or(true)
}

/// The runs of a query planned in one of the two ways.
#[derive(Debug, Clone, Copy)]
struct Runs {
    started: u32,
    /// The seconds of the last two runs, the last first. A run that has not ended is infinitely
    /// long: one that was given up says as much as that it took long.
    seconds: [f64; 2],
}

impl Default for Runs {
    fn default() -> Self {
        Self {
            started: 0,
            seconds: [f64::INFINITY; 2],
        }
    }
}

impl Runs {
    /// The lesser of the last two runs, which one slowed run does not change.
    fn time(&self) -> f64 {
        self.seconds[0].min(self.seconds[1])
    }
}

#[derive(Debug, Default)]
struct Trial {
    /// By the rule, and with a partition per core.
    runs: [Runs; 2],
    /// Runs since the way not taken was last timed.
    since_recheck: u32,
    /// Whether a run with a partition per core failed: it may have taken too much memory.
    failed: bool,
}

/// The runs that a way is timed for before one is taken.
const TIMED: u32 = 2;

impl Trial {
    fn full_is_faster(&self) -> bool {
        self.runs[1].time() < self.runs[0].time() * (1.0 - MARGIN)
    }

    fn full(&self) -> bool {
        let [lowered, full] = self.runs.map(|runs| runs.started);
        if self.failed {
            false
        } else if lowered < TIMED || full < TIMED {
            // In turns, so that what gets faster or slower from run to run favors neither.
            full < lowered
        } else {
            self.full_is_faster() != (self.since_recheck >= RECHECK_EVERY)
        }
    }
}

/// The partitions that a query is planned in, by the time its runs took.
#[derive(Debug, Default)]
pub struct WidthByTime(Mutex<Trial>);

impl WidthByTime {
    fn trial(&self) -> std::sync::MutexGuard<'_, Trial> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether the next run of the query, if no other query runs, has a partition per core where
    /// the rule would give it fewer.
    pub fn full(&self) -> bool {
        self.trial().full()
    }

    /// Plans the query by the rule again, as if it had not run.
    pub fn forget(&self) {
        *self.trial() = Trial::default();
    }

    /// A run of the query that starts now, planned with a partition per core if `full`.
    pub fn start(self: &Arc<Self>, full: bool) -> WidthRun {
        let mut trial = self.trial();
        let decided = trial.runs.iter().all(|runs| runs.started >= TIMED);
        trial.since_recheck = if decided && full == trial.full_is_faster() {
            trial.since_recheck.saturating_add(1)
        } else {
            0
        };
        let runs = &mut trial.runs[usize::from(full)];
        runs.started = runs.started.saturating_add(1);
        runs.seconds = [f64::INFINITY, runs.seconds[0]];
        WidthRun {
            query: Arc::clone(self),
            full,
            number: runs.started,
            start: Instant::now(),
        }
    }
}

/// A run of a query whose partitions are chosen by time.
#[derive(Debug, Clone)]
pub struct WidthRun {
    query: Arc<WidthByTime>,
    full: bool,
    /// Which of the runs planned this way it is.
    number: u32,
    start: Instant,
}

impl WidthRun {
    /// That the run returned all its rows.
    pub fn ended(&self) {
        self.took(self.start.elapsed().as_secs_f64());
    }

    fn took(&self, seconds: f64) {
        let mut trial = self.query.trial();
        let runs = &mut trial.runs[usize::from(self.full)];
        // Another run may have started since.
        if let Some(run) = (runs.started.checked_sub(self.number))
            .and_then(|later| runs.seconds.get_mut(later as usize))
        {
            *run = seconds;
        }
        log::debug!(
            "a reduction in {} partitions took {:.1} ms",
            if self.full { "all" } else { "fewer" },
            seconds * 1e3
        );
    }

    /// That the run failed.
    pub fn failed(&self) {
        self.query.trial().failed |= self.full;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `count` runs, which take `lowered` or `full` seconds: whether each had all partitions.
    fn runs(query: &Arc<WidthByTime>, count: usize, lowered: f64, full: f64) -> Vec<bool> {
        (0..count)
            .map(|_| {
                let all = query.full();
                query.start(all).took(if all { full } else { lowered });
                all
            })
            .collect()
    }

    #[test]
    fn a_query_takes_turns_and_keeps_the_faster_way() {
        let query = Arc::default();
        assert_eq!(
            runs(&query, 7, 0.2, 0.1),
            [false, true, false, true, true, true, true]
        );
        let query = Arc::default();
        assert_eq!(
            runs(&query, 6, 0.1, 0.2),
            [false, true, false, true, false, false]
        );
        // As fast is not enough for more of the machine.
        let query = Arc::default();
        assert!(!runs(&query, 6, 0.100, 0.097)[5]);
    }

    #[test]
    fn the_way_not_taken_is_timed_again() {
        let query = Arc::default();
        let first = runs(&query, 4 + 2 * (RECHECK_EVERY as usize + 1), 0.1, 0.2);
        assert_eq!(first[4..].iter().filter(|full| **full).count(), 2);
        // The query changed: the other way is taken once two of its runs were timed so.
        let later = runs(&query, 3 * (RECHECK_EVERY as usize + 1), 0.3, 0.1);
        assert!(
            later[2 * (RECHECK_EVERY as usize + 1)..]
                .iter()
                .filter(|full| **full)
                .count()
                > 30
        );
    }

    #[test]
    fn one_slow_run_decides_nothing() {
        let query: Arc<WidthByTime> = Arc::default();
        for seconds in [0.2, 0.9, 0.2, 0.1] {
            query.start(query.full()).took(seconds);
        }
        assert!(query.full());
    }

    #[test]
    fn a_failed_run_is_not_tried_again() {
        let query: Arc<WidthByTime> = Arc::default();
        query.start(false).took(0.2);
        assert!(query.full());
        query.start(true).failed();
        assert!(runs(&query, 100, 0.2, 0.1).iter().all(|full| !full));
    }

    #[test]
    fn a_run_that_was_given_up_counts_as_a_long_one() {
        let query: Arc<WidthByTime> = Arc::default();
        for _ in 0..2 {
            query.start(false).took(0.2);
            drop(query.start(true));
        }
        assert!(!query.full());
    }

    #[test]
    fn runs_at_the_same_time_are_told_apart() {
        let query: Arc<WidthByTime> = Arc::default();
        let (a, b) = (query.start(false), query.start(false));
        b.took(0.1);
        a.took(0.3);
        assert_eq!(query.trial().runs[0].seconds, [0.1, 0.3]);
        // Too late to count.
        let c = query.start(false);
        a.took(0.0);
        c.took(0.2);
        assert_eq!(query.trial().runs[0].seconds, [0.2, 0.1]);
    }

    #[tokio::test]
    async fn planning_says_whether_it_had_partitions_to_lower() {
        assert!(lowers_partitions());
        assert_eq!(
            sized(false, async { lowers_partitions() }).await,
            (true, true)
        );
        assert_eq!(
            sized(true, async { lowers_partitions() }).await,
            (false, true)
        );
        assert_eq!(sized(true, async { 1 }).await, (1, false));
    }
}
