//! Validating the history by the time queries take, in the manner of SQL Server's cardinality
//! estimation feedback: a query plans with the history only while that is not slower than
//! planning it with less of it.
//!
//! The rows the history corrects make planning choose by sizes it could only guess before, but
//! what a plan costs also depends on what no size tells: which of its scans the dynamic filters
//! of its joins prune by their files' statistics, for one. So a query, by the fingerprint of its
//! optimized logical plan, runs with the history, and once it has been timed with it, once each
//! with less: without the joins the history observed in the join reorder (if the reorder plans
//! with them), and without the history at all. Its first run, which no run of its own verified
//! anything for, plans without the joins observed: those of other queries' plans. It keeps what
//! ran fastest, preferring more of the history unless less was faster by [`MARGIN`], and times
//! the others again in turn every [`RECHECK_EVERY`] runs, as the data and the history change.
//! Each way is a whole plan from one consistent model: no way is pieced together from the others.
//!
//! A run only ever takes longer than its plan needs: when it reads what a cache does not hold yet,
//! as a plan that runs on another worker of a cluster does on its first run, or when it meets
//! other work. So a way is judged by the lesser of its last two runs: a way that one slowed run
//! set aside is taken again once it is timed again, and that run does not linger in its time.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Instant;

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::Result;
use datafusion::physical_plan::{RecordBatchStream, SendableRecordBatchStream};
use futures::Stream;

use crate::history::CardinalityHistory;
use crate::session::width::WidthRun;

tokio::task_local! {
    static WITHOUT_HISTORY: bool;
    static WITHOUT_OBSERVED_JOINS: bool;
}

/// `planning` run with the history out of sight of the statistics and the join reorder.
pub async fn without_history<F: Future>(planning: F) -> F::Output {
    WITHOUT_HISTORY.scope(true, planning).await
}

/// `planning` run with the joins the history observed out of sight of the join reorder, which
/// plans with the rows of relations alone, as the statistics give them.
pub async fn without_observed_joins<F: Future>(planning: F) -> F::Output {
    WITHOUT_OBSERVED_JOINS.scope(true, planning).await
}

/// How much of the history the work in progress sees: a query's plan mode, which follows the query
/// from its planning to the decisions that its runner makes by the same estimates (which parts to
/// evaluate first, which joins to prune scans with, where its stages go), wherever they run. A
/// query planned without the history is run without it too: what is timed for the mode is a plan
/// of one model throughout.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct HistoryScope {
    without_history: bool,
    without_observed_joins: bool,
}

impl HistoryScope {
    /// The scope of the work in progress.
    pub fn current() -> Self {
        Self {
            without_history: WITHOUT_HISTORY.try_with(|hidden| *hidden).unwrap_or(false),
            without_observed_joins: WITHOUT_OBSERVED_JOINS
                .try_with(|hidden| *hidden)
                .unwrap_or(false),
        }
    }

    /// The scope of a query planned in `mode`.
    pub fn of(mode: PlanMode) -> Self {
        Self {
            without_history: mode == PlanMode::WithoutHistory,
            without_observed_joins: mode == PlanMode::WithoutObservedJoins,
        }
    }

    /// `work` run in this scope, as on another task or runtime than the one it was taken on.
    pub async fn run<F: Future>(self, work: F) -> F::Output {
        WITHOUT_HISTORY
            .scope(
                self.without_history,
                WITHOUT_OBSERVED_JOINS.scope(self.without_observed_joins, work),
            )
            .await
    }
}

/// Whether the planning in progress does without the history.
pub fn history_hidden() -> bool {
    WITHOUT_HISTORY.try_with(|hidden| *hidden).unwrap_or(false)
}

/// Whether the planning in progress does without the joins the history observed in the join
/// reorder, as it does without the history.
pub fn observed_joins_hidden() -> bool {
    history_hidden()
        || WITHOUT_OBSERVED_JOINS
            .try_with(|hidden| *hidden)
            .unwrap_or(false)
}

/// How a query plans, from the most of the history to none of it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PlanMode {
    WithHistory,
    WithoutObservedJoins,
    WithoutHistory,
}

impl PlanMode {
    fn index(self) -> usize {
        match self {
            PlanMode::WithHistory => 0,
            PlanMode::WithoutObservedJoins => 1,
            PlanMode::WithoutHistory => 2,
        }
    }
}

/// How much faster planning with less of the history must have run for a query to take it.
pub(crate) const MARGIN: f64 = 0.05;
/// After how many runs a query times a way it does not take again.
pub(crate) const RECHECK_EVERY: u32 = 32;
/// The most queries the verdicts hold; the least recently run go first.
const MAX_QUERIES: usize = 4096;

/// What the runs of one way of planning a query took.
#[derive(Debug, Default, Clone, Copy)]
struct Runs {
    count: u32,
    /// The seconds of the last run.
    last: f64,
    /// The lesser of the seconds of the last two runs, which follows the recent runs and not
    /// what slowed one of them.
    seconds: f64,
    /// The fingerprint of the physical plan of the last run.
    plan: Option<u64>,
}

impl Runs {
    fn add(&mut self, seconds: f64, plan: u64) {
        self.seconds = if self.count == 0 {
            seconds
        } else {
            seconds.min(self.last)
        };
        self.last = seconds;
        self.count += 1;
        self.plan = Some(plan);
    }
}

#[derive(Debug, Default)]
struct Verdict {
    /// The runs of the query so far; the first, with cold caches, is not timed.
    seen: u32,
    /// The runs of each way, by [`PlanMode::index`].
    runs: [Runs; 3],
    /// Runs since a way not taken was last timed.
    since_recheck: u32,
    /// How many times a way not taken was timed again, to take turns.
    rechecks: u32,
    last_used: u64,
}

impl Verdict {
    fn runs(&self, mode: PlanMode) -> &Runs {
        &self.runs[mode.index()]
    }

    /// The way of planning the runs so far favor: each way in turn until it has been timed,
    /// then the fastest, keeping more of the history unless less ran faster by [`MARGIN`].
    fn favored(&self, modes: &[PlanMode]) -> PlanMode {
        if let Some(untimed) = modes.iter().find(|mode| self.runs(**mode).count == 0) {
            return *untimed;
        }
        let mut best = modes[0];
        for &mode in &modes[1..] {
            let (kept, other) = (self.runs(best), self.runs(mode));
            if other.plan != kept.plan && other.seconds < kept.seconds * (1.0 - MARGIN) {
                best = mode;
            }
        }
        best
    }

    /// Whether every way has been timed, to more than one plan.
    fn decided(&self, modes: &[PlanMode]) -> bool {
        modes.iter().all(|mode| self.runs(*mode).count > 0)
            && modes
                .iter()
                .any(|mode| self.runs(*mode).plan != self.runs(modes[0]).plan)
    }

    /// The way the next run plans: the favored one, or every [`RECHECK_EVERY`] runs another, in
    /// turn.
    fn mode(&self, modes: &[PlanMode]) -> PlanMode {
        let favored = self.favored(modes);
        if self.decided(modes) && self.since_recheck >= RECHECK_EVERY {
            let others = modes
                .iter()
                .copied()
                .filter(|mode| *mode != favored)
                .collect::<Vec<_>>();
            others[self.rechecks as usize % others.len()]
        } else {
            favored
        }
    }
}

/// The verdicts of the queries a server ran.
#[derive(Debug)]
pub struct Verdicts {
    /// The ways queries may plan, from the most of the history to none of it.
    modes: Vec<PlanMode>,
    queries: Mutex<(HashMap<u64, Verdict>, u64)>,
}

impl Default for Verdicts {
    fn default() -> Self {
        Self::new(false)
    }
}

impl Verdicts {
    /// The verdicts of queries planned with and without the history, and also without the joins
    /// it observed if `observed_joins`, when the join reorder plans with them.
    pub fn new(observed_joins: bool) -> Self {
        let modes = if observed_joins {
            vec![
                PlanMode::WithHistory,
                PlanMode::WithoutObservedJoins,
                PlanMode::WithoutHistory,
            ]
        } else {
            vec![PlanMode::WithHistory, PlanMode::WithoutHistory]
        };
        Self {
            modes,
            queries: Mutex::default(),
        }
    }

    /// How the query of fingerprint `query` plans next.
    pub fn mode(&self, query: u64) -> PlanMode {
        let Ok(queries) = self.queries.lock() else {
            return PlanMode::WithHistory;
        };
        queries
            .0
            .get(&query)
            .map_or_else(|| self.first(), |verdict| verdict.mode(&self.modes))
    }

    /// How a query plans the first time: without the joins the history observed, which only
    /// other queries' plans did, if the join reorder plans with them.
    fn first(&self) -> PlanMode {
        if self.modes.contains(&PlanMode::WithoutObservedJoins) {
            PlanMode::WithoutObservedJoins
        } else {
            PlanMode::WithHistory
        }
    }

    /// That a run of `query` planned by `mode` to the physical plan of fingerprint `plan` took
    /// `seconds`.
    pub fn record(&self, query: u64, mode: PlanMode, plan: u64, seconds: f64) {
        let Ok(mut queries) = self.queries.lock() else {
            return;
        };
        let (map, clock) = &mut *queries;
        *clock += 1;
        let now = *clock;
        if map.len() >= MAX_QUERIES
            && !map.contains_key(&query)
            && let Some(oldest) = map.iter().min_by_key(|(_, v)| v.last_used).map(|(k, _)| *k)
        {
            map.remove(&oldest);
        }
        let verdict = map.entry(query).or_default();
        verdict.last_used = now;
        verdict.seen += 1;
        if verdict.seen == 1 || !self.modes.contains(&mode) {
            return;
        }
        let favored = verdict.favored(&self.modes);
        let decided = verdict.decided(&self.modes);
        verdict.runs[mode.index()].add(seconds, plan);
        if decided && mode != favored {
            verdict.rechecks += 1;
        }
        verdict.since_recheck = if verdict.decided(&self.modes) && mode == favored {
            verdict.since_recheck + 1
        } else {
            0
        };
    }

    /// The number of queries the verdicts hold.
    pub fn len(&self) -> usize {
        self.queries.lock().map_or(0, |queries| queries.0.len())
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// A run to time: of the query `query`, planned by `mode`, to the plan `plan`.
#[derive(Debug, Clone)]
pub struct Validation {
    pub history: Arc<CardinalityHistory>,
    pub query: u64,
    pub mode: PlanMode,
    pub plan: u64,
}

/// A run whose time tells how the next ones of its query are planned.
#[derive(Debug, Clone)]
pub enum TimedRun {
    /// With how much of the history.
    History(Validation),
    /// In how many partitions, for a query that plans the same however much of the history it sees.
    Width(WidthRun),
}

impl TimedRun {
    /// That the run failed, before or while it returned rows.
    pub fn failed(&self) {
        if let Self::Width(run) = self {
            run.failed();
        }
    }

    /// That the run, which started to return rows `start`, returned them all.
    fn ended(&self, start: Instant) {
        match self {
            Self::History(run) => run.history.verdicts().record(
                run.query,
                run.mode,
                run.plan,
                start.elapsed().as_secs_f64(),
            ),
            Self::Width(run) => run.ended(),
        }
    }
}

/// `stream`, which records in `run` how long it took to end, once it ends without error.
pub fn timed(stream: SendableRecordBatchStream, run: TimedRun) -> SendableRecordBatchStream {
    Box::pin(TimedStream {
        inner: stream,
        run: Some(run),
        start: Instant::now(),
    })
}

struct TimedStream {
    inner: SendableRecordBatchStream,
    run: Option<TimedRun>,
    start: Instant,
}

impl Stream for TimedStream {
    type Item = Result<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let poll = self.inner.as_mut().poll_next(cx);
        match &poll {
            Poll::Ready(None) => {
                if let Some(run) = self.run.take() {
                    run.ended(self.start);
                }
            }
            Poll::Ready(Some(Err(_))) => {
                if let Some(run) = self.run.take() {
                    run.failed();
                }
            }
            _ => {}
        }
        poll
    }
}

impl RecordBatchStream for TimedStream {
    fn schema(&self) -> SchemaRef {
        self.inner.schema()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A run of `query`: the plan and seconds of each way, by [`PlanMode::index`].
    fn run(verdicts: &Verdicts, query: u64, plans: [u64; 3], seconds: [f64; 3]) -> PlanMode {
        let mode = verdicts.mode(query);
        verdicts.record(query, mode, plans[mode.index()], seconds[mode.index()]);
        mode
    }

    #[test]
    fn a_query_keeps_what_ran_faster() {
        let verdicts = Verdicts::default();
        // The first run is not timed; then once with the history, once without.
        let modes: Vec<_> = (0..4)
            .map(|_| run(&verdicts, 1, [10, 0, 20], [0.2, 0.0, 0.1]))
            .collect();
        assert_eq!(
            modes,
            [
                PlanMode::WithHistory,
                PlanMode::WithHistory,
                PlanMode::WithoutHistory,
                PlanMode::WithoutHistory
            ]
        );
        // The history's plan was faster for another query: it keeps it.
        let modes: Vec<_> = (0..4)
            .map(|_| run(&verdicts, 2, [10, 0, 20], [0.1, 0.0, 0.3]))
            .collect();
        assert_eq!(modes[3], PlanMode::WithHistory);
    }

    #[test]
    fn a_query_whose_plans_are_the_same_keeps_the_history() {
        let verdicts = Verdicts::default();
        let modes: Vec<_> = (0..5)
            .map(|_| run(&verdicts, 1, [10, 0, 10], [0.2, 0.0, 0.1]))
            .collect();
        assert_eq!(modes[3..], [PlanMode::WithHistory, PlanMode::WithHistory]);
    }

    #[test]
    fn the_way_not_taken_is_timed_again() {
        let verdicts = Verdicts::default();
        let modes: Vec<_> = (0..(5 + RECHECK_EVERY as usize))
            .map(|_| run(&verdicts, 1, [10, 0, 20], [0.1, 0.0, 0.3]))
            .collect();
        assert!(modes[3..].contains(&PlanMode::WithoutHistory));
        assert_eq!(modes.last(), Some(&PlanMode::WithHistory));
    }

    #[test]
    fn a_query_keeps_the_history_without_the_joins_it_observed_where_that_is_fastest() {
        let verdicts = Verdicts::new(true);
        // Untimed and without the joins observed of other queries, then each way once: with
        // the history, without its joins, without it.
        let modes: Vec<_> = (0..5)
            .map(|_| run(&verdicts, 1, [10, 20, 30], [0.3, 0.1, 0.2]))
            .collect();
        assert_eq!(
            modes,
            [
                PlanMode::WithoutObservedJoins,
                PlanMode::WithHistory,
                PlanMode::WithoutObservedJoins,
                PlanMode::WithoutHistory,
                PlanMode::WithoutObservedJoins
            ]
        );
        // Where the joins it observed change nothing, it keeps them.
        let modes: Vec<_> = (0..5)
            .map(|_| run(&verdicts, 2, [10, 10, 30], [0.2, 0.1, 0.3]))
            .collect();
        assert_eq!(modes[4], PlanMode::WithHistory);
    }

    #[test]
    fn the_ways_not_taken_are_timed_again_in_turn() {
        let verdicts = Verdicts::new(true);
        let modes: Vec<_> = (0..(4 + 2 * (RECHECK_EVERY as usize + 1)))
            .map(|_| run(&verdicts, 1, [10, 20, 30], [0.1, 0.2, 0.3]))
            .collect();
        let rechecked = &modes[4..];
        assert!(rechecked.contains(&PlanMode::WithoutObservedJoins));
        assert!(rechecked.contains(&PlanMode::WithoutHistory));
    }

    /// Runs of `query` whose plans are `plans` and whose seconds `seconds` gives for each way
    /// and how many times it ran before; the ways they ran.
    fn runs(
        verdicts: &Verdicts,
        query: u64,
        count: usize,
        plans: [u64; 3],
        seconds: impl Fn(PlanMode, usize) -> f64,
    ) -> Vec<PlanMode> {
        let mut ran = [0; 3];
        (0..count)
            .map(|_| {
                let mode = verdicts.mode(query);
                let i = mode.index();
                verdicts.record(query, mode, plans[i], seconds(mode, ran[i]));
                ran[i] += 1;
                mode
            })
            .collect()
    }

    #[test]
    fn a_way_is_judged_by_the_lesser_of_its_last_two_runs() {
        let mut runs = Runs::default();
        runs.add(0.5, 1);
        assert_eq!(runs.seconds, 0.5);
        runs.add(0.1, 1);
        assert_eq!(runs.seconds, 0.1);
        runs.add(0.3, 1);
        assert_eq!(runs.seconds, 0.1);
        runs.add(0.3, 1);
        assert_eq!(runs.seconds, 0.3);
    }

    #[test]
    fn a_way_that_one_cold_run_set_aside_is_taken_once_timed_again() {
        // With the history the plan is fastest, but its first timed run read what the cache of
        // the worker it ran on did not hold yet: four times its time. A mean of the cold run
        // and a warm one would still lose to the plan without the history.
        let seconds = |mode: PlanMode, ran: usize| match mode {
            PlanMode::WithHistory if ran == 0 => 0.42,
            PlanMode::WithHistory => 0.105,
            PlanMode::WithoutObservedJoins => 0.126,
            PlanMode::WithoutHistory => 0.119,
        };
        let verdicts = Verdicts::new(true);
        let recheck = 3 + RECHECK_EVERY as usize;
        let modes = runs(&verdicts, 1, recheck + 33, [10, 20, 30], seconds);
        assert_eq!(modes[4], PlanMode::WithoutHistory);
        assert_eq!(modes[recheck], PlanMode::WithHistory);
        assert!(
            modes[recheck..recheck + 33]
                .iter()
                .all(|mode| *mode == PlanMode::WithHistory)
        );
    }

    #[test]
    fn a_way_that_won_on_its_rivals_cold_run_loses_once_the_rival_is_timed_again() {
        // The plan without the history won against a cold run of the history's plan.
        let seconds = |mode: PlanMode, ran: usize| match mode {
            PlanMode::WithHistory if ran == 1 => 0.9,
            PlanMode::WithHistory => 0.1,
            _ => 0.3,
        };
        let verdicts = Verdicts::default();
        let recheck = 2 + RECHECK_EVERY as usize;
        let modes = runs(&verdicts, 1, recheck + 8, [10, 0, 20], seconds);
        assert_eq!(modes[3], PlanMode::WithoutHistory);
        assert!(
            modes[recheck..]
                .iter()
                .all(|mode| *mode == PlanMode::WithHistory)
        );
    }

    #[tokio::test]
    async fn planning_without_the_history_hides_it_only_inside() {
        assert!(!history_hidden());
        assert!(without_history(async { history_hidden() }).await);
        assert!(!history_hidden());
        assert!(without_history(async { observed_joins_hidden() }).await);
        assert!(
            without_observed_joins(async { observed_joins_hidden() && !history_hidden() }).await
        );
        assert!(!observed_joins_hidden());
    }
}
