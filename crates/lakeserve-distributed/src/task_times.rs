//! How long the tasks that this coordinator ran on each worker took lately: the load that the
//! workers show to the work placed on them, measured rather than counted.
//!
//! Two things are read from it. The jobs a worker ran on average over the last seconds, by
//! Little's law: the time its tasks spent there, over the time. And how much later than on an idle
//! worker its small tasks finished: tasks whose time placement estimated (`expected`) record what
//! they took beyond it. Under load that delay is mostly a wait of its own, about as long for a task
//! of a millisecond as for one of tens, and it varies from task to task: a query whose tasks run on
//! several workers waits for the slowest of their delays.
//!
//! A task's estimate counts only what placement weighs, its reads and their decoding: a query run
//! whole on a worker also joins and aggregates, and may take far longer than estimated with
//! nothing beside it. What it took beyond its estimate is a wait only as far as other tasks ran
//! beside it: sharing a worker with tasks that ran there `c` at a time on average, as processor
//! sharing divides the worker between them, it waited at most `c / (c + 1)` of its time. So the
//! record integrates the tasks running on each worker over time, this coordinator's and, as the
//! workers report them, other coordinators', and caps each delay at that share: a task that ran
//! alone records none, however long it took. Load from outside the coordinators shows in the
//! workers' reports of their CPU, which placement weighs apart (`shedding`).
//!
//! Both describe the last seconds, and work placed by them alone would herd: every query in the
//! meantime sees the same least delayed worker and goes there (Mitzenmacher, "How useful is old
//! information?"). So the record also counts the tasks running on each worker now, which change
//! with every placement, and a worker's delays are taken to grow with them, as a queue's wait does
//! with the jobs ahead (as Finagle's peak-EWMA balancer weighs latency by requests outstanding).

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

/// How far back the record looks: long enough to smooth the jobs that come and go in a second,
/// short enough to follow a change of load within a few.
const WINDOW: Duration = Duration::from_secs(5);

/// The most tasks kept of each worker. Past it, the oldest are dropped, which shortens the window
/// on a worker that finishes many tasks a second.
const KEPT: usize = 4096;

/// The most delays weighed for each worker: the latest.
const DELAYS: usize = 64;

/// A moment with no tasks outstanding can be a gap between dispatches.
/// Count queries from placement through the end of the result stream, so
/// two concurrent placements cannot both claim an idle cluster. Parallel
/// tasks of one scan still count as one query.
#[derive(Debug, Default)]
pub(crate) struct QueryLoad {
    running: usize,
    overlapped: bool,
    drained: Option<Instant>,
}

impl QueryLoad {
    pub(crate) fn start(&mut self) {
        self.overlapped |= self.running != 0;
        self.running += 1;
    }

    pub(crate) fn finish(&mut self, now: Instant) {
        self.running -= 1;
        if self.running == 0 && std::mem::take(&mut self.overlapped) {
            self.drained = Some(now);
        }
    }

    /// Prediction precedes placement, which already counts the query itself.
    /// After a burst, let the same window as the workers' waits pass before
    /// spending spare cores on a single scan again.
    pub(crate) fn quiet(&self, counted: bool, now: Instant) -> bool {
        self.running <= usize::from(counted)
            && !self.overlapped
            && self
                .drained
                .is_none_or(|at| now.duration_since(at) >= WINDOW)
    }
}

#[derive(Debug, Default)]
pub(crate) struct TaskTimes {
    workers: Mutex<HashMap<String, Worker>>,
}

#[derive(Debug, Default)]
struct Worker {
    finished: VecDeque<Finished>,
    running: usize,
    /// The seconds of tasks run on the worker until `since`: the integral of `running` over time.
    task_seconds: f64,
    since: Option<Instant>,
}

impl Worker {
    /// Integrates the tasks running until `now`.
    fn advance(&mut self, now: Instant) {
        if let Some(since) = self.since {
            self.task_seconds +=
                self.running as f64 * now.saturating_duration_since(since).as_secs_f64();
        }
        self.since = Some(now);
    }
}

#[derive(Debug, Clone, Copy)]
struct Finished {
    at: Instant,
    took: f64,
    expected: Option<f64>,
    /// The seconds of other tasks that ran on the worker while it did.
    beside: f64,
}

impl Finished {
    /// How much later than estimated it finished, at most the share of its time that the tasks
    /// beside it could have taken; none if it was not estimated.
    fn delay(&self) -> Option<f64> {
        let late = (self.took - self.expected?).max(0.0);
        let shared = match self.took + self.beside {
            0.0 => 0.0,
            total => self.took * self.beside / total,
        };
        Some(late.min(shared))
    }
}

/// What a worker's latest tasks show of its load.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct Recent {
    /// The seconds each of its latest small tasks finished later than estimated on an idle
    /// worker, none if earlier, as far as the tasks beside it explain.
    pub(crate) delays: Vec<f64>,
    /// The tasks it ran at once, on average.
    pub(crate) jobs: f64,
    /// The tasks it runs now.
    pub(crate) running: f64,
    pub(crate) timings: Option<lakeserve_mesh::proto::ScanTimings>,
}

impl Recent {
    /// How much longer than lately a task placed now is expected to wait: as many times as the
    /// tasks it would run with, itself included, are than they were on average.
    pub(crate) fn wait_scale(&self) -> f64 {
        (self.running + 1.0) / (self.jobs + 1.0)
    }
}

/// A task running on a worker, counted there until it finishes or is dropped.
#[derive(Debug)]
pub(crate) struct TaskTimer {
    times: Arc<TaskTimes>,
    worker: String,
    started: Instant,
    /// The worker's task seconds when it started.
    task_seconds: f64,
    /// The tasks that other coordinators ran on the worker when it started.
    others: f64,
}

impl TaskTimer {
    /// The worker it runs on.
    pub(crate) fn worker(&self) -> &str {
        &self.worker
    }

    /// Records that the task finished now, having been estimated to take `expected` seconds on an
    /// idle worker, if it was, with other coordinators running `others` tasks on its worker.
    /// Returns whether the worker reported no other coordinators' work at
    /// either end of this task.
    pub(crate) fn finish(self, expected: Option<f64>, others: f64) -> bool {
        self.times.record(&self, expected, others);
        self.others == 0.0 && others == 0.0
    }
}

impl Drop for TaskTimer {
    fn drop(&mut self) {
        let now = Instant::now();
        let mut workers = self.times.workers();
        if let Some(worker) = workers.get_mut(&self.worker) {
            worker.advance(now);
            worker.running = worker.running.saturating_sub(1);
        }
    }
}

impl TaskTimes {
    fn workers(&self) -> MutexGuard<'_, HashMap<String, Worker>> {
        self.workers.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Counts a task as running on `worker` from now until the returned timer finishes or drops,
    /// with other coordinators running `others` tasks there now.
    pub(crate) fn start(self: &Arc<Self>, worker: &str, others: f64) -> TaskTimer {
        let started = Instant::now();
        let mut workers = self.workers();
        let entry = workers.entry(worker.to_string()).or_default();
        entry.advance(started);
        entry.running += 1;
        TaskTimer {
            times: Arc::clone(self),
            worker: worker.to_string(),
            started,
            task_seconds: entry.task_seconds,
            others,
        }
    }

    /// Records that the task of `timer` finished now, having been estimated to take `expected`
    /// seconds on an idle worker, if it was, with other coordinators running `others` tasks on
    /// its worker.
    fn record(&self, timer: &TaskTimer, expected: Option<f64>, others: f64) {
        let at = Instant::now();
        let took = at.saturating_duration_since(timer.started).as_secs_f64();
        let expected = expected.filter(|expected| expected.is_finite() && *expected > 0.0);
        let mut workers = self.workers();
        let worker = workers.entry(timer.worker.clone()).or_default();
        worker.advance(at);
        // The worker's task seconds over the task's time, less its own; other coordinators' tasks
        // as they ran at its start and end.
        let own = (worker.task_seconds - timer.task_seconds - took).max(0.0);
        let beside = own + (timer.others + others) / 2.0 * took;
        let tasks = &mut worker.finished;
        if tasks.len() == KEPT {
            tasks.pop_front();
        }
        tasks.push_back(Finished {
            at,
            took,
            expected,
            beside,
        });
    }

    /// What the latest tasks on `worker` show.
    pub(crate) fn recent(&self, worker: &str) -> Recent {
        self.recent_at(worker, Instant::now())
    }

    fn recent_at(&self, worker: &str, now: Instant) -> Recent {
        let workers = self.workers();
        let Some(Worker {
            finished: tasks,
            running,
            ..
        }) = workers.get(worker)
        else {
            return Recent::default();
        };
        let since = now.checked_sub(WINDOW);
        let window = WINDOW.as_secs_f64();
        let recent = tasks
            .iter()
            .filter(|task| since.is_none_or(|since| task.at >= since));
        // The time each task spent within the window.
        let busy: f64 = recent
            .clone()
            .map(|task| {
                let inside = now.saturating_duration_since(task.at).as_secs_f64();
                task.took.min(window - inside).max(0.0)
            })
            .sum();
        let mut delays: Vec<f64> = recent.filter_map(Finished::delay).collect();
        if delays.len() > DELAYS {
            delays.drain(..delays.len() - DELAYS);
        }
        Recent {
            delays,
            jobs: busy / window,
            running: *running as f64,
            timings: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_overlapping_queries_leave_a_busy_window() {
        let mut load = QueryLoad::default();
        let start = Instant::now();
        for _ in 0..3 {
            assert!(load.quiet(false, start));
            load.start();
            assert!(load.quiet(true, start));
            assert!(!load.quiet(false, start));
            load.finish(start);
        }

        load.start();
        load.start();
        assert!(!load.quiet(true, start));
        load.finish(start);
        // The long query still running overlapped the short one even if
        // the last task of the latter has fallen out of the window.
        let end = start + WINDOW;
        assert!(!load.quiet(true, end));
        load.finish(end);
        assert!(!load.quiet(false, end));
        load.start();
        assert!(!load.quiet(true, end));
        load.finish(end + WINDOW / 2);
        // A serial query in the gap doesn't restart the window.
        assert!(load.quiet(false, end + WINDOW));
    }

    #[test]
    fn another_coordinators_tasks_at_either_end_rule_out_a_sample() {
        let times = Arc::new(TaskTimes::default());
        assert!(times.start("a", 0.0).finish(None, 0.0));
        assert!(!times.start("a", 1.0).finish(None, 0.0));
        assert!(!times.start("a", 0.0).finish(None, 1.0));
    }

    #[test]
    fn a_worker_shows_the_jobs_it_ran_on_average_and_the_delays_of_its_small_tasks() {
        let times = TaskTimes::default();
        let start = Instant::now();
        let later = |seconds: f64| start + Duration::from_secs_f64(seconds);
        let finish = |worker: &str, from: f64, to: f64, expected: Option<f64>| {
            times
                .workers()
                .entry(worker.to_string())
                .or_default()
                .finished
                .push_back(Finished {
                    at: later(to),
                    took: to - from,
                    expected,
                    // Beside many tasks all along, which explain any delay.
                    beside: 100.0 * (to - from),
                });
        };
        // Two tasks of two seconds each within the last five: 0.8 jobs on average.
        finish("a", 6.0, 8.0, None);
        finish("a", 7.0, 9.0, Some(0.5));
        // One that took 0.1 s against 0.25 estimated was not delayed.
        finish("a", 9.0, 9.1, Some(0.25));
        // Long gone.
        finish("a", 0.0, 1.0, Some(0.1));
        let recent = times.recent_at("a", later(10.0));
        assert!(
            (recent.jobs - (2.0 + 2.0 + 0.1) / 5.0).abs() < 1e-9,
            "{recent:?}"
        );
        assert_eq!(recent.delays.len(), 2);
        assert!((recent.delays[0] - 1.5).abs() < 1e-9, "{recent:?}");
        assert_eq!(recent.delays[1], 0.0);
        assert_eq!(times.recent_at("b", later(10.0)), Recent::default());
    }

    #[test]
    fn only_the_part_of_a_task_within_the_window_counts() {
        let times = TaskTimes::default();
        let start = Instant::now();
        times
            .workers()
            .entry("a".into())
            .or_default()
            .finished
            .push_back(Finished {
                at: start + Duration::from_secs(8),
                took: 8.0,
                expected: None,
                beside: 0.0,
            });
        let recent = times.recent_at("a", start + Duration::from_secs(10));
        assert!((recent.jobs - 3.0 / 5.0).abs() < 1e-9, "{recent:?}");
    }

    #[test]
    fn a_task_counts_as_running_until_it_finishes_or_drops() {
        let times = Arc::new(TaskTimes::default());
        let first = times.start("a", 0.0);
        let second = times.start("a", 0.0);
        assert_eq!(times.recent("a").running, 2.0);
        first.finish(Some(10.0), 0.0);
        let recent = times.recent("a");
        assert_eq!(recent.running, 1.0);
        assert_eq!(recent.delays, [0.0], "finished early, not delayed");
        drop(second);
        let recent = times.recent("a");
        assert_eq!(recent.running, 0.0);
        assert_eq!(recent.delays.len(), 1, "a dropped task records no time");
    }

    #[test]
    fn a_task_waited_at_most_the_share_of_its_time_that_the_tasks_beside_it_took() {
        let delay = |beside: f64| {
            Finished {
                at: Instant::now(),
                took: 0.3,
                expected: Some(0.05),
                beside,
            }
            .delay()
            .unwrap_or(f64::NAN)
        };
        // Alone, it took longer than estimated for what the estimate leaves out, such as the joins
        // of a query run whole: it waited for nothing.
        assert_eq!(delay(0.0), 0.0);
        // Beside one task all along, it had half the worker: at most half its time was a wait.
        assert!((delay(0.3) - 0.15).abs() < 1e-9);
        // Beside ten, all of its lateness may be a wait.
        assert!((delay(3.0) - 0.25).abs() < 1e-9);
        let unestimated = Finished {
            at: Instant::now(),
            took: 0.3,
            expected: None,
            beside: 3.0,
        };
        assert_eq!(unestimated.delay(), None);
    }

    #[test]
    fn the_tasks_beside_a_task_are_those_that_ran_on_its_worker_meanwhile() {
        let times = Arc::new(TaskTimes::default());
        // The seconds beside the last task finished on `worker`, and its own.
        let last = |worker: &str| {
            times.workers()[worker]
                .finished
                .back()
                .map_or((f64::NAN, f64::NAN), |task| (task.beside, task.took))
        };
        times.start("a", 0.0).finish(Some(1.0), 0.0);
        assert!(last("a").0 < 1e-9, "{:?}", last("a"));
        let task = times.start("a", 0.0);
        let other = times.start("a", 0.0);
        let elsewhere = times.start("b", 0.0);
        std::thread::sleep(Duration::from_millis(20));
        task.finish(Some(1.0), 0.0);
        let (beside, took) = last("a");
        // The other task ran beside it from just after its start; the one on "b" did not.
        assert!(beside > 0.0, "{beside} beside in {took}");
        assert!(beside <= took + 1e-9, "{beside} beside in {took}");
        drop((other, elsewhere));
        // Other coordinators' tasks count as they ran at its start and end.
        times.start("c", 2.0).finish(Some(1.0), 4.0);
        let (beside, took) = last("c");
        assert!(
            (beside - 3.0 * took).abs() < 1e-9,
            "{beside} beside in {took}"
        );
    }

    #[test]
    fn waits_grow_with_the_tasks_running_now_over_those_on_average() {
        let recent = |jobs: f64, running: f64| Recent {
            delays: vec![],
            jobs,
            running,
            timings: None,
        };
        assert_eq!(recent(1.0, 1.0).wait_scale(), 1.0);
        assert_eq!(recent(1.0, 3.0).wait_scale(), 2.0);
        assert_eq!(recent(3.0, 0.0).wait_scale(), 0.25);
        assert_eq!(recent(0.0, 0.0).wait_scale(), 1.0);
    }
}
