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

#[derive(Debug, Default)]
pub(crate) struct TaskTimes {
    workers: Mutex<HashMap<String, Worker>>,
}

#[derive(Debug, Default)]
struct Worker {
    finished: VecDeque<Finished>,
    running: usize,
}

#[derive(Debug, Clone, Copy)]
struct Finished {
    at: Instant,
    took: f64,
    expected: Option<f64>,
}

/// What a worker's latest tasks show of its load.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct Recent {
    /// The seconds each of its latest small tasks finished later than estimated on an idle
    /// worker, none if earlier.
    pub(crate) delays: Vec<f64>,
    /// The tasks it ran at once, on average.
    pub(crate) jobs: f64,
    /// The tasks it runs now.
    pub(crate) running: f64,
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
}

impl TaskTimer {
    /// Records that the task finished now, having been estimated to take `expected` seconds on an
    /// idle worker, if it was.
    pub(crate) fn finish(self, expected: Option<f64>) {
        self.times.record(&self.worker, self.started, expected);
    }
}

impl Drop for TaskTimer {
    fn drop(&mut self) {
        let mut workers = self.times.workers();
        if let Some(worker) = workers.get_mut(&self.worker) {
            worker.running = worker.running.saturating_sub(1);
        }
    }
}

impl TaskTimes {
    fn workers(&self) -> MutexGuard<'_, HashMap<String, Worker>> {
        self.workers.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Counts a task as running on `worker` from now until the returned timer finishes or drops.
    pub(crate) fn start(self: &Arc<Self>, worker: &str) -> TaskTimer {
        self.workers()
            .entry(worker.to_string())
            .or_default()
            .running += 1;
        TaskTimer {
            times: Arc::clone(self),
            worker: worker.to_string(),
            started: Instant::now(),
        }
    }

    /// Records that a task on `worker` that started at `started` finished now, having been
    /// estimated to take `expected` seconds on an idle worker, if it was.
    fn record(&self, worker: &str, started: Instant, expected: Option<f64>) {
        let at = Instant::now();
        let took = at.saturating_duration_since(started).as_secs_f64();
        let expected = expected.filter(|expected| expected.is_finite() && *expected > 0.0);
        let mut workers = self.workers();
        let tasks = &mut workers.entry(worker.to_string()).or_default().finished;
        if tasks.len() == KEPT {
            tasks.pop_front();
        }
        tasks.push_back(Finished { at, took, expected });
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
        let mut delays: Vec<f64> = recent
            .filter_map(|task| Some((task.took - task.expected?).max(0.0)))
            .collect();
        if delays.len() > DELAYS {
            delays.drain(..delays.len() - DELAYS);
        }
        Recent {
            delays,
            jobs: busy / window,
            running: *running as f64,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
        assert!((recent.delays[0] - 1.5).abs() < 1e-9);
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
            });
        let recent = times.recent_at("a", start + Duration::from_secs(10));
        assert!((recent.jobs - 3.0 / 5.0).abs() < 1e-9, "{recent:?}");
    }

    #[test]
    fn a_task_counts_as_running_until_it_finishes_or_drops() {
        let times = Arc::new(TaskTimes::default());
        let first = times.start("a");
        let second = times.start("a");
        assert_eq!(times.recent("a").running, 2.0);
        first.finish(Some(10.0));
        let recent = times.recent("a");
        assert_eq!(recent.running, 1.0);
        assert_eq!(recent.delays, [0.0], "finished early, not delayed");
        drop(second);
        let recent = times.recent("a");
        assert_eq!(recent.running, 0.0);
        assert_eq!(recent.delays.len(), 1, "a dropped task records no time");
    }

    #[test]
    fn waits_grow_with_the_tasks_running_now_over_those_on_average() {
        let recent = |jobs: f64, running: f64| Recent {
            delays: vec![],
            jobs,
            running,
        };
        assert_eq!(recent(1.0, 1.0).wait_scale(), 1.0);
        assert_eq!(recent(1.0, 3.0).wait_scale(), 2.0);
        assert_eq!(recent(3.0, 0.0).wait_scale(), 0.25);
        assert_eq!(recent(0.0, 0.0).wait_scale(), 1.0);
    }
}
