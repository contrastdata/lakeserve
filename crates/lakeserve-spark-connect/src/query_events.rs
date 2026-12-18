//! What each query did, as it ends: a log line under the `lakeserve::query` target, and counters
//! for the metrics endpoint.
//!
//! A query that finished is logged at `debug`, so that serving thousands of queries a second does
//! not contend on the logger; one that failed or was cancelled, at `info`.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::Instant;

use lakeserve_common_datafusion::session::activity::RunningOperation;
use log::{debug, info};
use tokio_util::task::task_tracker::TaskTrackerToken;

/// A server's queries by how they ended, and the time they took in all.
#[derive(Debug, Default)]
pub struct QueryCounters {
    finished: AtomicU64,
    failed: AtomicU64,
    cancelled: AtomicU64,
    micros: AtomicU64,
}

/// A point-in-time copy of [`QueryCounters`].
#[derive(Debug, Clone, Copy)]
pub struct QueryCountersSnapshot {
    pub finished: u64,
    pub failed: u64,
    pub cancelled: u64,
    pub seconds: f64,
}

impl QueryCounters {
    pub fn snapshot(&self) -> QueryCountersSnapshot {
        QueryCountersSnapshot {
            finished: self.finished.load(Ordering::Relaxed),
            failed: self.failed.load(Ordering::Relaxed),
            cancelled: self.cancelled.load(Ordering::Relaxed),
            seconds: self.micros.load(Ordering::Relaxed) as f64 / 1e6,
        }
    }
}

/// One query's event, recorded as its responses are sent.
#[derive(Debug)]
pub(crate) struct QueryEvent {
    started: Instant,
    rows: AtomicU64,
    /// How the query ended; a query without one was cancelled.
    outcome: OnceLock<Outcome>,
}

#[derive(Debug)]
enum Outcome {
    Finished,
    Failed(String),
    Cancelled,
}

impl QueryEvent {
    fn new() -> Self {
        Self {
            started: Instant::now(),
            rows: AtomicU64::new(0),
            outcome: OnceLock::new(),
        }
    }

    pub(crate) fn add_rows(&self, rows: i64) {
        self.rows
            .fetch_add(u64::try_from(rows).unwrap_or(0), Ordering::Relaxed);
    }

    pub(crate) fn complete(&self) {
        let _ = self.outcome.set(Outcome::Finished);
    }

    pub(crate) fn fail(&self, error: &str) {
        let _ = self.outcome.set(Outcome::Failed(error.to_string()));
    }

    /// The query was interrupted.
    pub(crate) fn cancel(&self) {
        let _ = self.outcome.set(Outcome::Cancelled);
    }

    /// Logs the query, which `operation` and `session` identify, and counts it in `counters`.
    fn report(&self, operation: &str, session: &str, counters: &QueryCounters) {
        let elapsed = self.started.elapsed();
        counters
            .micros
            .fetch_add(elapsed.as_micros() as u64, Ordering::Relaxed);
        let millis = elapsed.as_secs_f64() * 1e3;
        let rows = self.rows.load(Ordering::Relaxed);
        match self.outcome.get() {
            Some(Outcome::Finished) => {
                counters.finished.fetch_add(1, Ordering::Relaxed);
                debug!(
                    target: "lakeserve::query",
                    "query {operation} (session {session}) finished in {millis:.1} ms: {rows} rows"
                );
            }
            Some(Outcome::Failed(error)) => {
                counters.failed.fetch_add(1, Ordering::Relaxed);
                info!(
                    target: "lakeserve::query",
                    "query {operation} (session {session}) failed after {millis:.1} ms: {error}"
                );
            }
            Some(Outcome::Cancelled) | None => {
                counters.cancelled.fetch_add(1, Ordering::Relaxed);
                info!(
                    target: "lakeserve::query",
                    "query {operation} (session {session}) cancelled after {millis:.1} ms, {rows} rows sent"
                );
            }
        }
    }
}

/// The execution of one request, shared by the task that runs it and every response stream
/// attached to it, reattached ones included. It holds what admitted the request and counts as a
/// running operation of its session, and reports its event once the last of them is done.
pub(crate) struct Execution {
    session_id: String,
    operation_id: String,
    counters: Arc<QueryCounters>,
    /// Started when the first response stream attaches.
    event: OnceLock<QueryEvent>,
    /// The place admission gave the request, which it holds until it ends or waits on work
    /// that holds a place of its own, as a buffered insert waits for its commit.
    admitted: Mutex<Option<Box<dyn Send + Sync>>>,
    /// Keeps the session from being closed as idle while the execution lasts.
    _operation: Option<RunningOperation>,
    /// Counts the execution among those a stopping server lets finish.
    _tracked: Option<TaskTrackerToken>,
}

impl Execution {
    pub(crate) fn new(
        session_id: String,
        operation_id: String,
        admitted: Box<dyn Send + Sync>,
        counters: Arc<QueryCounters>,
    ) -> Self {
        Self {
            session_id,
            operation_id,
            counters,
            event: OnceLock::new(),
            admitted: Mutex::new(Some(admitted)),
            _operation: None,
            _tracked: None,
        }
    }

    /// The execution, counted among those a stopping server lets finish while `token` lives.
    pub(crate) fn with_token(mut self, token: TaskTrackerToken) -> Self {
        self._tracked = Some(token);
        self
    }

    /// Gives back the place admission gave the request, while it waits for work that holds a
    /// place of its own.
    pub(crate) fn release_admission(&self) {
        let admitted = self
            .admitted
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        drop(admitted);
    }

    /// Resume work after yielding a place while waiting for input.
    pub(crate) fn resume_admission(&self, permit: Box<dyn Send + Sync>) {
        *self.admitted.lock().unwrap_or_else(PoisonError::into_inner) = Some(permit);
    }

    /// The execution, counted as `operation` of its session while it lasts.
    pub(crate) fn with_operation(mut self, operation: Option<RunningOperation>) -> Self {
        self._operation = operation;
        self
    }

    /// Starts the query's event, as its first response stream attaches.
    pub(crate) fn start(&self) {
        self.event.get_or_init(QueryEvent::new);
    }

    /// The event that response streams record into.
    pub(crate) fn event(&self) -> &QueryEvent {
        self.event.get_or_init(QueryEvent::new)
    }
}

impl Drop for Execution {
    fn drop(&mut self) {
        if let Some(event) = self.event.get() {
            event.report(&self.operation_id, &self.session_id, &self.counters);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn queries_are_counted_by_how_they_ended() {
        let counters = Arc::new(QueryCounters::default());
        let execution = || {
            Execution::new(
                String::new(),
                String::new(),
                Box::new(()),
                Arc::clone(&counters),
            )
        };
        let finished = execution();
        finished.event().add_rows(3);
        finished.event().complete();
        drop(finished);
        let failed = execution();
        failed.event().fail("boom");
        failed.event().complete();
        drop(failed);
        let cancelled = execution();
        cancelled.start();
        drop(cancelled);
        let interrupted = execution();
        interrupted.event().cancel();
        interrupted.event().complete();
        drop(interrupted);
        // An execution that never had a response stream is not counted.
        drop(execution());
        let counted = counters.snapshot();
        assert_eq!(
            (counted.finished, counted.failed, counted.cancelled),
            (1, 1, 2)
        );
    }
}
