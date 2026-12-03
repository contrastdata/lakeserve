//! EXPLAIN ANALYZE of a query whose stages run on workers.
//!
//! The query runs as it would without EXPLAIN ANALYZE: the coordinator places its stages as it
//! places any query's and runs the rest of the plan itself. Only the measuring differs. A query
//! placed for EXPLAIN ANALYZE asks each worker that runs a stage of it to send what the stage's
//! operators measured once the stage ends, as a task's own stage or as the writer of an
//! exchange, whether it ran to its end or was stopped. The coordinator keeps what the query's
//! stages send until the query ends, then shows each stage as the worker ran it.
//!
//! As in Trino's EXPLAIN ANALYZE, the measured run is the query's only run, and the workers'
//! metrics come back to the coordinator: what the output shows is where the query's work went. A
//! scan that ran on the workers shows on the workers, and the coordinator's operators read only
//! what the workers sent them.

use std::collections::HashMap;
use std::fmt::Write;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use datafusion::common::Result;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::display::DisplayableExecutionPlan;
use lakeserve_mesh::proto::StageMetrics;
use lakeserve_mesh::{Frame, FrameKind, Mux};
use tokio::sync::Notify;

use crate::gather::GatherExec;

/// How long after a query ends the coordinator waits for what its stages measured: a stage the
/// end stopped still reports.
const LATE_METRICS: Duration = Duration::from_secs(5);

/// Sends what the operators of `plan`, a stage of query `query_id` that produces `exchange` (0
/// for a task's own stage), measured to the coordinator over `mux`.
pub(crate) async fn report_metrics(
    mux: &Mux,
    plan: &Arc<dyn ExecutionPlan>,
    query_id: &str,
    attempt: u32,
    exchange: u32,
    complete: bool,
) {
    let report = StageMetrics {
        query_id: query_id.to_string(),
        attempt,
        exchange,
        complete,
        plan: DisplayableExecutionPlan::with_metrics(plan.as_ref())
            .indent(true)
            .to_string(),
    };
    if let Err(e) = mux
        .send(Frame::control(FrameKind::StageMetrics, &report))
        .await
    {
        log::debug!("cannot report what a stage of query {query_id} measured: {e}");
    }
}

/// What the coordinator keeps of what the stages of queries that run for EXPLAIN ANALYZE
/// measured, by query id, until each query is shown.
#[derive(Debug, Default)]
pub(crate) struct StageMetricsReports {
    queries: Mutex<HashMap<String, Vec<Reported>>>,
    arrived: Notify,
}

/// What a worker reported of a stage it ran.
#[derive(Debug, Clone)]
pub(crate) struct Reported {
    pub(crate) worker: String,
    pub(crate) report: StageMetrics,
}

impl StageMetricsReports {
    /// Keeps what the stages of `query` report from now on.
    pub(crate) fn expect(&self, query: &str) {
        if let Ok(mut queries) = self.queries.lock() {
            queries.entry(query.to_string()).or_default();
        }
    }

    /// Drops what the stages of `query` reported, and what they report later, as once its job
    /// failed or was cancelled before it was shown.
    pub(crate) fn forget(&self, query: &str) {
        if let Ok(mut queries) = self.queries.lock() {
            queries.remove(query);
        }
    }

    /// Takes a report that `worker` sent; one of a query that is not expected is dropped, as
    /// one that arrives after its query was shown.
    pub(crate) fn receive(&self, worker: &str, report: StageMetrics) {
        let Ok(mut queries) = self.queries.lock() else {
            return;
        };
        let Some(reports) = queries.get_mut(&report.query_id) else {
            log::debug!(
                "ignoring what a stage of query {} measured after it was shown",
                report.query_id
            );
            return;
        };
        reports.push(Reported {
            worker: worker.to_string(),
            report,
        });
        drop(queries);
        self.arrived.notify_waiters();
    }

    /// What the stages of `query` reported, once `expected` of them did or `timeout` passed;
    /// later reports of the query are dropped.
    pub(crate) async fn take(
        &self,
        query: &str,
        expected: usize,
        timeout: Duration,
    ) -> Vec<Reported> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let arrived = self.arrived.notified();
            tokio::pin!(arrived);
            arrived.as_mut().enable();
            let received = self
                .queries
                .lock()
                .map_or(0, |queries| queries.get(query).map_or(0, Vec::len));
            if received >= expected || tokio::time::timeout_at(deadline, arrived).await.is_err() {
                break;
            }
        }
        self.queries
            .lock()
            .ok()
            .and_then(|mut queries| queries.remove(query))
            .unwrap_or_default()
    }
}

/// The ids of the queries whose stages `plan` placed on workers, each with how many stage runs
/// report what they measured: each task's own stage and each exchange it writes, but none of a
/// gather that was told that it does not run, which started no task.
pub(crate) fn placed_queries(plan: &Arc<dyn ExecutionPlan>) -> Vec<(String, usize)> {
    let mut queries = Vec::<(String, usize)>::new();
    let _ = plan.apply(|node| {
        if let Some(gather) = node.downcast_ref::<GatherExec>() {
            let id = gather.query().id.to_string();
            let stages = if gather.told_not_run() {
                0
            } else {
                gather
                    .tasks()
                    .iter()
                    .map(|task| 1 + task.producers.len())
                    .sum::<usize>()
            };
            match queries.iter_mut().find(|(query, _)| *query == id) {
                Some((_, expected)) => *expected += stages,
                None => queries.push((id, stages)),
            }
        }
        Ok(TreeNodeRecursion::Continue)
    });
    queries
}

/// Waits for what the stages that `plan` placed on workers measured and shows each stage as its
/// worker ran it; `None` if `plan` placed no stage.
pub(crate) async fn placed_stages(
    reports: &StageMetricsReports,
    plan: &Arc<dyn ExecutionPlan>,
) -> Result<Option<String>> {
    let queries = placed_queries(plan);
    if queries.is_empty() {
        return Ok(None);
    }
    let mut text = String::new();
    for (query, expected) in queries {
        let mut reported = reports.take(&query, expected, LATE_METRICS).await;
        reported.sort_by(|a, b| {
            let key = |r: &Reported| (r.report.exchange, r.worker.clone(), r.report.attempt);
            key(a).cmp(&key(b))
        });
        if !text.is_empty() {
            text.push('\n');
        }
        if expected == 0 && reported.is_empty() {
            let _ = writeln!(text, "Stages of query {query} on workers: none ran");
            continue;
        }
        let _ = writeln!(text, "Stages of query {query} on workers:");
        for Reported { worker, report } in &reported {
            let what = match report.exchange {
                0 => format!("Task on worker {worker}"),
                exchange => format!("Exchange {exchange} written by worker {worker}"),
            };
            let attempt = match report.attempt {
                0 => String::new(),
                attempt => format!(", attempt {}", attempt + 1),
            };
            let stopped = if report.complete {
                ""
            } else {
                ", stopped before its end"
            };
            let _ = writeln!(text, "{what}{attempt}{stopped}:");
            text.push_str(&report.plan);
        }
        if reported.len() < expected {
            let _ = writeln!(
                text,
                "{} of {expected} stage runs sent no metrics within {}s of the query's end",
                expected - reported.len(),
                LATE_METRICS.as_secs(),
            );
        }
    }
    Ok(Some(text))
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use super::*;

    fn report(query: &str, exchange: u32) -> StageMetrics {
        StageMetrics {
            query_id: query.to_string(),
            attempt: 0,
            exchange,
            complete: true,
            plan: "DataSourceExec, metrics=[output_rows=8]\n".to_string(),
        }
    }

    #[tokio::test]
    async fn reports_of_a_query_are_kept_until_it_is_shown() {
        let reports = Arc::new(StageMetricsReports::default());
        reports.receive("a", report("q", 0));
        reports.expect("q");
        let waiting = {
            let reports = Arc::clone(&reports);
            tokio::spawn(async move { reports.take("q", 2, Duration::from_secs(10)).await })
        };
        reports.receive("a", report("q", 0));
        reports.receive("b", report("other", 0));
        reports.receive("b", report("q", 3));
        let taken = waiting.await.unwrap();
        let workers = taken.iter().map(|r| r.worker.as_str()).collect::<Vec<_>>();
        assert_eq!(workers, ["a", "b"]);
        // Shown, the query keeps no later report.
        reports.receive("a", report("q", 0));
        assert!(reports.queries.lock().unwrap().is_empty());
    }

    #[test]
    fn a_forgotten_query_keeps_nothing() {
        let reports = StageMetricsReports::default();
        reports.expect("q");
        reports.receive("a", report("q", 0));
        reports.forget("q");
        reports.receive("a", report("q", 0));
        assert!(reports.queries.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_query_is_shown_with_what_arrived_by_the_deadline() {
        let reports = StageMetricsReports::default();
        reports.expect("q");
        reports.receive("a", report("q", 0));
        let taken = reports.take("q", 2, Duration::from_millis(10)).await;
        assert_eq!(taken.len(), 1);
    }
}
