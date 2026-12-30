use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::{RecordBatchStream, SendableRecordBatchStream};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::{SessionConfig, SessionContext};
use futures::{Stream, StreamExt};
use lakeserve_common_datafusion::history::HistoryScope;
use lakeserve_common_datafusion::session::job::{
    Analyzed, JobAnalysis, JobRunner, Replan, WrittenFile,
};
use lakeserve_common_datafusion::session::topology::{Classification, Topology};
use tokio::runtime::Handle;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use crate::error::SessionResult;

/// Creates the job runner a new session executes its plans with.
pub trait SessionJobRunnerFactory: Send + Sync {
    fn create(&self, session_id: String) -> SessionResult<Box<dyn JobRunner>>;
}

/// Creates the job runners of `inner`, whose plans run on `runtime`: what their operators do and
/// spawn runs there, apart from the runtime that serves clients, so that a query that keeps its
/// threads busy delays neither connections nor the timers that end statements.
pub struct RuntimeJobRunnerFactory {
    inner: Box<dyn SessionJobRunnerFactory>,
    runtime: Handle,
}

impl RuntimeJobRunnerFactory {
    pub fn new(inner: Box<dyn SessionJobRunnerFactory>, runtime: Handle) -> Self {
        Self { inner, runtime }
    }
}

impl SessionJobRunnerFactory for RuntimeJobRunnerFactory {
    fn create(&self, session_id: String) -> SessionResult<Box<dyn JobRunner>> {
        Ok(Box::new(RuntimeJobRunner {
            inner: Arc::from(self.inner.create(session_id)?),
            runtime: self.runtime.clone(),
        }))
    }
}

/// A job runner that starts each job of `inner` on `runtime`, and polls its rows there.
struct RuntimeJobRunner {
    inner: Arc<dyn JobRunner>,
    runtime: Handle,
}

impl RuntimeJobRunner {
    /// `run` run to its end on the runtime; dropped there if the caller stops waiting.
    async fn on_runtime<T: Send + 'static>(
        &self,
        run: impl Future<Output = Result<T>> + Send + 'static,
    ) -> Result<T> {
        // The work sees as much of the history as the query was planned with (see
        // `HistoryScope`), on whichever runtime it runs.
        let scope = HistoryScope::current();
        let mut task = AbortOnDrop(self.runtime.spawn(scope.run(run)));
        (&mut task.0)
            .await
            .map_err(|e| DataFusionError::ExecutionJoin(Box::new(e)))?
    }

    /// `stream`, polled by a task on the runtime until it ends or is dropped.
    fn polled_on_runtime(&self, stream: SendableRecordBatchStream) -> SendableRecordBatchStream {
        let schema = stream.schema();
        let (sender, receiver) = mpsc::channel(1);
        let task = self.runtime.spawn(async move {
            let mut stream = stream;
            loop {
                tokio::select! {
                    () = sender.closed() => break,
                    batch = stream.next() => {
                        // The end is sent as well, so that the reader does not wait for the plan
                        // to be freed, which takes longer the more partitions it ran in.
                        let last = !matches!(batch, Some(Ok(_)));
                        if sender.send(batch).await.is_err() || last {
                            break;
                        }
                    }
                }
            }
        });
        Box::pin(PolledStream {
            schema,
            receiver,
            task: Some(task),
        })
    }
}

#[async_trait::async_trait]
impl JobRunner for RuntimeJobRunner {
    async fn execute(
        &self,
        ctx: &SessionContext,
        plan: Arc<dyn ExecutionPlan>,
    ) -> Result<SendableRecordBatchStream> {
        let (inner, ctx) = (Arc::clone(&self.inner), ctx.clone());
        let stream = self
            .on_runtime(async move { inner.execute(&ctx, plan).await })
            .await?;
        Ok(self.polled_on_runtime(stream))
    }

    async fn execute_analyzed(
        &self,
        ctx: &SessionContext,
        plan: Arc<dyn ExecutionPlan>,
        analysis: Arc<JobAnalysis>,
    ) -> Result<SendableRecordBatchStream> {
        let (inner, ctx) = (Arc::clone(&self.inner), ctx.clone());
        let stream = self
            .on_runtime(async move { inner.execute_analyzed(&ctx, plan, analysis).await })
            .await?;
        Ok(self.polled_on_runtime(stream))
    }

    async fn execute_replannable(
        &self,
        ctx: &SessionContext,
        plan: Arc<dyn ExecutionPlan>,
        replan: Replan,
    ) -> Result<SendableRecordBatchStream> {
        let (inner, ctx) = (Arc::clone(&self.inner), ctx.clone());
        let stream = self
            .on_runtime(async move { inner.execute_replannable(&ctx, plan, replan).await })
            .await?;
        Ok(self.polled_on_runtime(stream))
    }

    fn explain(
        &self,
        ctx: &SessionContext,
        plan: Arc<dyn ExecutionPlan>,
    ) -> Result<Option<String>> {
        self.inner.explain(ctx, plan)
    }

    async fn analyze(
        &self,
        ctx: &SessionContext,
        plan: Arc<dyn ExecutionPlan>,
    ) -> Result<Analyzed> {
        let (inner, ctx) = (Arc::clone(&self.inner), ctx.clone());
        self.on_runtime(async move { inner.analyze(&ctx, plan).await })
            .await
    }

    async fn analyze_reusing(
        &self,
        ctx: &SessionContext,
        plan: Arc<dyn ExecutionPlan>,
        analysis: Arc<JobAnalysis>,
    ) -> Result<Analyzed> {
        let (inner, ctx) = (Arc::clone(&self.inner), ctx.clone());
        self.on_runtime(async move { inner.analyze_reusing(&ctx, plan, analysis).await })
            .await
    }

    fn can_place_buffered_write(&self, config: &SessionConfig, bytes: u64) -> bool {
        self.inner.can_place_buffered_write(config, bytes)
    }

    fn topology(&self) -> Arc<Topology> {
        self.inner.topology()
    }

    fn classify(
        &self,
        plan: &Arc<dyn ExecutionPlan>,
        config: &SessionConfig,
    ) -> Result<Classification> {
        self.inner.classify(plan, config)
    }

    async fn stop(&self) {
        self.inner.stop().await;
    }

    fn written(&self, files: Vec<WrittenFile>) {
        self.inner.written(files);
    }
}

/// Aborts its task when dropped.
struct AbortOnDrop<T>(JoinHandle<T>);

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// The rows a task on another runtime polls: the stream ends with an error if the task panics,
/// and dropping it aborts the task, which drops the plan's stream at its next yield.
struct PolledStream {
    schema: SchemaRef,
    /// What the task polls, with the `None` at the end of the stream.
    receiver: mpsc::Receiver<Option<Result<RecordBatch>>>,
    task: Option<JoinHandle<()>>,
}

impl Stream for PolledStream {
    type Item = Result<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.task.is_none() {
            return Poll::Ready(None);
        }
        match ready!(self.receiver.poll_recv(cx)) {
            Some(Some(batch)) => return Poll::Ready(Some(batch)),
            // The task only has the plan left to drop.
            Some(None) => {
                self.task = None;
                return Poll::Ready(None);
            }
            None => {}
        }
        // The channel closes without the end when the task fails or panics, which must not read as
        // the stream's end.
        let Some(task) = self.task.as_mut() else {
            return Poll::Ready(None);
        };
        let joined = ready!(Pin::new(task).poll(cx));
        self.task = None;
        Poll::Ready(
            joined
                .err()
                .map(|e| Err(DataFusionError::ExecutionJoin(Box::new(e)))),
        )
    }
}

impl RecordBatchStream for PolledStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

impl Drop for PolledStream {
    fn drop(&mut self) {
        if let Some(task) = &self.task {
            task.abort();
        }
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::arrow::array::{ArrayRef, Int32Array};

    use super::*;

    struct NoJobs;

    impl SessionJobRunnerFactory for NoJobs {
        fn create(&self, _session_id: String) -> SessionResult<Box<dyn JobRunner>> {
            let runner = lakeserve_execution::job_runner::LocalJobRunner::new(String::new());
            Ok(Box::new(runner))
        }
    }

    /// Dropped only once it is told to, as a plan of many partitions takes a while.
    struct Plan(std::sync::mpsc::Receiver<()>);

    impl Drop for Plan {
        fn drop(&mut self) {
            let _ = self.0.recv();
        }
    }

    /// Holds its plan until it is dropped, not until its end.
    struct Rows {
        batches: Vec<RecordBatch>,
        schema: SchemaRef,
        _plan: Plan,
    }

    impl Stream for Rows {
        type Item = Result<RecordBatch>;

        fn poll_next(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            Poll::Ready(self.batches.pop().map(Ok))
        }
    }

    impl RecordBatchStream for Rows {
        fn schema(&self) -> SchemaRef {
            Arc::clone(&self.schema)
        }
    }

    #[tokio::test]
    async fn a_stream_ends_before_its_plan_is_dropped() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .build()
            .unwrap();
        let runner = RuntimeJobRunner {
            inner: NoJobs.create(String::new()).unwrap().into(),
            runtime: runtime.handle().clone(),
        };
        let column: ArrayRef = Arc::new(Int32Array::from(vec![1]));
        let batch = RecordBatch::try_from_iter([("a", column)]).unwrap();
        let (drop_plan, dropped) = std::sync::mpsc::channel();
        let rows = Rows {
            schema: batch.schema(),
            batches: vec![batch],
            _plan: Plan(dropped),
        };
        let mut stream = runner.polled_on_runtime(Box::pin(rows));
        assert_eq!(stream.next().await.unwrap().unwrap().num_rows(), 1);
        assert!(stream.next().await.is_none());
        assert!(stream.next().await.is_none());
        drop_plan.send(()).unwrap();
        runtime.shutdown_background();
    }
}
