//! Running a query's work so that what it allocates counts toward the query, on whichever thread
//! runs it, and so that it stops once the server cancels the query.

use std::any::Any;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::Result;
use datafusion::common::runtime::JoinSetTracer;
use datafusion::execution::{RecordBatchStream, SendableRecordBatchStream, TaskContext};
use datafusion::physical_plan::{ExecutionPlan, execute_stream, execute_stream_partitioned};
use futures::future::BoxFuture;
use futures::{Stream, StreamExt};
use lakeserve_memory::{
    CancelWatch, QueryMemory, Tracked, current, hand_to_caller, in_scope, run_blocking, works_for,
};

use super::cancelled;

/// What the query of `ctx` holds, if its task context counts it: see
/// [`query_task_context`](super::query_task_context).
pub fn query_memory(ctx: &TaskContext) -> Option<Arc<QueryMemory>> {
    ctx.session_config().get_extension::<QueryMemory>()
}

/// Executes `plan` in `ctx` as [`execute_stream`] does, as the work of `ctx`'s query: what its
/// operators allocate, and what they spawn, counts toward the query.
pub fn execute_query(
    plan: Arc<dyn ExecutionPlan>,
    ctx: Arc<TaskContext>,
) -> Result<SendableRecordBatchStream> {
    let Some(memory) = query_memory(&ctx) else {
        return execute_stream(plan, ctx);
    };
    let stream = in_scope(&memory, || execute_stream(plan, ctx))?;
    Ok(Box::pin(QueryStream::new(stream, memory)))
}

/// Executes each partition of `plan` in `ctx` as [`execute_stream_partitioned`] does, as the work
/// of `ctx`'s query: see [`execute_query`].
pub fn execute_query_partitioned(
    plan: Arc<dyn ExecutionPlan>,
    ctx: Arc<TaskContext>,
) -> Result<Vec<SendableRecordBatchStream>> {
    let Some(memory) = query_memory(&ctx) else {
        return execute_stream_partitioned(plan, ctx);
    };
    let streams = in_scope(&memory, || execute_stream_partitioned(plan, ctx))?;
    Ok(streams
        .into_iter()
        .map(|stream| {
            Box::pin(QueryStream::new(stream, Arc::clone(&memory))) as SendableRecordBatchStream
        })
        .collect())
}

/// A stream of a query's batches, polled as the query's work, that fails once the server cancels
/// the query and drops what it streams from, which stops the operators and tasks behind it.
///
/// The cancellation wakes the task that waits on the stream: an operator refused memory for it
/// may take that as its cue to spill, and go on spilling its input without returning a batch.
///
/// Whatever error the query fails with once cancelled, such as a scan's whose read the cancellation
/// stopped, the stream returns the cancellation, out of memory, so that the query may run again.
pub struct QueryStream {
    schema: SchemaRef,
    inner: Option<Tracked<SendableRecordBatchStream>>,
    memory: CancelWatch,
}

impl QueryStream {
    pub fn new(stream: SendableRecordBatchStream, memory: Arc<QueryMemory>) -> Self {
        Self {
            schema: stream.schema(),
            memory: memory.watch(),
            inner: Some(Tracked::new(stream, memory)),
        }
    }
}

impl Stream for QueryStream {
    type Item = Result<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = &mut *self;
        let Some(inner) = this.inner.as_mut() else {
            return Poll::Ready(None);
        };
        if let Err(e) = this.memory.check(cx) {
            this.inner = None;
            return Poll::Ready(Some(Err(cancelled(e))));
        }
        let next = inner.poll_next_unpin(cx);
        match &next {
            Poll::Ready(Some(Err(_))) => {
                if let Err(e) = this.memory.query().check() {
                    this.inner = None;
                    return Poll::Ready(Some(Err(cancelled(e))));
                }
            }
            // A batch returned to work outside the query: that work asks whose it is, with
            // `handed`, to free it in the query's scope.
            Poll::Ready(Some(Ok(_))) if !works_for(this.memory.query()) => {
                hand_to_caller(this.memory.query())
            }
            _ => {}
        }
        next
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.inner.as_ref().map_or((0, Some(0)), Stream::size_hint)
    }
}

impl RecordBatchStream for QueryStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

/// Has what DataFusion spawns for a query work for that query, as its spawner did, then traces it
/// as `inner` does.
pub struct MemoryJoinSetTracer {
    inner: &'static dyn JoinSetTracer,
}

impl MemoryJoinSetTracer {
    pub const fn new(inner: &'static dyn JoinSetTracer) -> Self {
        Self { inner }
    }
}

impl JoinSetTracer for MemoryJoinSetTracer {
    fn trace_future(
        &self,
        future: BoxFuture<'static, Box<dyn Any + Send>>,
    ) -> BoxFuture<'static, Box<dyn Any + Send>> {
        let future = self.inner.trace_future(future);
        match current() {
            Some(query) => Box::pin(Tracked::gated(future, query)),
            None => future,
        }
    }

    fn trace_block(
        &self,
        f: Box<dyn FnOnce() -> Box<dyn Any + Send> + Send>,
    ) -> Box<dyn FnOnce() -> Box<dyn Any + Send> + Send> {
        let f = self.inner.trace_block(f);
        match current() {
            Some(query) => Box::new(move || run_blocking(&query, f)),
            None => f,
        }
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::arrow::datatypes::Schema;
    use datafusion::common::DataFusionError;
    use datafusion::physical_plan::stream::RecordBatchStreamAdapter;

    use super::*;

    #[tokio::test]
    async fn a_cancelled_query_s_stream_fails_and_stops_what_it_streams_from() {
        let memory = QueryMemory::new();
        let schema = Arc::new(Schema::empty());
        let batches = futures::stream::repeat_with({
            let schema = Arc::clone(&schema);
            move || Ok(RecordBatch::new_empty(Arc::clone(&schema)))
        });
        let inner: SendableRecordBatchStream =
            Box::pin(RecordBatchStreamAdapter::new(schema, batches));
        let mut stream = QueryStream::new(inner, Arc::clone(&memory));
        stream.next().await.unwrap().unwrap();
        memory.cancel();
        let error = stream.next().await.unwrap().unwrap_err();
        assert!(
            matches!(error, DataFusionError::ResourcesExhausted(_)),
            "{error}"
        );
        assert!(stream.next().await.is_none());
    }

    /// The operators behind a stream may work on for long without returning a batch.
    #[tokio::test(start_paused = true)]
    async fn a_cancelled_query_s_stream_fails_while_it_waits_for_a_batch() {
        let memory = QueryMemory::new();
        let (running, stopped) = tokio::sync::oneshot::channel::<()>();
        let batches = futures::stream::once(async move {
            let _running = running;
            std::future::pending().await
        });
        let inner = RecordBatchStreamAdapter::new(Arc::new(Schema::empty()), batches);
        let mut stream = QueryStream::new(Box::pin(inner), Arc::clone(&memory));
        let next = tokio::spawn(async move { stream.next().await });
        // The task runs until it waits, as the paused clock moves only then.
        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        assert!(!next.is_finished());
        memory.cancel();
        let next = tokio::time::timeout(std::time::Duration::from_secs(60), next).await;
        let error = next.unwrap().unwrap().unwrap().unwrap_err();
        assert!(
            matches!(error, DataFusionError::ResourcesExhausted(_)),
            "{error}"
        );
        // What it streamed from is gone.
        assert!(stopped.await.is_err());
    }
}
