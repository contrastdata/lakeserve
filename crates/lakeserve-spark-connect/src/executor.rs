use std::any::Any;
use std::borrow::Cow;
use std::collections::VecDeque;
use std::future::Future;
use std::io::Cursor;
use std::mem;
use std::ops::{Deref, DerefMut};
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::{
    DataType as ArrowDataType, FieldRef, Schema, SchemaRef, TimeUnit,
};
use datafusion::arrow::ipc::writer::StreamWriter;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::physical_plan::EmptyRecordBatchStream;
use fastrace::Span;
use fastrace::future::FutureExt;
use futures::stream::StreamExt;
use futures::{Stream, future, stream};
use lakeserve_common::spec;
use lakeserve_common_datafusion::array::record_batch::cast_record_batch_positionally;
use lakeserve_common_datafusion::observation::Observation;
use lakeserve_common_datafusion::scan::ScanBytes;
use lakeserve_common_datafusion::schema::{normalize_record_batch, record_batch_has_views};
use lakeserve_common_datafusion::session::user_defined_type::ClientUserDefinedTypes;
use lakeserve_memory::{QueryMemory, handed, in_scope};
use tokio::sync::oneshot::error::RecvError;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tonic::codegen::tokio_stream::wrappers::ReceiverStream;
use uuid::Uuid;

use crate::error::{SparkError, SparkResult};
use crate::proto::observed::observed_metrics;
use crate::query_events::Execution;
use crate::schema::to_spark_schema;
use crate::session::SparkSessionOptions;
use crate::spark::connect::execute_plan_response::metrics::{MetricObject, MetricValue};
use crate::spark::connect::execute_plan_response::{
    ArrowBatch, Metrics, ObservedMetrics, SqlCommandResult,
};
use crate::spark::connect::{CheckpointCommandResult, DataType};

#[derive(Clone, Debug)]
pub enum ExecutorBatch {
    Heartbeat,
    ArrowBatch(ArrowBatch),
    SqlCommandResult(Box<SqlCommandResult>),
    CheckpointCommandResult(Box<CheckpointCommandResult>),
    Schema(Box<DataType>),
    Metrics(Box<Metrics>),
    ObservedMetrics(Vec<ObservedMetrics>),
    Complete,
}

#[derive(Clone, Debug)]
pub struct ExecutorOutput {
    pub(crate) id: String,
    pub(crate) batch: ExecutorBatch,
}

impl ExecutorOutput {
    pub fn new(batch: ExecutorBatch) -> Self {
        Self {
            id: Uuid::new_v4().to_string(),
            batch,
        }
    }

    pub fn complete() -> Self {
        Self::new(ExecutorBatch::Complete)
    }
}

pub type ExecutorOutputStream = Pin<Box<dyn Stream<Item = SparkResult<ExecutorOutput>> + Send>>;

struct ExecutorBuffer {
    capacity: usize,
    inner: VecDeque<ExecutorOutput>,
}

// TODO: use "spark.connect.execute.reattachable.observerRetryBufferSize"
// TODO: limit the size based on serialized message size instead of element count
const EXECUTOR_BUFFER_CAPACITY: usize = 128;

impl ExecutorBuffer {
    fn new(capacity: usize) -> Self {
        Self {
            capacity,
            inner: VecDeque::with_capacity(capacity),
        }
    }

    fn add(&mut self, output: ExecutorOutput) {
        if self.capacity == 0 {
            return;
        }
        if self.inner.len() >= self.capacity {
            self.inner.pop_front();
        }
        self.inner.push_back(output);
    }

    fn remove_until(&mut self, id: &str) {
        let index = self.inner.iter().position(|x| x.id == id);
        if let Some(index) = index {
            self.inner.drain(0..=index);
        }
    }

    fn iter(&self) -> impl Iterator<Item = &ExecutorOutput> {
        self.inner.iter()
    }
}

pub(crate) struct ExecutorMetadata {
    pub(crate) operation_id: String,
    pub(crate) tags: Vec<String>,
    pub(crate) reattachable: bool,
    /// The request's execution, which reattached response streams continue.
    pub(crate) execution: Weak<Execution>,
}

pub(crate) struct Executor {
    pub(crate) metadata: ExecutorMetadata,
    /// Cancelled once an interrupt finds the execution unfinished, for whoever plans or pauses it
    /// at the time to stop.
    interrupted: CancellationToken,
    state: Mutex<ExecutorState>,
}

enum ExecutorState {
    /// Registered while its plan is resolved, before it has a stream to run.
    Planning,
    Idle,
    Pending {
        context: ExecutorTaskContext,
        span: Span,
    },
    Running {
        task: ExecutorTask,
        span: Span,
    },
    Completed {
        buffer: Arc<Mutex<ExecutorBuffer>>,
    },
    Pausing,
    Failed(SparkError),
    /// What it ran was dropped, and its responses end with Spark's `OPERATION_CANCELED`.
    Interrupted,
}

/// What the task of a running execution is asked to do.
enum ExecutorSignal {
    /// Stop and hand back what it runs, for a reattached response stream to run on.
    Pause,
    /// Drop what it runs.
    Interrupt,
}

struct ExecutorTask {
    notifier: oneshot::Sender<ExecutorSignal>,
    handle: JoinHandle<ExecutorTaskResult>,
    buffer: Arc<Mutex<ExecutorBuffer>>,
}

struct ExecutorTaskContext {
    stream: SendableRecordBatchStream,
    heartbeat_interval: Duration,
    /// How long an execution that can be reattached waits for its client after it went away.
    reattach_timeout: Duration,
    state: ExecutorTaskState,
    buffer: Arc<Mutex<ExecutorBuffer>>,
    /// Held while the task may still run, paused for a client to reattach included.
    _execution: Option<Arc<Execution>>,
    reports: Reports,
    /// The user-defined types that the session's client gave, which its result schema may keep.
    types: Arc<ClientUserDefinedTypes>,
}

/// What an execution reports of its run to the client when it ends.
#[derive(Default)]
pub(crate) struct Reports {
    /// The session's scan bytes when the query started, if the session counts them.
    pub(crate) scans: Option<ScanMeter>,
    /// The metrics that `DataFrame.observe` asked for.
    pub(crate) observed: Vec<Arc<Observation>>,
}

impl Reports {
    /// The reports of an execution that reads no more rows.
    async fn outputs(&self) -> SparkResult<Vec<ExecutorOutput>> {
        let mut outputs = vec![];
        let mut observed = vec![];
        for observation in &self.observed {
            if let Some(row) = observation.finish().await? {
                observed.push(observed_metrics(observation, &row)?);
            }
        }
        if !observed.is_empty() {
            outputs.push(ExecutorOutput::new(ExecutorBatch::ObservedMetrics(
                observed,
            )));
        }
        if let Some(scans) = &self.scans {
            let metrics = ExecutorBatch::Metrics(Box::new(scans.metrics()));
            outputs.push(ExecutorOutput::new(metrics));
        }
        Ok(outputs)
    }
}

/// The bytes a query's scans requested: what its session's [`ScanBytes`] counted while it ran.
/// The session's other operations at the same time are counted too.
pub(crate) struct ScanMeter {
    bytes: Arc<ScanBytes>,
    start: u64,
}

impl ScanMeter {
    pub(crate) fn start(bytes: Arc<ScanBytes>) -> Self {
        let start = bytes.total();
        Self { bytes, start }
    }

    /// The query's scan, as Spark Connect metrics: `bytes_scanned` of a `scan` object.
    fn metrics(&self) -> Metrics {
        let value =
            i64::try_from(self.bytes.total().saturating_sub(self.start)).unwrap_or(i64::MAX);
        let name = "bytes_scanned".to_string();
        let metric = MetricValue {
            name: name.clone(),
            value,
            metric_type: "sum".to_string(),
        };
        Metrics {
            metrics: vec![MetricObject {
                name: "scan".to_string(),
                plan_id: 0,
                parent: 0,
                execution_metrics: [(name, metric)].into_iter().collect(),
            }],
        }
    }
}

pub(crate) enum ExecutorMode {
    Query,
    Command {
        completion: CommandCompletionHandler,
    },
}

impl ExecutorMode {
    pub(crate) fn command() -> Self {
        Self::command_with_completion(|_, _| Ok(None))
    }

    pub(crate) fn command_with_completion(
        completion: impl FnOnce(SchemaRef, Vec<RecordBatch>) -> SparkResult<Option<ExecutorOutput>>
        + Send
        + 'static,
    ) -> Self {
        Self::Command {
            completion: Box::new(completion),
        }
    }
}

pub(crate) enum ExecutorTaskState {
    Query,
    Command {
        batches: Vec<RecordBatch>,
        completion: Option<CommandCompletionHandler>,
    },
    Completed,
}

enum ExecutorTaskItem {
    Batch(Option<QueryBatch>),
    Heartbeat,
}

/// A batch of results, and the query whose stream returned it, if it counts its memory.
struct QueryBatch {
    batch: RecordBatch,
    query: Option<Arc<QueryMemory>>,
}

impl QueryBatch {
    /// Frees the batch in its query's scope, as the query allocated it.
    fn free(self) {
        match self.query {
            Some(query) => in_scope(&query, || drop(self.batch)),
            None => drop(self.batch),
        }
    }
}

pub(crate) type CommandCompletionHandler =
    Box<dyn FnOnce(SchemaRef, Vec<RecordBatch>) -> SparkResult<Option<ExecutorOutput>> + Send>;

impl ExecutorTaskContext {
    fn new(
        metadata: &ExecutorMetadata,
        stream: SendableRecordBatchStream,
        options: &SparkSessionOptions,
        mode: ExecutorMode,
        reports: Reports,
        types: Arc<ClientUserDefinedTypes>,
    ) -> Self {
        let state = match mode {
            ExecutorMode::Query => ExecutorTaskState::Query,
            ExecutorMode::Command { completion } => ExecutorTaskState::Command {
                batches: vec![],
                completion: Some(completion),
            },
        };
        let buffer = if metadata.reattachable {
            ExecutorBuffer::new(EXECUTOR_BUFFER_CAPACITY)
        } else {
            ExecutorBuffer::new(0)
        };
        Self {
            stream,
            heartbeat_interval: options.execution_heartbeat_interval,
            reattach_timeout: options.reattach_timeout,
            state,
            buffer: Arc::new(Mutex::new(buffer)),
            _execution: metadata.execution.upgrade(),
            reports,
            types,
        }
    }

    async fn next(
        stream: &mut SendableRecordBatchStream,
        heartbeat_interval: Duration,
    ) -> SparkResult<ExecutorTaskItem> {
        let span = Span::enter_with_local_parent("ExecutorTaskContext::next");
        let next = std::future::poll_fn(|cx| {
            let (next, query) = handed(|| stream.poll_next_unpin(cx));
            next.map(|batch| batch.map(|batch| batch.map(|batch| QueryBatch { batch, query })))
        });
        tokio::select! {
            batch = next.in_span(span) => Ok(ExecutorTaskItem::Batch(batch.transpose()?)),
            _ = tokio::time::sleep(heartbeat_interval) => {
                Ok(ExecutorTaskItem::Heartbeat)
            }
        }
    }

    async fn send_output(
        buffer: &Arc<Mutex<ExecutorBuffer>>,
        tx: &mpsc::Sender<SparkResult<ExecutorOutput>>,
        output: ExecutorOutput,
    ) -> SparkResult<()> {
        {
            let mut buffer = buffer.lock()?;
            buffer.add(output.clone());
        }
        tx.send(Ok(output)).await?;
        Ok(())
    }
}

enum ExecutorTaskResult {
    Paused(ExecutorTaskContext),
    Failed(SparkError),
    Completed,
    Interrupted,
}

impl Executor {
    fn with_state(metadata: ExecutorMetadata, state: ExecutorState) -> Self {
        Self {
            metadata,
            interrupted: CancellationToken::new(),
            state: Mutex::new(state),
        }
    }

    #[cfg(test)]
    pub(crate) fn new(
        metadata: ExecutorMetadata,
        stream: SendableRecordBatchStream,
        options: &SparkSessionOptions,
        mode: ExecutorMode,
    ) -> Self {
        let context = ExecutorTaskContext::new(
            &metadata,
            stream,
            options,
            mode,
            Reports::default(),
            Arc::new(ClientUserDefinedTypes::new()),
        );
        let span = Span::enter_with_local_parent("Executor::new");
        Self::with_state(metadata, ExecutorState::Pending { context, span })
    }

    /// An executor registered before its plan is resolved, so that interrupts find it meanwhile:
    /// see [`Executor::unless_interrupted`] and [`Executor::planned`].
    pub(crate) fn planning(metadata: ExecutorMetadata) -> Self {
        Self::with_state(metadata, ExecutorState::Planning)
    }

    /// The result of `planning`, unless the execution is interrupted first.
    pub(crate) async fn unless_interrupted<T>(
        &self,
        planning: impl Future<Output = SparkResult<T>>,
    ) -> SparkResult<T> {
        tokio::select! {
            biased;
            () = self.interrupted.cancelled() => Err(SparkError::OperationCanceled),
            result = planning => result,
        }
    }

    /// Gives the executor its planned stream, to run once started, and what to report when it
    /// ends. Its result schema keeps the user-defined types in `types` only. Fails if it was interrupted meanwhile.
    pub(crate) fn planned(
        &self,
        stream: SendableRecordBatchStream,
        options: &SparkSessionOptions,
        mode: ExecutorMode,
        reports: Reports,
        types: Arc<ClientUserDefinedTypes>,
    ) -> SparkResult<()> {
        let context =
            ExecutorTaskContext::new(&self.metadata, stream, options, mode, reports, types);
        let mut state = self.state.lock()?;
        match state.deref() {
            ExecutorState::Planning => {
                let span = Span::enter_with_local_parent("Executor::planned");
                *state = ExecutorState::Pending { context, span };
                Ok(())
            }
            ExecutorState::Interrupted => Err(SparkError::OperationCanceled),
            _ => Err(SparkError::internal("the execution was planned already")),
        }
    }

    pub(crate) fn completed(metadata: ExecutorMetadata, outputs: Vec<ExecutorOutput>) -> Self {
        let mut buffer = ExecutorBuffer::new(outputs.len());
        for output in outputs {
            buffer.add(output);
        }
        let buffer = Arc::new(Mutex::new(buffer));
        Self::with_state(metadata, ExecutorState::Completed { buffer })
    }

    async fn run_internal(
        context: &mut ExecutorTaskContext,
        tx: &mpsc::Sender<SparkResult<ExecutorOutput>>,
        reattachable: bool,
    ) -> SparkResult<()> {
        let outputs = {
            let buffer = context.buffer.lock()?;
            buffer.iter().cloned().collect::<Vec<_>>()
        };
        for output in outputs {
            tx.send(Ok(output)).await?;
        }
        let mut last: Vec<ExecutorOutput> = match &mut context.state {
            ExecutorTaskState::Query => {
                let schema = to_spark_schema(context.stream.schema(), &context.types)?;
                ExecutorTaskContext::send_output(
                    &context.buffer,
                    tx,
                    ExecutorOutput::new(ExecutorBatch::Schema(Box::new(schema))),
                )
                .await?;

                let mut empty = true;
                loop {
                    match ExecutorTaskContext::next(&mut context.stream, context.heartbeat_interval)
                        .await?
                    {
                        ExecutorTaskItem::Batch(Some(batch)) => {
                            let encoded = to_arrow_batch(&batch.batch);
                            batch.free();
                            let batch = encoded?;
                            ExecutorTaskContext::send_output(
                                &context.buffer,
                                tx,
                                ExecutorOutput::new(ExecutorBatch::ArrowBatch(batch)),
                            )
                            .await?;
                            empty = false;
                        }
                        ExecutorTaskItem::Batch(None) => break,
                        ExecutorTaskItem::Heartbeat => {
                            ExecutorTaskContext::send_output(
                                &context.buffer,
                                tx,
                                ExecutorOutput::new(ExecutorBatch::Heartbeat),
                            )
                            .await?;
                        }
                    }
                }
                let mut last = vec![];
                if empty {
                    let batch = RecordBatch::new_empty(context.stream.schema());
                    let batch = to_arrow_batch(&batch)?;
                    last.push(ExecutorOutput::new(ExecutorBatch::ArrowBatch(batch)));
                }
                last
            }
            ExecutorTaskState::Command {
                batches,
                completion,
            } => {
                loop {
                    match ExecutorTaskContext::next(&mut context.stream, context.heartbeat_interval)
                        .await?
                    {
                        ExecutorTaskItem::Batch(Some(batch)) => {
                            batches.push(batch.batch);
                        }
                        ExecutorTaskItem::Batch(None) => break,
                        ExecutorTaskItem::Heartbeat => {
                            // A command runs on while its client is away: the task stops it if
                            // the client does not come back in time.
                            let _ = ExecutorTaskContext::send_output(
                                &context.buffer,
                                tx,
                                ExecutorOutput::new(ExecutorBatch::Heartbeat),
                            )
                            .await;
                        }
                    }
                }
                let schema = context.stream.schema();
                completion
                    .take()
                    .map(|completion| completion(schema, mem::take(batches)))
                    .transpose()?
                    .flatten()
                    .into_iter()
                    .collect()
            }
            ExecutorTaskState::Completed => return Ok(()),
        };
        // What the stream still holds, such as the rest of a query under a limit, ends with it.
        let schema = context.stream.schema();
        context.stream = Box::pin(EmptyRecordBatchStream::new(schema));
        last.extend(context.reports.outputs().await?);
        if reattachable {
            last.push(ExecutorOutput::complete());
        }
        // The stream must not be read again once it ended: a reattached response stream sends
        // the last responses from the buffer if this one fails to.
        {
            let mut buffer = context.buffer.lock()?;
            for output in &last {
                buffer.add(output.clone());
            }
        }
        context.state = ExecutorTaskState::Completed;
        for output in last {
            tx.send(Ok(output)).await?;
        }
        Ok(())
    }

    /// Runs the execution until it completes or fails, or its task is signalled.
    ///
    /// As in Spark Connect, the execution goes on without its client. A client that went away from
    /// an execution it cannot reattach to has left it: the execution stops at once. One that can
    /// come back has the execution's reattach timeout to do so (Spark's
    /// `spark.connect.execute.manager.detachedTimeout`). Meanwhile a command runs on, and a query
    /// stops once it has a response to send.
    async fn run(
        mut context: ExecutorTaskContext,
        mut listener: oneshot::Receiver<ExecutorSignal>,
        tx: mpsc::Sender<SparkResult<ExecutorOutput>>,
        reattachable: bool,
        interrupted: Arc<AtomicBool>,
    ) -> ExecutorTaskResult {
        let timeout = context.reattach_timeout;
        let abandoned = async {
            tx.closed().await;
            if reattachable {
                tokio::time::sleep(timeout).await;
            }
        };
        tokio::pin!(abandoned);
        // A panic fails the query: the stream must not end as if it had completed.
        let run = futures::FutureExt::catch_unwind(AssertUnwindSafe(Executor::run_internal(
            &mut context,
            &tx,
            reattachable,
        )));
        let out = tokio::select! {
            biased;
            x = run => x.unwrap_or_else(|panic| Err(panic_error(panic.as_ref()))),
            signal = &mut listener => return Self::signalled(signal, context, &interrupted),
            () = &mut abandoned => return Self::abandoned(),
        };
        match out {
            Ok(()) => ExecutorTaskResult::Completed,
            // The client went away with responses to send. Its execution holds memory and places
            // that others need: one that can be reattached waits for the client to come back.
            Err(SparkError::SendError(_)) if reattachable => tokio::select! {
                signal = &mut listener => Self::signalled(signal, context, &interrupted),
                () = &mut abandoned => Self::abandoned(),
            },
            Err(SparkError::SendError(_)) => Self::abandoned(),
            Err(e) => {
                let _ = tx.send(Err(e)).await;
                // TODO: track the original error in the task result
                ExecutorTaskResult::Failed(SparkError::internal(
                    "task failed while executing the plan",
                ))
            }
        }
    }

    /// What the task does once signalled. An executor dropped while it runs, as when its session
    /// is closed, interrupts it.
    fn signalled(
        signal: Result<ExecutorSignal, RecvError>,
        context: ExecutorTaskContext,
        interrupted: &AtomicBool,
    ) -> ExecutorTaskResult {
        match signal {
            Ok(ExecutorSignal::Pause) => ExecutorTaskResult::Paused(context),
            Ok(ExecutorSignal::Interrupt) | Err(_) => {
                // What the plan holds goes before its response stream ends.
                drop(context);
                interrupted.store(true, Ordering::Release);
                ExecutorTaskResult::Interrupted
            }
        }
    }

    fn abandoned() -> ExecutorTaskResult {
        ExecutorTaskResult::Failed(SparkError::invalid(
            "[INVALID_HANDLE.OPERATION_ABANDONED] The operation was considered abandoned because \
             of inactivity and removed.",
        ))
    }

    pub(crate) fn start(&self) -> SparkResult<ExecutorOutputStream> {
        let mut state = self.state.lock()?;
        let (context, span) = match mem::replace(state.deref_mut(), ExecutorState::Idle) {
            ExecutorState::Pending { context, span } => (context, span),
            ExecutorState::Completed { buffer } => {
                let outputs = buffer.lock()?.iter().cloned().collect::<Vec<_>>();
                *state = ExecutorState::Completed { buffer };
                return Ok(Box::pin(stream::iter(outputs.into_iter().map(Ok))));
            }
            ExecutorState::Failed(e) => {
                *state = ExecutorState::Failed(SparkError::internal(
                    "task failed due to a previous error",
                ));
                return Err(e);
            }
            ExecutorState::Interrupted => {
                *state = ExecutorState::Interrupted;
                return Err(SparkError::OperationCanceled);
            }
            x @ ExecutorState::Idle => {
                *state = x;
                return Err(SparkError::internal("task context not found for operation"));
            }
            x @ ExecutorState::Planning => {
                *state = x;
                return Err(SparkError::internal("task is being planned"));
            }
            x @ ExecutorState::Running { .. } => {
                *state = x;
                return Err(SparkError::internal("task is already running"));
            }
            x @ ExecutorState::Pausing => {
                *state = x;
                if self.interrupted.is_cancelled() {
                    return Err(SparkError::OperationCanceled);
                }
                return Err(SparkError::internal("task is being paused"));
            }
        };
        let (tx, rx) = mpsc::channel(1);
        let (notifier, listener) = oneshot::channel();
        let buffer = Arc::clone(&context.buffer);
        let reattachable = self.metadata.reattachable;
        let interrupted = Arc::new(AtomicBool::new(false));
        let handle = {
            let span = { Span::enter_with_parent("Executor::run", &span) };
            let interrupted = Arc::clone(&interrupted);
            tokio::spawn(async move {
                Executor::run(context, listener, tx, reattachable, interrupted)
                    .in_span(span)
                    .await
            })
        };
        *state = ExecutorState::Running {
            task: ExecutorTask {
                notifier,
                handle,
                buffer,
            },
            span,
        };
        // The responses of an interrupted execution end with the interruption, as in Spark.
        let canceled = stream::once(async move {
            interrupted
                .load(Ordering::Acquire)
                .then_some(Err(SparkError::OperationCanceled))
        })
        .filter_map(future::ready);
        Ok(Box::pin(ReceiverStream::new(rx).chain(canceled)))
    }

    pub(crate) async fn pause_if_running(&self) -> SparkResult<()> {
        let (task, span) = {
            let mut state = self.state.lock()?;
            match mem::replace(state.deref_mut(), ExecutorState::Idle) {
                ExecutorState::Running { task, span } => {
                    *state = ExecutorState::Pausing;
                    (task, span)
                }
                x => {
                    *state = x;
                    return Ok(());
                }
            }
        };
        let _ = task.notifier.send(ExecutorSignal::Pause);
        let state = match task.handle.await? {
            // Interrupted while it was being paused.
            ExecutorTaskResult::Paused(_) if self.interrupted.is_cancelled() => {
                ExecutorState::Interrupted
            }
            ExecutorTaskResult::Paused(context) => ExecutorState::Pending { context, span },
            ExecutorTaskResult::Completed => ExecutorState::Completed {
                buffer: task.buffer,
            },
            ExecutorTaskResult::Failed(e) => ExecutorState::Failed(e),
            ExecutorTaskResult::Interrupted => ExecutorState::Interrupted,
        };
        *(self.state.lock()?) = state;
        Ok(())
    }

    /// Interrupts the execution, as Spark's `ExecuteHolder.interrupt` does: what it runs is
    /// dropped, and its response stream ends with `OPERATION_CANCELED`, as does any reattach. Once
    /// this returns, the plan is gone, or about to be dropped by whoever plans or pauses the
    /// execution at the time. Returns whether the execution was interrupted now: not if it had
    /// ended or been interrupted before.
    pub(crate) async fn interrupt(&self) -> SparkResult<bool> {
        let (task, context) = {
            let mut state = self.state.lock()?;
            let (task, context) = match mem::replace(state.deref_mut(), ExecutorState::Interrupted)
            {
                ExecutorState::Running { task, span: _ } => {
                    *state = ExecutorState::Pausing;
                    (Some(task), None)
                }
                ExecutorState::Pending { context, span: _ } => (None, Some(context)),
                ExecutorState::Planning => (None, None),
                ExecutorState::Pausing => {
                    *state = ExecutorState::Pausing;
                    (None, None)
                }
                x @ (ExecutorState::Idle
                | ExecutorState::Completed { .. }
                | ExecutorState::Failed(_)
                | ExecutorState::Interrupted) => {
                    *state = x;
                    return Ok(false);
                }
            };
            // Whoever plans or pauses the execution stops on the token.
            self.interrupted.cancel();
            (task, context)
        };
        drop(context);
        let Some(task) = task else {
            return Ok(true);
        };
        let _ = task.notifier.send(ExecutorSignal::Interrupt);
        let (state, interrupted) = match task.handle.await? {
            ExecutorTaskResult::Interrupted | ExecutorTaskResult::Paused(_) => {
                (ExecutorState::Interrupted, true)
            }
            // It ended before the signal.
            ExecutorTaskResult::Completed => (
                ExecutorState::Completed {
                    buffer: task.buffer,
                },
                false,
            ),
            ExecutorTaskResult::Failed(e) => (ExecutorState::Failed(e), false),
        };
        *(self.state.lock()?) = state;
        Ok(interrupted)
    }

    pub(crate) fn release(&self, response_id: String) -> SparkResult<()> {
        let state = self.state.lock()?;
        let buffer = match state.deref() {
            ExecutorState::Running { task, span: _ } => &task.buffer,
            ExecutorState::Pending { context, span: _ } => &context.buffer,
            ExecutorState::Completed { buffer } => buffer,
            ExecutorState::Planning
            | ExecutorState::Idle
            | ExecutorState::Failed(_)
            | ExecutorState::Pausing
            | ExecutorState::Interrupted => {
                return Ok(());
            }
        };
        buffer.lock()?.remove_until(&response_id);
        Ok(())
    }
}

/// The error of a query that panicked, with the panic's message.
fn panic_error(panic: &(dyn Any + Send)) -> SparkError {
    let message = panic
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| panic.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("unknown panic");
    SparkError::internal(format!("the query panicked: {message}"))
}

pub(crate) fn to_arrow_batch(batch: &RecordBatch) -> SparkResult<ArrowBatch> {
    let mut output = ArrowBatch::default();
    {
        let batch = to_client_batch(batch)?;
        let cursor = Cursor::new(&mut output.data);
        let mut writer = StreamWriter::try_new(cursor, batch.schema().as_ref())?;
        writer.write(&batch)?;
        output.row_count += batch.num_rows() as i64;
        writer.finish()?;
    }
    Ok(output)
}

/// A batch in the Arrow types Spark sends to clients.
fn to_client_batch(batch: &RecordBatch) -> SparkResult<Cow<'_, RecordBatch>> {
    // Fallback incase view types weren't handled in planning/execution.
    let batch = if record_batch_has_views(batch) {
        // TODO: Look into passing the session's `spark.sql.execution.arrow.useLargeVarTypes` value.
        // TODO: Look into making `large_to_utf8_and_binary` configurable for Spark Connect clients that may not support `LargeUtf8` or `LargeBinary`.
        Cow::Owned(normalize_record_batch(batch, false, false)?)
    } else {
        Cow::Borrowed(batch)
    };
    let schema = batch.schema();
    let fields = schema.fields().iter().map(client_field).collect::<Vec<_>>();
    if fields.iter().zip(schema.fields()).all(|(a, b)| a == b) {
        return Ok(batch);
    }
    let schema = Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()));
    Ok(Cow::Owned(cast_record_batch_positionally(
        batch.into_owned(),
        schema,
    )?))
}

/// `field` in the Arrow type Spark sends, without Lakeserve's UDT metadata: the user-defined
/// type, if the client may see it, is in the Spark schema instead.
fn client_field(field: &FieldRef) -> FieldRef {
    let data_type = client_data_type(field.data_type());
    let udt = field.metadata().contains_key(spec::SPARK_UDT_METADATA_KEY);
    if !udt && &data_type == field.data_type() {
        return Arc::clone(field);
    }
    let mut metadata = field.metadata().clone();
    metadata.remove(spec::SPARK_UDT_METADATA_KEY);
    Arc::new(
        field
            .as_ref()
            .clone()
            .with_data_type(data_type)
            .with_metadata(metadata),
    )
}

/// Spark sends TIME values of every precision as Arrow `time64[ns]`, the only TIME encoding
/// PySpark reads. The precision reaches clients in the Spark schema instead.
fn client_data_type(data_type: &ArrowDataType) -> ArrowDataType {
    match data_type {
        ArrowDataType::Time32(_) | ArrowDataType::Time64(_) => {
            ArrowDataType::Time64(TimeUnit::Nanosecond)
        }
        ArrowDataType::List(field) => ArrowDataType::List(client_field(field)),
        ArrowDataType::LargeList(field) => ArrowDataType::LargeList(client_field(field)),
        ArrowDataType::FixedSizeList(field, size) => {
            ArrowDataType::FixedSizeList(client_field(field), *size)
        }
        ArrowDataType::Map(field, sorted) => ArrowDataType::Map(client_field(field), *sorted),
        ArrowDataType::Struct(fields) => {
            ArrowDataType::Struct(fields.iter().map(client_field).collect())
        }
        other => other.clone(),
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used, clippy::panic)]
mod tests {
    use std::collections::HashMap;

    use datafusion::arrow::array::{
        Array, Int32Array, ListArray, StructArray, Time32MillisecondArray, Time32SecondArray,
        Time64MicrosecondArray, Time64NanosecondArray,
    };
    use datafusion::arrow::datatypes::{DataType, Field};
    use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
    use tokio::sync::Notify;

    use super::*;

    const OPTIONS: SparkSessionOptions = SparkSessionOptions {
        execution_heartbeat_interval: Duration::from_secs(3600),
        reattach_timeout: Duration::from_secs(60),
    };

    /// Signals when dropped.
    struct Dropped(Arc<Notify>);

    impl Drop for Dropped {
        fn drop(&mut self) {
            self.0.notify_one();
        }
    }

    /// An executor of a query that never ends, and a signal once its stream is dropped.
    fn endless(reattachable: bool) -> (Executor, Arc<Notify>) {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int32Array::from(vec![1]))],
        )
        .unwrap();
        let dropped = Arc::new(Notify::new());
        let guard = Dropped(Arc::clone(&dropped));
        let batches = stream::repeat_with(move || {
            let _ = &guard;
            Ok(batch.clone())
        });
        let metadata = ExecutorMetadata {
            operation_id: "op".to_string(),
            tags: vec![],
            reattachable,
            execution: Weak::new(),
        };
        let stream = Box::pin(RecordBatchStreamAdapter::new(schema, batches));
        let executor = Executor::new(metadata, stream, &OPTIONS, ExecutorMode::Query);
        (executor, dropped)
    }

    /// Starts the executor, reads one output, and goes away.
    async fn read_one_and_leave(executor: &Executor) {
        let mut outputs = executor.start().unwrap();
        assert!(outputs.next().await.unwrap().is_ok());
        drop(outputs);
    }

    #[tokio::test(start_paused = true)]
    async fn a_query_whose_client_went_away_is_dropped() {
        let (executor, dropped) = endless(false);
        read_one_and_leave(&executor).await;
        // The query notices on its next send, without anyone pausing it.
        dropped.notified().await;
        executor.pause_if_running().await.unwrap();
        assert!(executor.start().is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn a_reattachable_query_waits_for_its_client_a_while() {
        // The client comes back in time.
        let (executor, dropped) = endless(true);
        read_one_and_leave(&executor).await;
        tokio::time::sleep(OPTIONS.reattach_timeout / 2).await;
        executor.pause_if_running().await.unwrap();
        read_one_and_leave(&executor).await;
        // It does not: the query is dropped once the timeout passes.
        let started = tokio::time::Instant::now();
        dropped.notified().await;
        assert!(started.elapsed() >= OPTIONS.reattach_timeout);
        executor.pause_if_running().await.unwrap();
        assert!(executor.start().is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn an_interrupted_query_is_dropped_and_ends_with_the_interruption() {
        let (executor, dropped) = endless(true);
        let mut outputs = executor.start().unwrap();
        assert!(outputs.next().await.unwrap().is_ok());
        assert!(executor.interrupt().await.unwrap());
        tokio::time::timeout(Duration::ZERO, dropped.notified())
            .await
            .unwrap();
        // What the channel held, then the interruption.
        let rest: Vec<_> = outputs.collect().await;
        assert!(matches!(
            rest.last(),
            Some(Err(SparkError::OperationCanceled))
        ));
        assert!(matches!(
            executor.start(),
            Err(SparkError::OperationCanceled)
        ));
        assert!(!executor.interrupt().await.unwrap());
    }

    #[tokio::test(start_paused = true)]
    async fn an_execution_paused_for_a_reattach_is_interrupted() {
        let (executor, dropped) = endless(true);
        read_one_and_leave(&executor).await;
        executor.pause_if_running().await.unwrap();
        assert!(executor.interrupt().await.unwrap());
        tokio::time::timeout(Duration::ZERO, dropped.notified())
            .await
            .unwrap();
        assert!(matches!(
            executor.start(),
            Err(SparkError::OperationCanceled)
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn an_executor_dropped_while_it_runs_interrupts_it() {
        // As when its session is closed.
        let (executor, dropped) = endless(true);
        let mut outputs = executor.start().unwrap();
        assert!(outputs.next().await.unwrap().is_ok());
        drop(executor);
        dropped.notified().await;
        let rest: Vec<_> = outputs.collect().await;
        assert!(matches!(
            rest.last(),
            Some(Err(SparkError::OperationCanceled))
        ));
    }

    #[tokio::test]
    async fn a_finished_execution_is_not_interrupted() {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        let batches = stream::iter(Vec::<datafusion::common::Result<RecordBatch>>::new());
        let metadata = ExecutorMetadata {
            operation_id: "op".to_string(),
            tags: vec![],
            reattachable: true,
            execution: Weak::new(),
        };
        let stream = Box::pin(RecordBatchStreamAdapter::new(schema, batches));
        let executor = Executor::new(metadata, stream, &OPTIONS, ExecutorMode::Query);
        let outputs: Vec<_> = executor.start().unwrap().collect().await;
        assert!(outputs.iter().all(Result::is_ok));
        assert!(!executor.interrupt().await.unwrap());
        // Its responses can still be sent again.
        assert_eq!(executor.start().unwrap().count().await, outputs.len());
    }

    #[tokio::test]
    async fn a_query_that_panics_fails() {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        let panics = stream::poll_fn(
            |_| -> std::task::Poll<Option<datafusion::common::Result<RecordBatch>>> {
                panic!("byte array offset overflow")
            },
        );
        let metadata = ExecutorMetadata {
            operation_id: "op".to_string(),
            tags: vec![],
            reattachable: false,
            execution: Weak::new(),
        };
        let stream = Box::pin(RecordBatchStreamAdapter::new(schema, panics));
        let executor = Executor::new(metadata, stream, &OPTIONS, ExecutorMode::Query);
        let outputs: Vec<_> = executor.start().unwrap().collect().await;
        // The schema, then the error.
        let [Ok(_), Err(error)] = outputs.as_slice() else {
            panic!(
                "expected the schema and an error, got {} outputs",
                outputs.len()
            );
        };
        assert!(error.to_string().contains("byte array offset overflow"));
    }

    #[test]
    fn test_client_batch_sends_time_as_nanoseconds() {
        let seconds: Arc<dyn Array> = Arc::new(Time32SecondArray::from(vec![Some(36_001), None]));
        let micros: Arc<dyn Array> = Arc::new(Time64MicrosecondArray::from(vec![1_500_000, 2]));
        let millis = Time32MillisecondArray::from(vec![7, 8]);
        let item = Arc::new(Field::new_list_field(millis.data_type().clone(), true));
        let list: Arc<dyn Array> = Arc::new(ListArray::new(
            Arc::clone(&item),
            datafusion::arrow::buffer::OffsetBuffer::from_lengths([2, 0]),
            Arc::new(millis),
            None,
        ));
        let ints: Arc<dyn Array> = Arc::new(Int32Array::from(vec![1, 2]));
        let schema = Arc::new(Schema::new(vec![
            Field::new("s", seconds.data_type().clone(), true),
            Field::new("us", micros.data_type().clone(), false),
            Field::new("ms", list.data_type().clone(), true),
            Field::new("i", DataType::Int32, false),
        ]));
        let batch = RecordBatch::try_new(schema, vec![seconds, micros, list, ints]).unwrap();
        let client = to_client_batch(&batch).unwrap();
        let nanos = |i: usize| {
            client
                .column(i)
                .as_any()
                .downcast_ref::<Time64NanosecondArray>()
                .unwrap()
                .clone()
        };
        assert_eq!(
            nanos(0),
            Time64NanosecondArray::from(vec![Some(36_001_000_000_000), None])
        );
        assert_eq!(
            nanos(1),
            Time64NanosecondArray::from(vec![1_500_000_000, 2_000])
        );
        let list = client
            .column(2)
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();
        assert_eq!(
            list.values()
                .as_any()
                .downcast_ref::<Time64NanosecondArray>()
                .unwrap(),
            &Time64NanosecondArray::from(vec![7_000_000, 8_000_000])
        );
        assert_eq!(client.column(3).data_type(), &DataType::Int32);
        assert!(!client.schema().field(1).is_nullable());

        let plain = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("i", DataType::Int32, false)])),
            vec![Arc::new(Int32Array::from(vec![1]))],
        )
        .unwrap();
        assert!(matches!(to_client_batch(&plain).unwrap(), Cow::Borrowed(_)));
    }

    #[test]
    fn test_client_batch_has_no_user_defined_type_metadata() {
        let metadata = HashMap::from([
            (
                spec::SPARK_UDT_METADATA_KEY.to_string(),
                r#"{"python_class":"app.PointUDT","serialized_python_class":"gASV"}"#.to_string(),
            ),
            ("other".to_string(), "kept".to_string()),
        ]);
        let point =
            Arc::new(Field::new("point", DataType::Int32, true).with_metadata(metadata.clone()));
        let ints: Arc<dyn Array> = Arc::new(Int32Array::from(vec![1, 2]));
        let nested: Arc<dyn Array> = Arc::new(StructArray::new(
            vec![Arc::clone(&point)].into(),
            vec![Arc::clone(&ints)],
            None,
        ));
        let schema = Arc::new(Schema::new(vec![
            Field::new("top", DataType::Int32, true).with_metadata(metadata),
            Field::new("nested", nested.data_type().clone(), true),
        ]));
        let batch = RecordBatch::try_new(schema, vec![ints, nested]).unwrap();
        let client = to_client_batch(&batch).unwrap();
        let schema = client.schema();
        let DataType::Struct(fields) = schema.field(1).data_type() else {
            panic!("not a struct: {schema:?}");
        };
        for field in [schema.field(0), fields[0].as_ref()] {
            assert!(!field.metadata().contains_key(spec::SPARK_UDT_METADATA_KEY));
            assert_eq!(
                field.metadata().get("other").map(String::as_str),
                Some("kept")
            );
        }
        assert_eq!(client.column(0).as_ref(), batch.column(0).as_ref());
    }
}
