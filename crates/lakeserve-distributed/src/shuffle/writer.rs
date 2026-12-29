//! The writing side of an exchange: a stage's rows, filtered and hash-partitioned, streamed to the
//! reader of each partition.
//!
//! Each partition has a writer task that owns its stream, as each output of a `RepartitionExec`
//! has a channel: the inputs coalesce each partition's rows into batches and queue them for the
//! partition's writer, so that no input waits for another to send; a batch is encoded by the input
//! or by the writer, whichever has time for it (see [`super::buffer`]). An input that waits for
//! one full queue stops feeding the others too.
//!
//! A reader that does not need its partition cancels its stream: a stage that stops at a limit,
//! say, or a worker that took what it computes of the exchange from what an earlier query kept.
//! The partition's rows are then dropped, and once the readers of every partition have cancelled,
//! the writer stops its inputs: nothing reads what they would return. A reader whose worker is
//! lost cancels too, and the query fails by the task that the coordinator lost with it.

use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use bytes::Bytes;
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::runtime::JoinSet;
use datafusion::common::{DataFusionError, Result, SharedResult, exec_datafusion_err};
use datafusion::execution::TaskContext;
use datafusion::physical_expr::PhysicalExprRef;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use lakeserve_execution::memory_pool::execute_query_partitioned;
use lakeserve_mesh::{MeshError, StreamSender};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinError;
use tokio_util::sync::CancellationToken;

use super::ExchangeKey;
use super::buffer::{Handed, PartitionBuffer, PartitionInput};
use super::registry::ExchangeRegistry;
use super::router::{Input, InputMetrics, Router};
use crate::error::{fail_stream, worker_lost};
use crate::ipc::BatchEncoder;
use crate::runtime_filter::{RuntimeFilter, ScanFilter};

/// How long a partition's writer waits for its reader.
const ATTACH_TIMEOUT: Duration = Duration::from_secs(30);

/// The exchanges whose writers stopped because no worker read them, for the tests that wait for
/// one to.
#[cfg(test)]
pub(crate) static UNREAD: std::sync::LazyLock<watch::Sender<Vec<ExchangeKey>>> =
    std::sync::LazyLock::new(|| watch::channel(vec![]).0);

/// The partitions of each exchange that a writer started, for the tests that check where the
/// partitions' work was done.
#[cfg(test)]
pub(super) static PARTITIONS: std::sync::LazyLock<
    std::sync::Mutex<std::collections::HashMap<ExchangeKey, Vec<Arc<PartitionBuffer>>>>,
> = std::sync::LazyLock::new(Default::default);

/// A stage whose output is hashed into the partitions of an exchange.
pub(crate) struct ShuffleWriter {
    pub key: ExchangeKey,
    pub plan: Arc<dyn ExecutionPlan>,
    pub hash_exprs: Vec<PhysicalExprRef>,
    /// Runtime filters, each with the keys of the rows it checks.
    pub filters: Vec<(Arc<RuntimeFilter>, Vec<PhysicalExprRef>)>,
    /// The joins' dynamic filters in the stage's scans that runtime filters fill before they read.
    pub scan_filters: Vec<ScanFilter>,
    pub encoder: BatchEncoder,
    /// The partitions' readers as they attach, from [`ExchangeRegistry::claim`].
    pub readers: Vec<oneshot::Receiver<StreamSender>>,
    pub exchanges: Arc<ExchangeRegistry>,
}

/// What stops a writer before its inputs end.
#[derive(Clone)]
pub(crate) struct Stop {
    /// Set to the error of the task that started the writer if the task fails or is cancelled;
    /// a writer whose task succeeds runs until its readers have every row.
    pub task: watch::Receiver<Option<Arc<DataFusionError>>>,
    /// Cancelled when the query ends on the coordinator.
    pub query: CancellationToken,
}

impl Stop {
    /// The error the writer fails its readers with once it is stopped.
    async fn stopped(self) -> Arc<DataFusionError> {
        let Stop { mut task, query } = self;
        let failed = async move {
            match task.wait_for(Option::is_some).await.map(|e| e.clone()) {
                Ok(Some(error)) => error,
                _ => std::future::pending().await,
            }
        };
        tokio::select! {
            error = failed => error,
            () = query.cancelled() => Arc::new(exec_datafusion_err!("the query ended")),
        }
    }
}

impl ShuffleWriter {
    /// Streams the exchange to its readers until the inputs end or `stop` stops the writer.
    /// Returns whether the inputs ran to their end: those of a writer that was stopped, or that
    /// no worker reads any more, returned only some of their rows, or none.
    pub(crate) async fn run(self, ctx: Arc<TaskContext>, stop: Stop) -> Result<bool> {
        // The scans read once their joins' filters are filled, or the wait for them is over, or
        // the query ended, which stops the writer below. A filter still missing then, or that the
        // producer waits for none of, is filled when it arrives, for the rows the scans have yet
        // to read, while the writer runs.
        let settled = futures::future::join_all(self.scan_filters.iter().map(ScanFilter::settle));
        let query = stop.query.clone();
        let exchange = self.key.exchange;
        let not_applied = move |e: DataFusionError| {
            log::debug!("a runtime filter of exchange {exchange} is not applied in its scans: {e}");
        };
        let mut late = LateFills::default();
        tokio::select! {
            outcomes = settled => {
                for (scan_filter, outcome) in self.scan_filters.iter().zip(outcomes) {
                    match outcome {
                        Ok(false) => {}
                        Ok(true) => late.add(scan_filter.clone(), not_applied),
                        Err(e) => not_applied(e),
                    }
                }
            }
            () = query.cancelled() => {}
        }
        let inputs = match execute_query_partitioned(Arc::clone(&self.plan), Arc::clone(&ctx)) {
            Ok(inputs) => inputs,
            Err(e) => return Err(self.fail_unstarted(e).await),
        };
        let started = Instant::now();
        let metrics = ExecutionPlanMetricsSet::new();
        let input_count = inputs.len();
        let (state, state_rx) = watch::channel(InputsState::Running);
        let writer_failed = Arc::new(OnceLock::new());
        let batch_size = ctx.session_config().batch_size();
        let partitions = self.readers.len();
        let (unread, mut unread_rx) = watch::channel(0);
        let (buffers, writers) = spawn_partition_writers(
            self.readers,
            &self.encoder,
            &self.plan.schema(),
            batch_size,
            &state_rx,
            &writer_failed,
            &Arc::new(unread),
        );
        #[cfg(test)]
        if let Ok(mut partitions) = PARTITIONS.lock() {
            let buffers = buffers.iter().map(|(buffer, _)| Arc::clone(buffer));
            partitions.insert(self.key.clone(), buffers.collect());
        }
        let router = Arc::new(Router::new(
            self.hash_exprs,
            &self.filters,
            buffers,
            self.encoder.clone(),
            batch_size,
            writer_failed,
        ));
        let mut tasks = JoinSet::new();
        for (index, stream) in inputs.into_iter().enumerate() {
            let input = Input::new(
                Arc::clone(&router),
                index,
                InputMetrics::new(&metrics, index),
            );
            tasks.spawn(input.run(stream));
        }
        // The queues close once the inputs have stopped and the writers drained them.
        drop(router);
        let all_unread = async move {
            let all = unread_rx
                .wait_for(|unread| *unread >= partitions)
                .await
                .is_ok();
            // Or the partition writers ended, and with them the inputs.
            if !all {
                std::future::pending::<()>().await;
            }
        };
        let end = match wait_for_inputs(&mut tasks, stop, all_unread).await {
            // The inputs of a query that ended may fail as they stop, before the writer sees it end.
            InputsEnd::Failed(_) if query.is_cancelled() => {
                InputsEnd::Stopped(Arc::new(exec_datafusion_err!("the query ended")))
            }
            end => end,
        };
        #[cfg(test)]
        if matches!(end, InputsEnd::Unread(_)) {
            UNREAD.send_modify(|unread| unread.push(self.key.clone()));
        }
        // Rows are missing from every way the inputs end but the first: a reader that comes
        // later gets the error, as do the readers that are attached.
        if let Err(e) = end.result() {
            self.exchanges.fail(&self.key, &e);
        }
        let _ = state.send(InputsState::Ended(end.result()));
        let written = join_all(writers);
        tokio::pin!(written);
        let written = tokio::select! {
            written = &mut written => written,
            // The rows left may wait for a reader that never comes: the query ended before the
            // task that reads them had started. The writer would hold the query's memory as long.
            () = query.cancelled(), if matches!(end, InputsEnd::Finished) => {
                let error = Arc::new(exec_datafusion_err!("the query ended"));
                self.exchanges.fail(&self.key, &error);
                let _ = state.send(InputsState::Ended(Err(error)));
                // No reader is left to fail: a partition whose reader never came may find it gone
                // before it learns why.
                let _ = written.await;
                Ok(())
            }
        };
        log::debug!(
            "{:?}: {input_count} inputs in {:?}{}: {}",
            self.key,
            started.elapsed(),
            match end {
                InputsEnd::Stopped(_) => ", stopped early",
                InputsEnd::Unread(_) => ", read by no worker",
                InputsEnd::Finished | InputsEnd::Failed(_) => "",
            },
            metrics.clone_inner().aggregate_by_name()
        );
        match end {
            InputsEnd::Finished => written.map(|()| true),
            // A stopped writer ends with its task or its query, which report the error.
            InputsEnd::Stopped(_) => Ok(false),
            // A writer that no worker reads has no one left to send rows to.
            InputsEnd::Unread(_) => written.map(|()| false),
            InputsEnd::Failed(e) => written.and(Err(DataFusionError::Shared(e))),
        }
    }

    /// Fails the readers of a writer that could not start, and returns its error.
    async fn fail_unstarted(self, error: DataFusionError) -> DataFusionError {
        let error = Arc::new(error);
        self.exchanges.fail(&self.key, &error);
        for mut reader in self.readers {
            if let Ok(stream) = reader.try_recv() {
                let _ = fail_stream(stream, &error).await;
            }
        }
        DataFusionError::Shared(error)
    }
}

/// The scan filters of a writer that it applies as they arrive, each filled by a task of its own
/// when it arrives. Those still unfilled when the writer ends are completed unfilled, before what its
/// stage observed is read: its scans did not apply them.
#[derive(Default)]
struct LateFills {
    filters: Vec<ScanFilter>,
    tasks: JoinSet<()>,
}

impl LateFills {
    fn add(
        &mut self,
        scan_filter: ScanFilter,
        not_applied: impl Fn(DataFusionError) + Send + 'static,
    ) {
        self.filters.push(scan_filter.clone());
        self.tasks.spawn(async move {
            if let Err(e) = scan_filter.fill_late().await {
                not_applied(e);
            }
        });
    }
}

impl Drop for LateFills {
    fn drop(&mut self) {
        self.tasks.abort_all();
        for scan_filter in &self.filters {
            if let Err(e) = scan_filter.complete_unfilled() {
                log::debug!("a late runtime filter is not completed: {e}");
            }
        }
    }
}

/// Starts a task per exchange partition that streams the parts its queue receives.
fn spawn_partition_writers(
    readers: Vec<oneshot::Receiver<StreamSender>>,
    encoder: &BatchEncoder,
    schema: &SchemaRef,
    batch_size: usize,
    inputs: &watch::Receiver<InputsState>,
    failed: &Arc<OnceLock<Arc<DataFusionError>>>,
    unread: &Arc<watch::Sender<usize>>,
) -> (Vec<PartitionInput>, JoinSet<Result<()>>) {
    let mut writers = JoinSet::new();
    let mut partitions = Vec::with_capacity(readers.len());
    for reader in readers {
        let (buffer, queue, batches) = PartitionBuffer::new(schema, batch_size);
        let writer = PartitionWriter {
            reader: Reader::Waiting(reader),
            encoder: encoder.clone(),
            buffer: Arc::clone(&buffer),
            unread: Arc::clone(unread),
        };
        writers.spawn(write_partition(
            writer,
            batches,
            inputs.clone(),
            Arc::clone(failed),
        ));
        partitions.push((buffer, queue));
    }
    (partitions, writers)
}

/// How a writer's inputs ended.
enum InputsEnd {
    Finished,
    /// An input failed with the error, and the others were stopped.
    Failed(Arc<DataFusionError>),
    /// The writer was stopped, with the error that fails its readers.
    Stopped(Arc<DataFusionError>),
    /// The readers of every partition cancelled, and the inputs were stopped: with the error of
    /// a reader that comes for the rows after all, which were not computed.
    Unread(Arc<DataFusionError>),
}

impl InputsEnd {
    /// `Ok` only if the inputs returned all of their rows.
    fn result(&self) -> SharedResult<()> {
        match self {
            InputsEnd::Finished => Ok(()),
            InputsEnd::Failed(e) | InputsEnd::Stopped(e) | InputsEnd::Unread(e) => {
                Err(Arc::clone(e))
            }
        }
    }
}

/// Whether any input of a writer still runs, as its partition writers see it.
#[derive(Clone)]
enum InputsState {
    Running,
    Ended(SharedResult<()>),
}

impl InputsState {
    fn failed(&self) -> bool {
        matches!(self, InputsState::Ended(Err(_)))
    }
}

/// Waits for every input to end; the first error stops the others, and so do `stop` and
/// `all_unread`, which ends once the readers of every partition have cancelled.
async fn wait_for_inputs(
    tasks: &mut JoinSet<Result<()>>,
    stop: Stop,
    all_unread: impl Future<Output = ()>,
) -> InputsEnd {
    let stopped = stop.stopped();
    tokio::pin!(stopped);
    tokio::pin!(all_unread);
    let mut end = InputsEnd::Finished;
    loop {
        tokio::select! {
            joined = tasks.join_next() => {
                let Some(joined) = joined else {
                    return end;
                };
                if let (Err(e), InputsEnd::Finished) = (flatten(joined), &end) {
                    tasks.abort_all();
                    end = InputsEnd::Failed(Arc::new(e));
                }
            }
            error = &mut stopped, if !matches!(end, InputsEnd::Stopped(_)) => {
                tasks.abort_all();
                end = InputsEnd::Stopped(error);
            }
            () = &mut all_unread, if matches!(end, InputsEnd::Finished) => {
                tasks.abort_all();
                let error = exec_datafusion_err!("no worker reads the exchange");
                end = InputsEnd::Unread(Arc::new(error));
            }
        }
    }
}

/// Waits for every task, keeping the first error.
async fn join_all(mut tasks: JoinSet<Result<()>>) -> Result<()> {
    let mut result = Ok(());
    while let Some(joined) = tasks.join_next().await {
        result = result.and(flatten(joined));
    }
    result
}

fn flatten(joined: std::result::Result<Result<()>, JoinError>) -> Result<()> {
    joined.map_err(|e| DataFusionError::ExecutionJoin(Box::new(e)))?
}

/// The reader of an exchange partition.
enum Reader {
    Waiting(oneshot::Receiver<StreamSender>),
    /// The reader's stream, with what tells that the reader cancelled it.
    Attached(StreamSender, CancellationToken),
    /// The reader cancelled, and the partition's rows are dropped.
    Cancelled,
    /// The exchange expired before the reader came.
    Expired,
}

/// Streams the batches of one exchange partition to its reader.
struct PartitionWriter {
    reader: Reader,
    encoder: BatchEncoder,
    /// The partition's batch in progress, which the inputs fill.
    buffer: Arc<PartitionBuffer>,
    /// The number of the exchange's partitions whose readers cancelled.
    unread: Arc<watch::Sender<usize>>,
}

impl Reader {
    fn attached(stream: StreamSender) -> Self {
        let cancelled = stream.cancellation();
        Reader::Attached(stream, cancelled)
    }
}

impl PartitionWriter {
    /// Records that the reader cancelled.
    fn cancelled(&mut self) {
        if !matches!(self.reader, Reader::Cancelled) {
            self.reader = Reader::Cancelled;
            self.buffer.set_unread();
            self.unread.send_modify(|unread| *unread += 1);
        }
    }

    /// Waits for the reader to attach or, once it has, to cancel: a reader that needs no rows
    /// cancels before any are sent to it.
    async fn reader_changed(&mut self) {
        match &mut self.reader {
            Reader::Waiting(attached) => {
                self.reader = match attached.await {
                    Ok(stream) => Reader::attached(stream),
                    Err(_) => Reader::Expired,
                };
            }
            Reader::Attached(_, cancelled) => {
                cancelled.cancelled().await;
                self.cancelled();
            }
            Reader::Cancelled | Reader::Expired => std::future::pending().await,
        }
    }

    /// Sends what an input handed over, unless the reader cancelled, and then leaves the writer
    /// idle to the inputs unless they handed it more.
    async fn push(&mut self, handed: Handed) -> Result<()> {
        let pushed = self.write(handed).await;
        self.buffer.handled();
        pushed
    }

    async fn write(&mut self, handed: Handed) -> Result<()> {
        if matches!(self.reader, Reader::Cancelled) {
            return Ok(());
        }
        match handed {
            Handed::Encoded(message) => self.send_message(message).await,
            Handed::Batch(batch) => self.send(batch).await,
        }
    }

    /// Waits for the reader to attach, unless it did already or cancelled.
    async fn attach(&mut self) -> Result<()> {
        if let Reader::Waiting(attached) = &mut self.reader {
            let stream = tokio::time::timeout(ATTACH_TIMEOUT, attached)
                .await
                .map_err(|_| exec_datafusion_err!("no worker read an exchange partition"))?
                .map_err(|_| exec_datafusion_err!("an exchange expired before it was read"))?;
            self.reader = Reader::attached(stream);
        }
        if matches!(self.reader, Reader::Expired) {
            return Err(exec_datafusion_err!(
                "an exchange expired before it was read"
            ));
        }
        Ok(())
    }

    /// Encodes and sends a batch, once the reader has attached, unless it cancelled.
    async fn send(&mut self, batch: RecordBatch) -> Result<()> {
        self.attach().await?;
        if !matches!(self.reader, Reader::Attached(..)) {
            return Ok(());
        }
        let message = self.encoder.encode(&batch)?;
        #[cfg(test)]
        super::buffer::Work::add(&self.buffer.work.batches_encoded_by_writer);
        self.send_message(message).await
    }

    async fn send_message(&mut self, message: Bytes) -> Result<()> {
        self.attach().await?;
        // The reader may also cancel between the batches that the inputs queue.
        let Reader::Attached(stream, _) = &mut self.reader else {
            return Ok(());
        };
        match stream.send(message).await {
            Ok(()) => Ok(()),
            Err(MeshError::Cancelled) => {
                self.cancelled();
                Ok(())
            }
            Err(e) => Err(send_error(e)),
        }
    }

    /// Sends the rows left in the batch in progress, once the reader has attached.
    async fn flush(&mut self) -> Result<()> {
        if !matches!(self.reader, Reader::Cancelled) {
            for batch in self.buffer.finish()? {
                self.send(batch).await?;
            }
        }
        // A reader that got no rows is ended too.
        self.attach().await
    }

    /// Ends the partition's stream, all of whose rows were sent.
    async fn end(self) -> Result<()> {
        let Reader::Attached(stream, _) = self.reader else {
            return Ok(());
        };
        match stream.finish().await {
            Ok(()) | Err(MeshError::Cancelled) => Ok(()),
            Err(e) => Err(send_error(e)),
        }
    }

    /// Fails the partition's stream, also when its reader got no rows yet, since a stream dropped
    /// unfailed reads as a lost worker; a reader that attaches later gets the error from the
    /// registry.
    async fn fail(self, error: &DataFusionError) {
        let stream = match self.reader {
            Reader::Waiting(mut attached) => attached.try_recv().ok(),
            Reader::Attached(stream, _) => Some(stream),
            Reader::Cancelled | Reader::Expired => None,
        };
        if let Some(stream) = stream {
            let _ = fail_stream(stream, error).await;
        }
    }
}

/// The error of a send to a reader: retryable if the reader's worker or the connection to it was
/// lost, as the reader's own error would be.
fn send_error(error: MeshError) -> DataFusionError {
    if error.is_retryable() {
        worker_lost(format!("exchange reader: {error}"))
    } else {
        DataFusionError::External(Box::new(error))
    }
}

/// Streams one exchange partition: what its queue receives, then the rows left in its batch in
/// progress and the end of the stream, or the inputs' error, which the query's end is too, also
/// once the inputs have ended.
async fn write_partition(
    mut writer: PartitionWriter,
    mut parts: mpsc::Receiver<Handed>,
    mut inputs: watch::Receiver<InputsState>,
    failed: Arc<OnceLock<Arc<DataFusionError>>>,
) -> Result<()> {
    // The inputs' failure fails the stream at once, without waiting for the parts queued or a
    // reader that does not read.
    let mut watched = inputs.clone();
    let inputs_failed = async move {
        let _ = watched.wait_for(InputsState::failed).await;
    };
    tokio::pin!(inputs_failed);
    loop {
        let part = tokio::select! {
            part = parts.recv() => part,
            () = &mut inputs_failed => None,
            () = writer.reader_changed() => continue,
        };
        let Some(part) = part else {
            break;
        };
        let pushed = tokio::select! {
            pushed = writer.push(part) => pushed,
            () = &mut inputs_failed => break,
        };
        if let Err(e) = pushed {
            let e = Arc::new(e);
            let _ = failed.set(Arc::clone(&e));
            writer.fail(&e).await;
            return Err(DataFusionError::Shared(e));
        }
    }
    drop(parts);
    let mut ended = inputs
        .wait_for(|state| matches!(state, InputsState::Ended(_)))
        .await
        .map(|state| state.clone());
    if matches!(ended, Ok(InputsState::Ended(Ok(())))) {
        tokio::select! {
            flushed = writer.flush() => {
                flushed?;
                return writer.end().await;
            }
            () = &mut inputs_failed => ended = Ok(inputs.borrow().clone()),
        }
    }
    match ended {
        Ok(InputsState::Ended(Err(e))) => {
            writer.fail(&e).await;
            Ok(())
        }
        _ => {
            let error = exec_datafusion_err!("the exchange's writer stopped");
            writer.fail(&error).await;
            Ok(())
        }
    }
}
