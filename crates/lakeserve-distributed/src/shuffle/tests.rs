//! Tests of a writer and its readers over the mesh.
#![expect(clippy::unwrap_used)]

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use datafusion::arrow::array::{AsArray, Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Int64Type, Schema, SchemaRef};
use datafusion::common::{DataFusionError, Result, exec_datafusion_err};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
use futures::StreamExt;
use futures::stream::BoxStream;
use lakeserve_common_datafusion::error::UnavailableError;
use lakeserve_mesh::proto::{ShuffleInput, ShuffleRead};
use lakeserve_mesh::{
    Connection, ControlFrame, Frame, FrameKind, MeshCompression, Mux, Secret, StreamReceiver,
    StreamSender,
};
use tokio::net::TcpListener;
use tokio::runtime::Handle;
use tokio::sync::{Notify, Semaphore, oneshot, watch};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use super::buffer::QUEUED_BATCHES;
use super::reader::receive;
use super::writer::PARTITIONS;
use super::*;
use crate::ipc::BatchEncoder;
use crate::peers::Peers;

/// What a partition returns after its rows.
#[derive(Debug, Clone)]
enum Rest {
    Ends,
    /// Nothing, ever again.
    Never,
    Fails,
    /// Ends the query, then fails, as a scan that stops with its query does.
    EndsQuery(CancellationToken),
}

impl Rest {
    fn stream(self) -> BoxStream<'static, Result<RecordBatch>> {
        let failed = || Err(exec_datafusion_err!("the input failed"));
        match self {
            Rest::Ends => futures::stream::empty().boxed(),
            Rest::Never => futures::stream::pending().boxed(),
            Rest::Fails => futures::stream::once(async move { failed() }).boxed(),
            Rest::EndsQuery(query) => futures::stream::once(async move {
                query.cancel();
                failed()
            })
            .boxed(),
        }
    }
}

/// A partition of `rows`, then of `rest`; `yielded` is notified once the rows are taken.
#[derive(Debug)]
struct Rows {
    schema: SchemaRef,
    rows: Vec<i64>,
    rest: Rest,
    yielded: Arc<Notify>,
}

impl PartitionStream for Rows {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        let rows = (!self.rows.is_empty()).then(|| {
            let column = Arc::new(Int64Array::from(self.rows.clone()));
            Ok(RecordBatch::try_new(
                Arc::clone(&self.schema),
                vec![column],
            )?)
        });
        let yielded = Arc::clone(&self.yielded);
        let rows = futures::stream::iter(rows).inspect(move |_| yielded.notify_one());
        let rest = self.rest.clone().stream();
        Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.schema),
            rows.chain(rest),
        ))
    }
}

/// A stream over the mesh: the reader's end and the writer's.
async fn stream() -> (StreamReceiver, StreamSender) {
    let (receiver, sender, _) = connected_stream().await;
    (receiver, sender)
}

/// A stream over the mesh: the reader's end and the writer's, with the writer's connection.
async fn connected_stream() -> (StreamReceiver, StreamSender, Mux) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let accepted = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        Connection::accept(stream, &Secret::new(b"test"), &Handle::current())
            .await
            .unwrap()
    });
    let secret = Secret::new(b"test");
    let connection = Connection::connect(address, &secret, &Handle::current())
        .await
        .unwrap();
    let (reader, _) = Mux::new(connection);
    let (writer, mut control) = Mux::new(accepted.await.unwrap());
    let receiver = reader.open();
    let read = Frame::new(FrameKind::ShuffleRead, receiver.id(), bytes::Bytes::new());
    reader.send(read).await.unwrap();
    let sender = control.recv().await.unwrap().stream.unwrap();
    (receiver, sender, writer)
}

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, true)]))
}

fn stop() -> (watch::Sender<Option<Arc<DataFusionError>>>, Stop) {
    let (stop, stopped) = watch::channel(None);
    let stop_writer = Stop {
        task: stopped,
        query: CancellationToken::new(),
    };
    (stop, stop_writer)
}

fn attached(stream: StreamSender) -> oneshot::Receiver<StreamSender> {
    let (attach, reader) = oneshot::channel();
    let _ = attach.send(stream);
    reader
}

/// A writer of one partition of `rows`, whose reader is `reader`.
fn writer(
    rows: Vec<i64>,
    forever: bool,
    reader: oneshot::Receiver<StreamSender>,
) -> (ShuffleWriter, Arc<Notify>) {
    writer_of(rows, forever, vec![reader])
}

/// A writer of `rows` in as many partitions as it has `readers`.
fn writer_of(
    rows: Vec<i64>,
    forever: bool,
    readers: Vec<oneshot::Receiver<StreamSender>>,
) -> (ShuffleWriter, Arc<Notify>) {
    let rest = if forever { Rest::Never } else { Rest::Ends };
    writer_then(rows, rest, readers)
}

/// A writer of `rows`, then of `rest`, in as many partitions as it has `readers`.
fn writer_then(
    rows: Vec<i64>,
    rest: Rest,
    readers: Vec<oneshot::Receiver<StreamSender>>,
) -> (ShuffleWriter, Arc<Notify>) {
    let yielded = Arc::new(Notify::new());
    let partition = Rows {
        schema: schema(),
        rows,
        rest,
        yielded: Arc::clone(&yielded),
    };
    let plan = StreamingTableExec::try_new(
        schema(),
        vec![Arc::new(partition)],
        None,
        vec![],
        false,
        None,
    )
    .unwrap();
    let writer = ShuffleWriter {
        key: ExchangeKey {
            query: "q".into(),
            attempt: 0,
            exchange: 1,
        },
        plan: Arc::new(plan),
        hash_exprs: vec![Arc::new(Column::new("a", 0))],
        filters: vec![],
        scan_filters: vec![],
        encoder: BatchEncoder::new(MeshCompression::None),
        readers,
        exchanges: Arc::new(ExchangeRegistry::default()),
    };
    (writer, yielded)
}

#[tokio::test]
async fn failed_task_fails_writer_readers() {
    // The reader attached, but no rows were sent to it before the task failed.
    let (receiver, stream) = stream().await;
    let (writer, _) = writer(vec![], true, attached(stream));
    let (stop, stop_writer) = stop();
    let ctx = Arc::new(TaskContext::default());
    let written = tokio::spawn(writer.run(ctx, stop_writer));
    let reason = "the query is short of memory";
    stop.send(Some(Arc::new(DataFusionError::ResourcesExhausted(
        reason.into(),
    ))))
    .unwrap();
    assert!(!written.await.unwrap().unwrap());
    let read = receive(receiver, schema()).collect::<Vec<_>>().await;
    assert_eq!(read.len(), 1, "{read:?}");
    let error = read.into_iter().next().unwrap().unwrap_err();
    assert!(!UnavailableError::caused(&error), "{error}");
    assert!(matches!(error, DataFusionError::ResourcesExhausted(_)));
    assert!(error.to_string().contains(reason), "{error}");
}

#[tokio::test]
async fn a_writer_outlives_its_task_when_the_task_succeeds() {
    let (receiver, stream) = stream().await;
    let (writer, _) = writer(vec![1, 2, 3], false, attached(stream));
    let (stop, stop_writer) = stop();
    drop(stop);
    let ctx = Arc::new(TaskContext::default());
    let written = tokio::spawn(writer.run(ctx, stop_writer));
    let rows: usize = receive(receiver, schema())
        .map(|batch| batch.unwrap().num_rows())
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .sum();
    assert_eq!(rows, 3);
    assert!(written.await.unwrap().unwrap());
}

#[tokio::test(start_paused = true)]
async fn a_writer_stops_when_its_query_ends_without_waiting_for_its_readers() {
    // A batch's worth of rows waits for a reader that never attaches; the guard expires long
    // before the writer would stop waiting for it.
    let (_attach, reader) = oneshot::channel();
    let (writer, yielded) = writer((1..=10_000).collect(), true, reader);
    let (_stop, stop_writer) = stop();
    let query = stop_writer.query.clone();
    let ctx = Arc::new(TaskContext::default());
    let written = tokio::spawn(writer.run(ctx, stop_writer));
    yielded.notified().await;
    query.cancel();
    let inputs_ended = tokio::time::timeout(Duration::from_secs(5), written)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(!inputs_ended);
}

#[tokio::test(start_paused = true)]
async fn a_writer_whose_inputs_ended_waits_for_no_reader_once_its_query_ends() {
    // Without rows, with some left in the batch in progress, and with a batch queued.
    // Repeated, as a writer finds its reader gone and its query ended in either order.
    for rows in [0, 3, 10_000].repeat(8) {
        let (_, reader) = oneshot::channel();
        let (mut writer, _) = writer((0..rows).collect(), false, reader);
        // As a worker's writer does, whose registry lets go of the readers yet to come.
        writer.readers = writer.exchanges.claim(&writer.key, 1).unwrap();
        let (_stop, stop_writer) = stop();
        let query = stop_writer.query.clone();
        let (exchanges, key) = (Arc::clone(&writer.exchanges), writer.key.clone());
        let ctx = Arc::new(TaskContext::default());
        let held = Arc::downgrade(&ctx);
        let written = tokio::spawn(writer.run(ctx, stop_writer));
        // The inputs end within moments, and the reader may still come.
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(!written.is_finished(), "{rows} rows");
        query.cancel();
        let inputs_ended = tokio::time::timeout(Duration::from_secs(1), written)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        // The stage's inputs did run to their end, and what it counted is exact.
        assert!(inputs_ended, "{rows} rows");
        assert!(held.upgrade().is_none(), "{rows} rows");
        // A reader that comes after all is told at once.
        let (late, sender) = stream().await;
        exchanges.attach(key, 1, 0, sender);
        let read = receive(late, schema()).collect::<Vec<_>>().await;
        assert!(
            matches!(read.as_slice(), [Err(e)] if e.to_string().contains("the query ended")),
            "{read:?}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn a_writer_whose_inputs_ended_waits_for_a_reader_while_its_query_runs() {
    let (attach, reader) = oneshot::channel();
    let (writer, _) = writer((0..10_000).collect(), false, reader);
    let (_stop, stop_writer) = stop();
    let ctx = Arc::new(TaskContext::default());
    let written = tokio::spawn(writer.run(ctx, stop_writer));
    tokio::time::sleep(Duration::from_secs(20)).await;
    let (receiver, stream) = stream().await;
    assert!(attach.send(stream).is_ok());
    let rows: usize = receive(receiver, schema())
        .map(|batch| batch.unwrap().num_rows())
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .sum();
    assert_eq!(rows, 10_000);
    assert!(written.await.unwrap().unwrap());
}

#[tokio::test]
async fn a_writer_whose_inputs_fail_as_its_query_ends_was_stopped() {
    // The writer finds both, and looks at either first.
    for _ in 0..32 {
        let (_receiver, stream) = stream().await;
        let (_stop, stop_writer) = stop();
        let rest = Rest::EndsQuery(stop_writer.query.clone());
        let (writer, _) = writer_then(vec![], rest, vec![attached(stream)]);
        let ctx = Arc::new(TaskContext::default());
        assert!(!writer.run(ctx, stop_writer).await.unwrap());
    }
}

#[tokio::test]
async fn a_writer_drops_the_rows_of_a_reader_that_cancelled() {
    // One part completes several batches for a partition whose reader has cancelled.
    let ctx = Arc::new(TaskContext::default());
    let rows = 5 * ctx.session_config().batch_size() as i64 / 2;
    let (receiver, stream) = stream().await;
    let cancelled = stream.cancellation();
    drop(receiver);
    cancelled.cancelled().await;
    let (writer, _) = writer((0..rows).collect(), false, attached(stream));
    let (_stop, stop_writer) = stop();
    writer.run(ctx, stop_writer).await.unwrap();
}

#[tokio::test]
async fn a_writer_stops_once_its_only_reader_has_cancelled() {
    // The input never ends, and neither would the writer, which holds the few rows until it
    // has a batch of them: its reader needs none, and says so.
    let (receiver, sender) = stream().await;
    let (writer, yielded) = writer(vec![1, 2, 3], true, attached(sender));
    let (_stop, stop_writer) = stop();
    let exchanges = Arc::clone(&writer.exchanges);
    let key = writer.key.clone();
    let ctx = Arc::new(TaskContext::default());
    let written = tokio::spawn(writer.run(ctx, stop_writer));
    yielded.notified().await;
    drop(receiver);
    let inputs_ended = tokio::time::timeout(Duration::from_secs(5), written)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(!inputs_ended);
    // A reader that came now for the rows, which were not computed, would be told at once.
    let (late, sender) = stream().await;
    exchanges.attach(key, 1, 0, sender);
    let read = receive(late, schema()).collect::<Vec<_>>().await;
    assert!(
        matches!(read.as_slice(), [Err(e)] if e.to_string().contains("no worker reads")),
        "{read:?}"
    );
}

#[tokio::test]
async fn a_writer_stops_for_a_reader_that_comes_only_to_cancel() {
    // The reader of a worker that took what it computes of the exchange from what an earlier
    // query kept: it opens its stream and drops it, after the writer has started.
    let (attach, reader) = oneshot::channel();
    let (writer, yielded) = writer(vec![1, 2, 3], true, reader);
    let (_stop, stop_writer) = stop();
    let ctx = Arc::new(TaskContext::default());
    let written = tokio::spawn(writer.run(ctx, stop_writer));
    yielded.notified().await;
    let (receiver, stream) = stream().await;
    drop(receiver);
    attach.send(stream).unwrap();
    let inputs_ended = tokio::time::timeout(Duration::from_secs(5), written)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(!inputs_ended);
}

#[tokio::test]
async fn a_writer_runs_while_the_reader_of_any_partition_is_left() {
    let (first, first_stream) = stream().await;
    let (second, second_stream) = stream().await;
    let readers = vec![attached(first_stream), attached(second_stream)];
    let (writer, yielded) = writer_of((0..100).collect(), true, readers);
    let (_stop, stop_writer) = stop();
    let ctx = Arc::new(TaskContext::default());
    let mut written = tokio::spawn(writer.run(ctx, stop_writer));
    yielded.notified().await;
    drop(first);
    let running = tokio::time::timeout(Duration::from_millis(300), &mut written).await;
    assert!(running.is_err(), "the writer stopped with a reader left");
    drop(second);
    tokio::time::timeout(Duration::from_secs(5), written)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn a_reader_left_gets_its_rows_when_another_has_cancelled() {
    let (first, first_stream) = stream().await;
    let (second, second_stream) = stream().await;
    let cancelled = first_stream.cancellation();
    drop(first);
    cancelled.cancelled().await;
    let readers = vec![attached(first_stream), attached(second_stream)];
    let (writer, _) = writer_of((0..100).collect(), false, readers);
    let (_stop, stop_writer) = stop();
    let ctx = Arc::new(TaskContext::default());
    let written = tokio::spawn(writer.run(ctx, stop_writer));
    let rows: usize = receive(second, schema())
        .map(|batch| batch.unwrap().num_rows())
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .sum();
    // The rows of its partition, of the hundred in two.
    assert!(rows > 0 && rows < 100, "{rows}");
    written.await.unwrap().unwrap();
}

#[tokio::test]
async fn a_reader_that_attaches_after_its_writer_failed_gets_its_error() {
    let exchanges = ExchangeRegistry::default();
    let key = ExchangeKey {
        query: "q".into(),
        attempt: 0,
        exchange: 1,
    };
    let reason = "the query is short of memory";
    let error = DataFusionError::ResourcesExhausted(reason.into());
    exchanges.fail(&key, &Arc::new(error));
    let (receiver, stream) = stream().await;
    exchanges.attach(key, 1, 0, stream);
    let read = receive(receiver, schema()).collect::<Vec<_>>().await;
    assert_eq!(read.len(), 1, "{read:?}");
    let error = read.into_iter().next().unwrap().unwrap_err();
    assert!(!UnavailableError::caused(&error), "{error}");
    assert!(matches!(error, DataFusionError::ResourcesExhausted(_)));
    assert!(error.to_string().contains(reason), "{error}");
}

#[tokio::test]
async fn a_writer_stops_once_the_reader_of_every_partition_has_taken_a_batch_and_left() {
    // A session that reuses nothing, whose stages stop at a limit: each reader drops its stream
    // after one batch of an input that never ends.
    let ctx = Arc::new(TaskContext::default());
    let rows = 8 * ctx.session_config().batch_size() as i64;
    let (first, first_stream) = stream().await;
    let (second, second_stream) = stream().await;
    let readers = vec![attached(first_stream), attached(second_stream)];
    let (writer, _) = writer_of((0..rows).collect(), true, readers);
    let (exchanges, key) = (Arc::clone(&writer.exchanges), writer.key.clone());
    let (_stop, stop_writer) = stop();
    let written = tokio::spawn(writer.run(ctx, stop_writer));
    for receiver in [first, second] {
        let mut read = Box::pin(receive(receiver, schema()));
        assert!(read.next().await.unwrap().is_ok());
    }
    // The writer stopped its input, and nothing failed.
    tokio::time::timeout(Duration::from_secs(5), written)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let (late, sender) = stream().await;
    exchanges.attach(key, 2, 0, sender);
    let read = receive(late, schema()).collect::<Vec<_>>().await;
    assert!(
        matches!(read.as_slice(), [Err(e)] if e.to_string().contains("no worker reads")),
        "{read:?}"
    );
}

/// How a writer that has sent a reader rows is cut short before it has sent them all.
#[derive(Debug, Clone, Copy)]
enum Cut {
    /// The task that started the writer failed.
    Failed,
    /// The query ended on the coordinator.
    Ended,
    /// The writer was dropped as it ran, as when its worker shuts down.
    Aborted,
    /// The connection to the writer's worker was lost.
    Lost,
}

#[tokio::test]
async fn a_reader_of_a_writer_cut_short_gets_an_error_and_no_end_of_its_rows() {
    for cut in [Cut::Failed, Cut::Ended, Cut::Aborted, Cut::Lost] {
        // The reader gets one batch of an input that holds more and never ends.
        let ctx = Arc::new(TaskContext::default());
        let rows = 3 * ctx.session_config().batch_size() as i64 / 2;
        let (receiver, sender, connection) = connected_stream().await;
        let (writer, _) = writer((0..rows).collect(), true, attached(sender));
        let (stop, stop_writer) = stop();
        let query = stop_writer.query.clone();
        let written = tokio::spawn(writer.run(ctx, stop_writer));
        let mut read = Box::pin(receive(receiver, schema()));
        assert!(read.next().await.unwrap().is_ok(), "{cut:?}");
        match cut {
            Cut::Failed => {
                let error = DataFusionError::Execution("the task failed".into());
                stop.send(Some(Arc::new(error))).unwrap();
            }
            Cut::Ended => query.cancel(),
            Cut::Aborted => written.abort(),
            Cut::Lost => connection.close(),
        }
        let rest = read.collect::<Vec<_>>().await;
        assert!(matches!(rest.as_slice(), [Err(_)]), "{cut:?}: {rest:?}");
        // What was lost with a worker may run again elsewhere.
        let error = rest.into_iter().next().unwrap().unwrap_err();
        let lost = matches!(cut, Cut::Aborted | Cut::Lost);
        assert_eq!(UnavailableError::caused(&error), lost, "{cut:?}: {error}");
    }
}

#[tokio::test]
async fn a_reader_of_a_writer_whose_input_fails_gets_the_error_and_no_end_of_its_rows() {
    let (receiver, sender) = stream().await;
    let (writer, _) = writer_then(vec![1, 2, 3], Rest::Fails, vec![attached(sender)]);
    let (_stop, stop_writer) = stop();
    let written = tokio::spawn(writer.run(Arc::new(TaskContext::default()), stop_writer));
    let read = receive(receiver, schema()).collect::<Vec<_>>().await;
    let last = read.last().unwrap().as_ref().unwrap_err();
    assert!(last.to_string().contains("the input failed"), "{read:?}");
    assert!(written.await.unwrap().is_err());
}

/// A worker that produces exchange 1 of query `q` in two partitions, from an input that never
/// ends: its address, and how its writer ends. It drops the first connection made to it if
/// `drops_first_connection`.
async fn producer(
    drops_first_connection: bool,
) -> (String, JoinHandle<datafusion::common::Result<bool>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let exchanges = Arc::new(ExchangeRegistry::default());
    let (mut writer, _) = writer_of(vec![1, 2, 3], true, vec![]);
    writer.readers = exchanges.claim(&writer.key, 2).unwrap();
    writer.exchanges = Arc::clone(&exchanges);
    let (_, stop_writer) = stop();
    let written = tokio::spawn(writer.run(Arc::new(TaskContext::default()), stop_writer));
    tokio::spawn(async move {
        if drops_first_connection {
            drop(listener.accept().await.unwrap());
        }
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            let secret = Secret::new(b"s");
            let connection = Connection::accept(stream, &secret, &Handle::current())
                .await
                .unwrap();
            let (_mux, mut control) = Mux::new(connection);
            let exchanges = Arc::clone(&exchanges);
            tokio::spawn(async move {
                while let Some(ControlFrame { frame, stream }) = control.recv().await {
                    let read = frame.decode_message::<ShuffleRead>().unwrap();
                    let key = ExchangeKey {
                        query: read.query_id,
                        attempt: read.attempt,
                        exchange: read.exchange,
                    };
                    let (count, partition) = (read.partition_count, read.partition);
                    exchanges.attach(key, count as usize, partition as usize, stream.unwrap());
                }
            });
        }
    });
    (address, written)
}

/// The address of a worker that drops every connection made to it.
async fn unreachable() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        loop {
            drop(listener.accept().await);
        }
    });
    address
}

/// The reader of both partitions of exchange 1 of query `q` from `producers`, each a
/// worker and its address.
fn reader_of(producers: &[(&str, &str)]) -> Arc<dyn ExecutionPlan> {
    let task = TaskInputs {
        query_id: "q".into(),
        attempt: 0,
        inputs: HashMap::new(),
        addresses: producers
            .iter()
            .map(|(worker, address)| (worker.to_string(), address.to_string()))
            .collect(),
        peers: Arc::new(Peers::new(Secret::new(b"s"), Handle::current())),
        filter_builds: vec![],
        local_filters: Arc::default(),
    };
    let input = ShuffleInput {
        exchange: 1,
        partitions: vec![0, 1],
        producers: producers
            .iter()
            .map(|(worker, _)| worker.to_string())
            .collect(),
        partition_count: 2,
        fingerprint: vec![1; 16],
        partial: false,
        filters: vec![],
        history: None,
    };
    reading_in(task, input)
}

#[tokio::test]
async fn a_reader_that_does_not_run_tells_every_producer_that_it_can_reach() {
    // The first producer cannot be reached; the second stops all the same, which it does only
    // once the reader of each of its partitions has cancelled.
    let lost = unreachable().await;
    let (address, written) = producer(false).await;
    let reader = reader_of(&[("lost", &lost), ("p", &address)]);
    reader.not_run(&Arc::new(TaskContext::default())).unwrap();
    tokio::time::timeout(Duration::from_secs(30), written)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn a_reader_that_does_not_run_tells_a_producer_again_that_it_did_not_reach() {
    let (address, written) = producer(true).await;
    let reader = reader_of(&[("p", &address)]);
    reader.not_run(&Arc::new(TaskContext::default())).unwrap();
    tokio::time::timeout(Duration::from_secs(30), written)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

/// A partition of `batches`, then of `rest`. With a `gate`, it takes a permit of the gate before
/// each batch but the first, and before the rest; `yielded` counts the batches it gave.
#[derive(Debug)]
struct Source {
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
    gate: Option<Arc<Semaphore>>,
    rest: Rest,
    yielded: Arc<AtomicUsize>,
}

impl Source {
    fn of(batches: Vec<RecordBatch>, rest: Rest) -> Self {
        Self {
            schema: wide_schema(),
            batches,
            gate: None,
            rest,
            yielded: Arc::default(),
        }
    }

    fn gated(mut self, gate: &Arc<Semaphore>) -> Self {
        self.gate = Some(Arc::clone(gate));
        self
    }
}

impl PartitionStream for Source {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        let (gate, yielded) = (self.gate.clone(), Arc::clone(&self.yielded));
        let pass = move |gate: Option<Arc<Semaphore>>| async move {
            if let Some(gate) = gate {
                gate.acquire().await.unwrap().forget();
            }
        };
        let batches = futures::stream::iter(self.batches.clone().into_iter().enumerate()).then(
            move |(index, batch)| {
                let (gate, yielded) = (gate.clone(), Arc::clone(&yielded));
                async move {
                    if index > 0 {
                        pass(gate).await;
                    }
                    yielded.fetch_add(1, Ordering::SeqCst);
                    Ok(batch)
                }
            },
        );
        let (gate, rest) = (self.gate.clone(), self.rest.clone());
        let rest = futures::stream::once(async move {
            pass(gate).await;
            rest.stream()
        })
        .flatten();
        Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.schema),
            batches.chain(rest),
        ))
    }
}

/// Rows of a key and a string of 64 bytes, as the group keys of a wide aggregate.
fn wide_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int64, false),
        Field::new("s", DataType::Utf8, false),
    ]))
}

/// A batch of the rows of `keys`, whose strings are the rows' `ids`.
fn wide_batch(
    keys: impl IntoIterator<Item = i64>,
    ids: impl IntoIterator<Item = i64>,
) -> RecordBatch {
    let strings = ids.into_iter().map(|id| format!("{id:064}"));
    RecordBatch::try_new(
        wide_schema(),
        vec![
            Arc::new(Int64Array::from_iter_values(keys)),
            Arc::new(StringArray::from_iter_values(strings)),
        ],
    )
    .unwrap()
}

/// A key of each of `partitions` exchange partitions.
fn partition_keys(partitions: usize) -> Vec<i64> {
    let candidates = wide_batch(0..10_000, 0..10_000);
    let (mut hashes, mut ids) = (vec![], vec![]);
    let exprs: Vec<datafusion::physical_expr::PhysicalExprRef> =
        vec![Arc::new(Column::new("a", 0))];
    hash_partition_ids(&exprs, &candidates, partitions, &mut hashes, &mut ids).unwrap();
    (0..partitions as u32)
        .map(|partition| ids.iter().position(|id| *id == partition).unwrap() as i64)
        .collect()
}

/// A writer, under exchange key `query`, of `sources`, each an input, in as many partitions as
/// it has `readers`.
fn writer_over(
    query: &str,
    sources: Vec<Source>,
    readers: Vec<oneshot::Receiver<StreamSender>>,
) -> ShuffleWriter {
    let partitions = sources
        .into_iter()
        .map(|source| Arc::new(source) as Arc<dyn PartitionStream>)
        .collect();
    let plan =
        StreamingTableExec::try_new(wide_schema(), partitions, None, vec![], false, None).unwrap();
    let (mut writer, _) = writer_of(vec![], false, readers);
    writer.key.query = query.into();
    writer.plan = Arc::new(plan);
    writer
}

/// Where the work of the partitions of the writer of `query` was done, over all its partitions.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct Done {
    batches_encoded_by_inputs: usize,
    batches_encoded_by_writers: usize,
}

fn done(query: &str) -> Done {
    let partitions = PARTITIONS.lock().unwrap();
    let (_, buffers) = partitions
        .iter()
        .find(|(key, _)| key.query == query)
        .unwrap();
    let mut done = Done::default();
    for buffer in buffers {
        let work = &buffer.work;
        done.batches_encoded_by_inputs += work.batches_encoded_by_inputs.load(Ordering::SeqCst);
        done.batches_encoded_by_writers += work.batches_encoded_by_writer.load(Ordering::SeqCst);
    }
    done
}

/// Reads a partition to its end, adding a permit to `gate` for each batch read, and returns
/// its rows.
async fn read_partition(
    receiver: StreamReceiver,
    gate: Option<Arc<Semaphore>>,
) -> Vec<RecordBatch> {
    let mut read = Box::pin(receive(receiver, wide_schema()));
    let mut batches = vec![];
    while let Some(batch) = read.next().await {
        batches.push(batch.unwrap());
        if let Some(gate) = &gate {
            gate.add_permits(1);
        }
    }
    batches
}

/// One input's batches, each of a full batch of rows of one key, the partitions' in turn, read
/// by `partitions` readers that let the input on once they have each batch: every writer is
/// idle when the input hands it a batch.
async fn route_one_batch_at_a_time(query: &str, partitions: usize) -> Done {
    let ctx = Arc::new(TaskContext::default());
    let batch_size = ctx.session_config().batch_size();
    let keys = partition_keys(partitions);
    let batches = (0..8 * partitions)
        .map(|index| {
            let key = keys[index % partitions];
            let first = (index * batch_size) as i64;
            wide_batch(
                std::iter::repeat_n(key, batch_size),
                first..first + batch_size as i64,
            )
        })
        .collect::<Vec<_>>();
    let gate = Arc::new(Semaphore::new(0));
    let (mut receivers, mut readers) = (vec![], vec![]);
    for _ in 0..partitions {
        let (receiver, sender) = stream().await;
        receivers.push(receiver);
        readers.push(attached(sender));
    }
    let source = Source::of(batches, Rest::Ends).gated(&gate);
    let writer = writer_over(query, vec![source], readers);
    let (_stop, stop_writer) = stop();
    let written = tokio::spawn(writer.run(ctx, stop_writer));
    let reads = receivers
        .into_iter()
        .map(|receiver| tokio::spawn(read_partition(receiver, Some(Arc::clone(&gate)))));
    let mut rows = 0;
    for read in reads.collect::<Vec<_>>() {
        rows += read
            .await
            .unwrap()
            .iter()
            .map(RecordBatch::num_rows)
            .sum::<usize>();
    }
    written.await.unwrap().unwrap();
    assert_eq!(rows, 8 * partitions * batch_size);
    done(query)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lone_input_leaves_the_encoding_of_its_batches_to_idle_writers() {
    // The input that routes all of a stage's rows, as after a selective filter on clustered
    // data: the writers have nothing else to do, and the input encodes nothing.
    let query = "a_lone_input_leaves_the_encoding_of_its_batches_to_idle_writers";
    let done = route_one_batch_at_a_time(query, 8).await;
    let expected = Done {
        batches_encoded_by_inputs: 0,
        batches_encoded_by_writers: 64,
    };
    assert_eq!(done, expected);
}

#[tokio::test]
async fn an_input_leaves_encoding_to_idle_writers_on_a_runtime_of_one_thread_too() {
    let query = "an_input_leaves_encoding_to_idle_writers_on_a_runtime_of_one_thread_too";
    let done = route_one_batch_at_a_time(query, 3).await;
    let expected = Done {
        batches_encoded_by_inputs: 0,
        batches_encoded_by_writers: 24,
    };
    assert_eq!(done, expected);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn inputs_encode_the_batches_of_a_single_partition_whose_writer_falls_behind() {
    // Many inputs gathered into one partition, whose reader is slow: the writer only sends, as
    // long as it has something queued, and the inputs encode.
    let query = "inputs_encode_the_batches_of_a_single_partition_whose_writer_falls_behind";
    let ctx = Arc::new(TaskContext::default());
    let batch_size = ctx.session_config().batch_size() as i64;
    let sources = (0..16)
        .map(|input| {
            let batches = (0..8)
                .map(|batch| {
                    let first = (input * 8 + batch) * batch_size;
                    wide_batch(first..first + batch_size, first..first + batch_size)
                })
                .collect();
            Source::of(batches, Rest::Ends)
        })
        .collect();
    let (receiver, sender) = stream().await;
    let writer = writer_over(query, sources, vec![attached(sender)]);
    let (_stop, stop_writer) = stop();
    let written = tokio::spawn(writer.run(ctx, stop_writer));
    let mut read = Box::pin(receive(receiver, wide_schema()));
    let mut rows = 0;
    while let Some(batch) = read.next().await {
        rows += batch.unwrap().num_rows();
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    written.await.unwrap().unwrap();
    assert_eq!(rows as i64, 16 * 8 * batch_size);
    let done = done(query);
    assert!(
        done.batches_encoded_by_inputs > done.batches_encoded_by_writers,
        "{done:?}"
    );
    assert_eq!(
        done.batches_encoded_by_inputs + done.batches_encoded_by_writers,
        16 * 8,
        "{done:?}"
    );
}

/// What a writer's reader does while the writer's queue fills.
#[derive(Debug, Clone, Copy)]
enum Stalled {
    /// It never attaches.
    Absent,
    /// It attaches and reads nothing.
    NotReading,
}

/// How a writer whose queue is full is cut short.
#[derive(Debug, Clone, Copy)]
enum Halt {
    /// The reader cancels.
    ReaderCancels,
    /// The query ends on the coordinator.
    QueryEnds,
    /// The task that started the writer fails.
    TaskFails,
    /// Another input fails.
    InputFails,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_writer_whose_reader_stalls_holds_a_bounded_queue_and_stops_with_batches_of_either_form_in_flight()
 {
    for stalled in [Stalled::Absent, Stalled::NotReading] {
        for cut in [
            Halt::ReaderCancels,
            Halt::QueryEnds,
            Halt::TaskFails,
            Halt::InputFails,
        ] {
            stall_and_stop(stalled, cut).await;
        }
    }
}

async fn stall_and_stop(stalled: Stalled, cut: Halt) {
    let query = format!("stall_and_stop {stalled:?} {cut:?}");
    let ctx = Arc::new(TaskContext::default());
    let batch_size = ctx.session_config().batch_size() as i64;
    let batches = (0..64)
        .map(|batch| {
            let first = batch * batch_size;
            wide_batch(first..first + batch_size, first..first + batch_size)
        })
        .collect();
    let flooding = Source::of(batches, Rest::Never);
    let yielded = Arc::clone(&flooding.yielded);
    // An input that fails once it is let on.
    let failing_gate = Arc::new(Semaphore::new(0));
    let failing = Source::of(vec![], Rest::Fails).gated(&failing_gate);
    let (receiver, sender) = stream().await;
    let (attach, reader) = oneshot::channel();
    let (mut receiver, mut attach) = match stalled {
        Stalled::Absent => (None, Some(attach)),
        Stalled::NotReading => {
            attach.send(sender).unwrap();
            (Some(receiver), None)
        }
    };
    let writer = writer_over(&query, vec![flooding, failing], vec![reader]);
    let (exchanges, key) = (Arc::clone(&writer.exchanges), writer.key.clone());
    let (stop, stop_writer) = stop();
    let ended = stop_writer.query.clone();
    let written = tokio::spawn(writer.run(ctx, stop_writer));
    // The queue fills, and the input stops for it.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let held = yielded.load(Ordering::SeqCst);
    assert!(
        held <= QUEUED_BATCHES + 2,
        "{query}: the input yielded {held} batches"
    );
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(yielded.load(Ordering::SeqCst), held, "{query}");
    let done = done(&query);
    // The writer took the first batch as it was; the inputs encoded what the queue holds.
    assert!(
        done.batches_encoded_by_inputs >= QUEUED_BATCHES,
        "{query}: {done:?}"
    );
    assert_eq!(
        done.batches_encoded_by_writers,
        match stalled {
            Stalled::Absent => 0,
            Stalled::NotReading => 1,
        },
        "{query}: {done:?}"
    );
    match cut {
        Halt::ReaderCancels => match (receiver.take(), attach.take()) {
            (Some(receiver), _) => drop(receiver),
            (None, Some(attach)) => {
                let (late, sender) = stream().await;
                drop(late);
                attach.send(sender).unwrap();
            }
            (None, None) => unreachable!(),
        },
        Halt::QueryEnds => ended.cancel(),
        Halt::TaskFails => {
            let error = DataFusionError::Execution("the task failed".into());
            stop.send(Some(Arc::new(error))).unwrap();
        }
        Halt::InputFails => failing_gate.add_permits(1),
    }
    let written = tokio::time::timeout(Duration::from_secs(5), written).await;
    assert!(written.is_ok(), "{query}: the writer did not stop");
    let written = written.unwrap().unwrap();
    match cut {
        Halt::ReaderCancels | Halt::QueryEnds | Halt::TaskFails => {
            assert!(written.is_ok(), "{query}: {written:?}");
        }
        Halt::InputFails => assert!(written.is_err(), "{query}"),
    }
    if matches!(cut, Halt::ReaderCancels) {
        return;
    }
    // The reader gets the rows that were sent and an error, and no end of its rows.
    let receiver = match receiver {
        Some(receiver) => receiver,
        None => {
            let (late, sender) = stream().await;
            exchanges.attach(key, 1, 0, sender);
            late
        }
    };
    let read = receive(receiver, wide_schema()).collect::<Vec<_>>().await;
    assert!(
        matches!(read.last(), Some(Err(_))),
        "{query}: {:?}",
        read.iter()
            .map(|batch| batch.as_ref().map(RecordBatch::num_rows))
            .collect::<Vec<_>>()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_row_reaches_its_partition_once_whichever_side_encodes_it() {
    // One input routes most rows and runs on after the others end; some readers are slow, so
    // that some writers are busy and others idle.
    let ctx = Arc::new(TaskContext::default());
    let batch_size = ctx.session_config().batch_size();
    let mut all = Done::default();
    for round in 0..12 {
        let partitions = [1, 3, 8][round % 3];
        let query = format!("every_row_reaches_its_partition_once {round}");
        let mut next = 0;
        let mut batch = |rows: usize| {
            let first = next;
            next += rows as i64;
            wide_batch(first..next, first..next)
        };
        let mut sources = vec![];
        // The hot input's batches are of uneven sizes, so that parts and batches do not align.
        let hot = (0..40)
            .map(|index| batch(batch_size / 3 + index * 97))
            .collect();
        sources.push(Source::of(hot, Rest::Ends));
        for input in 0..7 {
            let small = (0..input).map(|index| batch(100 + index * 1000)).collect();
            sources.push(Source::of(small, Rest::Ends));
        }
        let rows = next;
        let (mut receivers, mut readers) = (vec![], vec![]);
        for _ in 0..partitions {
            let (receiver, sender) = stream().await;
            receivers.push(receiver);
            readers.push(attached(sender));
        }
        let writer = writer_over(&query, sources, readers);
        let (_stop, stop_writer) = stop();
        let written = tokio::spawn(writer.run(Arc::clone(&ctx), stop_writer));
        let reads = receivers
            .into_iter()
            .enumerate()
            .map(|(partition, receiver)| {
                tokio::spawn(async move {
                    let mut read = Box::pin(receive(receiver, wide_schema()));
                    let mut batches = vec![];
                    while let Some(batch) = read.next().await {
                        batches.push(batch.unwrap());
                        if partition % 2 == 1 {
                            tokio::time::sleep(Duration::from_millis(1)).await;
                        }
                    }
                    (partition, batches)
                })
            });
        let mut seen = vec![0u8; rows as usize];
        for read in reads.collect::<Vec<_>>() {
            let (partition, batches) = read.await.unwrap();
            for batch in batches {
                let (mut hashes, mut ids) = (vec![], vec![]);
                let exprs: Vec<datafusion::physical_expr::PhysicalExprRef> =
                    vec![Arc::new(Column::new("a", 0))];
                hash_partition_ids(&exprs, &batch, partitions, &mut hashes, &mut ids).unwrap();
                assert!(ids.iter().all(|id| *id as usize == partition), "{query}");
                let keys = batch.column(0).as_primitive::<Int64Type>();
                let strings = batch.column(1).as_string::<i32>();
                for (key, string) in keys.values().iter().zip(strings.iter()) {
                    assert_eq!(string.unwrap(), format!("{key:064}"), "{query}");
                    seen[*key as usize] += 1;
                }
            }
        }
        written.await.unwrap().unwrap();
        let missing = seen.iter().filter(|seen| **seen == 0).count();
        let repeated = seen.iter().filter(|seen| **seen > 1).count();
        assert_eq!((missing, repeated), (0, 0), "{query}");
        let done = done(&query);
        all.batches_encoded_by_inputs += done.batches_encoded_by_inputs;
        all.batches_encoded_by_writers += done.batches_encoded_by_writers;
    }
    // Each side encoded some batches, over the rounds.
    assert!(all.batches_encoded_by_inputs > 0, "{all:?}");
    assert!(all.batches_encoded_by_writers > 0, "{all:?}");
}

#[tokio::test]
async fn an_input_keeps_row_order_across_grouped_and_independent_batches() {
    let ctx = Arc::new(TaskContext::default());
    let size = ctx.session_config().batch_size();
    for partitions in [1, 3, 8] {
        let query = format!("mixed input sizes {partitions}");
        let keys = partition_keys(partitions);
        let mut next = 0;
        // The first full batch must follow the short prefix. The next two can each go
        // straight to the partitions. Only end of input flushes the last few rows.
        let batches = [17, 0, size, size, size, 9]
            .into_iter()
            .map(|len| {
                let rows = next..next + len;
                next += len;
                wide_batch(
                    rows.clone().map(|i| keys[i % partitions]),
                    rows.map(|i| i as i64),
                )
            })
            .collect();
        let mut readers = vec![];
        let mut reads = vec![];
        for _ in 0..partitions {
            let (receiver, sender) = stream().await;
            readers.push(attached(sender));
            reads.push(tokio::spawn(read_partition(receiver, None)));
        }
        let writer = writer_over(&query, vec![Source::of(batches, Rest::Ends)], readers);
        let (_stop, stop_writer) = stop();
        writer.run(Arc::clone(&ctx), stop_writer).await.unwrap();
        for (partition, read) in reads.into_iter().enumerate() {
            let mut expected = (partition..next).step_by(partitions);
            for batch in read.await.unwrap() {
                assert_eq!(batch.schema(), wide_schema());
                for value in batch.column(1).as_string::<i32>() {
                    let id = expected.next().unwrap();
                    assert_eq!(value.unwrap(), format!("{id:064}"));
                }
            }
            assert_eq!(expected.next(), None);
        }
    }
}
