//! The reading side of an exchange: a plan node that streams this worker's partitions of it from
//! every worker that produces it.
//!
//! The rows of an exchange follow from the plan that feeds it, over the files that all of its
//! producers read, and from how they are partitioned: the coordinator, which knows both, sends
//! their fingerprint with the task, and the reader's is that with the partitions it reads. What
//! a worker computes from its partitions it then keeps for later queries, and a reader under a
//! node that took its rows cancels its streams, so that producers that no worker reads stop.

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{DataFusionError, Result, Statistics, exec_datafusion_err, internal_err};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::{EquivalenceProperties, Partitioning, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{
    Boundedness, EmissionType, EvaluationType, SchedulingType,
};
use datafusion::physical_plan::fingerprint::{
    Fingerprint, Fingerprinter, NoFingerprint, NodeFingerprint,
};
use datafusion::physical_plan::metrics::{BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet};
use datafusion::physical_plan::statistics::StatisticsArgs;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties,
    ReplaceChildrenOptions,
};
use futures::stream::BoxStream;
use futures::{Stream, StreamExt, TryStreamExt};
use lakeserve_memory::Tracked;
use lakeserve_mesh::proto::{ShuffleInput, ShuffleRead};
use lakeserve_mesh::{Frame, FrameKind, MeshError, StreamReceiver};
use prost::Message;

use super::TaskInputs;
use crate::error::{without_kind_prefix, worker_lost};
use crate::ipc::BatchDecoder;
use crate::runtime_filter::unread_filter_parts;
use crate::stage_input::{StageInputExec, exchanged, of_whole};

/// Replaces the stage inputs that stand for exchanges with readers of them.
pub(crate) fn bind_inputs(
    plan: Arc<dyn ExecutionPlan>,
    task: &Arc<TaskInputs>,
) -> Result<Arc<dyn ExecutionPlan>> {
    plan.transform_up(|node| {
        let Some(input) = node.downcast_ref::<StageInputExec<usize>>() else {
            return Ok(Transformed::no(node));
        };
        let exchange = *input.input() as u32;
        let Some(read) = task.inputs.get(&exchange) else {
            return internal_err!("no input for exchange {exchange}");
        };
        // The reader keeps what the coordinator found of the exchange's rows, so that the nodes
        // above it, rebuilt on it, plan as they did, and what it estimated of them.
        let reader = ShuffleReaderExec::new(
            Arc::clone(task),
            exchange,
            Arc::clone(read),
            exchanged(node.properties().equivalence_properties()),
            Arc::clone(input.estimates()),
        );
        Ok(Transformed::yes(Arc::new(reader) as Arc<dyn ExecutionPlan>))
    })
    .map(|t| t.data)
}

/// Whether `node` reads an exchange: its rows are what the stages that feed it computed.
pub(crate) fn reads_exchange(node: &Arc<dyn ExecutionPlan>) -> bool {
    node.is::<ShuffleReaderExec>()
}

/// What `node` reads of an exchange, if it reads one.
pub(crate) fn exchange_read(node: &dyn ExecutionPlan) -> Option<&ShuffleInput> {
    node.downcast_ref::<ShuffleReaderExec>()
        .map(|reader| reader.input.as_ref())
}

/// Reads this worker's partitions of an exchange from every worker that produces it.
pub(crate) struct ShuffleReaderExec {
    task: Arc<TaskInputs>,
    exchange: u32,
    input: Arc<ShuffleInput>,
    statistics: Arc<Statistics>,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl std::fmt::Debug for ShuffleReaderExec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ShuffleReaderExec")
            .field("exchange", &self.exchange)
            .field("partitions", &self.input.partitions)
            .finish()
    }
}

impl ShuffleReaderExec {
    fn new(
        task: Arc<TaskInputs>,
        exchange: u32,
        input: Arc<ShuffleInput>,
        equivalence: EquivalenceProperties,
        statistics: Arc<Statistics>,
    ) -> Self {
        // Streams are opened eagerly and yield as channel receivers do.
        let properties = PlanProperties::new(
            equivalence,
            Partitioning::UnknownPartitioning(input.partitions.len()),
            EmissionType::Incremental,
            Boundedness::Bounded,
        )
        .with_scheduling_type(SchedulingType::Cooperative)
        .with_evaluation_type(EvaluationType::Eager);
        Self {
            task,
            exchange,
            input,
            statistics,
            properties: Arc::new(properties),
            metrics: ExecutionPlanMetricsSet::new(),
        }
    }
}

impl DisplayAs for ShuffleReaderExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        match t {
            DisplayFormatType::Default | DisplayFormatType::Verbose => write!(
                f,
                "ShuffleReaderExec: exchange={}, partitions={:?}, producers={}",
                self.exchange,
                self.input.partitions,
                self.input.producers.len()
            ),
            DisplayFormatType::TreeRender => write!(f, "exchange={}", self.exchange),
        }
    }
}

impl ExecutionPlan for ShuffleReaderExec {
    fn name(&self) -> &'static str {
        "ShuffleReaderExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn fingerprint(&self, state: &mut Fingerprinter) -> Result<NodeFingerprint, NoFingerprint> {
        // The number of the exchange is its place in the plan of one query, and the producers
        // are whichever workers read the files: the rows are the same without them.
        let Self {
            task: _,
            exchange: _,
            input,
            // Estimates, by which the nodes above were planned: the rows are the same.
            statistics: _,
            properties: _,
            metrics: _,
        } = self;
        let ShuffleInput {
            exchange: _,
            partitions,
            producers: _,
            partition_count,
            fingerprint,
            partial,
            filters,
            // What the history keys the rows as.
            history: _,
        } = input.as_ref();
        let Ok(fingerprint) = <[u8; 16]>::try_from(fingerprint.as_slice()) else {
            return Err(NoFingerprint::new(
                "reads an exchange whose rows have no fingerprint",
            ));
        };
        state.write_fingerprint(&Fingerprint::from_bytes(fingerprint));
        state.write_u64(u64::from(*partition_count));
        state.write_usize(partitions.len());
        for partition in partitions {
            state.write_u64(u64::from(*partition));
        }
        // A reader that producers filter for has a fingerprint only under the join that builds
        // the filter: which rows pass depends on when the filter arrives.
        for filter in filters {
            state.write_dynamic(*filter);
        }
        Ok(match partial {
            true => NodeFingerprint::Partial,
            false => NodeFingerprint::Deterministic,
        })
    }

    fn partitions_by_fingerprint(&self) -> bool {
        // Each partition is one of the partitions of the exchange that the fingerprint names,
        // in their order.
        true
    }

    fn not_run(&self, _context: &Arc<TaskContext>) -> Result<()> {
        // A stream that is opened and dropped is cancelled: the writers of the partitions drop
        // their rows instead of waiting for a reader, and stop once no worker reads any. Each
        // producer is told on its own, whichever of the others cannot be.
        let (task, exchange, count) = (&self.task, self.exchange, self.input.partition_count);
        let cancels = self.input.partitions.iter().flat_map(|&partition| {
            let producers = self.input.producers.iter().cloned();
            producers.map(move |producer| {
                cancel_stream(Arc::clone(task), exchange, partition, count, producer)
            })
        });
        tokio::spawn(futures::future::join_all(cancels.collect::<Vec<_>>()));
        // The filters that this worker builds a part of for the exchange are complete without
        // the keys of rows that it does not read.
        unread_filter_parts(task, exchange);
        Ok(())
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn replace_children(
        self: Arc<Self>,
        _: Vec<Arc<dyn ExecutionPlan>>,
        _: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.replace_children(
            children,
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn statistics_from_inputs(
        &self,
        _input_stats: &[Arc<Statistics>],
        args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        Ok(of_whole(&self.statistics, &self.schema(), args))
    }

    fn execute(
        &self,
        partition: usize,
        _context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let Some(&global) = self.input.partitions.get(partition) else {
            return internal_err!("{} has no partition {partition}", self.name());
        };
        // Opened now, not when first polled, so that no writer waits for a partition read late;
        // detached, so that the streams of a reader dropped unread are opened and cancelled.
        let opened = tokio::spawn(Tracked::inheriting(open_streams(
            Arc::clone(&self.task),
            self.exchange,
            global,
            Arc::clone(&self.input),
        )));
        let schema = self.schema();
        let decoded = Arc::clone(&schema);
        let stream = futures::stream::once(async move {
            let streams = opened
                .await
                .map_err(|e| DataFusionError::ExecutionJoin(Box::new(e)))??;
            let streams = streams
                .into_iter()
                .map(|stream| receive(stream, Arc::clone(&decoded)).boxed());
            Ok::<_, DataFusionError>(futures::stream::select_all(streams))
        })
        .try_flatten();
        let stream = DecodeTimedStream {
            inner: stream.boxed(),
            metrics: BaselineMetrics::new(&self.metrics, partition),
        };
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }
}

/// Opens the streams of one exchange partition, one per producing worker.
async fn open_streams(
    task: Arc<TaskInputs>,
    exchange: u32,
    partition: u32,
    input: Arc<ShuffleInput>,
) -> Result<Vec<StreamReceiver>> {
    let mut streams = Vec::with_capacity(input.producers.len());
    for producer in &input.producers {
        let count = input.partition_count;
        streams.push(open_stream(&task, exchange, partition, count, producer).await?);
    }
    Ok(streams)
}

/// Opens the stream of one of the `partition_count` partitions of an exchange from `producer`.
async fn open_stream(
    task: &TaskInputs,
    exchange: u32,
    partition: u32,
    partition_count: u32,
    producer: &str,
) -> Result<StreamReceiver> {
    let Some(address) = task.addresses.get(producer) else {
        return internal_err!("no address for worker {producer}");
    };
    // The partitions read from one worker spread over the connections to it.
    let mux = task.peers.connect(address, partition as usize).await?;
    let stream = mux.open();
    let read = ShuffleRead {
        query_id: task.query_id.clone(),
        attempt: task.attempt,
        exchange,
        partition,
        partition_count,
    };
    mux.send(Frame::new(
        FrameKind::ShuffleRead,
        stream.id(),
        read.encode_to_vec(),
    ))
    .await
    .map_err(|e| exec_datafusion_err!("cannot read from worker {producer}: {e}"))?;
    Ok(stream)
}

/// Tells `producer` that this worker does not read `partition` of an exchange, by a stream
/// that is opened and dropped: once more if the producer cannot be reached, as one that is not
/// told waits for its reader and then fails the exchange for the workers that do read it.
async fn cancel_stream(
    task: Arc<TaskInputs>,
    exchange: u32,
    partition: u32,
    partition_count: u32,
    producer: String,
) {
    let open = || open_stream(&task, exchange, partition, partition_count, &producer);
    let opened = match open().await {
        Ok(stream) => Ok(stream),
        Err(_) => open().await,
    };
    if let Err(e) = opened {
        log::warn!(
            "query {}: cannot tell worker {producer} that partition {partition} of exchange \
             {exchange} is not read: {e}",
            task.query_id
        );
    }
}

/// The batches of `schema` on one producer's stream.
pub(super) fn receive(
    stream: StreamReceiver,
    schema: SchemaRef,
) -> impl Stream<Item = Result<RecordBatch>> {
    futures::stream::unfold(
        (stream, BatchDecoder::new(schema)),
        |(mut stream, decoder)| async move {
            let batch = match stream.next().await? {
                Ok(message) => decoder.decode(message),
                Err(e) => Err(read_error(e)),
            };
            Some((batch, (stream, decoder)))
        },
    )
}

/// The error of an exchange stream: retryable if its producer or the connection to it was lost.
fn read_error(error: MeshError) -> DataFusionError {
    if error.is_retryable() {
        return worker_lost(format!("exchange stream: {error}"));
    }
    let exhausted = error.is_resources_exhausted();
    match error {
        MeshError::Remote(error) => producer_error(&error.message, exhausted),
        error => exec_datafusion_err!("exchange stream: {error}"),
    }
}

const PRODUCER_ERROR: &str = "exchange producer: ";

/// The error of a producer that failed with `message`, out of memory or not, which names the
/// cause once when the producer failed with the error of an exchange it read.
fn producer_error(message: &str, exhausted: bool) -> DataFusionError {
    let message = without_kind_prefix(message);
    let message = if message.starts_with(PRODUCER_ERROR) {
        message.to_string()
    } else {
        format!("{PRODUCER_ERROR}{message}")
    };
    if exhausted {
        DataFusionError::ResourcesExhausted(message)
    } else {
        DataFusionError::Execution(message)
    }
}

/// A reader partition's stream, recording its output and the time spent decoding it.
struct DecodeTimedStream {
    inner: BoxStream<'static, Result<RecordBatch>>,
    metrics: BaselineMetrics,
}

impl Stream for DecodeTimedStream {
    type Item = Result<RecordBatch>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        let timer = this.metrics.elapsed_compute().timer();
        let poll = this.inner.poll_next_unpin(cx);
        timer.done();
        this.metrics.record_poll(poll)
    }
}

/// A reader of `input`, of rows of one `k` column, in a task that reads nothing else.
#[cfg(test)]
pub(crate) fn reading(input: ShuffleInput) -> Arc<dyn ExecutionPlan> {
    let task = TaskInputs {
        query_id: "q".into(),
        attempt: 0,
        inputs: std::collections::HashMap::new(),
        addresses: std::collections::HashMap::new(),
        peers: Arc::new(crate::peers::Peers::new(
            lakeserve_mesh::Secret::new(b"s"),
            tokio::runtime::Handle::current(),
        )),
        filter_builds: vec![],
        local_filters: Arc::default(),
    };
    reading_in(task, input)
}

/// A reader of `input`, of rows of one `k` column, in `task`.
#[cfg(test)]
pub(crate) fn reading_in(task: TaskInputs, input: ShuffleInput) -> Arc<dyn ExecutionPlan> {
    use datafusion::arrow::datatypes::{DataType, Field, Schema};

    let task = Arc::new(task);
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
    let exchange = input.exchange;
    Arc::new(ShuffleReaderExec::new(
        task,
        exchange,
        Arc::new(input),
        EquivalenceProperties::new(Arc::clone(&schema)),
        Arc::new(Statistics::new_unknown(&schema)),
    ))
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::physical_plan::fingerprint::{PlanFingerprint, fingerprint_plan, no_rule};

    use super::*;
    use crate::runtime_filter::filter_id;

    /// What a worker reads of `partitions` of the four of an exchange whose rows have the
    /// fingerprint of the bytes `fingerprint`.
    fn rows(fingerprint: u8, partitions: &[u32]) -> ShuffleInput {
        ShuffleInput {
            exchange: 1,
            partitions: partitions.to_vec(),
            producers: vec!["a".into()],
            partition_count: 4,
            fingerprint: vec![fingerprint; 16],
            partial: false,
            filters: vec![],
            history: None,
        }
    }

    fn of(input: ShuffleInput) -> PlanFingerprint {
        let salt = Fingerprint::from_bytes([0; 16]);
        fingerprint_plan(reading(input).as_ref(), &salt, &no_rule)
    }

    #[tokio::test]
    async fn a_reader_has_the_fingerprint_of_its_partitions_of_the_exchange() {
        let read = of(rows(1, &[0, 2]));
        assert!(read.fingerprint.is_ok(), "{read:?}");
        assert!(!read.partial && !read.any_valid);
        // Whatever the number of the exchange in its plan, and whichever workers produce it.
        let elsewhere = ShuffleInput {
            exchange: 9,
            producers: vec!["b".into(), "c".into()],
            ..rows(1, &[0, 2])
        };
        assert_eq!(read, of(elsewhere));
        // Other rows, other partitions of them, fewer of them, and those of another count.
        for other in [
            rows(2, &[0, 2]),
            rows(1, &[1, 3]),
            rows(1, &[0]),
            ShuffleInput {
                partition_count: 8,
                ..rows(1, &[0, 2])
            },
        ] {
            assert_ne!(read.fingerprint, of(other).fingerprint);
        }
        // The reader of an exchange whose rows have no fingerprint has none.
        let none = ShuffleInput {
            fingerprint: vec![],
            ..rows(1, &[0, 2])
        };
        let reason = of(none).fingerprint.unwrap_err();
        assert!(reason.reason().contains("have no fingerprint"), "{reason}");
        // The states of an aggregation, which the node that finishes it reads.
        let states = of(ShuffleInput {
            partial: true,
            ..rows(1, &[0, 2])
        });
        assert!(states.fingerprint.is_ok() && states.partial);
        // Rows that the producers filter are those of the exchange to no node but the join
        // that fills the filter.
        let filtered = of(ShuffleInput {
            filters: vec![filter_id(1, 0)],
            ..rows(1, &[0, 2])
        });
        let reason = filtered.fingerprint.unwrap_err();
        assert!(
            reason.reason().contains("a node above it fills"),
            "{reason}"
        );
    }

    #[test]
    fn a_producer_error_names_its_cause_once() {
        let first = producer_error("Execution error: no such column", false);
        let second = producer_error(&first.to_string(), false);
        assert_eq!(
            second.to_string(),
            "Execution error: exchange producer: no such column"
        );
        // A producer out of memory stays so through the readers of its readers.
        let first = producer_error("Resources exhausted: short of memory", true);
        let second = producer_error(&first.to_string(), true);
        assert!(matches!(second, DataFusionError::ResourcesExhausted(_)));
        assert_eq!(
            second.to_string(),
            "Resources exhausted: exchange producer: short of memory"
        );
    }
}
