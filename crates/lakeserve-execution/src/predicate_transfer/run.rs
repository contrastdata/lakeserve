//! One execution of a transfer tree: the leaves as the plan runs them, the filters they wait for
//! and publish, and the rows the eager leaves hold for their consumers.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::runtime::SpawnedTask;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::utils::memory::get_record_batch_memory_size;
use datafusion::common::{DataFusionError, Result, ScalarValue, internal_datafusion_err};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{Column, DynamicFilterPhysicalExpr, Literal, lit};
use datafusion::physical_expr::utils::conjunction;
use datafusion::physical_plan::filter::batch_filter;
use datafusion::physical_plan::joins::{BuildLookup, JoinBloomFilter};
use datafusion::physical_plan::metrics::{
    Count, ExecutionPlanMetricsSet, Gauge, MetricBuilder, Time,
};
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
use futures::StreamExt;
use tokio::sync::{mpsc, watch};

use super::exec::TransferLeafExec;
use super::key_filter::{KeyCollector, publish};
use super::{LeafRole, LeafSchedule, TransferLimits, TransferTree, lock};

/// What a leaf's metrics count of its part in the transfer.
#[derive(Debug, Clone)]
pub(super) struct LeafMetrics {
    /// Rows an eager leaf held for its consumer before the consumer asked.
    pub(super) held_rows: Count,
    /// Keys in the filter an eager leaf published, and the bytes of its Bloom filter.
    pub(super) keys: Count,
    pub(super) bloom_bytes: Gauge,
    /// Time spent hashing keys and building the published filter.
    pub(super) build_time: Time,
    /// Time the leaf waited for the filters of its children.
    pub(super) wait_time: Time,
    /// Whether the leaf published no filter: it ran out of its budget or failed.
    pub(super) gave_up: Count,
    /// Rows the leaf's filter removed of those its input returned.
    pub(super) rows_removed: Count,
}

impl LeafMetrics {
    pub(super) fn new(metrics: &ExecutionPlanMetricsSet) -> Self {
        Self {
            held_rows: MetricBuilder::new(metrics).global_counter("transfer_held_rows"),
            keys: MetricBuilder::new(metrics).global_counter("transfer_keys"),
            bloom_bytes: MetricBuilder::new(metrics).global_gauge("transfer_bloom_bytes"),
            build_time: MetricBuilder::new(metrics).subset_time("transfer_build_time", 0),
            wait_time: MetricBuilder::new(metrics).subset_time("transfer_wait_time", 0),
            gave_up: MetricBuilder::new(metrics).global_counter("transfer_gave_up"),
            rows_removed: MetricBuilder::new(metrics).global_counter("transfer_rows_removed"),
        }
    }
}

/// What a [`TransferLeafExec`] in the plan gives the run.
pub(super) struct LeafParts {
    pub(super) input: Arc<dyn ExecutionPlan>,
    pub(super) filter: Option<Arc<DynamicFilterPhysicalExpr>>,
    pub(super) metrics: LeafMetrics,
}

/// What an eager leaf passes its consumer for one partition.
enum Held {
    /// A batch, and the bytes of the run's reservation it holds.
    Batch(RecordBatch, usize),
    /// The rest of the input, which the consumer reads itself: the leaf stopped holding rows.
    Rest(SendableRecordBatchStream),
    /// The input ended.
    End,
    Error(DataFusionError),
}

struct LeafRun {
    schedule: LeafSchedule,
    input: Arc<dyn ExecutionPlan>,
    filter: Option<Arc<DynamicFilterPhysicalExpr>>,
    metrics: LeafMetrics,
    /// The filters the leaf's eager children published, in the order of its schedule's children.
    received: Mutex<Vec<Option<Arc<dyn PhysicalExpr>>>>,
    /// Whether every filter the leaf waits for is in.
    ready: watch::Sender<bool>,
    /// For an eager leaf, the senders its partitions' producers take and the receivers their
    /// consumers take, each once.
    senders: Mutex<Vec<Option<mpsc::UnboundedSender<Held>>>>,
    receivers: Mutex<Vec<Option<mpsc::UnboundedReceiver<Held>>>>,
    /// Whether an eager leaf stopped holding rows and collecting keys, and whether it published.
    gave_up: AtomicBool,
    published: AtomicBool,
    /// The memory of the rows an eager leaf holds, its keys and its Bloom filter.
    reservation: MemoryReservation,
    /// The Bloom filter the leaf published, let go when the run ends.
    bloom: Mutex<Option<Arc<BuildLookup<JoinBloomFilter>>>>,
}

/// One execution of a transfer tree.
pub(crate) struct Run {
    leaves: Vec<LeafRun>,
    context: Arc<TaskContext>,
    limits: TransferLimits,
    /// The tasks of the eager leaves, while any participant's stream holds them.
    driver: Mutex<DriverState>,
    /// The driver, held by the run itself until every partition of the tree's top has made its
    /// stream: operators make the streams of their inputs' partitions as their tasks start, so
    /// the first partition may be done before the last one starts.
    anchor: Mutex<Anchor>,
}

enum Anchor {
    /// No partition of the top has made its stream.
    None,
    /// The driver, and which partitions of the top have made their streams.
    Holding {
        _driver: Arc<Driver>,
        made: Vec<bool>,
    },
    /// Every partition of the top has made its stream, or the tree let go of the run.
    Done,
}

enum DriverState {
    NotStarted,
    Started(Weak<Driver>),
}

/// The tasks that run the eager leaves of a run: dropped with the last stream that holds them,
/// which ends the run.
pub(crate) struct Driver {
    run: Arc<Run>,
    _tasks: Vec<SpawnedTask<()>>,
}

impl Drop for Driver {
    fn drop(&mut self) {
        self.run.release();
    }
}

impl Run {
    /// The run of `tree` over the leaves as they are in `plan`, or `None` if the plan does not
    /// hold each of the tree's leaves exactly once: then every leaf streams unfiltered.
    pub(super) fn try_new(
        tree: &Arc<TransferTree>,
        plan: &Arc<dyn ExecutionPlan>,
        context: Arc<TaskContext>,
    ) -> Result<Option<Self>> {
        let mut parts: Vec<Option<LeafParts>> = (0..tree.leaves.len()).map(|_| None).collect();
        let mut duplicate = false;
        plan.apply(|node| {
            if let Some(leaf) = node.downcast_ref::<TransferLeafExec>()
                && Arc::ptr_eq(leaf.tree(), tree)
            {
                match parts.get_mut(leaf.index()) {
                    Some(slot @ None) => *slot = Some(leaf.parts()),
                    _ => duplicate = true,
                }
                // A leaf's input holds no leaf of the same tree.
                return Ok(TreeNodeRecursion::Jump);
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        if duplicate || parts.iter().any(Option::is_none) {
            log::warn!("predicate transfer: the plan does not hold every leaf of its tree once");
            return Ok(None);
        }
        let mut leaves = Vec::with_capacity(parts.len());
        for (schedule, parts) in tree.leaves.iter().zip(parts.into_iter().flatten()) {
            let eager = schedule.role == LeafRole::Eager;
            let partitions = if eager {
                parts.input.output_partitioning().partition_count()
            } else {
                0
            };
            let (senders, receivers) = (0..partitions)
                .map(|_| {
                    let (sender, receiver) = mpsc::unbounded_channel();
                    (Some(sender), Some(receiver))
                })
                .unzip();
            let reservation = MemoryConsumer::new(format!("TransferLeaf[{}]", schedule.label))
                .register(context.memory_pool());
            leaves.push(LeafRun {
                received: Mutex::new(vec![None; schedule.children.len()]),
                ready: watch::Sender::new(schedule.children.is_empty()),
                schedule: schedule.clone(),
                input: parts.input,
                filter: parts.filter,
                metrics: parts.metrics,
                senders: Mutex::new(senders),
                receivers: Mutex::new(receivers),
                gave_up: AtomicBool::new(false),
                published: AtomicBool::new(false),
                reservation,
                bloom: Mutex::new(None),
            });
        }
        Ok(Some(Self {
            leaves,
            context,
            limits: tree.limits,
            driver: Mutex::new(DriverState::NotStarted),
            anchor: Mutex::new(Anchor::None),
        }))
    }

    /// The driver of the run, starting its eager leaves the first time; `None` once the run
    /// ended, or outside a Tokio runtime, when the participant that asks streams unfiltered.
    pub(super) fn start(self: &Arc<Self>) -> Option<Arc<Driver>> {
        // Outside a Tokio runtime nothing can run ahead: the leaves stream unfiltered.
        tokio::runtime::Handle::try_current().ok()?;
        let mut state = lock(&self.driver);
        match &*state {
            DriverState::Started(driver) => driver.upgrade(),
            DriverState::NotStarted => {
                let tasks = (0..self.leaves.len())
                    .filter(|&leaf| self.leaves[leaf].schedule.role == LeafRole::Eager)
                    .map(|leaf| SpawnedTask::spawn(Arc::clone(self).run_eager(leaf)))
                    .collect();
                let driver = Arc::new(Driver {
                    run: Arc::clone(self),
                    _tasks: tasks,
                });
                *state = DriverState::Started(Arc::downgrade(&driver));
                Some(driver)
            }
        }
    }

    /// Holds `driver` until each of the `partitions` of the tree's top, of which `partition` made
    /// its stream, has made its own.
    pub(super) fn hold_for_top(&self, driver: &Arc<Driver>, partition: usize, partitions: usize) {
        let mut anchor = lock(&self.anchor);
        if matches!(*anchor, Anchor::None) {
            *anchor = Anchor::Holding {
                _driver: Arc::clone(driver),
                made: vec![false; partitions],
            };
        }
        let Anchor::Holding { made, .. } = &mut *anchor else {
            return;
        };
        if let Some(made) = made.get_mut(partition) {
            *made = true;
        }
        if made.iter().all(|made| *made) {
            let held = std::mem::replace(&mut *anchor, Anchor::Done);
            // The driver may end the run, which takes no lock of the anchor.
            drop(anchor);
            drop(held);
        }
    }

    /// Lets go of the driver the run holds for partitions of its top that never made their
    /// streams, as when the tree is reset or dropped: the driver holds the run.
    pub(super) fn let_go(&self) {
        let held = std::mem::replace(&mut *lock(&self.anchor), Anchor::Done);
        drop(held);
    }

    /// Whether the run started its eager leaves, which then read their inputs.
    pub(super) fn started(&self) -> bool {
        matches!(*lock(&self.driver), DriverState::Started(_))
    }

    /// Waits until the filters that `leaf` applies are in.
    pub(super) async fn wait_ready(&self, leaf: usize) {
        let leaf = &self.leaves[leaf];
        let _timer = leaf.metrics.wait_time.timer();
        let mut ready = leaf.ready.subscribe();
        // The sender lives as long as the run, which the caller holds.
        let _ = ready.wait_for(|ready| *ready).await;
    }

    /// What the consumer of `partition` of the eager `leaf` reads: the rows held for it, then the
    /// rest of the input if the leaf stopped holding rows; `None` if another consumer took it.
    pub(super) fn take_output(
        self: &Arc<Self>,
        leaf: usize,
        partition: usize,
        schema: SchemaRef,
    ) -> Option<SendableRecordBatchStream> {
        let run = &self.leaves[leaf];
        let receiver = lock(&run.receivers).get_mut(partition)?.take()?;
        let held = HeldStream {
            run: Arc::clone(self),
            leaf,
            receiver: Some(receiver),
            rest: None,
        };
        let stream = futures::stream::unfold(held, |mut held| async move {
            let next = held.next().await?;
            Some((next, held))
        });
        Some(Box::pin(
            datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(schema, stream),
        ))
    }

    /// `batch` without the rows that the filter of `leaf` removes.
    pub(super) fn filter_locally(&self, leaf: usize, batch: RecordBatch) -> Result<RecordBatch> {
        let run = &self.leaves[leaf];
        apply_filter(run.filter.as_ref(), &run.metrics, batch)
    }

    /// Runs the eager `leaf`: once its children's filters are in, reads every partition of its
    /// input, holding the rows for their consumers and collecting their keys, and publishes the
    /// filter of the keys to its parent. A leaf that fails publishes no filter, so that its parent
    /// does not wait.
    async fn run_eager(self: Arc<Self>, leaf: usize) {
        self.wait_ready(leaf).await;
        let partitions = lock(&self.leaves[leaf].senders).len();
        let producers: Vec<_> = (0..partitions)
            .map(|partition| SpawnedTask::spawn(Arc::clone(&self).produce(leaf, partition)))
            .collect();
        let mut collectors = Vec::with_capacity(partitions);
        for producer in producers {
            if let Ok(Some(collector)) = producer.join().await {
                collectors.push(collector);
            }
        }
        if collectors.len() == partitions
            && !self.leaves[leaf].gave_up.load(Ordering::Acquire)
            && let Err(e) = self.publish_keys(leaf, collectors)
        {
            log::warn!("predicate transfer: a leaf publishes no filter: {e}");
        }
        // Without a filter of its own, as after a failure, the leaf lets every row through.
        self.publish(leaf, lit(true));
    }

    /// Reads `partition` of the eager `leaf` for its consumer; the keys of its rows unless the
    /// leaf stopped collecting them. An error of the input goes to the consumer as it is, so that
    /// the query fails as it would without the transfer, and an out-of-memory error still makes it
    /// run again.
    async fn produce(self: Arc<Self>, leaf: usize, partition: usize) -> Option<KeyCollector> {
        let run = &self.leaves[leaf];
        let sender = lock(&run.senders)
            .get_mut(partition)
            .and_then(Option::take)?;
        match self.produce_into(leaf, partition, &sender).await {
            Ok(collector) => collector,
            Err(e) => {
                self.give_up(leaf);
                let _ = sender.send(Held::Error(e));
                None
            }
        }
    }

    async fn produce_into(
        &self,
        leaf: usize,
        partition: usize,
        sender: &mpsc::UnboundedSender<Held>,
    ) -> Result<Option<KeyCollector>> {
        let run = &self.leaves[leaf];
        let mut stream = run.input.execute(partition, Arc::clone(&self.context))?;
        let mut collector = match &run.schedule.parent {
            Some((_, keys)) => Some(KeyCollector::try_new(keys, &run.input.schema())?),
            None => None,
        };
        while let Some(batch) = stream.next().await {
            let batch = self.filter_locally(leaf, batch?)?;
            if batch.num_rows() == 0 {
                continue;
            }
            let bytes = get_record_batch_memory_size(&batch);
            let held = match &mut collector {
                Some(keys) if !run.gave_up.load(Ordering::Acquire) => {
                    let key_bytes = keys.growth(batch.num_rows());
                    if self.reserve(leaf, bytes + key_bytes) {
                        keys.reserved += key_bytes;
                        let _timer = run.metrics.build_time.timer();
                        keys.update(&batch)?;
                        true
                    } else {
                        false
                    }
                }
                _ => false,
            };
            if held {
                run.metrics.held_rows.add(batch.num_rows());
                if sender.send(Held::Batch(batch, bytes)).is_err() {
                    // The consumer is gone and the rest of the input unread: the keys are not
                    // all of the leaf's.
                    self.give_up(leaf);
                    return Ok(None);
                }
                continue;
            }
            // Past the budget: publish no filter and let the consumer read the rest itself.
            self.give_up(leaf);
            let _ = sender.send(Held::Batch(batch, 0));
            let _ = sender.send(Held::Rest(stream));
            return Ok(None);
        }
        let _ = sender.send(Held::End);
        Ok(collector)
    }

    /// Reserves `bytes` for `leaf`, within its budget and the query's memory.
    fn reserve(&self, leaf: usize, bytes: usize) -> bool {
        let run = &self.leaves[leaf];
        run.reservation.size() + bytes <= self.limits.max_held_bytes
            && run.reservation.try_grow(bytes).is_ok()
    }

    /// Stops `leaf` holding rows and collecting keys, and publishes no filter for it.
    fn give_up(&self, leaf: usize) {
        let run = &self.leaves[leaf];
        if !run.gave_up.swap(true, Ordering::AcqRel) {
            run.metrics.gave_up.add(1);
            self.publish(leaf, lit(true));
        }
    }

    /// Builds the filter of `collectors`' keys and publishes it to the parent of `leaf`.
    fn publish_keys(&self, leaf: usize, collectors: Vec<KeyCollector>) -> Result<()> {
        let run = &self.leaves[leaf];
        let Some((parent, _)) = &run.schedule.parent else {
            return Ok(());
        };
        let parent_columns = self.edge_columns(*parent, leaf)?;
        let key_bytes: usize = collectors.iter().map(|c| c.reserved).sum();
        let _timer = run.metrics.build_time.timer();
        let published = publish(
            collectors,
            parent_columns,
            self.limits.max_bloom_bytes,
            &run.reservation,
        )?;
        // The hashes are let go; the Bloom filter keeps its own reservation.
        run.reservation
            .shrink(key_bytes.min(run.reservation.size()));
        run.metrics.keys.add(published.keys);
        run.metrics.bloom_bytes.set(published.bloom_bytes);
        *lock(&run.bloom) = published.bloom;
        self.publish(leaf, published.expr);
        Ok(())
    }

    /// The columns of `parent` that the filter of its child `child` tests.
    fn edge_columns(&self, parent: usize, child: usize) -> Result<Vec<Column>> {
        let run = &self.leaves[parent];
        let Some((_, columns)) = run.schedule.children.iter().find(|(c, _)| *c == child) else {
            return Err(internal_datafusion_err!(
                "predicate transfer: leaf {child} is not a child of leaf {parent}"
            ));
        };
        let schema = run.input.schema();
        Ok(columns
            .iter()
            .map(|&index| Column::new(schema.field(index).name(), index))
            .collect())
    }

    /// Publishes `expr` as the filter of `leaf` to its parent, unless it published one already;
    /// the parent's filter is updated, and the parent made ready, once all its children did.
    fn publish(&self, leaf: usize, expr: Arc<dyn PhysicalExpr>) {
        let run = &self.leaves[leaf];
        let Some((parent, _)) = &run.schedule.parent else {
            return;
        };
        if run.published.swap(true, Ordering::AcqRel) {
            return;
        }
        let parent = &self.leaves[*parent];
        let Some(slot) = parent
            .schedule
            .children
            .iter()
            .position(|(c, _)| *c == leaf)
        else {
            return;
        };
        let mut received = lock(&parent.received);
        received[slot] = Some(expr);
        if received.iter().any(Option::is_none) {
            return;
        }
        let tests: Vec<_> = received.iter().flatten().cloned().collect();
        drop(received);
        if let Some(filter) = &parent.filter {
            if let Err(e) = filter.update(conjunction(tests)) {
                // A filter that does not take the update keeps every row, as it started.
                log::warn!("predicate transfer: a filter was not updated: {e}");
            }
            filter.mark_complete();
        }
        parent.ready.send_replace(true);
    }

    /// Lets go of what the run holds once nothing reads it: the rows held for consumers that did
    /// not ask, and the Bloom filters, which the scans that hold them then pass every row through.
    fn release(&self) {
        for run in &self.leaves {
            lock(&run.receivers).clear();
            if let Some(bloom) = lock(&run.bloom).take() {
                bloom.release();
            }
            run.reservation.free();
            // A leaf that never published lets its parent go, should anything still wait.
            if !run.published.load(Ordering::Acquire) && run.schedule.role == LeafRole::Eager {
                self.publish_released(run);
            }
        }
    }

    fn publish_released(&self, run: &LeafRun) {
        if let Some((parent, _)) = &run.schedule.parent {
            self.leaves[*parent].ready.send_replace(true);
        }
    }
}

/// `batch` without the rows `filter` removes.
pub(super) fn apply_filter(
    filter: Option<&Arc<DynamicFilterPhysicalExpr>>,
    metrics: &LeafMetrics,
    batch: RecordBatch,
) -> Result<RecordBatch> {
    let Some(filter) = filter else {
        return Ok(batch);
    };
    // Until the filter is in, and where its children passed none, it keeps every row.
    let current = filter.current()?;
    if current
        .downcast_ref::<Literal>()
        .is_some_and(|literal| literal.value() == &ScalarValue::Boolean(Some(true)))
    {
        return Ok(batch);
    }
    let predicate = Arc::clone(filter) as Arc<dyn PhysicalExpr>;
    let filtered = batch_filter(&batch, &predicate)?;
    metrics
        .rows_removed
        .add(batch.num_rows() - filtered.num_rows());
    Ok(filtered)
}

/// The consumer's side of one partition of an eager leaf.
struct HeldStream {
    run: Arc<Run>,
    leaf: usize,
    receiver: Option<mpsc::UnboundedReceiver<Held>>,
    rest: Option<SendableRecordBatchStream>,
}

impl HeldStream {
    async fn next(&mut self) -> Option<Result<RecordBatch>> {
        if let Some(rest) = &mut self.rest {
            let batch = rest.next().await?;
            return Some(batch.and_then(|batch| self.run.filter_locally(self.leaf, batch)));
        }
        let receiver = self.receiver.as_mut()?;
        match receiver.recv().await {
            Some(Held::Batch(batch, bytes)) => {
                let reservation = &self.run.leaves[self.leaf].reservation;
                reservation.shrink(bytes.min(reservation.size()));
                Some(Ok(batch))
            }
            Some(Held::Rest(rest)) => {
                self.receiver = None;
                self.rest = Some(rest);
                Box::pin(self.next()).await
            }
            Some(Held::End) => {
                self.receiver = None;
                None
            }
            Some(Held::Error(e)) => {
                self.receiver = None;
                Some(Err(e))
            }
            // The producer stopped without ending the partition: its rows are not all here.
            None => {
                self.receiver = None;
                Some(Err(internal_datafusion_err!(
                    "predicate transfer: a leaf stopped before the end of its input"
                )))
            }
        }
    }
}
