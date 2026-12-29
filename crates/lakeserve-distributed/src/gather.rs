//! [`GatherExec`]: the coordinator's end of a stage, one output partition per task, streamed
//! from its worker over the mesh.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use bytes::Bytes;
use datafusion::arrow::array::RecordBatch;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{
    DataFusionError, Result, exec_datafusion_err, internal_err, resources_datafusion_err,
};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::{LexOrdering, Partitioning, PhysicalExpr};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::execution_plan::{
    Boundedness, EmissionType, EvaluationType, SchedulingType,
};
use datafusion::physical_plan::fingerprint::{
    Fingerprinter, NoFingerprint, NodeFingerprint, PlanFingerprint,
};
use datafusion::physical_plan::metrics::{
    BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet, RecordOutput, SpillMetrics,
};
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties,
    ReplaceChildrenOptions, SpillManager,
};
use futures::StreamExt;
use lakeserve_common_datafusion::session::policy::Grant;
use lakeserve_common_datafusion::session::topology::Role;
use lakeserve_mesh::proto::{
    FileTable, OwnedRange, Peer, PlannedFile, RuntimeFilterBuild, RuntimeFilterUse, SharedBuild,
    ShuffleInput, ShuffleStage, StartTask,
};
use lakeserve_mesh::{Frame, FrameKind, MeshError, MeshResult, StreamReceiver, WorkerInfo};
use prost::Message;

use crate::cluster::Cluster;
use crate::error::{without_kind_prefix, worker_lost};
use crate::ipc::BatchDecoder;
use crate::load::Running;
use crate::locality::RangeRead;
use crate::query::{Query, encode_policy, encode_role};
use crate::runner::{JOIN_PRUNING, JoinPruningCounters};
use crate::shared_build::SharedRows;
use crate::stage_input::exchanged;
use crate::steer::TaskSteering;
use crate::task_times::TaskTimer;
use crate::write_output::WriteOutput;

/// How the coordinator combines the streams of a stage's tasks.
#[derive(Debug, Clone)]
pub(crate) enum GatherMode {
    /// In any order, as `CoalescePartitionsExec` or hash repartitioning does.
    Union { fetch: Option<usize> },
    /// Merging streams sorted by `ordering`.
    Merge {
        ordering: LexOrdering,
        fetch: Option<usize>,
    },
}

impl GatherMode {
    /// The gather that replaces `plan`'s input, if `plan` combines partitions.
    pub(crate) fn of(plan: &Arc<dyn ExecutionPlan>) -> Option<Self> {
        if let Some(coalesce) = plan.downcast_ref::<CoalescePartitionsExec>() {
            Some(GatherMode::Union {
                fetch: coalesce.fetch(),
            })
        } else if let Some(merge) = plan.downcast_ref::<SortPreservingMergeExec>() {
            Some(GatherMode::Merge {
                ordering: merge.expr().clone(),
                fetch: merge.fetch(),
            })
        } else {
            // An order-preserving repartition feeds operators planned on sorted input; the
            // tasks' streams arrive in no order.
            plan.downcast_ref::<RepartitionExec>()
                .filter(|r| {
                    matches!(r.partitioning(), Partitioning::Hash(..)) && !r.preserve_order()
                })
                .map(|_| GatherMode::Union { fetch: None })
        }
    }

    /// The stage as one task runs it: its partitions combined into one stream.
    pub(crate) fn on_worker(&self, plan: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
        if plan.properties().partitioning.partition_count() <= 1 {
            return plan;
        }
        match self {
            GatherMode::Union { fetch } => {
                Arc::new(CoalescePartitionsExec::new(plan).with_fetch(*fetch))
            }
            GatherMode::Merge { ordering, fetch } => {
                Arc::new(SortPreservingMergeExec::new(ordering.clone(), plan).with_fetch(*fetch))
            }
        }
    }

    fn name(&self) -> &'static str {
        match self {
            GatherMode::Union { .. } => "union",
            GatherMode::Merge { .. } => "merge",
        }
    }
}

/// Where a task runs.
#[derive(Debug)]
pub(crate) enum Placement {
    /// On `worker`, or after losing it, once on the first live worker of `fallbacks`.
    Fixed {
        worker: String,
        fallbacks: Vec<String>,
    },
    /// On the first worker of `ranking` with room for it when it starts; with `load_aware`, a
    /// worker whose host stays much busier than the others' has room for fewer.
    Balanced {
        ranking: Vec<(String, u64)>,
        load_aware: bool,
    },
}

impl Placement {
    /// The worker the task starts on, counted as running there; a query admitted with `grant` on
    /// its worker goes where the grant fits if it may choose (see [`Cluster::start_single`]).
    fn first(
        &self,
        cluster: &Cluster,
        builds: &[Vec<u8>],
        grant: Option<Grant>,
    ) -> Option<(String, Running)> {
        let live = cluster.workers();
        match self {
            Placement::Fixed { worker, .. } => {
                let running = cluster.load().start(worker, live_cores(&live, worker));
                Some((worker.clone(), running))
            }
            Placement::Balanced {
                ranking,
                load_aware,
            } => cluster.start_single(ranking, builds, &live, grant, *load_aware),
        }
    }

    /// The worker the task runs on again after losing `lost`.
    fn next(
        &self,
        cluster: &Cluster,
        lost: &str,
        builds: &[Vec<u8>],
        grant: Option<Grant>,
    ) -> Option<(String, Running)> {
        let live: Vec<WorkerInfo> = cluster
            .workers()
            .iter()
            .filter(|w| w.id != lost && w.build_fingerprint == cluster.codecs().fingerprint())
            .cloned()
            .collect();
        match self {
            Placement::Fixed { fallbacks, .. } => {
                let id = fallbacks
                    .iter()
                    .find(|id| live.iter().any(|w| &w.id == *id))?;
                let running = cluster.load().start(id, live_cores(&live, id));
                Some((id.clone(), running))
            }
            Placement::Balanced {
                ranking,
                load_aware,
            } => cluster.start_single(ranking, builds, &live, grant, *load_aware),
        }
    }
}

/// The cores of worker `id` among `live`, which a fan-out task keeps busy.
fn live_cores(live: &[WorkerInfo], id: &str) -> usize {
    live.iter()
        .find(|w| w.id == id)
        .map_or(1, |w| w.cores as usize)
}

/// A stage placed on one worker.
#[derive(Debug)]
pub(crate) struct StageTask {
    /// What the task's own stage is of the query.
    pub(crate) role: Role,
    pub(crate) placement: Placement,
    /// The stage with this task's splits, encoded.
    pub(crate) plan: Bytes,
    /// The immutable input of a buffered writer, replayable on another attempt.
    pub(crate) write_input: Option<crate::write_input::Source>,
    pub(crate) splits: usize,
    pub(crate) bytes: u64,
    /// Stages the worker runs to feed exchanges.
    pub(crate) producers: Vec<ShuffleStage>,
    /// What the worker reads of each exchange.
    pub(crate) inputs: Vec<ShuffleInput>,
    /// Runtime filters the worker builds.
    pub(crate) filter_builds: Vec<RuntimeFilterBuild>,
    /// Runtime filters the worker's producers apply.
    pub(crate) filter_uses: Vec<RuntimeFilterUse>,
    /// What planning read of the files the task scans, for the worker to start from.
    pub(crate) planned_files: Vec<PlannedFile>,
    /// The table versions of the files the task's own stage scans, for what it observes of
    /// them; none if the coordinator keeps no history.
    pub(crate) file_tables: Vec<FileTable>,
    /// Whether the task's own stage reports what it observes, for the coordinator's history.
    pub(crate) observe: bool,
    /// Coordinator identities of the hash builds in the encoded stage.
    pub(crate) routing_builds: Vec<Vec<u8>>,
    /// The evaluated builds the task's stages read by reference, whose rows its request carries
    /// to its worker if no earlier request of the query did.
    pub(crate) shared_builds: Vec<Arc<SharedRows>>,
    /// What the task's own stage reads of file ranges: the worker that runs the task is recorded
    /// as their reader.
    pub(crate) reads: Arc<[RangeRead]>,
    /// The seconds the task is estimated to take on an idle worker, if placement weighed it.
    pub(crate) expected: Option<f64>,
    /// The work key of a whole query whose CPU time can inform its next placement.
    pub(crate) work: Option<u64>,
    /// The ranges of data files the task's stages read, with the workers that own them: the
    /// worker that runs the task reads those it does not own from their owners' caches.
    pub(crate) owned_ranges: Arc<[OwnedRange]>,
    /// The steered scans of the task's stages, whose brokers live as long as the task.
    pub(crate) steering: Vec<TaskSteering>,
}

impl StageTask {
    pub(crate) fn new(role: Role, placement: Placement, plan: Vec<u8>) -> Self {
        debug_assert!(
            matches!(role, Role::WorkerWhole | Role::WorkerStage),
            "a task runs in a worker's role, not {role:?}"
        );
        Self {
            role,
            placement,
            plan: plan.into(),
            write_input: None,
            splits: 0,
            bytes: 0,
            producers: vec![],
            inputs: vec![],
            filter_builds: vec![],
            filter_uses: vec![],
            planned_files: vec![],
            file_tables: vec![],
            observe: false,
            routing_builds: vec![],
            shared_builds: vec![],
            reads: Arc::new([]),
            expected: None,
            work: None,
            owned_ranges: Arc::new([]),
            steering: vec![],
        }
    }

    /// Records the worker that runs the task as the reader of the ranges it reads, and the owner
    /// of each range it reads from the owner's cache as a reader too: the owner caches what it
    /// serves, and the worker what it reads from it again.
    fn record_reads(&self, cluster: &Cluster, worker: &str) {
        if self.reads.is_empty() {
            return;
        }
        let locality = cluster.locality();
        locality.record(worker, self.reads.iter());
        if !self.owned_ranges.is_empty() {
            locality.opened(worker, &self.reads);
        }
        let owners: HashMap<(&str, u64), &str> = (self.owned_ranges.iter())
            .filter(|owned| owned.owner != worker)
            .map(|owned| {
                let key = (owned.location.as_str(), owned.placement);
                (key, owned.owner.as_str())
            })
            .collect();
        if owners.is_empty() {
            return;
        }
        let mut by_owner: BTreeMap<&str, Vec<&RangeRead>> = BTreeMap::new();
        for read in self.reads.iter() {
            if let Some(owner) = owners.get(&(read.location.as_str(), read.range)) {
                by_owner.entry(owner).or_default().push(read);
            }
        }
        for (owner, reads) in by_owner {
            locality.record(owner, reads);
        }
    }
}

/// Reads the output of a stage's tasks from their workers, one partition per task.
pub(crate) struct GatherExec {
    query: Arc<Query>,
    /// The stage as planned, before it was split between tasks.
    stage: Arc<dyn ExecutionPlan>,
    mode: GatherMode,
    tasks: Arc<[StageTask]>,
    /// The workers that exchange rows with one another for the stage.
    peers: Arc<[Peer]>,
    /// The fingerprint of the rows of the stage over all of its files, for a session that
    /// reuses what the parts of its plans compute.
    fingerprint: Option<PlanFingerprint>,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
    /// Whether a node above the gather took its rows from what an earlier query kept, and told
    /// it that it does not run: it starts no task, and no stage of it reports what it measured.
    not_run: AtomicBool,
}

impl std::fmt::Debug for GatherExec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GatherExec")
            .field("query", &self.query.id)
            .field("mode", &self.mode)
            .field("tasks", &self.tasks.len())
            .finish()
    }
}

impl GatherExec {
    pub(crate) fn try_new(
        query: Arc<Query>,
        stage: Arc<dyn ExecutionPlan>,
        mode: GatherMode,
        tasks: Vec<StageTask>,
    ) -> Result<Self> {
        if tasks.is_empty() {
            return internal_err!("a gather needs at least one task");
        }
        log::debug!(
            "query {}: a gather of {} tasks, plans of {} bytes, producers' plans of {} bytes",
            query.id,
            tasks.len(),
            tasks.iter().map(|task| task.plan.len()).sum::<usize>(),
            tasks
                .iter()
                .flat_map(|task| &task.producers)
                .map(|stage| stage.plan.len())
                .sum::<usize>()
        );
        // Each task's stream keeps the stage's ordering when the tasks merge sorted partitions,
        // and the columns the stage's rows hold constant or equal in any case.
        let equivalence = match mode {
            GatherMode::Merge { .. } => {
                let mut equivalence = stage.properties().eq_properties.clone();
                equivalence.clear_per_partition_constants();
                equivalence
            }
            GatherMode::Union { .. } => exchanged(&stage.properties().eq_properties),
        };
        // Workers send ahead of demand into a tokio channel, whose receiver yields to the
        // scheduler.
        let properties = PlanProperties::new(
            equivalence,
            Partitioning::UnknownPartitioning(tasks.len()),
            EmissionType::Incremental,
            Boundedness::Bounded,
        )
        .with_scheduling_type(SchedulingType::Cooperative)
        .with_evaluation_type(EvaluationType::Eager);
        Ok(Self {
            query,
            stage,
            mode,
            tasks: tasks.into(),
            peers: Arc::new([]),
            fingerprint: None,
            properties: Arc::new(properties),
            metrics: ExecutionPlanMetricsSet::new(),
            not_run: AtomicBool::new(false),
        })
    }

    /// Sets the workers that the stage's tasks exchange rows with.
    pub(crate) fn with_peers(mut self, peers: Vec<Peer>) -> Self {
        self.peers = peers.into();
        self
    }

    /// Sets the fingerprint of the rows of the stage over all of its files, with which the
    /// coordinator keeps what it computes of them for later queries, and takes what earlier
    /// ones kept: the stage of a plan that takes its rows starts no task. The planner makes it,
    /// which knows the options of the session and the dynamic filters that no node of the stage
    /// fills.
    pub(crate) fn with_fingerprint(mut self, fingerprint: Option<PlanFingerprint>) -> Self {
        self.fingerprint = fingerprint;
        self
    }

    /// The gather's query, shared with its other gathers.
    pub(crate) fn shared_query(&self) -> &Arc<Query> {
        &self.query
    }

    pub(crate) fn query(&self) -> &Query {
        &self.query
    }

    /// The stage as planned, before it was split between tasks.
    pub(crate) fn stage(&self) -> &Arc<dyn ExecutionPlan> {
        &self.stage
    }

    pub(crate) fn tasks(&self) -> &[StageTask] {
        &self.tasks
    }

    /// Whether the gather was told that it does not run.
    pub(crate) fn told_not_run(&self) -> bool {
        self.not_run.load(Ordering::Relaxed)
    }
}

impl DisplayAs for GatherExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        let splits: usize = self.tasks.iter().map(|t| t.splits).sum();
        let bytes: u64 = self.tasks.iter().map(|t| t.bytes).sum();
        // The scans whose pieces move between the tasks as they run.
        let mut steered: Vec<u32> = self
            .tasks
            .iter()
            .flat_map(|t| t.steering.iter().map(|s| s.broker.scan()))
            .collect();
        steered.sort_unstable();
        steered.dedup();
        match t {
            DisplayFormatType::Default | DisplayFormatType::Verbose => {
                write!(
                    f,
                    "{}: query={}, mode={}, workers={}, splits={splits}, bytes={bytes}",
                    self.name(),
                    self.query.id,
                    self.mode.name(),
                    self.tasks.len(),
                )?;
                if !steered.is_empty() {
                    write!(f, ", steered={}", steered.len())?;
                }
                Ok(())
            }
            DisplayFormatType::TreeRender => {
                writeln!(f, "query={}", self.query.id)?;
                writeln!(f, "mode={}", self.mode.name())?;
                writeln!(f, "workers={}", self.tasks.len())?;
                writeln!(f, "splits={splits}")?;
                writeln!(f, "bytes={bytes}")?;
                if !steered.is_empty() {
                    writeln!(f, "steered={}", steered.len())?;
                }
                Ok(())
            }
        }
    }
}

impl ExecutionPlan for GatherExec {
    fn name(&self) -> &'static str {
        "GatherExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn fingerprint(&self, state: &mut Fingerprinter) -> Result<NodeFingerprint, NoFingerprint> {
        // The rows of the stage, whichever workers run its tasks and however the files are
        // split between them, as the coordinator combines them.
        let Self {
            query: _,
            stage: _,
            mode,
            tasks: _,
            peers: _,
            fingerprint: stage,
            properties: _,
            metrics: _,
            not_run: _,
        } = self;
        let Some(stage) = stage else {
            return Err(NoFingerprint::new(
                "the rows of the stage have no fingerprint",
            ));
        };
        state.write_fingerprint(stage.fingerprint.as_ref().map_err(Clone::clone)?);
        let fetch = match mode {
            GatherMode::Union { fetch } => {
                state.write_bool(false);
                fetch
            }
            GatherMode::Merge { ordering, fetch } => {
                state.write_bool(true);
                state.write_sort_exprs(ordering.iter())?;
                fetch
            }
        };
        state.write_bool(fetch.is_some());
        state.write_usize(fetch.unwrap_or(0));
        match (stage.partial, stage.any_valid || fetch.is_some()) {
            (false, false) => Ok(NodeFingerprint::Deterministic),
            (false, true) => Ok(NodeFingerprint::AnyValid),
            (true, false) => Ok(NodeFingerprint::Partial),
            // The node that finishes the aggregation could not tell that its rows are one of
            // several valid results.
            (true, true) => Err(NoFingerprint::new(
                "the stage returns the states of an aggregation of one of several valid results",
            )),
        }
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
        children: Vec<Arc<dyn ExecutionPlan>>,
        _options: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return internal_err!("{} has no children", self.name());
        }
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

    fn not_run(&self, _context: &Arc<TaskContext>) -> Result<()> {
        self.not_run.store(true, Ordering::Relaxed);
        Ok(())
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let Some(task) = self.tasks.get(partition) else {
            return internal_err!("{} has no partition {partition}", self.name());
        };
        // The task will start once its stream is read: requests of the other tasks of its steered
        // scans wait for it.
        for steered in &task.steering {
            steered.broker.expect(steered.task);
        }
        let (worker, running) = task
            .placement
            .first(
                &self.query.cluster,
                &task.routing_builds,
                self.query.policy.worker_grant,
            )
            .ok_or_else(|| worker_lost(format!("no worker is left for {}", self.query.id)))?;
        task.record_reads(&self.query.cluster, &worker);
        let timer = self.query.cluster.start_task(&worker);
        let mut stream = TaskStream {
            query: Arc::clone(&self.query),
            tasks: Arc::clone(&self.tasks),
            index: partition,
            peers: Arc::clone(&self.peers),
            worker,
            running: Some(running),
            timer: Some(timer),
            attempt: 0,
            instances: vec![],
            receiver: None,
            upload: None,
            decoder: BatchDecoder::new(self.schema()),
            emitted: false,
            finished: false,
            published: None,
            write_output: (self.schema()
                == lakeserve_iceberg::physical_plan::action_schema::iceberg_action_schema()?)
            .then(|| {
                WriteOutput::new(
                    SpillManager::new(
                        context.runtime_env(),
                        SpillMetrics::new(&self.metrics, partition),
                        self.schema(),
                    ),
                    context.runtime_env(),
                )
            }),
            metrics: BaselineMetrics::new(&self.metrics, partition),
            context,
        };
        // An intact buffered writer has the very same partitions on the
        // worker. Validate against them even when the gather hides the writer
        // from the coordinator's commit node.
        if let Some(input) = &task.write_input {
            let Some(output) = &mut stream.write_output else {
                return internal_err!("a buffered writer must return Iceberg actions");
            };
            output.expect_buffered(&self.stage, input.rows)?;
        }
        let stream = futures::stream::unfold(stream, |mut stream| async move {
            let batch = stream.next().await?;
            Some((batch, stream))
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            stream,
        )))
    }
}

/// One task's output, rerun once on another worker if its worker is lost before any of its
/// output was passed on.
struct TaskStream {
    query: Arc<Query>,
    tasks: Arc<[StageTask]>,
    index: usize,
    peers: Arc<[Peer]>,
    worker: String,
    /// The task counted as running on `worker`.
    running: Option<Running>,
    /// The task timed on `worker`.
    timer: Option<TaskTimer>,
    attempt: u32,
    /// The run of each of the task's steered scans that its current attempt is, as their
    /// brokers numbered it.
    instances: Vec<u32>,
    receiver: Option<StreamReceiver>,
    context: Arc<TaskContext>,
    upload: Option<futures::future::BoxFuture<'static, ()>>,
    decoder: BatchDecoder,
    emitted: bool,
    finished: bool,
    write_output: Option<WriteOutput>,
    published: Option<SendableRecordBatchStream>,
    metrics: BaselineMetrics,
}

impl TaskStream {
    fn task(&self) -> &StageTask {
        &self.tasks[self.index]
    }

    async fn next(&mut self) -> Option<Result<RecordBatch>> {
        if self.finished {
            return None;
        }
        let batch = self.receive().await;
        if !matches!(batch, Some(Ok(_))) {
            self.finished = true;
        }
        if batch.is_none()
            && let Some(timer) = self.timer.take()
        {
            let expected = self.tasks.get(self.index).and_then(|task| task.expected);
            if self.query.cluster.finish_task(timer, expected)
                && let Some(work) = self.tasks.get(self.index).and_then(|task| task.work)
                && self.attempt == 0
                && let Some(receiver) = &self.receiver
                && !receiver.trailer().is_empty()
                && let Ok(sample) = lakeserve_mesh::proto::TaskCost::decode(receiver.trailer())
            {
                self.query.cluster.observe_work(work, sample);
            }
        }
        match &batch {
            Some(Ok(batch)) => {
                batch.record_output(&self.metrics);
            }
            _ => self.metrics.done(),
        }
        batch
    }

    async fn receive(&mut self) -> Option<Result<RecordBatch>> {
        loop {
            if let Some(published) = &mut self.published {
                let batch = published.next().await;
                if matches!(batch, Some(Ok(_))) {
                    self.emitted = true;
                }
                return batch;
            }
            let mut receiver = match self.receiver.take() {
                Some(receiver) => receiver,
                None => match self.start().await {
                    Ok(receiver) => receiver,
                    Err(e) => {
                        if let Err(e) = self.retry(e) {
                            return Some(Err(e));
                        }
                        continue;
                    }
                },
            };
            // Drive both directions under this task's admission and memory
            // accounting. Keep the read future across upload completion: it
            // may already have consumed part of a message.
            let message = if let Some(upload) = &mut self.upload {
                let read = receiver.next();
                tokio::pin!(read);
                tokio::select! {
                    message = &mut read => message,
                    () = upload => {
                        self.upload = None;
                        read.await
                    }
                }
            } else {
                receiver.next().await
            };
            match message {
                Some(Ok(message)) => {
                    self.receiver = Some(receiver);
                    let _timer = self.metrics.elapsed_compute().timer();
                    let batch = match self.decoder.decode(message) {
                        Ok(batch) => batch,
                        Err(error) => return Some(Err(error)),
                    };
                    if let Some(output) = &mut self.write_output {
                        if let Err(error) = output.push(&batch) {
                            return Some(Err(error));
                        }
                        continue;
                    }
                    self.emitted = true;
                    return Some(Ok(batch));
                }
                Some(Err(e)) => {
                    if let Err(e) = self.retry(e) {
                        return Some(Err(e));
                    }
                }
                None => {
                    self.receiver = Some(receiver);
                    // A task of a steered scan that failed did not read all it should have.
                    let steering = self.tasks.get(self.index).map_or(&[][..], |t| &t.steering);
                    for (steered, instance) in steering.iter().zip(&self.instances) {
                        if let Err(e) = steered.broker.check() {
                            return Some(Err(e));
                        }
                        steered.broker.ended(steered.task, *instance);
                    }
                    if let Some(output) = self.write_output.take() {
                        match output.finish() {
                            Ok(stream) => self.published = Some(stream),
                            Err(error) => return Some(Err(error)),
                        }
                        continue;
                    }
                    return None;
                }
            }
        }
    }

    async fn start(&mut self) -> MeshResult<StreamReceiver> {
        let mux = self
            .query
            .cluster
            .worker(&self.worker)
            .ok_or(MeshError::Closed)?;
        let receiver = mux.open();
        let task = self.task();
        // The rows of the shared builds the task reads go to its worker once per query, and again
        // over a new connection: a worker that registers again has let them go.
        let mut shared_builds = vec![];
        for build in &task.shared_builds {
            if self
                .query
                .shared_sent
                .first(&self.worker, build.id, Some(&mux))?
            {
                JoinPruningCounters::add(&JOIN_PRUNING.shared_builds_sent, 1);
                JoinPruningCounters::add(&JOIN_PRUNING.shared_bytes_sent, build.ipc.len());
                log::info!(
                    "join pruning: query {}: shared build {} sent to worker {} ({} bytes)",
                    self.query.id,
                    build.id,
                    self.worker,
                    build.ipc.len()
                );
                shared_builds.push(SharedBuild {
                    id: build.id,
                    rows: build.ipc.to_vec(),
                });
            }
        }
        // A worker that reports its memory will report what the query held there.
        if let Some(grant) = self.query.policy.worker_grant {
            self.query.cluster.grant_sent(&self.worker, grant.id);
        }
        let mut request = StartTask {
            query_id: self.query.id.to_string(),
            plan: task.plan.to_vec(),
            input_bytes: if task.write_input.is_some() {
                task.bytes
            } else {
                0
            },
            attempt: self.attempt,
            producers: task.producers.clone(),
            inputs: task.inputs.clone(),
            peers: self.peers.to_vec(),
            filter_builds: task.filter_builds.clone(),
            filter_uses: task.filter_uses.clone(),
            planned_files: task.planned_files.clone(),
            options: self.query.options.values.clone(),
            unset_options: self.query.options.unset.clone(),
            file_tables: task.file_tables.clone(),
            shared_builds,
            routing_builds: task.routing_builds.clone(),
            policy: Some(encode_policy(self.query.policy)),
            role: encode_role(task.role) as i32,
            observe: task.observe,
            measure_work: task.work.is_some()
                && self.attempt == 0
                && !self.query.policy.analyze
                && !self.query.policy.memory_retry,
            owned_ranges: (task.owned_ranges.iter())
                .filter(|range| range.owner != self.worker)
                .cloned()
                .collect(),
            steered: vec![],
        };
        // What the task holds of its steered scans: as planned on its first run, and on a rerun,
        // what its first run held when it was lost.
        let mut instances = Vec::with_capacity(task.steering.len());
        for steered in &task.steering {
            let entry = steered
                .broker
                .start(steered.task, &self.worker)
                .map_err(|e| MeshError::Protocol(e.to_string()))?;
            instances.push(entry.instance);
            match steered.producer {
                Some(producer) => match request.producers.get_mut(producer) {
                    Some(stage) => stage.steered.push(entry),
                    None => {
                        return Err(MeshError::Protocol(format!(
                            "a steered scan of producer {producer}, of {}",
                            request.producers.len()
                        )));
                    }
                },
                None => request.steered.push(entry),
            }
        }
        self.upload = match &task.write_input {
            Some(input) => Some(Box::pin(input.clone().send(
                receiver.offer_input()?,
                Arc::clone(&self.context),
                self.query.cluster.compression(),
            ))),
            None => None,
        };
        self.instances = instances;
        mux.send(Frame::new(
            FrameKind::StartTask,
            receiver.id(),
            request.encode_to_vec(),
        ))
        .await?;
        Ok(receiver)
    }

    /// Moves the task to the next live worker, once, if none of its output was passed on.
    fn retry(&mut self, error: MeshError) -> Result<()> {
        let retryable = error.is_retryable();
        if retryable && let Some(running) = self.running.take() {
            running.hold_after_failure();
        }
        if !retryable || self.emitted || self.attempt > 0 {
            return Err(self.failure(error, retryable));
        }
        let Some((next, running)) = self.task().placement.next(
            &self.query.cluster,
            &self.worker,
            &self.task().routing_builds,
            self.query.policy.worker_grant,
        ) else {
            return Err(self.failure(error, retryable));
        };
        log::warn!(
            "query {}: rerunning a task of worker {} on {next} after: {error}",
            self.query.id,
            self.worker
        );
        self.task().record_reads(&self.query.cluster, &next);
        if let Some(output) = &mut self.write_output {
            output.reset();
        }
        self.running = Some(running);
        self.timer = Some(self.query.cluster.start_task(&next));
        self.worker = next;
        self.attempt += 1;
        Ok(())
    }

    /// The error the task fails with; a lost worker's lets the client retry the query.
    fn failure(&self, error: MeshError, retryable: bool) -> DataFusionError {
        let exhausted = error.is_resources_exhausted();
        let message = match error {
            MeshError::Remote(error) => without_kind_prefix(&error.message).to_string(),
            other => other.to_string(),
        };
        let message = format!("task on worker {}: {message}", self.worker);
        if retryable {
            worker_lost(message)
        } else if exhausted {
            resources_datafusion_err!("{message}")
        } else {
            exec_datafusion_err!("{message}")
        }
    }
}

#[cfg(test)]
mod tests;
