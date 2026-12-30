//! Partitioned hash joins whose cores help each other with the probe rows of a large partition.
//!
//! A partitioned join runs each partition on a core of its own: the build and probe rows of
//! partition `p` meet on the core that runs `p`. An exchange hashes keys to partitions, so a key
//! that holds many rows, or a few keys that hash alike, make one partition several times the
//! others, and the core that runs it the straggler of its stage.
//!
//! Here each partition still builds its own table, as a partitioned join does: tables the size of
//! a partition, which probe faster than one table of them all, built at once. Each output reads
//! its own partition's probe rows and probes its own partition's table with them, as a partitioned
//! join's output does, reading them once its table is built, so that a runtime filter of the build
//! side has reached the producers of the probe side's exchange by then as it would. While it waits
//! for more of its own rows, it helps: it probes the other partitions' tables with probe rows of
//! theirs that are already waiting, pulling each batch itself ([`ProbeSource`]). A partition that
//! a hot key or a few colliding keys make larger than the others, whose rows wait while its own
//! output works through them, is then probed by every core that waits for its own rows. Only a
//! partition that has handed out [`MIN_BATCHES`] is helped with: helping with a small one costs
//! more than it saves.
//!
//! An exchange keeps every partition's stream open until all of its producers end, and a hot
//! partition holds them back, so outputs whose partitions are done but not ended help while they
//! wait rather than once their partitions end. An output whose own partition ended helps with the
//! partitions worth helping with until their rows end, and ends once it has none to help with: it
//! waits for no other output, so that an output that is dropped before its end, under a limit, or
//! not run until others end, holds up none.
//!
//! Stealing has no fixed cost, so that a join whose partitions keep pace with each other runs as
//! the partitioned join does:
//! - nothing reads ahead and no task runs besides the outputs' own;
//! - its own output has priority on a partition's rows: another output takes only rows already
//!   waiting, and is not woken by their coming, which wakes the partition's own output, until its
//!   own partition ended. Rows of a partition whose output keeps up are then probed on its core,
//!   where the partition's table is;
//! - a partition's probe stream is dropped once its own output's join ends, which needs none of
//!   its rows: an exchange then holds no rows for it, as for a partitioned join's.
//!
//! Each partition's table is that of a collected join over the partition's build rows, which every
//! output probes with probe rows of the partition's [`ProbeSource`]. Only joins whose output
//! comes from their probe side are run so: a collected join emits the build rows that it keeps
//! (of a left, full, left semi or anti join) from the last of its probe streams to end, which
//! would run a partition's worth of output after every probe row of it. Rows of one key may come
//! out of several outputs, so a join whose output partitioning or order a node above relies on
//! keeps its partitions, as does one that reads a scan of the stage (its dynamic filter then
//! covers what the worker reads), a null-aware one, and one with a limit.

use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, TryLockError};
use std::task::{Context, Poll, Wake, Waker};

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{
    JoinType, Result, Statistics, exec_datafusion_err, internal_err, plan_err,
};
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::{RecordBatchStream, SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::{Distribution, Partitioning, PhysicalExpr};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType, EvaluationType};
use datafusion::physical_plan::fingerprint::{Fingerprinter, NoFingerprint, NodeFingerprint};
use datafusion::physical_plan::joins::{HashJoinExec, HashJoinExecBuilder, PartitionMode};
use datafusion::physical_plan::metrics::{
    Count, ExecutionPlanMetricsSet, MetricBuilder, MetricsSet,
};
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::statistics::StatisticsArgs;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    ChildStats, DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties,
    PlanProperties, ReplaceChildrenOptions, replace_children_if_necessary,
};
use futures::{Stream, StreamExt};

use crate::planner::portability::is_builtin;

/// `plan` with its partitioned hash joins run by outputs that help each other, where that gives
/// the same rows (see the module).
pub(crate) fn steal_worker_joins(plan: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
    with_stealing_joins(plan, Relied::default())
}

/// What nodes above rely on in a node's output, as [`crate::spilling`] finds it.
#[derive(Debug, Clone, Copy, Default)]
struct Relied {
    /// Its order: a node above requires an ordering of its input, or keeps the order of an input
    /// whose order a node above relies on.
    order: bool,
    /// Its partitioning: a node above requires its input partitioned by key, or passes the
    /// partitioning of an input whose partitioning a node above relies on.
    partitioning: bool,
}

/// `plan` with its partitioned hash joins run by outputs that help each other, given what nodes
/// above rely on in its output, from the bottom up.
fn with_stealing_joins(
    plan: Arc<dyn ExecutionPlan>,
    relied: Relied,
) -> Result<Arc<dyn ExecutionPlan>> {
    let required = plan.required_input_ordering();
    let maintains = plan.maintains_input_order();
    let distribution = plan.input_distribution_requirements().into_per_child();
    let redistributes = plan.is::<RepartitionExec>()
        || plan.is::<CoalescePartitionsExec>()
        || plan.is::<SortPreservingMergeExec>();
    let children = plan
        .children()
        .into_iter()
        .enumerate()
        .map(|(i, child)| {
            let child_relied = Relied {
                order: required.get(i).is_some_and(Option::is_some)
                    || (relied.order && maintains.get(i).copied().unwrap_or(false)),
                partitioning: matches!(distribution.get(i), Some(Distribution::KeyPartitioned(_)))
                    || (relied.partitioning && !redistributes),
            };
            with_stealing_joins(Arc::clone(child), child_relied)
        })
        .collect::<Result<Vec<_>>>()?;
    let plan = replace_children_if_necessary(plan, children)?;
    let Some(join) = plan.downcast_ref::<HashJoinExec>() else {
        return Ok(plan);
    };
    if !stealable(join, relied)? {
        return Ok(plan);
    }
    Ok(Arc::new(StealJoinExec::new(plan)))
}

/// Whether `join`'s outputs may take each other's probe rows (see the module).
fn stealable(join: &HashJoinExec, relied: Relied) -> Result<bool> {
    let probe_output = matches!(
        join.join_type(),
        JoinType::Inner
            | JoinType::Right
            | JoinType::RightSemi
            | JoinType::RightAnti
            | JoinType::RightMark
    );
    let partitions = join.right().output_partitioning().partition_count();
    Ok(*join.partition_mode() == PartitionMode::Partitioned
        && probe_output
        && !join.null_aware
        && join.fetch().is_none()
        && !relied.partitioning
        && !relied.order
        && partitions > 1
        && join.left().output_partitioning().partition_count() == partitions
        && !scans(join.left())?
        && !scans(join.right())?)
}

/// Whether `plan` reads a scan of its stage: of files, or of a registered codec, which is a leaf
/// that is no operator of the engine.
fn scans(plan: &Arc<dyn ExecutionPlan>) -> Result<bool> {
    let mut found = false;
    plan.apply(|node| {
        if node.is::<DataSourceExec>() || (node.children().is_empty() && !is_builtin(node.name())) {
            found = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(found)
}

/// A partitioned hash join whose outputs, once out of probe rows of their own partition, probe
/// other partitions' tables with the probe rows those have left (see the module). Its child is
/// the join it runs, which steps that prepare a stage may still change, as any other join, and
/// whose metrics the partitions' joins record.
pub(crate) struct StealJoinExec {
    join: Arc<dyn ExecutionPlan>,
    partitions: usize,
    properties: Arc<PlanProperties>,
    state: Mutex<StealState>,
    metrics: ExecutionPlanMetricsSet,
}

#[derive(Default)]
struct StealState {
    /// The running join, while some output is still to be executed: the outputs hold it from
    /// then on.
    running: Option<Arc<Running>>,
    /// Outputs of the running join executed so far.
    executed: usize,
}

/// The probe batches a partition hands out before other outputs open its join to help with it.
/// A partition that has handed out fewer is not worth another core: opening its join costs a
/// stream per output (its metrics, polling its build), and probing a batch on a core whose caches
/// hold none of the partition's table costs more than it saves. TPC-DS q91, whose joins hand out a
/// batch or two per partition, took 7% longer without it and 1% with it; a hot partition of a
/// skewed join hands out hundreds.
const MIN_BATCHES: usize = 16;

/// What the outputs of a running join tell each other about which partitions to help with.
struct Helping {
    /// By partition, whether its source handed out [`MIN_BATCHES`].
    worth: Box<[AtomicBool]>,
    /// The partitions worth helping with so far, raised after their `worth` flags.
    worth_count: AtomicUsize,
    /// By output, whether its own partition's join ended, after which it waits for the other
    /// partitions' rows.
    own_ended: Box<[AtomicBool]>,
}

impl std::fmt::Debug for Helping {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Helping")
            .field("worth", &self.worth)
            .field("own_ended", &self.own_ended)
            .finish_non_exhaustive()
    }
}

impl Helping {
    fn new(partitions: usize) -> Self {
        Self {
            worth: (0..partitions).map(|_| AtomicBool::new(false)).collect(),
            worth_count: AtomicUsize::new(0),
            own_ended: (0..partitions).map(|_| AtomicBool::new(false)).collect(),
        }
    }

    /// Records that `partition` handed out [`MIN_BATCHES`].
    fn worth(&self, partition: usize) {
        if let Some(worth) = self.worth.get(partition) {
            worth.store(true, Ordering::Release);
            self.worth_count.fetch_add(1, Ordering::AcqRel);
        }
    }

    /// Records that `output`'s own partition's join ended.
    fn own_ended(&self, output: usize) {
        if let Some(ended) = self.own_ended.get(output) {
            ended.store(true, Ordering::Release);
        }
    }

    /// Whether `output`'s own partition's join ended.
    fn has_own_ended(&self, output: usize) -> bool {
        self.own_ended
            .get(output)
            .is_some_and(|ended| ended.load(Ordering::Acquire))
    }
}

/// A running join: a part per partition, its probe source and a collected join over its build
/// rows probed by any output, made by the first output that needs it (see [`Running::part`]).
struct Running {
    /// The partitioned join it runs.
    join: Arc<dyn ExecutionPlan>,
    /// By partition, its part once made.
    parts: Vec<Mutex<Option<Arc<Part>>>>,
    helping: Arc<Helping>,
}

/// What a running join runs of one partition.
struct Part {
    /// The partition's probe rows, closed once the partition's own output's join ends.
    source: Arc<ProbeSource>,
    /// The collected join over the partition's build rows that every output probes with them.
    join: Arc<dyn ExecutionPlan>,
}

impl Running {
    /// The part of `partition`, made by the first output that needs it: its own output when
    /// executed, as a partitioned join's output executes its partition, each in its own task;
    /// another output only when it first helps with a partition whose own output has not made
    /// it, as when that output was not executed yet. An error making it goes to that output.
    ///
    /// A partition's own output makes or finds its part when executed, before its own join can
    /// end and close the part's source, so an output that helps after that finds the closed
    /// part: no output makes a fresh source of a partition whose own output's join ended.
    fn part(&self, partition: usize, context: &Arc<TaskContext>) -> Result<Arc<Part>> {
        let Some(slot) = self.parts.get(partition) else {
            return internal_err!("StealJoinExec has no partition {partition}");
        };
        // Held while the part is made, briefly: an output that needs it meanwhile waits for it.
        let mut slot = slot
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(part) = &*slot {
            return Ok(Arc::clone(part));
        }
        let part = Arc::new(self.make_part(partition, context)?);
        *slot = Some(Arc::clone(&part));
        Ok(part)
    }

    /// The part of `partition`: its probe stream executed, as a partitioned join's is, and read
    /// through a source that any output may poll, and a collected join that builds the
    /// partition's table and probes it with the source's rows.
    fn make_part(&self, partition: usize, context: &Arc<TaskContext>) -> Result<Part> {
        let Some(join) = self.join.downcast_ref::<HashJoinExec>() else {
            return internal_err!("StealJoinExec runs a hash join");
        };
        let partitions = self.parts.len();
        let source = Arc::new(ProbeSource::new(
            join.right().execute(partition, Arc::clone(context))?,
            partition,
            Arc::clone(&self.helping),
        ));
        let build: Arc<dyn ExecutionPlan> =
            Arc::new(PartitionExec::new(Arc::clone(join.left()), partition));
        let probe: Arc<dyn ExecutionPlan> = Arc::new(ProbeReaderExec {
            source: Arc::clone(&source),
            helping: Arc::clone(&self.helping),
            partition,
            schema: join.right().schema(),
            properties: Arc::new(PlanProperties::new(
                join.right().equivalence_properties().clone(),
                Partitioning::UnknownPartitioning(partitions),
                EmissionType::Incremental,
                Boundedness::Bounded,
            )),
        });
        // A join of its own, without the dynamic filter of the partitioned join, which the
        // partitions' joins would each fill with their keys alone. It builds its table as the
        // partitioned join builds each partition's, of keys as many times sparser than the whole
        // build side's as there are partitions, and records its metrics as the partitioned
        // join's, which history and `EXPLAIN ANALYZE` read. It takes the table that an earlier
        // query kept of the partition, or gives the one it builds to be kept with those of the
        // other partitions, as the partitioned join's partition does.
        let partition_join =
            HashJoinExecBuilder::new(build, probe, join.on().to_vec(), *join.join_type())
                .with_partition_mode(PartitionMode::CollectLeft)
                .with_filter(join.filter().cloned())
                .with_projection_ref(join.projection.clone())
                .with_null_equality(join.null_equality())
                .with_key_summaries(join.key_summaries)
                .with_key_summary_min_gaps(join.key_summary_min_gaps.clone())
                .with_spill_level(join.spill_level())
                .with_build_partitions(partitions)
                .with_partition_build(join.partition_build(context, partition)?)
                .with_metrics(join.metrics_set().clone())
                .build_exec()?;
        if partition_join.schema() != join.schema() {
            return internal_err!("StealJoinExec's partition join changed the join's schema");
        }
        Ok(Part {
            source,
            join: partition_join,
        })
    }
}

impl std::fmt::Debug for StealJoinExec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StealJoinExec")
            .field("partitions", &self.partitions)
            .finish()
    }
}

impl StealJoinExec {
    /// Runs `join`, a partitioned hash join whose output comes from its probe side (see
    /// [`stealable`]): a partition's join would emit the build rows it keeps once every output
    /// probed it, and only the partition's own output probes a partition not worth helping with.
    pub(crate) fn new(join: Arc<dyn ExecutionPlan>) -> Self {
        let partitions = join.output_partitioning().partition_count();
        // An output emits rows of every partition whose probe rows it takes.
        let mut equivalence = join.equivalence_properties().clone();
        equivalence.clear_orderings();
        equivalence.clear_per_partition_constants();
        let properties = PlanProperties::new(
            equivalence,
            Partitioning::UnknownPartitioning(partitions),
            join.pipeline_behavior(),
            join.boundedness(),
        )
        // Nothing runs before an output is polled.
        .with_evaluation_type(EvaluationType::Lazy);
        Self {
            join,
            partitions,
            properties: Arc::new(properties),
            state: Mutex::new(StealState::default()),
            metrics: ExecutionPlanMetricsSet::new(),
        }
    }

    /// The running join, started at the first output executed, and at the first executed again
    /// after every output was.
    fn running(&self) -> Result<Arc<Running>> {
        let Ok(mut state) = self.state.lock() else {
            return internal_err!("StealJoinExec's state was poisoned");
        };
        let running = match &state.running {
            Some(running) => Arc::clone(running),
            None => {
                let running = Arc::new(self.start());
                state.running = Some(Arc::clone(&running));
                state.executed = 0;
                running
            }
        };
        state.executed += 1;
        if state.executed >= self.partitions {
            state.running = None;
        }
        Ok(running)
    }

    /// The join started: a slot per partition, whose part the first output that needs it makes
    /// (see [`Running::part`]), so that no output pays for the others' partitions.
    fn start(&self) -> Running {
        Running {
            join: Arc::clone(&self.join),
            parts: (0..self.partitions).map(|_| Mutex::new(None)).collect(),
            helping: Arc::new(Helping::new(self.partitions)),
        }
    }
}

/// The probe rows of one partition, read by whichever output's task polls them: no task reads
/// ahead.
///
/// One poller holds the stream at a time. A poller that finds it held does not wait: it returns
/// `Pending`, to be woken by the holder once it lets go. The stream is polled with one waker
/// that wakes every poller that found it pending, as the stream keeps the waker of its last poll
/// only: a waker of each poller's own would wake the last poller alone.
struct ProbeSource {
    /// The partition's probe stream, `None` once it ended or failed.
    stream: Mutex<Option<SendableRecordBatchStream>>,
    /// The pollers that polled the stream, woken all at once by whatever wakes it.
    readers: Arc<Wakers>,
    /// The waker the stream is polled with, which wakes `readers`.
    fan_out: Waker,
    /// The pollers that found the stream held, woken by the holder once it lets go.
    blocked: Wakers,
    /// The batches it handed out, of which [`MIN_BATCHES`] make the partition worth helping with.
    handed: AtomicUsize,
    /// Whether the partition's own output took a batch of it: its join's table is built, and it
    /// probes it.
    fed: AtomicBool,
    partition: usize,
    helping: Arc<Helping>,
}

impl std::fmt::Debug for ProbeSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ProbeSource")
    }
}

/// Wakers to wake together, each once: registering a waker again before they are woken keeps
/// one of it.
#[derive(Default)]
struct Wakers(Mutex<Vec<Waker>>);

impl Wakers {
    fn lock(&self) -> std::sync::MutexGuard<'_, Vec<Waker>> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn register(&self, waker: &Waker) {
        let mut wakers = self.lock();
        if !wakers.iter().any(|registered| registered.will_wake(waker)) {
            wakers.push(waker.clone());
        }
    }

    /// Wakes and forgets every registered waker, but forgets `running`'s without waking it: that
    /// of the task running now, which needs no waking to look again.
    fn wake_all(&self, running: Option<&Waker>) {
        let wakers = std::mem::take(&mut *self.lock());
        for waker in wakers {
            if !running.is_some_and(|running| running.will_wake(&waker)) {
                waker.wake();
            }
        }
    }
}

impl Wake for Wakers {
    fn wake(self: Arc<Self>) {
        self.wake_all(None);
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.wake_all(None);
    }
}

impl ProbeSource {
    fn new(stream: SendableRecordBatchStream, partition: usize, helping: Arc<Helping>) -> Self {
        let readers = Arc::new(Wakers::default());
        Self {
            stream: Mutex::new(Some(stream)),
            fan_out: Waker::from(Arc::clone(&readers)),
            readers,
            blocked: Wakers::default(),
            handed: AtomicUsize::new(0),
            fed: AtomicBool::new(false),
            partition,
            helping,
        }
    }

    /// The next probe batch, to the output whose task polls; `Ready(None)` once the stream ended,
    /// was closed, or failed for another poller, which got its error.
    ///
    /// A poller that does not `wait` takes a batch only if the stream has one at once: it is not
    /// woken when the stream has rows, nor when another poller lets go of it.
    ///
    /// No poller that waits misses its wakeup:
    /// - one that finds the stream held registers in `blocked`, then tries again: if the second
    ///   try finds it held too, the holder lets go after the registration and then wakes
    ///   `blocked`, this poller with it;
    /// - one that holds the stream registers in `readers` before polling it: whatever wakes the
    ///   stream after a poll that found it pending wakes `fan_out`, which wakes `readers`, this
    ///   poller with it, whichever poller polled the stream last.
    fn poll_next(&self, cx: &mut Context<'_>, wait: bool) -> Poll<Option<Result<RecordBatch>>> {
        let mut held = match self.try_hold() {
            Some(held) => held,
            None if !wait => return Poll::Pending,
            None => {
                self.blocked.register(cx.waker());
                match self.try_hold() {
                    Some(held) => held,
                    None => return Poll::Pending,
                }
            }
        };
        let polled = match held.as_mut() {
            None => Poll::Ready(None),
            Some(stream) => {
                if wait {
                    self.readers.register(cx.waker());
                }
                let mut fan_out = Context::from_waker(&self.fan_out);
                // A panic of the stream fails it, rather than leaving it to other pollers.
                std::panic::catch_unwind(AssertUnwindSafe(|| stream.poll_next_unpin(&mut fan_out)))
                    .unwrap_or_else(|_| {
                        Poll::Ready(Some(Err(exec_datafusion_err!(
                            "a StealJoinExec probe input panicked"
                        ))))
                    })
            }
        };
        let ended = held.is_some() && !matches!(polled, Poll::Pending | Poll::Ready(Some(Ok(_))));
        if ended {
            *held = None;
        }
        drop(held);
        self.blocked.wake_all(Some(cx.waker()));
        if ended {
            // The other pollers find it ended.
            self.readers.wake_all(Some(cx.waker()));
        }
        if matches!(polled, Poll::Ready(Some(Ok(_))))
            && self.handed.fetch_add(1, Ordering::Relaxed) + 1 == MIN_BATCHES
        {
            self.helping.worth(self.partition);
        }
        polled
    }

    /// Drops the stream, whose rows no output needs any more: its pollers find it ended.
    fn close(&self) {
        let stream = self
            .stream
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        drop(stream);
        self.blocked.wake_all(None);
        self.readers.wake_all(None);
    }

    /// The stream, unless another poller holds it.
    fn try_hold(&self) -> Option<std::sync::MutexGuard<'_, Option<SendableRecordBatchStream>>> {
        match self.stream.try_lock() {
            Ok(held) => Some(held),
            Err(TryLockError::Poisoned(poisoned)) => Some(poisoned.into_inner()),
            Err(TryLockError::WouldBlock) => None,
        }
    }
}

/// One output: its own partition's join, and while that waits for rows, or once it ended, the
/// joins of the other partitions worth helping with, each executed for this output once the
/// partition is (see [`MIN_BATCHES`]).
struct StealStream {
    schema: SchemaRef,
    output: usize,
    context: Arc<TaskContext>,
    running: Arc<Running>,
    /// Its own partition's stream, until it ends.
    own: Option<SendableRecordBatchStream>,
    /// The other partitions' streams, by partition, once it helps.
    others: Vec<Other>,
    /// Of `others`, those open.
    open: usize,
    /// The partitions worth helping with when it last looked for them.
    seen_worth: usize,
    /// The other partition polled first, the last that had rows: an output keeps probing a
    /// partition while it has probe rows.
    next: usize,
    stolen: Count,
    /// Its own partition's probe source, closed once its own join ends.
    own_source: Arc<ProbeSource>,
}

/// Another partition's stream of an output.
enum Other {
    Unopened,
    Open(SendableRecordBatchStream),
    Ended,
}

impl StealStream {
    /// Records that its own partition's join ended: from then on the output waits for the other
    /// partitions' rows, and the partition's probe stream, whose rows no output needs any more,
    /// is dropped. Those rows were all taken, or the join ended without them, as an inner join of
    /// an empty table does.
    fn end_own(&mut self) {
        self.own = None;
        self.own_source.close();
        self.running.helping.own_ended(self.output);
    }

    /// The next batch of the joins of the other partitions worth helping with, opening those that
    /// became so, polled in turn from `next`; `None` if none has one now. In the usual case, where
    /// no partition is worth helping with, an atomic load.
    fn poll_others(&mut self, cx: &mut Context<'_>) -> Option<Result<RecordBatch>> {
        let helping = Arc::clone(&self.running.helping);
        let worth = helping.worth_count.load(Ordering::Acquire);
        if worth > self.seen_worth {
            self.seen_worth = worth;
            for partition in 0..self.others.len() {
                let unopened = matches!(self.others.get(partition), Some(Other::Unopened));
                let worth = helping
                    .worth
                    .get(partition)
                    .is_some_and(|worth| worth.load(Ordering::Acquire));
                if partition == self.output || !unopened || !worth {
                    continue;
                }
                let opened = self
                    .running
                    .part(partition, &self.context)
                    .and_then(|part| part.join.execute(self.output, Arc::clone(&self.context)));
                match opened {
                    Ok(stream) => {
                        self.others[partition] = Other::Open(stream);
                        self.open += 1;
                    }
                    Err(error) => {
                        self.others[partition] = Other::Ended;
                        return Some(Err(error));
                    }
                }
            }
        }
        if self.open == 0 {
            return None;
        }
        let count = self.others.len();
        for step in 0..count {
            let partition = (self.next + step) % count;
            let Some(Other::Open(stream)) = self.others.get_mut(partition) else {
                continue;
            };
            match stream.poll_next_unpin(cx) {
                Poll::Ready(Some(batch)) => {
                    self.next = partition;
                    self.stolen.add(1);
                    return Some(batch);
                }
                Poll::Ready(None) => {
                    self.others[partition] = Other::Ended;
                    self.open -= 1;
                }
                Poll::Pending => {}
            }
        }
        None
    }

    /// Once its own partition's join ended: the next batch of the joins of the other partitions
    /// worth helping with, which it waits for, and the end once it has none open. It waits for no
    /// other output: the rows of a partition not worth helping with are its own output's, and an
    /// output whose own join ended closed its partition's source.
    fn poll_tail(&mut self, cx: &mut Context<'_>) -> Poll<Option<Result<RecordBatch>>> {
        if let Some(batch) = self.poll_others(cx) {
            return Poll::Ready(Some(batch));
        }
        // Its open joins wake it, as it waits for their rows.
        if self.open == 0 {
            Poll::Ready(None)
        } else {
            Poll::Pending
        }
    }
}

impl Stream for StealStream {
    type Item = Result<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = &mut *self;
        if let Some(own) = &mut this.own {
            match own.poll_next_unpin(cx) {
                Poll::Ready(Some(batch)) => return Poll::Ready(Some(batch)),
                Poll::Ready(None) => this.end_own(),
                // Only once its own join took probe rows, which a collected join does once its
                // table is built: until then the output builds its own partition's table and
                // reads its own rows first, as a partitioned join's does, and helping would build
                // the other partitions' tables in their outputs' place. Not once its join output
                // rows: a join coalesces its rows into batches, and a selective one outputs none
                // for long. An output of an empty partition helps once it ended.
                Poll::Pending if !this.own_source.fed.load(Ordering::Acquire) => {
                    return Poll::Pending;
                }
                // It takes the rows that the other partitions worth helping with have waiting,
                // while its own join, which wakes it, is pending.
                Poll::Pending => {
                    return match this.poll_others(cx) {
                        Some(batch) => Poll::Ready(Some(batch)),
                        None => Poll::Pending,
                    };
                }
            }
        }
        this.poll_tail(cx)
    }
}

impl RecordBatchStream for StealStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

impl DisplayAs for StealJoinExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        match t {
            DisplayFormatType::Default | DisplayFormatType::Verbose => {
                write!(f, "StealJoinExec: partitions={}", self.partitions)
            }
            DisplayFormatType::TreeRender => write!(f, "partitions={}", self.partitions),
        }
    }
}

impl ExecutionPlan for StealJoinExec {
    fn fingerprint(&self, _state: &mut Fingerprinter) -> Result<NodeFingerprint, NoFingerprint> {
        // The join's rows, in partitions that depend on timing.
        Ok(NodeFingerprint::Transparent)
    }

    fn name(&self) -> &str {
        "StealJoinExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.join]
    }

    fn child_stats_requests(&self, _partition: Option<usize>) -> Vec<ChildStats> {
        // An output returns rows of any partition.
        vec![ChildStats::At(None)]
    }

    fn statistics_from_inputs(
        &self,
        input_stats: &[Arc<Statistics>],
        args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        match (args.partition(), input_stats) {
            (None, [join]) => Ok(Arc::clone(join)),
            _ => Ok(Arc::new(Statistics::new_unknown(&self.schema()))),
        }
    }

    fn required_input_distribution(&self) -> Vec<Distribution> {
        vec![Distribution::UnspecifiedDistribution]
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![false]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    #[expect(deprecated)]
    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        _options: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.with_new_children(children)
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if children.len() != 1 {
            return plan_err!("StealJoinExec expects one child, got {}", children.len());
        }
        let join = children.swap_remove(0);
        let stealable = join
            .downcast_ref::<HashJoinExec>()
            .is_some_and(|join| *join.partition_mode() == PartitionMode::Partitioned);
        if !stealable {
            // A step that replaced the join keeps what it made of it.
            return Ok(join);
        }
        Ok(Arc::new(Self::new(join)))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        if partition >= self.partitions {
            return internal_err!("StealJoinExec has no output {partition}");
        }
        let running = self.running()?;
        let part = running.part(partition, &context)?;
        let own = Some(part.join.execute(partition, Arc::clone(&context))?);
        Ok(Box::pin(StealStream {
            schema: self.schema(),
            output: partition,
            others: (0..self.partitions).map(|_| Other::Unopened).collect(),
            open: 0,
            seen_worth: 0,
            next: (partition + 1) % self.partitions,
            stolen: MetricBuilder::new(&self.metrics).counter("stolen_batches", partition),
            own_source: Arc::clone(&part.source),
            context,
            running,
            own,
        }))
    }
}

/// One partition of its input, as a plan of one partition.
#[derive(Debug)]
struct PartitionExec {
    input: Arc<dyn ExecutionPlan>,
    partition: usize,
    properties: Arc<PlanProperties>,
}

impl PartitionExec {
    fn new(input: Arc<dyn ExecutionPlan>, partition: usize) -> Self {
        let properties = PlanProperties::new(
            input.equivalence_properties().clone(),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            input.boundedness(),
        );
        Self {
            input,
            partition,
            properties: Arc::new(properties),
        }
    }
}

impl DisplayAs for PartitionExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "PartitionExec: partition={}", self.partition)
    }
}

impl ExecutionPlan for PartitionExec {
    fn name(&self) -> &str {
        "PartitionExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    #[expect(deprecated)]
    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        _options: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.with_new_children(children)
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if children.len() != 1 {
            return plan_err!("PartitionExec expects one child, got {}", children.len());
        }
        Ok(Arc::new(Self::new(children.swap_remove(0), self.partition)))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        if partition != 0 {
            return internal_err!("PartitionExec has one partition, not {partition}");
        }
        self.input.execute(self.partition, context)
    }
}

/// The probe rows of one partition, as many streams as outputs, each of which polls the
/// partition's [`ProbeSource`].
#[derive(Debug)]
struct ProbeReaderExec {
    source: Arc<ProbeSource>,
    /// Whether an output's own partition's join ended.
    helping: Arc<Helping>,
    partition: usize,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
}

impl DisplayAs for ProbeReaderExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "ProbeReaderExec: partition={}", self.partition)
    }
}

impl ExecutionPlan for ProbeReaderExec {
    fn name(&self) -> &str {
        "ProbeReaderExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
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

    #[expect(deprecated)]
    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        _options: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.with_new_children(children)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return plan_err!("ProbeReaderExec has no children");
        }
        Ok(self)
    }

    fn execute(
        &self,
        output: usize,
        _context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        if output >= self.properties.partitioning.partition_count() {
            return internal_err!("ProbeReaderExec has no output {output}");
        }
        let source = Arc::clone(&self.source);
        let helping = Arc::clone(&self.helping);
        let own = output == self.partition;
        let stream = futures::stream::poll_fn(move |cx| {
            // The partition's own output has priority on its rows: another output takes those
            // already waiting while its own partition has rows to come, and is not woken by their
            // coming, which wakes the partition's own output, so that a partition whose output
            // keeps up is probed on its own core. Once its own partition ended, it waits.
            let wait = own || helping.has_own_ended(output);
            let polled = source.poll_next(cx, wait);
            if own && matches!(polled, Poll::Ready(Some(Ok(_)))) {
                source.fed.store(true, Ordering::Release);
            }
            polled
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.schema),
            stream,
        )))
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use std::time::{Duration, Instant};

    use datafusion::arrow::array::Int64Array;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::util::pretty::pretty_format_batches;
    use datafusion::common::DataFusionError;
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::physical_expr::expressions::col;
    use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
    use futures::channel::mpsc::UnboundedSender;
    use futures::stream::BoxStream;

    use super::*;

    const PARTITIONS: usize = 8;
    const WAIT: Duration = Duration::from_secs(20);

    fn schema(prefix: &str) -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new(format!("{prefix}_key"), DataType::Int64, true),
            Field::new(format!("{prefix}_value"), DataType::Int64, false),
        ]))
    }

    /// `rows` as batches of `batch_rows`, in the partition of each key (its value mod
    /// PARTITIONS, NULL in partition 0), as an exchange routes them.
    fn partitioned(
        prefix: &str,
        rows: &[(Option<i64>, i64)],
        batch_rows: usize,
    ) -> Vec<Vec<RecordBatch>> {
        let mut parts: Vec<Vec<(Option<i64>, i64)>> = vec![vec![]; PARTITIONS];
        for &(key, value) in rows {
            let partition = key.map_or(0, |key| key.rem_euclid(PARTITIONS as i64) as usize);
            parts[partition].push((key, value));
        }
        parts
            .into_iter()
            .map(|rows| {
                rows.chunks(batch_rows)
                    .map(|chunk| {
                        RecordBatch::try_new(
                            schema(prefix),
                            vec![
                                Arc::new(chunk.iter().map(|(key, _)| *key).collect::<Int64Array>()),
                                Arc::new(Int64Array::from_iter_values(
                                    chunk.iter().map(|(_, v)| *v),
                                )),
                            ],
                        )
                        .unwrap()
                    })
                    .collect()
            })
            .collect()
    }

    fn join(
        build: Arc<dyn ExecutionPlan>,
        probe: Arc<dyn ExecutionPlan>,
        join_type: JoinType,
    ) -> Arc<dyn ExecutionPlan> {
        let on = vec![(
            col("b_key", &build.schema()).unwrap(),
            col("p_key", &probe.schema()).unwrap(),
        )];
        HashJoinExecBuilder::new(build, probe, on, join_type)
            .with_partition_mode(PartitionMode::Partitioned)
            .build_exec()
            .unwrap()
    }

    /// Every output of `plan`, each read by a task of its own that spends `work` per batch.
    /// Batches of 128 rows, no more than a probe batch of the tests: a join that coalesced its
    /// rows into larger ones would read many probe batches at once between its consumer's work,
    /// and its partition's own output would drain whatever rows wait before another took any.
    async fn read(plan: &Arc<dyn ExecutionPlan>, work: Duration) -> Vec<Result<RecordBatch>> {
        let config = datafusion::prelude::SessionConfig::new().with_batch_size(128);
        let context = Arc::new(TaskContext::default().with_session_config(config));
        let partitions = plan.output_partitioning().partition_count();
        let streams: Vec<_> = (0..partitions)
            .map(|p| plan.execute(p, Arc::clone(&context)).unwrap())
            .collect();
        let tasks: Vec<_> = streams
            .into_iter()
            .map(|mut stream| {
                tokio::spawn(async move {
                    let mut batches = Vec::new();
                    while let Some(batch) = stream.next().await {
                        batches.push(batch);
                        let until = Instant::now() + work;
                        while Instant::now() < until {
                            std::hint::spin_loop();
                        }
                    }
                    batches
                })
            })
            .collect();
        tokio::time::timeout(WAIT, futures::future::try_join_all(tasks))
            .await
            .expect("the outputs ended")
            .unwrap()
            .into_iter()
            .flatten()
            .collect()
    }

    fn sorted_rows(batches: Vec<Result<RecordBatch>>) -> Vec<String> {
        let batches: Vec<RecordBatch> = batches.into_iter().map(Result::unwrap).collect();
        let text = pretty_format_batches(&batches).unwrap().to_string();
        let mut rows: Vec<String> = text
            .lines()
            .filter(|line| line.starts_with('|'))
            .skip(1)
            .map(str::to_string)
            .collect();
        rows.sort();
        rows
    }

    fn stolen(plan: &Arc<dyn ExecutionPlan>) -> usize {
        plan.metrics()
            .and_then(|metrics| metrics.sum_by_name("stolen_batches"))
            .map_or(0, |value| value.as_usize())
    }

    /// Two hot keys in partition 0, one matching and one not, NULL keys on both sides, and keys of
    /// either side alone: every join type that steals returns the partitioned join's rows, and
    /// the other outputs take some of the hot partition's probe batches.
    #[tokio::test]
    async fn every_join_type_returns_the_partitioned_rows_of_a_hot_partition() {
        let mut build: Vec<(Option<i64>, i64)> = (0..200).map(|k| (Some(k), k * 10)).collect();
        build.push((Some(0), -1));
        build.push((None, -2));
        build.extend((1000..1010).map(|k| (Some(k), k)));
        let mut probe: Vec<(Option<i64>, i64)> = (0..30_000)
            .map(|i| (Some(if i % 2 == 0 { 0 } else { 8000 }), i))
            .collect();
        probe.extend((0..2000).map(|i| (Some(100 + i % 150), i)));
        probe.extend((0..50).map(|i| (None, i)));
        probe.extend((0..50).map(|i| (Some(5000 + i), i)));
        let build = partitioned("b", &build, 64);
        let probe = partitioned("p", &probe, 256);
        for join_type in [
            JoinType::Inner,
            JoinType::Right,
            JoinType::RightSemi,
            JoinType::RightAnti,
            JoinType::RightMark,
        ] {
            let left = MemorySourceConfig::try_new_exec(&build, schema("b"), None).unwrap();
            let right = MemorySourceConfig::try_new_exec(&probe, schema("p"), None).unwrap();
            let reference = join(left.clone(), right.clone(), join_type);
            let expected = sorted_rows(read(&reference, Duration::ZERO).await);
            let stealing = StealJoinExec::new(join(left, right, join_type));
            let config = datafusion::prelude::SessionConfig::new().with_batch_size(128);
            let context = Arc::new(TaskContext::default().with_session_config(config));
            let mut hot = stealing.execute(0, Arc::clone(&context)).unwrap();
            let running = stealing.state.lock().unwrap().running.clone().unwrap();
            let mut batches = Vec::new();
            while !running.helping.worth[0].load(Ordering::Acquire) {
                batches.push(Ok(next(&mut hot).await.unwrap()));
            }
            let helpers = (1..PARTITIONS)
                .map(|partition| stealing.execute(partition, Arc::clone(&context)).unwrap());
            let remaining = futures::stream::select_all(helpers).chain(hot);
            batches.extend(
                tokio::time::timeout(WAIT, remaining.collect::<Vec<_>>())
                    .await
                    .unwrap(),
            );
            let actual = sorted_rows(batches);
            assert_eq!(actual.len(), expected.len(), "{join_type}");
            assert!(actual == expected, "{join_type}");
            let stealing: Arc<dyn ExecutionPlan> = Arc::new(stealing);
            assert!(stolen(&stealing) > 0, "{join_type}: no batch was stolen");
        }
    }

    /// Reads in which another output may steal before a test finds that none did: whether one
    /// does depends on whether it runs while rows of the hot partition wait, which a loaded
    /// machine misses now and then.
    const ATTEMPTS: usize = 5;

    /// Whether the test may run on more than one core: on one, the hot partition's own output
    /// may take every row before another output runs.
    fn parallel() -> bool {
        #[expect(
            clippy::disallowed_methods,
            reason = "the cores the test process may run on, not those a query plans for"
        )]
        let cores = std::thread::available_parallelism();
        cores.is_ok_and(|cores| cores.get() > 1)
    }

    /// The batches of an input partition, made on each execution.
    type Batches = Arc<dyn Fn() -> BoxStream<'static, Result<RecordBatch>> + Send + Sync>;

    /// An input partition whose batches a function makes on each execution.
    struct Source(SchemaRef, Batches);

    impl std::fmt::Debug for Source {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("Source")
        }
    }

    impl PartitionStream for Source {
        fn schema(&self) -> &SchemaRef {
            &self.0
        }

        fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
            Box::pin(RecordBatchStreamAdapter::new(
                Arc::clone(&self.0),
                (self.1)(),
            ))
        }
    }

    /// An input of `PARTITIONS` partitions whose batches `batches` makes by partition, as no
    /// scan of the stage.
    fn streamed(prefix: &str, batches: impl Fn(usize) -> Batches) -> Arc<dyn ExecutionPlan> {
        let partitions = (0..PARTITIONS)
            .map(|partition| {
                Arc::new(Source(schema(prefix), batches(partition))) as Arc<dyn PartitionStream>
            })
            .collect();
        Arc::new(
            StreamingTableExec::try_new(schema(prefix), partitions, None, [], false, None).unwrap(),
        )
    }

    /// The batch of key `key`'s one row of `prefix`.
    fn batch_of(prefix: &str, key: i64) -> RecordBatch {
        partitioned(prefix, &[(Some(key), 1)], 1)[key as usize % PARTITIONS][0].clone()
    }

    /// The batch of key `key`'s one row of `prefix`, made on each execution.
    fn one_row(prefix: &str, key: i64) -> Batches {
        let batch = batch_of(prefix, key);
        Arc::new(move || futures::stream::iter([Ok(batch.clone())]).boxed())
    }

    /// A partitioned join over a small build side and a probe side of a row per partition, but
    /// partition 1, which is `odd`.
    fn with_probe(odd: Batches) -> Arc<dyn ExecutionPlan> {
        let build: Vec<(Option<i64>, i64)> = (0..64).map(|k| (Some(k), k)).collect();
        let left =
            MemorySourceConfig::try_new_exec(&partitioned("b", &build, 8), schema("b"), None)
                .unwrap();
        let right = streamed("p", |partition| {
            if partition == 1 {
                Arc::clone(&odd)
            } else {
                one_row("p", partition as i64)
            }
        });
        Arc::new(StealJoinExec::new(join(left, right, JoinType::Inner)))
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_failed_probe_partition_fails_an_output() {
        let plan = with_probe(Arc::new(|| {
            futures::stream::iter([
                Ok(batch_of("p", 1)),
                Err(DataFusionError::Execution("broken".into())),
            ])
            .boxed()
        }));
        let errors: Vec<String> = read(&plan, Duration::ZERO)
            .await
            .into_iter()
            .filter_map(|batch| batch.err().map(|e| e.to_string()))
            .collect();
        assert!(errors.iter().any(|e| e.contains("broken")), "{errors:?}");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_panicking_probe_partition_fails_an_output() {
        let plan = with_probe(Arc::new(|| {
            futures::stream::iter([Ok(batch_of("p", 1))])
                .chain(futures::stream::poll_fn(|_| panic!("input panicked")))
                .boxed()
        }));
        let errors: Vec<String> = read(&plan, Duration::ZERO)
            .await
            .into_iter()
            .filter_map(|batch| batch.err().map(|e| e.to_string()))
            .collect();
        assert!(errors.iter().any(|e| e.contains("panicked")), "{errors:?}");
    }

    /// Dropping every output stops a probe partition that would never end.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn dropped_outputs_stop_the_probe_side() {
        struct Dropped(Arc<AtomicBool>);
        impl Drop for Dropped {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }
        let dropped = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&dropped);
        let plan = with_probe(Arc::new(move || {
            let guard = Dropped(Arc::clone(&flag));
            futures::stream::repeat_with(move || {
                let _guard = &guard;
                Ok(batch_of("p", 1))
            })
            .boxed()
        }));
        let context = Arc::new(TaskContext::default());
        let mut streams: Vec<_> = (0..PARTITIONS)
            .map(|p| plan.execute(p, Arc::clone(&context)).unwrap())
            .collect();
        streams[1].next().await.unwrap().unwrap();
        drop(streams);
        drop(plan);
        tokio::time::timeout(WAIT, async {
            while !dropped.load(Ordering::SeqCst) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the probe side was dropped");
    }

    /// A join over 64 build keys and 640 probe rows, 10 of each key.
    fn ten_per_key() -> Arc<dyn ExecutionPlan> {
        let build: Vec<(Option<i64>, i64)> = (0..64).map(|k| (Some(k), k)).collect();
        let probe: Vec<(Option<i64>, i64)> = (0..640).map(|i| (Some(i % 64), i)).collect();
        let left =
            MemorySourceConfig::try_new_exec(&partitioned("b", &build, 8), schema("b"), None)
                .unwrap();
        let right =
            MemorySourceConfig::try_new_exec(&partitioned("p", &probe, 16), schema("p"), None)
                .unwrap();
        join(left, right, JoinType::Inner)
    }

    /// Executing every output again runs the join again.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn outputs_executed_again_run_the_join_again() {
        let plan: Arc<dyn ExecutionPlan> = Arc::new(StealJoinExec::new(ten_per_key()));
        for _ in 0..2 {
            assert_eq!(sorted_rows(read(&plan, Duration::ZERO).await).len(), 640);
        }
    }

    /// The partitions' joins record what they do as the partitioned join, as history reads it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_partitioned_join_counts_the_rows_of_its_partitions_joins() {
        let join = ten_per_key();
        let plan: Arc<dyn ExecutionPlan> = Arc::new(StealJoinExec::new(Arc::clone(&join)));
        assert_eq!(sorted_rows(read(&plan, Duration::ZERO).await).len(), 640);
        let metrics = join.metrics().unwrap();
        assert_eq!(metrics.output_rows(), Some(640));
    }

    /// A join whose build side sends a runtime filter to the producers of the exchange that its
    /// probe side reads steals too: each output reads its own partition's probe rows once the
    /// partition's table is built, as the partitioned join would.
    #[tokio::test]
    async fn a_join_whose_probe_exchange_its_build_side_filters_steals() {
        use std::collections::HashMap;

        use lakeserve_execution::options::default_session_options;
        use lakeserve_mesh::proto::{RuntimeFilterBuild, ShuffleInput};

        use crate::runtime_filter::{RuntimeFilterRegistry, attach_filter_builds};
        use crate::shuffle::{TaskInputs, reading};
        use crate::test::hash_join;

        let exchange = |exchange: u32| {
            reading(ShuffleInput {
                exchange,
                partitions: vec![0, 1],
                producers: vec!["a".into()],
                partition_count: 2,
                fingerprint: vec![exchange as u8; 16],
                ..Default::default()
            })
        };
        let context = TaskContext::default().with_session_config(default_session_options().into());
        for filters in [true, false] {
            // The join's build side reads exchange 1, its probe side exchange 2.
            let plan = hash_join(
                exchange(1),
                exchange(2),
                JoinType::Inner,
                PartitionMode::Partitioned,
            )
            .build_exec()
            .unwrap();
            let builds = filters.then(|| RuntimeFilterBuild {
                exchange: 2,
                stage: 0,
                join: 0,
                max_keys: 100,
                ..Default::default()
            });
            let task = Arc::new(TaskInputs {
                query_id: "q".into(),
                attempt: 0,
                inputs: HashMap::new(),
                addresses: HashMap::new(),
                peers: Arc::new(crate::peers::Peers::new(
                    lakeserve_mesh::Secret::new(b"s"),
                    tokio::runtime::Handle::current(),
                )),
                filter_builds: builds.into_iter().collect(),
                local_filters: Arc::new(RuntimeFilterRegistry::default()),
            });
            let plan = attach_filter_builds(plan, 0, &task, &context).unwrap();
            let mut filter_builds = 0;
            plan.apply(|node| {
                filter_builds += usize::from(node.name() == "RuntimeFilterBuildExec");
                Ok(TreeNodeRecursion::Continue)
            })
            .unwrap();
            assert_eq!(filter_builds, usize::from(filters));
            let plan = steal_worker_joins(plan).unwrap();
            assert!(plan.is::<StealJoinExec>(), "filtered: {filters}");
        }
    }

    /// Probe rows of partition 0 alone, from an exchange whose partitions' streams stay open until
    /// its producer ends: the outputs of the empty partitions help it, and the rows are the
    /// partitioned join's.
    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn the_outputs_of_empty_partitions_help_a_hot_one() {
        let build: Vec<(Option<i64>, i64)> = (0..64).map(|k| (Some(k), k)).collect();
        let probe: Vec<(Option<i64>, i64)> = (0..20_000).map(|i| (Some(8 * (i % 8)), i)).collect();
        let build = partitioned("b", &build, 8);
        let probe = partitioned("p", &probe, 128);
        assert!(probe.iter().skip(1).all(Vec::is_empty));
        let left = MemorySourceConfig::try_new_exec(&build, schema("b"), None).unwrap();
        let right = MemorySourceConfig::try_new_exec(&probe, schema("p"), None).unwrap();
        let expected = sorted_rows(
            read(
                &join(left.clone(), right.clone(), JoinType::Inner),
                Duration::ZERO,
            )
            .await,
        );
        assert_eq!(expected.len(), 20_000);
        drop(right);
        for attempt in 1..=ATTEMPTS {
            let (channels, producer) = exchange(probe.clone(), 32);
            let partitioned = join(left.clone(), channels, JoinType::Inner);
            let stealing: Arc<dyn ExecutionPlan> =
                Arc::new(StealJoinExec::new(Arc::clone(&partitioned)));
            let actual = sorted_rows(read(&stealing, Duration::from_micros(200)).await);
            producer.await.unwrap();
            assert!(actual == expected);
            if stolen(&stealing) > 0 {
                assert!(executions(&partitioned) > PARTITIONS);
                break;
            }
            assert!(attempt < ATTEMPTS || !parallel(), "no batch was stolen");
        }
    }

    /// The streams of a stealing join's partitions' joins: one per output of each partition
    /// that it executes, each of which records its rows as the partitioned join's.
    fn executions(join: &Arc<dyn ExecutionPlan>) -> usize {
        join.metrics().map_or(0, |metrics| {
            metrics
                .iter()
                .filter(|metric| metric.value().name() == "output_rows")
                .count()
        })
    }

    /// Partitions that hand out fewer than `MIN_BATCHES` probe batches are not helped with,
    /// though one is slower than the others: each partition's join is executed by its own output
    /// alone, and the rows are the partitioned join's.
    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn outputs_do_not_help_with_partitions_of_few_batches() {
        let build: Vec<(Option<i64>, i64)> = (0..64).map(|k| (Some(k), k)).collect();
        // Partition 0 hands out a batch fewer than `MIN_BATCHES`, the others one.
        let mut probe: Vec<(Option<i64>, i64)> = (0..MIN_BATCHES - 1)
            .map(|i| (Some(8 * (i as i64 % 8)), i as i64))
            .collect();
        probe.extend((1..PARTITIONS as i64).map(|k| (Some(k), k)));
        let probe = partitioned("p", &probe, 1);
        assert_eq!(probe[0].len(), MIN_BATCHES - 1);
        let left =
            MemorySourceConfig::try_new_exec(&partitioned("b", &build, 8), schema("b"), None)
                .unwrap();
        let right = MemorySourceConfig::try_new_exec(&probe, schema("p"), None).unwrap();
        let expected = sorted_rows(
            read(
                &join(left.clone(), right.clone(), JoinType::Inner),
                Duration::ZERO,
            )
            .await,
        );
        assert_eq!(expected.len(), MIN_BATCHES - 1 + PARTITIONS - 1);
        let partitioned = join(left, right, JoinType::Inner);
        let stealing: Arc<dyn ExecutionPlan> =
            Arc::new(StealJoinExec::new(Arc::clone(&partitioned)));
        let actual = sorted_rows(read(&stealing, Duration::from_millis(2)).await);
        assert!(actual == expected);
        assert_eq!(stolen(&stealing), 0);
        assert_eq!(executions(&partitioned), PARTITIONS);
    }

    /// An output whose own partition ended waits for no other output: with no partition to help
    /// with, it ends at once though another partition has rows to come; with one worth helping
    /// with, it helps until that partition's rows end, though the partition's own output was
    /// dropped before its end, as under a limit.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_output_whose_own_partition_ended_waits_for_no_other_output() {
        let (mut senders, probe) = channel_probe();
        // Partition 1 alone has rows; the others none.
        senders.truncate(2);
        drop(senders.remove(0));
        let sender = senders.pop().unwrap();
        let (plan, mut outputs) = executed(probe);
        assert!(next(&mut outputs[0]).await.is_none());
        for _ in 0..MIN_BATCHES {
            sender.unbounded_send(Ok(batch_of("p", 1))).unwrap();
            assert_eq!(probe_keys(&next(&mut outputs[1]).await.unwrap()), [1]);
        }
        // Output 2's own partition ends, and it helps with partition 1, now worth it.
        let wakes = Arc::new(Wakes::default());
        let waker = Waker::from(Arc::clone(&wakes));
        let mut cx = Context::from_waker(&waker);
        assert!(outputs[2].poll_next_unpin(&mut cx).is_pending());
        // Partition 1's own output is dropped before its end.
        drop(outputs.remove(1));
        sender.unbounded_send(Ok(batch_of("p", 9))).unwrap();
        let helped = ready(&mut outputs[1], &mut cx).await.unwrap().unwrap();
        assert_eq!(probe_keys(&helped), [9]);
        assert_eq!(stolen(&plan), 1);
        drop(sender);
        assert!(next(&mut outputs[1]).await.is_none());
        assert_eq!(rows_of(outputs.split_off(2)).await, 0);
    }

    /// Outputs that help a partition whose probe rows come later, from another task, are woken
    /// for them and end, however the rows come: a stress of the probe sources' wakeups.
    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn helpers_waiting_for_probe_rows_that_come_later_end() {
        const BATCHES: usize = 2 * MIN_BATCHES;
        for iteration in 0..200 {
            let (sender, receiver) = futures::channel::mpsc::unbounded::<Result<RecordBatch>>();
            let receiver = Arc::new(Mutex::new(Some(receiver)));
            let plan = with_probe(Arc::new(move || {
                let receiver = receiver.lock().unwrap().take();
                receiver.expect("partition 1 executed once").boxed()
            }));
            let feeder = tokio::spawn(async move {
                for _ in 0..BATCHES {
                    match iteration % 3 {
                        0 => {}
                        1 => tokio::task::yield_now().await,
                        _ => tokio::time::sleep(Duration::from_micros(50)).await,
                    }
                    sender.unbounded_send(Ok(batch_of("p", 1))).unwrap();
                }
            });
            let rows = sorted_rows(read(&plan, Duration::ZERO).await);
            feeder.await.unwrap();
            // A row of each other partition, and partition 1's.
            assert_eq!(
                rows.len(),
                PARTITIONS - 1 + BATCHES,
                "iteration {iteration}"
            );
        }
    }

    /// Outputs that help a partition whose probe rows come later are woken for them even when
    /// another output polled the partition's probe last and is not polled again until they end:
    /// whatever wakes a probe wakes every output that found it pending.
    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn helpers_are_woken_though_another_output_polled_the_probe_last() {
        const BATCHES: usize = 20;
        for iteration in 0..20 {
            let (sender, receiver) = futures::channel::mpsc::unbounded::<Result<RecordBatch>>();
            let receiver = Arc::new(Mutex::new(Some(receiver)));
            let plan = with_probe(Arc::new(move || {
                let receiver = receiver.lock().unwrap().take();
                receiver.expect("partition 1 executed once").boxed()
            }));
            let config = datafusion::prelude::SessionConfig::new().with_batch_size(1);
            let context = Arc::new(TaskContext::default().with_session_config(config));
            let mut streams: Vec<_> = (0..PARTITIONS)
                .map(|p| Some(plan.execute(p, Arc::clone(&context)).unwrap()))
                .collect();
            let mut owner = streams[1].take().unwrap();
            // Partition 1's own output takes enough of its probe rows for it to be worth
            // helping with, before the other outputs run.
            for _ in 0..MIN_BATCHES {
                sender.unbounded_send(Ok(batch_of("p", 1))).unwrap();
                assert_eq!(next(&mut owner).await.unwrap().num_rows(), 1);
            }
            let helped = Arc::new(AtomicUsize::new(0));
            let helpers: Vec<_> = streams
                .into_iter()
                .flatten()
                .map(|mut stream| {
                    let helped = Arc::clone(&helped);
                    tokio::spawn(async move {
                        while let Some(batch) = stream.next().await {
                            helped.fetch_add(batch.unwrap().num_rows(), Ordering::SeqCst);
                        }
                    })
                })
                .collect();
            // The helpers, whose own partitions ended, wait for partition 1's probe; then its
            // own output polls it last, and is held.
            tokio::time::sleep(Duration::from_millis(20)).await;
            assert!(futures::poll!(owner.next()).is_pending());
            for _ in 0..BATCHES {
                sender.unbounded_send(Ok(batch_of("p", 1))).unwrap();
            }
            tokio::time::timeout(WAIT, async {
                while helped.load(Ordering::SeqCst) < PARTITIONS - 1 + BATCHES {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            })
            .await
            .unwrap_or_else(|_| panic!("iteration {iteration}: the helpers were not woken"));
            // They end once partition 1's own output ends, which the helpers left no rows.
            drop(sender);
            let mut owned = 0;
            while let Some(batch) = next(&mut owner).await {
                owned += batch.num_rows();
            }
            tokio::time::timeout(WAIT, futures::future::try_join_all(helpers))
                .await
                .expect("the helpers ended")
                .unwrap();
            assert_eq!(owned, 0, "iteration {iteration}");
            assert_eq!(
                helped.load(Ordering::SeqCst),
                PARTITIONS - 1 + BATCHES,
                "iteration {iteration}"
            );
        }
    }

    /// A probe batch read: its partition, and the task that read it.
    type Read = (usize, Option<tokio::task::Id>);

    /// With every partition's probe rows even and there from the start, an output reads no other
    /// partition's probe rows before its own first: it builds its own table and probes it first,
    /// though its own probe is pending at times.
    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn an_output_reads_only_its_own_partition_while_it_has_rows() {
        // Every probe batch read, in order: its partition and the task that read it.
        let reads: Arc<Mutex<Vec<Read>>> = Arc::default();
        let build: Vec<(Option<i64>, i64)> = (0..64).map(|k| (Some(k), k)).collect();
        let left =
            MemorySourceConfig::try_new_exec(&partitioned("b", &build, 8), schema("b"), None)
                .unwrap();
        let right = streamed("p", |partition| {
            let reads = Arc::clone(&reads);
            let batch = batch_of("p", partition as i64);
            Arc::new(move || {
                let reads = Arc::clone(&reads);
                futures::stream::iter((0..20).map({
                    let batch = batch.clone();
                    move |_| Ok(batch.clone())
                }))
                // Pending between batches, as an exchange may be, though its rows are there.
                .then(|batch| async move {
                    tokio::task::yield_now().await;
                    batch
                })
                .inspect(move |_| {
                    reads
                        .lock()
                        .unwrap()
                        .push((partition, tokio::task::try_id()));
                })
                .boxed()
            })
        });
        let plan: Arc<dyn ExecutionPlan> =
            Arc::new(StealJoinExec::new(join(left, right, JoinType::Inner)));
        let context = Arc::new(TaskContext::default());
        let tasks: Vec<_> = (0..PARTITIONS)
            .map(|output| {
                let mut stream = plan.execute(output, Arc::clone(&context)).unwrap();
                tokio::spawn(async move {
                    let mut rows = 0;
                    while let Some(batch) = stream.next().await {
                        rows += batch.unwrap().num_rows();
                    }
                    (tokio::task::id(), rows)
                })
            })
            .collect();
        let outputs = tokio::time::timeout(WAIT, futures::future::try_join_all(tasks))
            .await
            .expect("the outputs ended")
            .unwrap();
        assert_eq!(
            outputs.iter().map(|(_, rows)| rows).sum::<usize>(),
            20 * PARTITIONS
        );
        let reads = reads.lock().unwrap();
        for (output, (task, _)) in outputs.iter().enumerate() {
            let by_task = |(_, (_, reader)): &(usize, &Read)| *reader == Some(*task);
            let own_first = reads
                .iter()
                .enumerate()
                .filter(by_task)
                .find(|(_, (partition, _))| *partition == output)
                .map(|(at, _)| at);
            let first_other = reads
                .iter()
                .enumerate()
                .filter(by_task)
                .find(|(_, (partition, _))| *partition != output)
                .map(|(at, _)| at);
            if let (Some(own_first), Some(first_other)) = (own_first, first_other) {
                assert!(own_first < first_other, "output {output}: {reads:?}");
            }
        }
    }

    /// A probe side whose partitions' rows come through channels, and the channels' senders.
    fn channel_probe() -> (
        Vec<UnboundedSender<Result<RecordBatch>>>,
        Arc<dyn ExecutionPlan>,
    ) {
        let (senders, receivers): (Vec<_>, Vec<_>) = (0..PARTITIONS)
            .map(|_| {
                let (sender, receiver) = futures::channel::mpsc::unbounded();
                (sender, Arc::new(Mutex::new(Some(receiver))))
            })
            .unzip();
        let probe = streamed("p", |partition| {
            let receiver = Arc::clone(&receivers[partition]);
            Arc::new(move || {
                let receiver = receiver.lock().unwrap().take();
                receiver.expect("a partition executed once").boxed()
            })
        });
        (senders, probe)
    }

    /// A probe side read from an exchange: a producer task sends each partition's batches through a
    /// channel of `capacity` batches, waiting for room as an exchange's producers do, and ends
    /// every partition once it sent them all. A partition's stream stays open until then.
    fn exchange(
        batches: Vec<Vec<RecordBatch>>,
        capacity: usize,
    ) -> (Arc<dyn ExecutionPlan>, tokio::task::JoinHandle<()>) {
        use futures::SinkExt;
        let (mut senders, receivers): (Vec<_>, Vec<_>) = (0..PARTITIONS)
            .map(|_| {
                let (sender, receiver) = futures::channel::mpsc::channel(capacity);
                (sender, Arc::new(Mutex::new(Some(receiver))))
            })
            .unzip();
        let probe = streamed("p", |partition| {
            let receiver = Arc::clone(&receivers[partition]);
            Arc::new(move || {
                let receiver = receiver.lock().unwrap().take();
                receiver.expect("a partition executed once").boxed()
            })
        });
        let producer = tokio::spawn(async move {
            let mut batches: Vec<_> = batches.into_iter().map(Vec::into_iter).collect();
            while batches.iter().any(|batches| batches.len() > 0) {
                for (partition, batches) in batches.iter_mut().enumerate() {
                    if let Some(batch) = batches.next() {
                        senders[partition].send(Ok(batch)).await.unwrap();
                    }
                }
            }
        });
        (probe, producer)
    }

    /// A stealing inner join of a build row of every key below 64 and `probe`, with its outputs.
    fn executed(
        probe: Arc<dyn ExecutionPlan>,
    ) -> (Arc<dyn ExecutionPlan>, Vec<SendableRecordBatchStream>) {
        let build: Vec<(Option<i64>, i64)> = (0..64).map(|k| (Some(k), k)).collect();
        let left =
            MemorySourceConfig::try_new_exec(&partitioned("b", &build, 8), schema("b"), None)
                .unwrap();
        let plan: Arc<dyn ExecutionPlan> =
            Arc::new(StealJoinExec::new(join(left, probe, JoinType::Inner)));
        // Batches of a row: a join emits its rows once it has a batch of them, or its probe ended.
        let config = datafusion::prelude::SessionConfig::new().with_batch_size(1);
        let context = Arc::new(TaskContext::default().with_session_config(config));
        let outputs = (0..PARTITIONS)
            .map(|p| plan.execute(p, Arc::clone(&context)).unwrap())
            .collect();
        (plan, outputs)
    }

    /// The probe key of every row of `batch`.
    fn probe_keys(batch: &RecordBatch) -> Vec<i64> {
        let keys = batch.column_by_name("p_key").unwrap();
        let keys = keys.as_any().downcast_ref::<Int64Array>().unwrap();
        keys.iter().flatten().collect()
    }

    /// The rows of `outputs`, each read to its end by a task of its own: an output whose own
    /// join ended ends once every output's own join ended.
    async fn rows_of(outputs: Vec<SendableRecordBatchStream>) -> usize {
        let tasks = outputs.into_iter().map(|mut output| {
            tokio::spawn(async move {
                let mut rows = 0;
                while let Some(batch) = output.next().await {
                    rows += batch.unwrap().num_rows();
                }
                rows
            })
        });
        tokio::time::timeout(WAIT, futures::future::try_join_all(tasks))
            .await
            .expect("the outputs ended")
            .unwrap()
            .into_iter()
            .sum()
    }

    async fn next(stream: &mut SendableRecordBatchStream) -> Option<RecordBatch> {
        tokio::time::timeout(WAIT, stream.next())
            .await
            .expect("a batch or the end")
            .map(Result::unwrap)
    }

    /// An output whose own rows are pending, once its own join has output rows, takes the rows
    /// that another partition worth helping with has waiting.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_output_waiting_for_its_own_rows_takes_another_partitions_waiting_rows() {
        let (mut senders, probe) = channel_probe();
        senders[0].unbounded_send(Ok(batch_of("p", 0))).unwrap();
        for _ in 0..MIN_BATCHES {
            senders[1].unbounded_send(Ok(batch_of("p", 1))).unwrap();
        }
        // The other partitions have no rows; partition 0's and 1's have more to come.
        senders.truncate(2);
        let (plan, mut outputs) = executed(probe);
        let first = next(&mut outputs[0]).await.unwrap();
        assert_eq!(probe_keys(&first), [0]);
        // Partition 1 becomes worth helping with.
        for _ in 0..MIN_BATCHES {
            assert_eq!(probe_keys(&next(&mut outputs[1]).await.unwrap()), [1]);
        }
        senders[1].unbounded_send(Ok(batch_of("p", 9))).unwrap();
        let helped = next(&mut outputs[0]).await.unwrap();
        assert_eq!(probe_keys(&helped), [9]);
        assert_eq!(stolen(&plan), 1);
        // The other partitions ended, but not output 0's own: it does not end.
        drop(senders.pop());
        let mut cx = Context::from_waker(Waker::noop());
        for _ in 0..5 {
            assert!(outputs[0].poll_next_unpin(&mut cx).is_pending());
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        senders[0].unbounded_send(Ok(batch_of("p", 8))).unwrap();
        senders.clear();
        assert_eq!(probe_keys(&next(&mut outputs[0]).await.unwrap()), [8]);
        // Once its own join ended, it ends when the other outputs' own joins end.
        let rest = tokio::spawn(rows_of(outputs.split_off(1)));
        assert!(next(&mut outputs[0]).await.is_none());
        rest.await.unwrap();
    }

    /// Wakes counted.
    #[derive(Default)]
    struct Wakes(std::sync::atomic::AtomicUsize);

    impl Wake for Wakes {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    /// Polls `stream` with `cx` until it is ready, sleeping between polls.
    async fn ready(
        stream: &mut SendableRecordBatchStream,
        cx: &mut Context<'_>,
    ) -> Option<Result<RecordBatch>> {
        let until = Instant::now() + WAIT;
        loop {
            if let Poll::Ready(batch) = stream.poll_next_unpin(cx) {
                return batch;
            }
            assert!(Instant::now() < until, "the stream was not ready");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    /// While its own partition has rows to come, an output is not woken by rows coming of
    /// another partition, though worth helping with, which that partition's own output takes.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_output_with_rows_of_its_own_to_come_is_not_woken_by_another_partitions_rows() {
        let (mut senders, probe) = channel_probe();
        senders[0].unbounded_send(Ok(batch_of("p", 0))).unwrap();
        for _ in 0..MIN_BATCHES {
            senders[1].unbounded_send(Ok(batch_of("p", 1))).unwrap();
        }
        senders.truncate(2);
        let (plan, mut outputs) = executed(probe);
        for _ in 0..MIN_BATCHES {
            assert_eq!(probe_keys(&next(&mut outputs[1]).await.unwrap()), [1]);
        }
        let wakes = Arc::new(Wakes::default());
        let waker = Waker::from(Arc::clone(&wakes));
        let mut cx = Context::from_waker(&waker);
        let first = ready(&mut outputs[0], &mut cx).await.unwrap().unwrap();
        assert_eq!(probe_keys(&first), [0]);
        // Until output 0 waits on nothing but its own rows and partition 1's, having looked at
        // partition 1's and found none.
        let until = Instant::now() + WAIT;
        loop {
            wakes.0.store(0, Ordering::SeqCst);
            assert!(outputs[0].poll_next_unpin(&mut cx).is_pending());
            tokio::time::sleep(Duration::from_millis(20)).await;
            if wakes.0.load(Ordering::SeqCst) == 0 {
                break;
            }
            assert!(Instant::now() < until, "output 0 kept being woken");
        }
        senders[1].unbounded_send(Ok(batch_of("p", 9))).unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(wakes.0.load(Ordering::SeqCst), 0, "output 0 was woken");
        let owned = next(&mut outputs[1]).await.unwrap();
        assert_eq!(probe_keys(&owned), [9]);
        assert_eq!(stolen(&plan), 0);
    }

    /// A stream of `batch` without end, whose drop sets `dropped`.
    fn endless(
        batch: RecordBatch,
        dropped: &Arc<AtomicBool>,
    ) -> BoxStream<'static, Result<RecordBatch>> {
        struct Dropped(Arc<AtomicBool>);
        impl Drop for Dropped {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }
        let guard = Dropped(Arc::clone(dropped));
        futures::stream::repeat_with(move || {
            let _guard = &guard;
            Ok(batch.clone())
        })
        .boxed()
    }

    /// A closed source drops its stream, and its pollers find it ended.
    #[tokio::test]
    async fn a_closed_probe_source_drops_its_stream() {
        let dropped = Arc::new(AtomicBool::new(false));
        let stream = endless(batch_of("p", 1), &dropped);
        let source = ProbeSource::new(
            Box::pin(RecordBatchStreamAdapter::new(schema("p"), stream)),
            1,
            Arc::new(Helping::new(PARTITIONS)),
        );
        let mut cx = Context::from_waker(Waker::noop());
        assert!(matches!(
            source.poll_next(&mut cx, true),
            Poll::Ready(Some(Ok(_)))
        ));
        source.close();
        assert!(dropped.load(Ordering::SeqCst));
        for wait in [true, false] {
            assert!(matches!(source.poll_next(&mut cx, wait), Poll::Ready(None)));
        }
    }

    /// An output whose own join ends without its probe rows, as an inner join of an empty table
    /// does, drops its partition's probe stream, which would never end, at once.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_output_whose_own_join_ended_drops_its_partitions_probe() {
        // No build row of partition 0.
        let build: Vec<(Option<i64>, i64)> = (0..64)
            .filter(|k| k % 8 != 0)
            .map(|k| (Some(k), k))
            .collect();
        let left =
            MemorySourceConfig::try_new_exec(&partitioned("b", &build, 8), schema("b"), None)
                .unwrap();
        let dropped = Arc::new(AtomicBool::new(false));
        let right = streamed("p", |partition| {
            if partition == 0 {
                let dropped = Arc::clone(&dropped);
                Arc::new(move || endless(batch_of("p", 0), &dropped))
            } else {
                one_row("p", partition as i64)
            }
        });
        let plan: Arc<dyn ExecutionPlan> =
            Arc::new(StealJoinExec::new(join(left, right, JoinType::Inner)));
        let context = Arc::new(TaskContext::default());
        let mut outputs: Vec<_> = (0..PARTITIONS)
            .map(|p| plan.execute(p, Arc::clone(&context)).unwrap())
            .collect();
        // Output 0 ends its own join while the others are held.
        let zero = tokio::spawn(rows_of(vec![outputs.remove(0)]));
        tokio::time::timeout(WAIT, async {
            while !dropped.load(Ordering::SeqCst) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the probe side was dropped");
        let rows = rows_of(outputs).await + zero.await.unwrap();
        assert_eq!(rows, PARTITIONS - 1);
    }

    /// A plan that counts its partitions' executions.
    #[derive(Debug)]
    struct Counted {
        input: Arc<dyn ExecutionPlan>,
        executed: Arc<Vec<std::sync::atomic::AtomicUsize>>,
    }

    impl DisplayAs for Counted {
        fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            f.write_str("Counted")
        }
    }

    impl ExecutionPlan for Counted {
        fn name(&self) -> &str {
            "Counted"
        }

        fn properties(&self) -> &Arc<PlanProperties> {
            self.input.properties()
        }

        fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
            vec![&self.input]
        }

        fn apply_expressions(
            &self,
            _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
        ) -> Result<TreeNodeRecursion> {
            Ok(TreeNodeRecursion::Continue)
        }

        fn with_new_children(
            self: Arc<Self>,
            mut children: Vec<Arc<dyn ExecutionPlan>>,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            Ok(Arc::new(Self {
                input: children.swap_remove(0),
                executed: Arc::clone(&self.executed),
            }))
        }

        fn execute(
            &self,
            partition: usize,
            context: Arc<TaskContext>,
        ) -> Result<SendableRecordBatchStream> {
            self.executed[partition].fetch_add(1, Ordering::SeqCst);
            self.input.execute(partition, context)
        }
    }

    /// Executing an output executes its own partition's probe alone; the others' are executed
    /// once, by their own outputs, or by an output that helps with them first.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_output_executes_its_own_partitions_probe_alone() {
        let executed: Arc<Vec<_>> = Arc::new(
            (0..PARTITIONS)
                .map(|_| std::sync::atomic::AtomicUsize::new(0))
                .collect(),
        );
        let counts = || -> Vec<usize> {
            executed
                .iter()
                .map(|count| count.load(Ordering::SeqCst))
                .collect()
        };
        let build: Vec<(Option<i64>, i64)> = (0..64).map(|k| (Some(k), k)).collect();
        let left =
            MemorySourceConfig::try_new_exec(&partitioned("b", &build, 8), schema("b"), None)
                .unwrap();
        let right: Arc<dyn ExecutionPlan> = Arc::new(Counted {
            input: streamed("p", |partition| one_row("p", partition as i64)),
            executed: Arc::clone(&executed),
        });
        let plan: Arc<dyn ExecutionPlan> =
            Arc::new(StealJoinExec::new(join(left, right, JoinType::Inner)));
        let context = Arc::new(TaskContext::default());
        let mut zero = plan.execute(0, Arc::clone(&context)).unwrap();
        let mut expected = vec![0; PARTITIONS];
        expected[0] = 1;
        assert_eq!(counts(), expected);
        let one = plan.execute(1, Arc::clone(&context)).unwrap();
        expected[1] = 1;
        assert_eq!(counts(), expected);
        let mut rows = 0;
        let batch = next(&mut zero).await.unwrap();
        rows += batch.num_rows();
        assert_eq!(counts(), expected);
        let rest: Vec<_> = (2..PARTITIONS)
            .map(|p| plan.execute(p, Arc::clone(&context)).unwrap())
            .collect();
        rows += rows_of([zero, one].into_iter().chain(rest).collect()).await;
        assert_eq!(counts(), vec![1; PARTITIONS]);
        assert_eq!(rows, PARTITIONS);
        // Executed again, the join runs again: every partition's probe once more.
        assert_eq!(
            sorted_rows(read(&plan, Duration::ZERO).await).len(),
            PARTITIONS
        );
        assert_eq!(counts(), vec![2; PARTITIONS]);
    }

    /// Joins over inputs that are no scan of the stage steal when their output comes from their
    /// probe side, and keep their partitions otherwise.
    #[test]
    fn joins_steal_where_their_output_comes_from_their_probe_side() {
        let input =
            |prefix: &'static str| streamed(prefix, |partition| one_row(prefix, partition as i64));
        for (join_type, steals) in [
            (JoinType::Inner, true),
            (JoinType::RightSemi, true),
            (JoinType::Left, false),
            (JoinType::LeftAnti, false),
            (JoinType::Full, false),
        ] {
            let plan = steal_worker_joins(join(input("b"), input("p"), join_type)).unwrap();
            assert_eq!(plan.is::<StealJoinExec>(), steals, "{join_type}");
        }
        // A scan of the stage keeps its partitions.
        let scanned = ten_per_key();
        assert!(!steal_worker_joins(scanned).unwrap().is::<StealJoinExec>());
    }
}
