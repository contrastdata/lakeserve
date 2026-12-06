//! Parts of a plan that it computes more than once, computed once.
//!
//! A query that refers to a common table expression or a subquery in several places is planned
//! with a copy of it in each: a query that compares each group with an aggregate over all the
//! groups aggregates the same rows twice, and one that compares each month with the months
//! around it aggregates and windows the same rows three times.
//!
//! As Spark reuses an exchange or a subquery whose canonical plan is that of another, the largest
//! parts of an optimized plan whose fingerprints, schemas and layouts are those of another part of
//! the same plan, and that do more than scan, are each placed under a [`SharedSubplanExec`]. The
//! copies of a part share one [`SharedRows`]: the first to run computes the rows of every
//! partition of the part on tasks of its own, which no consumer drives, and every copy returns
//! them. A copy that waits for rows that another copy computes waits for no consumer of the plan:
//! a join that builds from one copy and probes another gets the rows of both.
//!
//! The rows are held in the memory of the query until the plan ends, and a part whose rows come to
//! more than [`max_bytes`](SharedRows) holds no more: the copies that started before then read on,
//! the rows they read being held for them, and the copies that start after compute their own. A
//! fingerprint covers what a part reads and computes, and none is given to a part that reads a
//! filter that a node above it fills, nor to one whose functions return other values on each
//! call: two copies with the same fingerprint return the same rows, as the same plan run twice on
//! the same data would.

use std::collections::{HashMap, HashSet, VecDeque};
use std::fmt::{Debug, Formatter};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};

use datafusion::arrow::array::RecordBatch;
use datafusion::common::runtime::SpawnedTask;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::utils::memory::RecordBatchMemoryCounter;
use datafusion::common::{DataFusionError, Result, internal_err};
use datafusion::config::ConfigOptions;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::execution_plan::{
    CardinalityEffect, ChildrenPropertiesMode, ReplaceChildrenOptions,
};
use datafusion::physical_plan::fingerprint::{
    Fingerprint, Fingerprinter, InQueryFingerprint, NoFingerprint, NodeFingerprint,
};
use datafusion::physical_plan::metrics::{
    Count, ExecutionPlanMetricsSet, MetricBuilder, MetricsSet,
};
use datafusion::physical_plan::reuse::not_run;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::windows::{BoundedWindowAggExec, WindowAggExec};
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PlanProperties,
};
use futures::{StreamExt, stream};
use lakeserve_common_datafusion::fingerprint::plan_in_query_fingerprints;
use lakeserve_common_datafusion::utils::plan::node_id;
use tokio::sync::watch;

use crate::kept_rows::write_layout;
use crate::options::LakeserveOptions;
use crate::reuse_rows::Remote;

/// `plan`, which the process that runs all of it is about to run, with the largest parts of it
/// that it computes more than once placed under [`SharedSubplanExec`]s that compute each once,
/// if a session with `options` shares such parts. A part that reads what another process
/// computed, as `remote` tells, is left as it is.
pub fn share_subplans(
    plan: Arc<dyn ExecutionPlan>,
    options: &ConfigOptions,
    remote: &Remote<'_>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let reuse = &LakeserveOptions::of(options)?.reuse;
    if !reuse.shared_subplans || !may_hold_copies(&plan)? {
        return Ok(plan);
    }
    let fingerprints = plan_in_query_fingerprints(plan.as_ref(), options);
    let mut keys = HashMap::new();
    let mut counts = HashMap::<Fingerprint, usize>::new();
    collect_keys(&plan, &fingerprints, remote, &mut keys, &mut counts)?;
    if log::log_enabled!(log::Level::Debug) {
        explain_unshared(&plan, &fingerprints, &keys);
    }
    let duplicated = counts.values().filter(|count| **count >= 2).count();
    log::debug!(
        "shared subplans: {} keyed nodes, {} keys, {duplicated} computed more than once",
        keys.len(),
        counts.len()
    );
    if duplicated == 0 {
        return Ok(plan);
    }
    let max_bytes = usize::try_from(reuse.shared_subplans_max_size).unwrap_or(usize::MAX);
    let mut shared = HashMap::<Fingerprint, Arc<SharedRows>>::new();
    let chosen = choose_shared(&plan, &keys, &counts);
    let plan = place_shared(plan, &chosen, &mut shared, max_bytes)?;
    log::debug!("shared subplans: {} parts shared", shared.len());
    if log::log_enabled!(log::Level::Trace) {
        log::trace!(
            "shared subplans placed:\n{}",
            datafusion::physical_plan::displayable(plan.as_ref()).indent(false)
        );
    }
    Ok(plan)
}

/// The parts of `plan` that it computes more than once and that [`share_subplans`] would share,
/// if a session with `options` shares such parts: each copy's node, by [`node_id`], with the key
/// that its copies have in common. A part that reads what another process computed, as `remote`
/// tells, has no key.
///
/// A cluster computes such a part once before the rest of its query, where the copies run in
/// stages of their own that no one process runs all of.
pub fn repeated_parts(
    plan: &Arc<dyn ExecutionPlan>,
    options: &ConfigOptions,
    remote: &Remote<'_>,
) -> Result<HashMap<usize, Fingerprint>> {
    let reuse = &LakeserveOptions::of(options)?.reuse;
    if !reuse.shared_subplans || !may_hold_copies(plan)? {
        return Ok(HashMap::new());
    }
    let fingerprints = plan_in_query_fingerprints(plan.as_ref(), options);
    let mut keys = HashMap::new();
    let mut counts = HashMap::<Fingerprint, usize>::new();
    collect_keys(plan, &fingerprints, remote, &mut keys, &mut counts)?;
    if !counts.values().any(|count| *count >= 2) {
        return Ok(HashMap::new());
    }
    Ok(choose_shared(plan, &keys, &counts))
}

/// The nodes of `plan` to share, each with its part's key: the copies of the parts of which at
/// least two copies run.
///
/// Of a shared part, one copy runs its input and the others replay its rows, so the parts under
/// it run once whatever its copies hold. A part is shared if its copies that run, counted with
/// a weight of one over the copies of each shared part above them, come to two or more:
/// deciding the larger parts first, the aggregate that a common table expression's three copies
/// compute is shared, though two of them sit under a part that the two share, and a part that
/// only those two have is not shared again under it, where its second copy would not run.
fn choose_shared(
    plan: &Arc<dyn ExecutionPlan>,
    keys: &HashMap<usize, Fingerprint>,
    counts: &HashMap<Fingerprint, usize>,
) -> HashMap<usize, Fingerprint> {
    /// Each copy of a part that the plan has more than one of: its key, the size of its
    /// subtree, and the keys of such parts above it.
    struct Copy {
        node: usize,
        key: Fingerprint,
        size: usize,
        above: Vec<Fingerprint>,
    }
    fn walk(
        node: &Arc<dyn ExecutionPlan>,
        keys: &HashMap<usize, Fingerprint>,
        counts: &HashMap<Fingerprint, usize>,
        above: &mut Vec<Fingerprint>,
        copies: &mut Vec<Copy>,
    ) -> usize {
        // A node under a copy of its own part, as under a node that passes its rows on, is part
        // of that copy, not another.
        let key = keys
            .get(&node_id(node))
            .copied()
            .filter(|key| counts.get(key).is_some_and(|count| *count >= 2))
            .filter(|key| !above.contains(key));
        if let Some(key) = key {
            above.push(key);
        }
        let size = 1 + node
            .children()
            .into_iter()
            .map(|child| walk(child, keys, counts, above, copies))
            .sum::<usize>();
        if let Some(key) = key {
            above.pop();
            copies.push(Copy {
                node: node_id(node),
                key,
                size,
                above: above.clone(),
            });
        }
        size
    }
    let mut copies = vec![];
    walk(plan, keys, counts, &mut vec![], &mut copies);
    // A part's subtree is larger than those of the parts under it.
    let mut order: Vec<(usize, Fingerprint)> = copies.iter().map(|c| (c.size, c.key)).collect();
    order.sort_unstable_by_key(|(size, _)| std::cmp::Reverse(*size));
    order.dedup_by_key(|(_, key)| *key);
    let mut copies_of = HashMap::<Fingerprint, usize>::new();
    for copy in &copies {
        *copies_of.entry(copy.key).or_default() += 1;
    }
    let mut chosen = HashSet::new();
    for (_, key) in order {
        if chosen.contains(&key) {
            continue;
        }
        let running: f64 = copies
            .iter()
            .filter(|copy| copy.key == key)
            .map(|copy| {
                copy.above
                    .iter()
                    .filter(|above| chosen.contains(*above))
                    .map(|above| 1.0 / copies_of.get(above).copied().unwrap_or(1) as f64)
                    .product::<f64>()
            })
            .sum();
        if running >= 2.0 - 1e-9 {
            chosen.insert(key);
        }
    }
    copies
        .iter()
        .filter(|copy| chosen.contains(&copy.key))
        .map(|copy| (copy.node, copy.key))
        .collect()
}

/// `node` with each node under it that `chosen` names placed under a [`SharedSubplanExec`]. The
/// copies under a copy that another computes do not run.
fn place_shared(
    node: Arc<dyn ExecutionPlan>,
    chosen: &HashMap<usize, Fingerprint>,
    shared: &mut HashMap<Fingerprint, Arc<SharedRows>>,
    max_bytes: usize,
) -> Result<Arc<dyn ExecutionPlan>> {
    let key = chosen.get(&node_id(&node)).copied();
    let children = node.children();
    let mut changed = false;
    let mut placed = Vec::with_capacity(children.len());
    for child in children {
        let child_placed = place_shared(Arc::clone(child), chosen, shared, max_bytes)?;
        changed |= !Arc::ptr_eq(&child_placed, child);
        placed.push(child_placed);
    }
    let node = if changed {
        Arc::clone(&node).replace_children(
            placed,
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )?
    } else {
        node
    };
    match key {
        Some(key) => {
            let rows = Arc::clone(
                shared
                    .entry(key)
                    .or_insert_with(|| Arc::new(SharedRows::new(key, max_bytes))),
            );
            Ok(Arc::new(SharedSubplanExec::new(node, rows)))
        }
        _ => Ok(node),
    }
}

/// Records, for each node of `plan` that may be shared, its key: its fingerprint with its schema
/// and the layout of its rows. A part that does not compute, reads remote rows, returns the
/// states of an aggregation or has no fingerprint has none.
fn collect_keys(
    plan: &Arc<dyn ExecutionPlan>,
    fingerprint: &InQueryFingerprint,
    remote: &Remote<'_>,
    keys: &mut HashMap<usize, Fingerprint>,
    counts: &mut HashMap<Fingerprint, usize>,
) -> Result<bool> {
    let children = plan.children();
    let mut has_remote = remote(plan);
    for (child, input) in children.iter().zip(fingerprint.inputs.iter()) {
        has_remote |= collect_keys(child, input, remote, keys, counts)?;
    }
    if has_remote || fingerprint.partial || !computes(plan)? {
        return Ok(has_remote);
    }
    // The copies of a part read the same filters that nodes above them fill, if any: two parts
    // that read others may be filtered by their own consumers to other rows.
    let Ok((digest, filters)) = &fingerprint.key else {
        return Ok(has_remote);
    };
    let mut state = Fingerprinter::part();
    state.write_str("shared subplan");
    state.write_fingerprint(digest);
    state.write_usize(filters.len());
    for id in filters {
        state.write_u64(*id);
    }
    state.write_schema(&plan.schema());
    if write_layout(&mut state, plan.as_ref()).is_err() {
        return Ok(has_remote);
    }
    let key = state.finish();
    keys.insert(node_id(plan), key);
    *counts.entry(key).or_default() += 1;
    Ok(has_remote)
}

/// Whether `plan` may hold two copies of a part: some node of it has two inputs that both
/// compute. Two copies are apart, each under another input of the node where their paths to the
/// root meet, and a part that is shared computes. Most plans have no such node: a query of one
/// table, or a join of tables' rows as they are read. They are told apart by this walk, and
/// spared the fingerprints of their nodes and the salt of their session's options, which would be
/// a large part of a short query's planning.
fn may_hold_copies(plan: &Arc<dyn ExecutionPlan>) -> Result<bool> {
    plan.exists(|node| {
        let mut computing = 0;
        for input in node.children() {
            if computes(input)? {
                computing += 1;
            }
        }
        Ok(computing >= 2)
    })
}

/// Whether `plan` does more than read and arrange the rows of files: it joins, aggregates or
/// windows them.
fn computes(plan: &Arc<dyn ExecutionPlan>) -> Result<bool> {
    plan.exists(|node| {
        Ok(node.children().len() > 1
            || node.is::<AggregateExec>()
            || node.is::<WindowAggExec>()
            || node.is::<BoundedWindowAggExec>())
    })
}

/// Logs the parts of `plan` that look alike, by their nodes' names and expressions, and that
/// are not shared: why each copy has no key, or which keys differ.
fn explain_unshared(
    plan: &Arc<dyn ExecutionPlan>,
    fingerprint: &InQueryFingerprint,
    keys: &HashMap<usize, Fingerprint>,
) {
    use datafusion::physical_plan::displayable;
    /// A node's shape, id, fingerprint or why it has none, and the node.
    type Seen = (String, usize, String, Arc<dyn ExecutionPlan>);
    fn shape(
        node: &Arc<dyn ExecutionPlan>,
        fingerprint: &InQueryFingerprint,
        out: &mut Vec<Seen>,
    ) -> String {
        let mut line = displayable(node.as_ref()).one_line().to_string();
        line.retain(|c| !c.is_ascii_digit());
        let mut text = line;
        for (child, input) in node.children().iter().zip(fingerprint.inputs.iter()) {
            text.push('(');
            text.push_str(&shape(child, input, out));
            text.push(')');
        }
        let why = match &fingerprint.key {
            Ok((digest, filters)) => format!(
                "digest {digest:?} filters {filters:?} partial={}",
                fingerprint.partial
            ),
            Err(e) => format!("no fingerprint: {e}"),
        };
        if node.children().len() > 1 || node.is::<AggregateExec>() {
            out.push((text.clone(), node_id(node), why, Arc::clone(node)));
        }
        text
    }
    let mut nodes = vec![];
    shape(plan, fingerprint, &mut nodes);
    let mut groups: HashMap<&str, Vec<&Seen>> = HashMap::new();
    for node in &nodes {
        groups.entry(node.0.as_str()).or_default().push(node);
    }
    let mut reported = 0;
    for copies in groups.values() {
        if copies.len() < 2 || reported >= 6 {
            continue;
        }
        let keyed: Vec<_> = copies.iter().map(|copy| keys.get(&copy.1)).collect();
        if keyed[0].is_some() && keyed.iter().all(|key| *key == keyed[0]) {
            continue;
        }
        reported += 1;
        for (copy, key) in copies.iter().zip(keyed) {
            log::debug!(
                "unshared copy of {}: {}; key {:?}",
                copy.3.name(),
                copy.2,
                key
            );
        }
    }
}

/// The rows of a part of a plan that the plan has several copies of, computed once.
pub struct SharedRows {
    key: Fingerprint,
    max_bytes: usize,
    /// The rows, once a copy started to compute them.
    production: OnceLock<Production>,
}

impl SharedRows {
    fn new(key: Fingerprint, max_bytes: usize) -> Self {
        Self {
            key,
            max_bytes,
            production: OnceLock::new(),
        }
    }
}

impl Debug for SharedRows {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SharedRows")
            .field("key", &self.key)
            .finish_non_exhaustive()
    }
}

/// What the copy that computes the rows of a part produces, for every copy.
struct Production {
    /// The copy whose input computes the rows; the others' inputs do not run.
    producer: usize,
    partitions: Vec<Arc<SharedPartition>>,
    /// What the rows hold, and the copies that read them.
    holding: Arc<Holding>,
    /// The tasks that compute the rows, aborted when the plan ends.
    _tasks: Vec<SpawnedTask<()>>,
}

impl Production {
    /// Makes the copy that asks a reader of the rows, and returns its number among them; or
    /// `None` once the rows overflowed, when the copy computes its own.
    fn join(&self) -> Option<usize> {
        let mut readers = lock(&self.holding.readers);
        if self.holding.closed.load(Ordering::Acquire) {
            return None;
        }
        let reader = *readers;
        *readers += 1;
        // Every partition keeps its rows from the first for the reader until it reads them.
        for partition in &self.partitions {
            lock(&partition.state).cursors.push(0);
        }
        Some(reader)
    }
}

/// The memory that the rows of a shared part hold, and whether its readers are all known.
struct Holding {
    reservation: Mutex<MemoryReservation>,
    held: AtomicUsize,
    /// The count of the copies that read the rows; none joins once `closed`.
    readers: Mutex<usize>,
    /// Set once the rows overflowed: no copy reads them from then on but those that do, so the
    /// rows that all of those read are let go.
    closed: AtomicBool,
}

impl Holding {
    fn new(pool: &Arc<dyn MemoryPool>) -> Self {
        Self {
            reservation: Mutex::new(MemoryConsumer::new("SharedSubplanExec").register(pool)),
            held: AtomicUsize::new(0),
            readers: Mutex::new(0),
            closed: AtomicBool::new(false),
        }
    }

    /// Marks the rows as more than the part holds: the copies that start from now on compute
    /// their own, and the rows that the readers so far have read are let go.
    fn close(&self) {
        let _readers = lock(&self.readers);
        self.closed.store(true, Ordering::Release);
    }

    fn overflowed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }
}

/// The rows of one partition of a shared part, as they come.
struct SharedPartition {
    state: Mutex<PartitionRows>,
    /// The count of the batches computed, and whether the partition ended, for the copies that
    /// wait for more.
    progress: watch::Sender<(usize, bool)>,
    holding: Arc<Holding>,
}

#[derive(Default)]
struct PartitionRows {
    /// The batches from the `first`, each with the bytes it holds.
    batches: VecDeque<(RecordBatch, usize)>,
    /// The number of the first batch held: those before it every reader has read.
    first: usize,
    /// The rows computed.
    rows: usize,
    /// The next batch each reader reads; `usize::MAX` for a reader that stopped.
    cursors: Vec<usize>,
    error: Option<Arc<DataFusionError>>,
}

impl PartitionRows {
    /// The number of the batch after the last computed.
    fn end(&self) -> usize {
        self.first + self.batches.len()
    }
}

impl SharedPartition {
    fn new(holding: Arc<Holding>) -> Self {
        Self {
            state: Mutex::default(),
            progress: watch::channel((0, false)).0,
            holding,
        }
    }

    fn push(&self, batch: RecordBatch, bytes: usize) {
        let count = {
            let mut state = lock(&self.state);
            state.rows += batch.num_rows();
            state.batches.push_back((batch, bytes));
            self.let_go(&mut state);
            state.end()
        };
        self.progress.send_replace((count, false));
    }

    /// Once the rows overflowed, lets go of the batches that every reader has read.
    fn let_go(&self, state: &mut PartitionRows) {
        if !self.holding.overflowed() {
            return;
        }
        let read = state.cursors.iter().copied().min().unwrap_or(usize::MAX);
        let mut freed = 0;
        while state.first < read {
            let Some((_, bytes)) = state.batches.pop_front() else {
                break;
            };
            state.first += 1;
            freed += bytes;
        }
        if freed > 0 {
            self.holding.held.fetch_sub(freed, Ordering::Relaxed);
            lock(&self.holding.reservation).shrink(freed);
        }
    }

    /// The rows computed so far.
    fn rows(&self) -> usize {
        lock(&self.state).rows
    }

    fn end(&self, error: Option<DataFusionError>) {
        let count = {
            let mut state = lock(&self.state);
            state.error = error.map(Arc::new);
            state.end()
        };
        self.progress.send_replace((count, true));
    }

    /// The rows of the partition for `reader`, from the first, as they come; the stream holds
    /// `shared`, the rows of the part that the partition is of.
    fn replay(
        self: &Arc<Self>,
        reader: usize,
        shared: Arc<SharedRows>,
    ) -> impl futures::Stream<Item = Result<RecordBatch>> + use<> {
        let progress = self.progress.subscribe();
        let reading = Reading {
            partition: Arc::clone(self),
            reader,
            _shared: shared,
        };
        stream::unfold(
            (reading, progress, 0usize, false),
            |(reading, mut progress, next, done)| async move {
                if done {
                    return None;
                }
                loop {
                    {
                        let mut state = lock(&reading.partition.state);
                        if let Some((batch, _)) = next
                            .checked_sub(state.first)
                            .and_then(|index| state.batches.get(index))
                        {
                            let batch = batch.clone();
                            if let Some(cursor) = state.cursors.get_mut(reading.reader) {
                                *cursor = next + 1;
                            }
                            reading.partition.let_go(&mut state);
                            drop(state);
                            return Some((Ok(batch), (reading, progress, next + 1, false)));
                        }
                        if let Some(error) = &state.error {
                            let error = DataFusionError::Shared(Arc::clone(error));
                            drop(state);
                            return Some((Err(error), (reading, progress, next, true)));
                        }
                    }
                    if progress.borrow_and_update().1 {
                        // Ended with every batch read: the state above holds them all.
                        let state = lock(&reading.partition.state);
                        if next >= state.end() && state.error.is_none() {
                            return None;
                        }
                        continue;
                    }
                    if progress.changed().await.is_err() {
                        return None;
                    }
                }
            },
        )
    }
}

/// A reader of a partition's rows, which holds none of them once it stops reading.
struct Reading {
    partition: Arc<SharedPartition>,
    reader: usize,
    /// The rows of the part, and with them the tasks that compute them, which the copies of the
    /// part hold too: the plan may be dropped once its streams run, as a query's runner does
    /// when no one keeps what the query observed, and its tasks, dropped, are aborted before
    /// they end the partitions that the readers wait for.
    _shared: Arc<SharedRows>,
}

impl Drop for Reading {
    fn drop(&mut self) {
        let mut state = lock(&self.partition.state);
        if let Some(cursor) = state.cursors.get_mut(self.reader) {
            *cursor = usize::MAX;
        }
        self.partition.let_go(&mut state);
    }
}

/// Returns the rows of its input, a part of a plan that the plan has another copy of: the copies
/// share one [`SharedRows`], which the first of them to run computes.
pub struct SharedSubplanExec {
    input: Arc<dyn ExecutionPlan>,
    rows: Arc<SharedRows>,
    /// This copy's number among the readers of the shared rows, or `None` if it runs its input
    /// itself, which the first partition of it to start settles for all of them.
    reader: OnceLock<Option<usize>>,
    metrics: ExecutionPlanMetricsSet,
    replayed: OnceLock<Count>,
}

impl SharedSubplanExec {
    fn new(input: Arc<dyn ExecutionPlan>, rows: Arc<SharedRows>) -> Self {
        Self {
            input,
            rows,
            reader: OnceLock::new(),
            metrics: ExecutionPlanMetricsSet::new(),
            replayed: OnceLock::new(),
        }
    }

    /// The rows that the copies share, computed on tasks of their own by the first copy that
    /// asks, with the memory of `context`'s pool. The other copies that ask meanwhile wait for
    /// the tasks to be started, not for the rows.
    fn production(&self, context: &Arc<TaskContext>) -> &Production {
        self.rows.production.get_or_init(|| self.start(context))
    }

    fn start(&self, context: &Arc<TaskContext>) -> Production {
        let partitions = self.input.output_partitioning().partition_count();
        let holding = Arc::new(Holding::new(context.memory_pool()));
        let shared: Vec<_> = (0..partitions)
            .map(|_| Arc::new(SharedPartition::new(Arc::clone(&holding))))
            .collect();
        let remaining = Arc::new(AtomicUsize::new(partitions));
        let rows_out = Arc::new(AtomicUsize::new(0));
        log::debug!(
            "shared part {:?}: computed by copy {:x}, {partitions} partitions",
            self.rows.key,
            node_id(&self.input)
        );
        let mut tasks = Vec::with_capacity(partitions);
        for (partition, rows) in shared.iter().enumerate() {
            let input = Arc::clone(&self.input);
            let context = Arc::clone(context);
            let rows = Arc::clone(rows);
            let holding = Arc::clone(&holding);
            let max_bytes = self.rows.max_bytes;
            let remaining = Arc::clone(&remaining);
            let rows_out = Arc::clone(&rows_out);
            let key = self.rows.key;
            // A task that panics, or is aborted before it ends, even before it starts, ends its
            // partition with an error: its readers would otherwise wait for rows that never come.
            let ending = Ending(Some(Arc::clone(&rows)));
            tasks.push(SpawnedTask::spawn(async move {
                let error = produce(&input, partition, context, &rows, max_bytes)
                    .await
                    .err();
                ending.disarm();
                rows_out.fetch_add(rows.rows(), Ordering::Relaxed);
                if remaining.fetch_sub(1, Ordering::Relaxed) == 1 {
                    log::debug!(
                        "shared part {key:?}: {} rows, {} bytes held, overflowed {}",
                        rows_out.load(Ordering::Relaxed),
                        holding.held.load(Ordering::Relaxed),
                        holding.overflowed()
                    );
                }
                rows.end(error);
            }));
        }
        Production {
            producer: node_id(&self.input),
            partitions: shared,
            holding,
            _tasks: tasks,
        }
    }
}

/// Ends the rows of a partition with an error if dropped armed: the task that computes them
/// panicked or was aborted before it ended them.
struct Ending(Option<Arc<SharedPartition>>);

impl Ending {
    fn disarm(mut self) {
        self.0 = None;
    }
}

impl Drop for Ending {
    fn drop(&mut self) {
        if let Some(rows) = self.0.take() {
            rows.end(Some(DataFusionError::Execution(
                "the computation of a shared part of the plan stopped before it ended".to_string(),
            )));
        }
    }
}

/// Computes the rows of `partition` of `input` into `rows`, holding them in the memory of the
/// query while they come to at most `max_bytes` with the other partitions'; past that, marks
/// the rows as overflowed, after which the copies that start compute their own and each batch
/// is held only until the copies that read the rows have all read it. The buffers that batches
/// share count once: an aggregate emits its groups as slices of the same arrays, which counted
/// whole for each batch would come to many times what is held.
async fn produce(
    input: &Arc<dyn ExecutionPlan>,
    partition: usize,
    context: Arc<TaskContext>,
    rows: &SharedPartition,
    max_bytes: usize,
) -> Result<()> {
    let holding = &rows.holding;
    let mut stream = input.execute(partition, context)?;
    let mut counter = RecordBatchMemoryCounter::new();
    while let Some(batch) = stream.next().await {
        let batch = batch?;
        let bytes = counter.count_batch(&batch);
        let total = holding.held.fetch_add(bytes, Ordering::Relaxed) + bytes;
        let fits = {
            let reservation = lock(&holding.reservation);
            let fits = total <= max_bytes && reservation.try_grow(bytes).is_ok();
            if !fits {
                // Copies that read these rows already need them until they read them: they are
                // held, and counted.
                reservation.grow(bytes);
            }
            fits
        };
        if !fits && !holding.overflowed() {
            holding.close();
        }
        rows.push(batch, bytes);
    }
    Ok(())
}

impl Debug for SharedSubplanExec {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SharedSubplanExec")
            .field("input", &self.input)
            .finish_non_exhaustive()
    }
}

impl DisplayAs for SharedSubplanExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        match t {
            DisplayFormatType::Default | DisplayFormatType::Verbose => {
                write!(f, "{}: key={:?}", self.name(), self.rows.key)
            }
            DisplayFormatType::TreeRender => Ok(()),
        }
    }
}

impl ExecutionPlan for SharedSubplanExec {
    fn name(&self) -> &'static str {
        "SharedSubplanExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.input.properties()
    }

    fn fingerprint(&self, _state: &mut Fingerprinter) -> Result<NodeFingerprint, NoFingerprint> {
        Ok(NodeFingerprint::Transparent)
    }

    fn partitions_by_fingerprint(&self) -> bool {
        self.input.partitions_by_fingerprint()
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

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        _options: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let [input] = children.as_slice() else {
            return internal_err!("{} has one child", self.name());
        };
        if Arc::ptr_eq(input, &self.input) {
            return Ok(self);
        }
        // The rewrites that follow sharing, as tracing each node or reading the scans' files
        // through readers they share, change how a copy computes its rows and not which: it
        // still shares them with the other copies.
        Ok(Arc::new(SharedSubplanExec::new(
            Arc::clone(input),
            Arc::clone(&self.rows),
        )))
    }

    fn reset_state(self: Arc<Self>) -> Result<Arc<dyn ExecutionPlan>> {
        // The rows were computed for a run that is over: a plan reset to run again, as a
        // recursive query's term is on each iteration, computes them again in each copy.
        Ok(Arc::clone(&self.input))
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

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let production = self.production(&context);
        // A copy that starts after the rows came to too many to hold computes its own.
        let reader = *self.reader.get_or_init(|| production.join());
        let own = reader.is_none();
        if partition == 0 {
            log::debug!(
                "shared part {:?}: copy {:x} {}",
                self.rows.key,
                node_id(&self.input),
                if own {
                    "computes its own rows"
                } else if production.producer == node_id(&self.input) {
                    "computes the rows"
                } else {
                    "replays the rows"
                }
            );
        }
        let Some(reader) = reader else {
            return self.input.execute(partition, context);
        };
        let Some(rows) = production.partitions.get(partition) else {
            return internal_err!("{} has no partition {partition}", self.name());
        };
        let replayed = self.replayed.get_or_init(|| {
            MetricBuilder::new(&self.metrics).counter("shared_replayed_batches", partition)
        });
        if partition == 0 && production.producer != node_id(&self.input) {
            // The nodes of this copy's input do not run: those that others wait for let them
            // know. One that cannot be told changes no row.
            if let Err(e) = not_run(&self.input, &context) {
                log::warn!("a copy of a shared part of a plan could not be told: {e}");
            }
        }
        let replayed = replayed.clone();
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.input.schema(),
            rows.replay(reader, Arc::clone(&self.rows))
                .inspect(move |batch| {
                    if batch.is_ok() {
                        replayed.add(1);
                    }
                }),
        )))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn cardinality_effect(&self) -> CardinalityEffect {
        CardinalityEffect::Equal
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::sync::atomic::Ordering;

    use datafusion::arrow::array::AsArray;
    use datafusion::arrow::datatypes::Int64Type;
    use datafusion::execution::TaskContext;
    use datafusion::physical_expr::expressions::col;
    use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
    use datafusion::physical_plan::common::collect;
    use datafusion::physical_plan::displayable;
    use datafusion::physical_plan::union::UnionExec;
    use datafusion::prelude::SessionConfig;

    use super::*;
    use crate::options::default_session_options;
    use crate::reuse_rows::none_remote;
    use crate::test_source::{Source, schema};

    fn options(set: &[(&str, &str)]) -> ConfigOptions {
        let mut config = default_session_options();
        config
            .set("lakeserve.reuse.shared_subplans", "true")
            .unwrap();
        for (key, value) in set {
            config.set(key, value).unwrap();
        }
        config
    }

    fn context(options: ConfigOptions) -> Arc<TaskContext> {
        Arc::new(TaskContext::default().with_session_config(SessionConfig::from(options)))
    }

    /// The groups of `input`, which the part computes.
    fn grouped(input: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
        let by = PhysicalGroupBy::new_single(vec![(col("v", &schema()).unwrap(), "v".into())]);
        Arc::new(
            AggregateExec::try_new(AggregateMode::Single, by, vec![], vec![], input, schema())
                .unwrap(),
        )
    }

    const ROWS: &[&[&[i64]]] = &[&[&[1, 2, 2]], &[&[3, 3, 4]]];

    /// Two copies of a part, the groups of a source with fingerprint `id`, under a union: and
    /// the sources, to count what they run and are told.
    fn twice(id: Option<u64>) -> (Arc<dyn ExecutionPlan>, [Arc<Source>; 2]) {
        let sources = [
            Arc::new(Source::new(id, ROWS)),
            Arc::new(Source::new(id, ROWS)),
        ];
        let parts = sources
            .iter()
            .map(|source| grouped(Arc::clone(source) as _))
            .collect();
        (UnionExec::try_new(parts).unwrap(), sources)
    }

    async fn values(plan: &Arc<dyn ExecutionPlan>, context: &Arc<TaskContext>) -> Vec<i64> {
        let mut values = vec![];
        for partition in 0..plan.output_partitioning().partition_count() {
            for batch in collect(plan.execute(partition, Arc::clone(context)).unwrap())
                .await
                .unwrap()
            {
                values.extend(batch.column(0).as_primitive::<Int64Type>().values());
            }
        }
        values.sort_unstable();
        values
    }

    fn shared_nodes(plan: &Arc<dyn ExecutionPlan>) -> usize {
        displayable(plan.as_ref())
            .indent(false)
            .to_string()
            .matches("SharedSubplanExec")
            .count()
    }

    #[tokio::test]
    async fn a_part_that_the_plan_computes_twice_is_computed_once() {
        let options = options(&[]);
        let (plan, sources) = twice(Some(1));
        let expected = values(&plan, &context(options.clone())).await;
        let (plan, sources_shared) = twice(Some(1));
        let shared = share_subplans(plan, &options, &none_remote).unwrap();
        assert_eq!(shared_nodes(&shared), 2);
        assert_eq!(values(&shared, &context(options)).await, expected);
        let ran: Vec<_> = sources_shared
            .iter()
            .map(|source| source.ran.load(Ordering::Relaxed))
            .collect();
        // One copy computed both partitions; the other ran nothing and was told so.
        assert_eq!(ran.iter().sum::<usize>(), 2);
        assert!(ran.contains(&0));
        let told: usize = sources_shared
            .iter()
            .map(|source| source.told.load(Ordering::Relaxed))
            .sum();
        assert!(told >= 1);
        drop(sources);
    }

    #[tokio::test]
    async fn a_part_with_more_copies_than_the_part_above_it_is_shared_by_all_of_them() {
        let options = options(&[]);
        // A part with three copies, two of them under a part of their own with two copies: as
        // a common table expression that a query aggregates once and windows twice.
        let plan = |sources: &[Arc<Source>; 3]| -> Arc<dyn ExecutionPlan> {
            UnionExec::try_new(vec![
                grouped(Arc::clone(&sources[0]) as _),
                grouped(grouped(Arc::clone(&sources[1]) as _)),
                grouped(grouped(Arc::clone(&sources[2]) as _)),
            ])
            .unwrap()
        };
        let sources = || [0, 1, 2].map(|_| Arc::new(Source::new(Some(1), ROWS)));
        let expected = values(&plan(&sources()), &context(options.clone())).await;
        let shared_sources = sources();
        let shared = share_subplans(plan(&shared_sources), &options, &none_remote).unwrap();
        // The three copies of the inner part, and the two of the outer one.
        assert_eq!(shared_nodes(&shared), 5);
        assert_eq!(values(&shared, &context(options)).await, expected);
        // The inner part is computed once: one source ran its two partitions.
        let ran: usize = shared_sources
            .iter()
            .map(|source| source.ran.load(Ordering::Relaxed))
            .sum();
        assert_eq!(ran, 2);
    }

    #[test]
    fn a_node_under_a_copy_of_its_own_part_is_not_another_copy() {
        // A node that passes on the rows of the part under it has the part's key: it and the
        // part are one copy, which shared with itself would wait for its own rows.
        let part = grouped(Arc::new(Source::new(Some(1), ROWS)) as _);
        let above = grouped(Arc::clone(&part));
        let key = Fingerprint::from_bytes([3; 16]);
        let keys: HashMap<usize, Fingerprint> =
            [(node_id(&above), key), (node_id(&part), key)].into();
        let counts: HashMap<Fingerprint, usize> = [(key, 2)].into();
        assert!(choose_shared(&above, &keys, &counts).is_empty());
        // Beside another copy, the upper node of each is shared, and the lower is not.
        let other = grouped(Arc::new(Source::new(Some(1), ROWS)) as _);
        let plan: Arc<dyn ExecutionPlan> =
            UnionExec::try_new(vec![Arc::clone(&above), Arc::clone(&other)]).unwrap();
        let mut keys = keys;
        keys.insert(node_id(&other), key);
        let counts: HashMap<Fingerprint, usize> = [(key, 3)].into();
        let chosen = choose_shared(&plan, &keys, &counts);
        assert_eq!(chosen.len(), 2);
        assert!(chosen.contains_key(&node_id(&above)));
        assert!(!chosen.contains_key(&node_id(&part)));
    }

    #[test]
    fn a_part_whose_second_copy_would_not_run_is_not_shared() {
        // Two copies of an outer part, each with a node that has no key and, under it, a copy
        // of an inner part: only one inner copy runs once the outer part is shared.
        let inner = || grouped(Arc::new(Source::new(Some(1), ROWS)) as _);
        let (inner_1, inner_2) = (inner(), inner());
        let middle = |inner: &Arc<dyn ExecutionPlan>| grouped(Arc::clone(inner));
        let (middle_1, middle_2) = (middle(&inner_1), middle(&inner_2));
        let (outer_1, outer_2) = (
            grouped(Arc::clone(&middle_1)),
            grouped(Arc::clone(&middle_2)),
        );
        let plan: Arc<dyn ExecutionPlan> =
            UnionExec::try_new(vec![Arc::clone(&outer_1), Arc::clone(&outer_2)]).unwrap();
        let (outer_key, inner_key) = (
            Fingerprint::from_bytes([1; 16]),
            Fingerprint::from_bytes([2; 16]),
        );
        let keys: HashMap<usize, Fingerprint> = [
            (node_id(&outer_1), outer_key),
            (node_id(&outer_2), outer_key),
            (node_id(&inner_1), inner_key),
            (node_id(&inner_2), inner_key),
        ]
        .into();
        let counts: HashMap<Fingerprint, usize> = [(outer_key, 2), (inner_key, 2)].into();
        let chosen: HashSet<_> = choose_shared(&plan, &keys, &counts).into_values().collect();
        assert_eq!(chosen, HashSet::from([outer_key]));
        // With a third copy of the inner part beside them, two of its copies run.
        let inner_3 = inner();
        let plan: Arc<dyn ExecutionPlan> =
            UnionExec::try_new(vec![outer_1, outer_2, Arc::clone(&inner_3)]).unwrap();
        let mut keys = keys;
        keys.insert(node_id(&inner_3), inner_key);
        let counts: HashMap<Fingerprint, usize> = [(outer_key, 2), (inner_key, 3)].into();
        let chosen: HashSet<_> = choose_shared(&plan, &keys, &counts).into_values().collect();
        assert_eq!(chosen, HashSet::from([outer_key, inner_key]));
        drop((middle_1, middle_2));
    }

    #[tokio::test]
    async fn copies_share_their_rows_through_rewrites_that_keep_them() {
        use datafusion::common::tree_node::Transformed;
        let options = options(&[]);
        let (plan, _) = twice(Some(1));
        let expected = values(&plan, &context(options.clone())).await;
        let (plan, _) = twice(Some(1));
        let shared = share_subplans(plan, &options, &none_remote).unwrap();
        // As a rewrite that gives every scan a reader of its own: the sources that run now are
        // these.
        let sources = Mutex::new(vec![]);
        let rewritten = shared
            .transform_up(|node| {
                if node.downcast_ref::<Source>().is_none() {
                    return Ok(Transformed::no(node));
                }
                let source = Arc::new(Source::new(Some(1), ROWS));
                lock(&sources).push(Arc::clone(&source));
                Ok(Transformed::yes(source as Arc<dyn ExecutionPlan>))
            })
            .unwrap()
            .data;
        assert_eq!(shared_nodes(&rewritten), 2);
        assert_eq!(values(&rewritten, &context(options)).await, expected);
        let ran: usize = lock(&sources)
            .iter()
            .map(|source| source.ran.load(Ordering::Relaxed))
            .sum();
        assert_eq!(ran, 2);
        // Reset to run again, each copy computes its own rows.
        let reset =
            datafusion::physical_plan::execution_plan::reset_plan_states(rewritten).unwrap();
        assert_eq!(shared_nodes(&reset), 0);
    }

    #[tokio::test]
    async fn the_copies_read_the_rows_after_their_plan_is_dropped() {
        let options = options(&[]);
        let (plan, _) = twice(Some(1));
        let expected = values(&plan, &context(options.clone())).await;
        let (plan, _sources) = twice(Some(1));
        let shared = share_subplans(plan, &options, &none_remote).unwrap();
        assert_eq!(shared_nodes(&shared), 2);
        let context = context(options);
        let streams = (0..shared.output_partitioning().partition_count())
            .map(|partition| shared.execute(partition, Arc::clone(&context)).unwrap())
            .collect::<Vec<SendableRecordBatchStream>>();
        // As a query's runner does once its streams run: nothing holds the plan, and so
        // nothing holds its copies but their streams.
        drop(shared);
        let read = async {
            let mut values: Vec<i64> = vec![];
            for stream in streams {
                for batch in collect(stream).await.unwrap() {
                    values.extend(batch.column(0).as_primitive::<Int64Type>().values());
                }
            }
            values.sort_unstable();
            values
        };
        let got = tokio::time::timeout(std::time::Duration::from_secs(10), read)
            .await
            .unwrap();
        assert_eq!(got, expected);
    }

    #[tokio::test]
    async fn a_join_of_two_copies_of_a_part_reads_both() {
        use datafusion::common::{JoinType, NullEquality};
        use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
        use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
        let options = options(&[]);
        let join = |sources: &[Arc<Source>; 2]| -> Arc<dyn ExecutionPlan> {
            let v = || col("v", &schema()).unwrap();
            Arc::new(
                HashJoinExec::try_new(
                    Arc::new(CoalescePartitionsExec::new(grouped(
                        Arc::clone(&sources[0]) as _,
                    ))),
                    grouped(Arc::clone(&sources[1]) as _),
                    vec![(v(), v())],
                    None,
                    &JoinType::Inner,
                    None,
                    PartitionMode::CollectLeft,
                    NullEquality::NullEqualsNothing,
                    false,
                )
                .unwrap(),
            )
        };
        let sources = [
            Arc::new(Source::new(Some(1), ROWS)),
            Arc::new(Source::new(Some(1), ROWS)),
        ];
        let expected = values(&join(&sources), &context(options.clone())).await;
        let sources = [
            Arc::new(Source::new(Some(1), ROWS)),
            Arc::new(Source::new(Some(1), ROWS)),
        ];
        let shared = share_subplans(join(&sources), &options, &none_remote).unwrap();
        assert_eq!(shared_nodes(&shared), 2);
        // The build side and the probe side are copies of one part: the rows are computed on
        // tasks that neither waits for the other to drive.
        let got = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            values(&shared, &context(options)),
        )
        .await
        .unwrap();
        assert_eq!(got, expected);
        let ran: usize = sources
            .iter()
            .map(|source| source.ran.load(Ordering::Relaxed))
            .sum();
        assert_eq!(ran, 2);
    }

    #[tokio::test]
    async fn a_copy_that_cannot_be_told_returns_the_rows() {
        let options = options(&[]);
        let (plan, _) = twice(Some(1));
        let expected = values(&plan, &context(options.clone())).await;
        let sources = [
            Arc::new(Source::new(Some(1), ROWS).deaf()),
            Arc::new(Source::new(Some(1), ROWS).deaf()),
        ];
        let parts = sources
            .iter()
            .map(|source| grouped(Arc::clone(source) as _))
            .collect();
        let plan = UnionExec::try_new(parts).unwrap();
        let shared = share_subplans(plan, &options, &none_remote).unwrap();
        assert_eq!(values(&shared, &context(options)).await, expected);
    }

    #[tokio::test]
    async fn parts_are_left_alone_unless_shared() {
        // A part whose rows change from run to run has no fingerprint.
        let (plan, _) = twice(None);
        let options = options(&[]);
        assert_eq!(
            shared_nodes(&share_subplans(plan, &options, &none_remote).unwrap()),
            0
        );
        // Sharing is on by default, and the option turns it off.
        let (plan, _) = twice(Some(1));
        assert_eq!(
            shared_nodes(&share_subplans(plan, &default_session_options(), &none_remote).unwrap()),
            2
        );
        let (plan, _) = twice(Some(1));
        let off = self::options(&[("lakeserve.reuse.shared_subplans", "false")]);
        assert_eq!(
            shared_nodes(&share_subplans(plan, &off, &none_remote).unwrap()),
            0
        );
        // A single copy is not shared.
        let single = grouped(Arc::new(Source::new(Some(1), ROWS)));
        assert_eq!(
            shared_nodes(&share_subplans(single, &options, &none_remote).unwrap()),
            0
        );
    }

    #[test]
    fn only_a_plan_with_two_inputs_that_compute_may_hold_copies() {
        let source = || Arc::new(Source::new(Some(1), ROWS)) as Arc<dyn ExecutionPlan>;
        // One table, grouped or not; two tables as they are read; a part beside a table.
        assert!(!may_hold_copies(&source()).unwrap());
        assert!(!may_hold_copies(&grouped(grouped(source()))).unwrap());
        let tables = UnionExec::try_new(vec![source(), source()]).unwrap();
        assert!(!may_hold_copies(&tables).unwrap());
        let beside = UnionExec::try_new(vec![grouped(source()), source()]).unwrap();
        assert!(!may_hold_copies(&beside).unwrap());
        // Two parts, at any depth, and under nodes above them.
        assert!(may_hold_copies(&twice(Some(1)).0).unwrap());
        let deep = UnionExec::try_new(vec![grouped(tables), grouped(grouped(source()))]).unwrap();
        assert!(may_hold_copies(&grouped(deep)).unwrap());
    }

    #[tokio::test]
    async fn slices_of_the_same_arrays_count_once_toward_the_bound() {
        use datafusion::arrow::array::Int64Array;
        use datafusion::datasource::memory::MemorySourceConfig;
        let batch = RecordBatch::try_new(
            schema(),
            vec![Arc::new(Int64Array::from_iter_values(0..100_000))],
        )
        .unwrap();
        let whole = batch.get_array_memory_size();
        let slices: Vec<_> = (0..10).map(|i| batch.slice(i * 10_000, 10_000)).collect();
        let input = MemorySourceConfig::try_new_exec(&[slices], schema(), None).unwrap();
        let context = context(options(&[]));
        let rows = SharedPartition::new(Arc::new(Holding::new(context.memory_pool())));
        let input: Arc<dyn ExecutionPlan> = input;
        produce(&input, 0, context, &rows, whole + whole / 2)
            .await
            .unwrap();
        assert!(!rows.holding.overflowed());
        assert!(rows.holding.held.load(Ordering::Relaxed) <= whole + whole / 2);
    }

    /// Readers of a partition whose task panicked, or was aborted before it ended, fail rather
    /// than wait for rows that never come.
    #[tokio::test]
    #[expect(clippy::panic)]
    async fn readers_of_a_computation_that_stopped_fail() {
        let context = context(options(&[]));
        let shared = Arc::new(SharedRows::new(Fingerprinter::part().finish(), usize::MAX));
        for panics in [false, true] {
            let holding = Arc::new(Holding::new(context.memory_pool()));
            let rows = Arc::new(SharedPartition::new(holding));
            lock(&rows.state).cursors.push(0);
            let task = SpawnedTask::spawn({
                let ending = Ending(Some(Arc::clone(&rows)));
                async move {
                    if panics {
                        panic!("an operator of the shared part panicked");
                    }
                    std::future::pending::<()>().await;
                    ending.disarm();
                }
            });
            if !panics {
                drop(task);
            }
            let read = tokio::time::timeout(
                std::time::Duration::from_secs(10),
                rows.replay(0, Arc::clone(&shared)).collect::<Vec<_>>(),
            )
            .await
            .unwrap();
            assert!(
                matches!(read.as_slice(), [Err(_)]),
                "panics {panics}: {read:?}"
            );
        }
    }

    #[tokio::test]
    async fn overflowed_rows_are_held_only_until_every_reader_read_them() {
        use datafusion::arrow::array::Int64Array;
        let context = context(options(&[]));
        let holding = Arc::new(Holding::new(context.memory_pool()));
        let rows = Arc::new(SharedPartition::new(Arc::clone(&holding)));
        // Two readers, then the rows overflow.
        lock(&rows.state).cursors.extend([0, 0]);
        holding.close();
        let mut bytes = 0;
        for i in 0..4 {
            let batch = RecordBatch::try_new(
                schema(),
                vec![Arc::new(Int64Array::from_iter_values(
                    i * 100..(i + 1) * 100,
                ))],
            )
            .unwrap();
            let size = batch.get_array_memory_size();
            holding.held.fetch_add(size, Ordering::Relaxed);
            lock(&holding.reservation).grow(size);
            rows.push(batch, size);
            bytes += size;
        }
        rows.end(None);
        let shared = Arc::new(SharedRows::new(Fingerprinter::part().finish(), usize::MAX));
        // The first reader reads every row: the second has read none, so they are all held.
        let first: Vec<_> = rows.replay(0, Arc::clone(&shared)).collect().await;
        assert_eq!(first.len(), 4);
        assert_eq!(holding.held.load(Ordering::Relaxed), bytes);
        // The second reads two batches and stops: the two it read are let go, then the rest.
        let mut second = Box::pin(rows.replay(1, shared));
        second.next().await.unwrap().unwrap();
        second.next().await.unwrap().unwrap();
        // Its cursor is past the second once it asks for the third.
        second.next().await.unwrap().unwrap();
        assert!(holding.held.load(Ordering::Relaxed) < bytes);
        drop(second);
        assert_eq!(holding.held.load(Ordering::Relaxed), 0);
        assert_eq!(lock(&holding.reservation).size(), 0);
    }

    #[tokio::test]
    async fn copies_that_start_after_the_rows_overflowed_compute_their_own() {
        let options = options(&[("lakeserve.reuse.shared_subplans_max_size", "1")]);
        let (plan, _) = twice(Some(1));
        let expected = values(&plan, &context(options.clone())).await;
        let (plan, sources) = twice(Some(1));
        let shared = share_subplans(plan, &options, &none_remote).unwrap();
        let context = context(options);
        // The first copy's rows come to more than one byte. Read all of them first, so that
        // the second copy starts after they overflowed.
        let first = shared.children()[0];
        let mut first_values: Vec<i64> = vec![];
        for partition in 0..2 {
            for batch in collect(first.execute(partition, Arc::clone(&context)).unwrap())
                .await
                .unwrap()
            {
                first_values.extend(batch.column(0).as_primitive::<Int64Type>().values());
            }
        }
        let second = shared.children()[1];
        let mut second_values: Vec<i64> = vec![];
        for partition in 0..2 {
            for batch in collect(second.execute(partition, Arc::clone(&context)).unwrap())
                .await
                .unwrap()
            {
                second_values.extend(batch.column(0).as_primitive::<Int64Type>().values());
            }
        }
        let mut all = [first_values, second_values].concat();
        all.sort_unstable();
        assert_eq!(all, expected);
        // Both copies computed their rows.
        assert!(
            sources
                .iter()
                .all(|source| source.ran.load(Ordering::Relaxed) > 0)
        );
    }
}
