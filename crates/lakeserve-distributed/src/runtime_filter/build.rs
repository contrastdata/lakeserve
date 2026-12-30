//! Runtime filters built from the build sides of the hash joins a worker runs.

use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll};

use bytes::Bytes;
use datafusion::arrow::array::{RecordBatch, new_empty_array};
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::common::key_summary::KeySummary;
use datafusion::common::runtime::SpawnedTask;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{Result, Statistics, assert_eq_or_internal_err};
use datafusion::execution::memory_pool::{
    MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation,
};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::{PhysicalExpr, PhysicalExprRef};
use datafusion::physical_plan::fingerprint::{Fingerprinter, NoFingerprint, NodeFingerprint};
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::metrics::{
    Count, ExecutionPlanMetricsSet, Gauge, MetricBuilder, MetricsSet,
};
use datafusion::physical_plan::statistics::StatisticsArgs;
use datafusion::physical_plan::{
    ChildStats, ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ExecutionPlan,
    PlanProperties, RecordBatchStream, ReplaceChildrenOptions,
};
use futures::{Stream, StreamExt};
use lakeserve_execution::options::LakeserveOptions;
use lakeserve_mesh::proto::{RuntimeFilterBuild, RuntimeFilterPart};
use lakeserve_mesh::{Frame, FrameKind};
use tokio::task::JoinHandle;

use super::bloom::{AtomicBloom, Bloom, filter_bytes};
use super::key_list::{KeyLister, ScanKeys};
use super::registry::SUMMARY_INTERVALS;
use super::{BITS_PER_KEY, FilterKey, filter_id, key_hashes, max_filter_keys};
use crate::shuffle::{ExchangeKey, TaskInputs};

/// The share of the query's memory a filter's keys may take beside the join building alongside.
const MEMORY_SHARE: usize = 16;
/// Build rows whose key hashes a worker always keeps, sizing its filter by the distinct keys.
pub(super) const EXACT_HASHES: usize = 1 << 16;
/// The most build rows whose key hashes a worker keeps where a filter of the most keys takes more
/// memory than they do: the filter is then filled once the build is complete, at the size that
/// its rows need, and past this many rows that would hold it up for longer than a few
/// milliseconds.
const MOST_KEPT_HASHES: usize = 1 << 20;
/// The most build rows of a worker's part of a filter whose keys are summarized for scans: past
/// it, summing them up costs more than a scan of the few row groups their bounds rule out saves.
pub(crate) const SUMMARY_ROWS: usize = 1 << 20;
/// A summary of several intervals whose gaps, beyond the narrowest gap it leaves out, hold less
/// than this share of its range is not sent: it rules out about as little of the probe side as
/// its least and greatest key do, which its one interval would then hold, and testing pages
/// against it costs their page index. As the joins of one process drop such summaries.
const MIN_GAP_SHARE: f64 = 0.1;

/// Wraps the build sides of the joins in `plan` that this worker builds runtime filters from.
/// `plan` is the task's stage (`stage` 0) or the stage producing exchange `stage`.
pub(crate) fn attach_filter_builds(
    plan: Arc<dyn ExecutionPlan>,
    stage: u32,
    task: &Arc<TaskInputs>,
    ctx: &TaskContext,
) -> Result<Arc<dyn ExecutionPlan>> {
    let builds: Vec<&RuntimeFilterBuild> = task
        .filter_builds
        .iter()
        .filter(|build| build.stage == stage)
        .collect();
    if builds.is_empty() {
        return Ok(plan);
    }
    let config = ctx.session_config().options();
    // The keys a join in this process would list for its own scans.
    let listed = &config.optimizer;
    let (listed_keys, listed_bytes) = (
        listed.hash_join_inlist_pushdown_max_distinct_values,
        listed.hash_join_inlist_pushdown_max_size,
    );
    let max_bytes = LakeserveOptions::of(config)?
        .distributed
        .runtime_filter_max_size;
    // Hash joins are numbered in pre-order, as the coordinator numbers them.
    let mut joins = 0;
    plan.transform_down(|node| {
        let Some(join) = node.downcast_ref::<HashJoinExec>() else {
            return Ok(Transformed::no(node));
        };
        let index = joins;
        joins += 1;
        let targets: Vec<&RuntimeFilterBuild> =
            builds.iter().copied().filter(|b| b.join == index).collect();
        let Some(first) = targets.first() else {
            return Ok(Transformed::no(node));
        };
        let mode = if first.local {
            PartitionMode::CollectLeft
        } else {
            PartitionMode::Partitioned
        };
        if *join.partition_mode() != mode {
            // Without this owner's part, no producer's filter is complete, and rows pass.
            log::warn!("hash join {index} of a stage is not a {mode:?} join");
            return Ok(Transformed::no(node));
        }
        let builder = RuntimeFilterBuilder::new(
            join.on().iter().map(|(left, _)| Arc::clone(left)).collect(),
            join.left().properties().partitioning.partition_count(),
            &targets,
            Arc::clone(task),
            ctx.memory_pool(),
            max_bytes,
        )
        .with_empty_summaries(&join.left().schema())
        .with_key_list(&join.left().schema(), listed_keys, listed_bytes);
        wrap_build_side(node, builder).map(Transformed::yes)
    })
    .map(|t| t.data)
}

/// `join` with its build side feeding `builder`.
fn wrap_build_side(
    join: Arc<dyn ExecutionPlan>,
    builder: RuntimeFilterBuilder,
) -> Result<Arc<dyn ExecutionPlan>> {
    let children = join.children();
    let build_side = Arc::new(RuntimeFilterBuildExec {
        input: Arc::clone(children[0]),
        builder: Arc::new(builder),
    });
    let probe_side = Arc::clone(children[1]);
    join.replace_children(
        vec![build_side, probe_side],
        ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
    )
}

/// The keys of a complete build side, and what it tells scans of them.
type Complete = (Keys, ScanKeys);

/// What a worker has of a filter's keys.
enum Keys {
    /// The key hash of every build row so far, beside the join's own copy of the rows.
    Exact(Vec<u64>),
    /// Past `kept_hashes` rows, a filter of the most keys this one may hold.
    Bloom(Arc<AtomicBloom>),
    Abandoned,
}

struct Collected {
    keys: Keys,
    /// The summaries of the keys so far, one per key column, of a filter that scans apply;
    /// `None` once a column's type has none, or past `SUMMARY_ROWS` rows.
    summaries: Option<Vec<Option<KeySummary>>>,
    /// The rows summarized so far.
    summarized: usize,
    /// The memory of `keys`, from the query's pool: a filter that does not fit is abandoned.
    reservation: MemoryReservation,
    /// The build partitions read to their end.
    complete: usize,
}

impl Collected {
    fn abandon(&mut self) {
        self.keys = Keys::Abandoned;
        self.summaries = None;
        self.reservation.free();
    }

    /// Adds the summaries of a batch of `rows` rows, one per key column, to the summaries, which
    /// leave out only the gaps of at least `min_gaps` values of each column.
    fn summarize(&mut self, rows: usize, batch: Vec<Option<KeySummary>>, min_gaps: &[u128]) {
        let Some(summaries) = &mut self.summaries else {
            return;
        };
        self.summarized += rows;
        if self.summarized > SUMMARY_ROWS {
            self.summaries = None;
            return;
        }
        for (column, (summary, batch)) in summaries.iter_mut().zip(batch).enumerate() {
            *summary = match (summary.take(), batch) {
                (Some(summary), Some(batch)) => KeySummary::union_with_min_gap(
                    &[&summary, &batch],
                    SUMMARY_INTERVALS,
                    min_gap(min_gaps, column),
                ),
                // A build that starts without summaries takes those of its first batch.
                (None, batch) if self.summarized == rows => batch,
                _ => None,
            };
        }
    }
}

/// The narrowest gap between keys that the summaries of key column `column` leave out.
fn min_gap(min_gaps: &[u128], column: usize) -> u128 {
    min_gaps.get(column).copied().unwrap_or(0)
}

/// Whether a summary of an owner's keys is worth sending to the scans: one of no keys (the
/// owner's part rules out every row), one interval (the least and greatest key, which the filter
/// tests nowhere else), or intervals whose gaps hold enough of their range to rule out units of
/// `min_gap` values, such as the probe side's pages.
fn informative(summary: &KeySummary, min_gap: u128) -> bool {
    summary.num_intervals() <= 1 || summary.gap_share(min_gap) >= MIN_GAP_SHARE
}

/// An exchange a filter is for.
struct Target {
    exchange: u32,
    filter: u32,
    producers: Vec<String>,
    /// The most keys a filter worth sending holds.
    max_keys: usize,
}

/// One worker's part of a runtime filter: the keys of its partitions of a join's build side, sent
/// to the producers of the probe side once every partition is complete. A local filter holds the
/// whole build side, which every worker collects, and goes to this worker's own producers.
struct RuntimeFilterBuilder {
    key_exprs: Vec<PhysicalExprRef>,
    partitions: usize,
    /// The most distinct keys the filter holds.
    max_keys: usize,
    /// The most build rows whose key hashes are kept before the filter is filled: as many as take
    /// no more memory than a filter of `max_keys`, within bounds.
    kept_hashes: usize,
    /// Set once the filter is abandoned, so that later batches are not hashed.
    abandoned: AtomicBool,
    /// Set once the producers were told that the filter will not come, so that they are told once.
    released: AtomicBool,
    /// The narrowest gap between keys that the summaries of each key column leave out: the
    /// values the narrowest page of the probe side spans (see `HashJoinExec::key_summary_min_gaps`).
    min_gaps: Vec<u128>,
    /// Whether the batches' keys are still summarized: for a filter that producers apply in
    /// their scans, until this worker's part of the build has more rows than `SUMMARY_ROWS` or a
    /// key column has no summary. A partitioned join's parts each summarize the keys of their
    /// owner's partitions, which the producers unite.
    summarizing: AtomicBool,
    /// The keys themselves, for a filter that producers apply in their scans, while they are few.
    lister: Mutex<Option<KeyLister>>,
    /// Whether the batches' keys are still listed.
    listing: AtomicBool,
    /// Whether producers apply the filter in their scans.
    in_scans: bool,
    targets: Vec<Target>,
    local: bool,
    owner: u32,
    owners: u32,
    task: Arc<TaskInputs>,
    collected: Mutex<Collected>,
    metrics: ExecutionPlanMetricsSet,
    measured: BuildMetrics,
}

/// What EXPLAIN ANALYZE shows of a worker's part of a filter.
struct BuildMetrics {
    /// The most keys it may hold.
    max_keys: Gauge,
    /// About how many distinct keys it holds, once built.
    keys: Gauge,
    /// Its size, once built.
    bytes: Gauge,
    /// 1 if it was given up.
    abandoned: Count,
}

impl BuildMetrics {
    fn new(metrics: &ExecutionPlanMetricsSet) -> Self {
        Self {
            max_keys: MetricBuilder::new(metrics).global_gauge("filter_max_keys"),
            keys: MetricBuilder::new(metrics).global_gauge("filter_keys"),
            bytes: MetricBuilder::new(metrics).global_gauge("filter_bytes"),
            abandoned: MetricBuilder::new(metrics).global_counter("filter_abandoned"),
        }
    }
}

impl RuntimeFilterBuilder {
    #[expect(
        clippy::disallowed_methods,
        reason = "a filter build sizes itself within the pool of the process that runs it"
    )]
    fn new(
        key_exprs: Vec<PhysicalExprRef>,
        partitions: usize,
        builds: &[&RuntimeFilterBuild],
        task: Arc<TaskInputs>,
        pool: &Arc<dyn MemoryPool>,
        max_bytes: usize,
    ) -> Self {
        let targets: Vec<Target> = builds
            .iter()
            .map(|b| Target {
                exchange: b.exchange,
                filter: b.filter,
                producers: b.producers.clone(),
                max_keys: b.max_keys as usize,
            })
            .collect();
        let build = builds[0];
        let (owner, owners) = if build.local {
            (0, 1)
        } else {
            (build.owner, build.owners)
        };
        let share = match pool.memory_limit() {
            MemoryLimit::Finite(limit) => limit / MEMORY_SHARE,
            MemoryLimit::Infinite | MemoryLimit::Unknown => max_bytes,
        };
        // An atomic filter of the most keys takes up to twice their bits, rounded up to a power
        // of two.
        // An owner of more partitions than an equal share holds more keys, in the same bytes of
        // all owners' parts: its part gets its share of the bytes, rounded down to a power of two
        // as any part is, so that the parts together stay within `max_bytes`.
        let owned_share = match build.share {
            share if share > 0.0 && share.is_finite() && !build.local => share,
            _ => 1.0,
        };
        let owned_bytes = (max_bytes as f64 * owned_share) as usize;
        let max_keys = targets
            .iter()
            .map(|t| t.max_keys)
            .max()
            .unwrap_or(0)
            .min(max_filter_keys(owners as usize, owned_bytes))
            .min(share.min(max_bytes) * 8 / (2 * BITS_PER_KEY));
        let metrics = ExecutionPlanMetricsSet::new();
        let measured = BuildMetrics::new(&metrics);
        measured.max_keys.set(max_keys);
        let summarize = builds.iter().any(|build| build.summarize);
        let summaries = summarize.then(|| vec![None; key_exprs.len()]);
        Self {
            key_exprs,
            partitions,
            max_keys,
            kept_hashes: (filter_bytes(max_keys) / size_of::<u64>())
                .clamp(EXACT_HASHES, MOST_KEPT_HASHES),
            abandoned: AtomicBool::new(false),
            released: AtomicBool::new(false),
            min_gaps: build
                .summary_min_gaps
                .iter()
                .map(|&gap| u128::from(gap))
                .collect(),
            summarizing: AtomicBool::new(summarize),
            lister: Mutex::new(None),
            listing: AtomicBool::new(false),
            in_scans: builds.iter().any(|build| build.in_scans),
            targets,
            local: build.local,
            owner,
            owners,
            task,
            collected: Mutex::new(Collected {
                keys: Keys::Exact(vec![]),
                summaries,
                summarized: 0,
                reservation: MemoryConsumer::new("RuntimeFilterBuild").register(pool),
                complete: 0,
            }),
            metrics,
            measured,
        }
    }

    /// Starts the summaries of a build that summarizes its keys from those of no keys, of the
    /// keys' types in `schema`: an owner whose partitions hold no rows summarizes none of them,
    /// rather than leaving the summaries of the other owners' keys without its part.
    fn with_empty_summaries(self, schema: &Schema) -> Self {
        {
            let mut collected = self.collected();
            if let Some(summaries) = &mut collected.summaries {
                for (summary, key) in summaries.iter_mut().zip(&self.key_exprs) {
                    *summary = key.data_type(schema).ok().and_then(|data_type| {
                        KeySummary::try_new(&[new_empty_array(&data_type)], SUMMARY_INTERVALS)
                            .ok()
                            .flatten()
                    });
                }
            }
        }
        self
    }

    /// Lists the keys, of the types of `schema`, for a filter that producers apply in their
    /// scans, as long as they are at most `max_keys` of at most `max_bytes`.
    fn with_key_list(self, schema: &Schema, max_keys: usize, max_bytes: usize) -> Self {
        let lister = self
            .in_scans
            .then(|| KeyLister::try_new(&self.key_exprs, schema, max_keys, max_bytes))
            .flatten();
        Self {
            listing: AtomicBool::new(lister.is_some()),
            lister: Mutex::new(lister),
            ..self
        }
    }

    fn lister(&self) -> MutexGuard<'_, Option<KeyLister>> {
        self.lister.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Adds the keys of `batch` to the list, or drops the list once it takes no more.
    fn list(&self, batch: &RecordBatch) {
        let keys = self
            .key_exprs
            .iter()
            .map(|expr| expr.evaluate(batch)?.into_array(batch.num_rows()))
            .collect::<Result<Vec<_>>>();
        let mut lister = self.lister();
        let listed = match (lister.as_mut(), keys) {
            (Some(lister), Ok(keys)) => lister.add(keys).unwrap_or(false),
            _ => false,
        };
        if !listed {
            *lister = None;
            self.listing.store(false, Ordering::Relaxed);
        }
    }

    fn collected(&self) -> MutexGuard<'_, Collected> {
        self.collected.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Records the keys of a build-side batch, hashed into `hashes`.
    fn observe(&self, batch: &RecordBatch, hashes: &mut Vec<u64>) {
        if self.abandoned.load(Ordering::Relaxed) {
            return;
        }
        if key_hashes(&self.key_exprs, batch, hashes).is_err() {
            self.abandon();
            return;
        }
        if self.summarizing.load(Ordering::Relaxed) {
            // Each batch is summarized on its own, outside the lock; the lock only merges.
            let summaries = self
                .key_exprs
                .iter()
                .enumerate()
                .map(|(column, expr)| {
                    let keys = expr.evaluate(batch)?.into_array(batch.num_rows())?;
                    Ok(KeySummary::try_new_with_min_gap(
                        &[keys],
                        SUMMARY_INTERVALS,
                        min_gap(&self.min_gaps, column),
                    )
                    .ok()
                    .flatten())
                })
                .collect::<Result<Vec<_>>>();
            let mut collected = self.collected();
            match summaries {
                Ok(summaries) => collected.summarize(batch.num_rows(), summaries, &self.min_gaps),
                Err(_) => collected.summaries = None,
            }
            if collected.summaries.is_none() {
                self.summarizing.store(false, Ordering::Relaxed);
            }
        }
        if self.listing.load(Ordering::Relaxed) {
            self.list(batch);
        }
        // Partitions fill an atomic filter at once, without the lock.
        if let Some(bloom) = self.collect(hashes) {
            bloom.insert_each(hashes);
            if bloom.keys() > self.max_keys {
                log::debug!(
                    "query {}: abandoning a runtime filter of exchanges {:?} past {} keys",
                    self.task.query_id,
                    self.targets.iter().map(|t| t.exchange).collect::<Vec<_>>(),
                    self.max_keys
                );
                self.abandon();
            }
        }
    }

    /// Adds `hashes` to the exact keys, or returns the atomic filter to add them to instead; a
    /// filter whose keys do not fit in memory is abandoned.
    fn collect(&self, hashes: &[u64]) -> Option<Arc<AtomicBloom>> {
        let mut collected = self.collected();
        let collected = &mut *collected;
        match &mut collected.keys {
            Keys::Abandoned => return None,
            Keys::Bloom(bloom) => return Some(Arc::clone(bloom)),
            Keys::Exact(exact) if exact.len() + hashes.len() <= self.kept_hashes => {
                let bytes = (exact.len() + hashes.len()) * size_of::<u64>();
                if collected.reservation.try_resize(bytes).is_ok() {
                    exact.extend_from_slice(hashes);
                    return None;
                }
            }
            Keys::Exact(exact) => {
                // A build side may repeat its keys, as a join's output does: past the rows kept
                // exactly, a key costs its filter bits only once.
                let bloom = AtomicBloom::for_keys(self.max_keys);
                if collected.reservation.try_resize(bloom.bytes()).is_ok() {
                    bloom.insert_each(exact);
                    let bloom = Arc::new(bloom);
                    collected.keys = Keys::Bloom(Arc::clone(&bloom));
                    return Some(bloom);
                }
            }
        }
        self.stop_hashing();
        collected.abandon();
        self.release_waiting();
        None
    }

    /// Marks the filter abandoned, so that later batches are not hashed.
    fn stop_hashing(&self) {
        if !self.abandoned.swap(true, Ordering::Relaxed) {
            self.measured.abandoned.add(1);
        }
    }

    /// Gives up on the filter: a partition failed or was not read to its end, or the keys are
    /// too many.
    fn abandon(&self) {
        self.stop_hashing();
        self.collected().abandon();
        self.release_waiting();
    }

    /// Tells the producers that wait for the filter that it will not come: those on this worker
    /// of a local filter, or every producer of a partitioned join's, which cannot be complete
    /// without this owner's part. An owner that gives up while it reads its partitions (past its
    /// keys, out of memory, or a partition that failed) says so then rather than once they end,
    /// as producers wait long for a filter with summaries (`runtime_filter_scan_summary_wait_ms`).
    fn release_waiting(&self) {
        if self.released.swap(true, Ordering::AcqRel) {
            return;
        }
        let frames: Vec<_> = self
            .targets
            .iter()
            .flat_map(|target| self.abandoned(target))
            .collect();
        if frames.is_empty() {
            return;
        }
        let task = Arc::clone(&self.task);
        // Abandoning runs on the runtime's threads or on its blocking ones, which both have it.
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move { send_parts(&task, frames).await });
        }
    }

    /// The key of the filter for `target`.
    fn filter_key(&self, target: &Target) -> FilterKey {
        FilterKey {
            exchange: ExchangeKey {
                query: self.task.query_id.clone(),
                attempt: self.task.attempt,
                exchange: target.exchange,
            },
            filter: target.filter,
        }
    }

    /// Records that one partition was read to its end; after the last one, the filter is sent.
    fn partition_complete(self: &Arc<Self>) {
        if let Some(keys) = self.take_complete_keys() {
            // Detached: the filter is sent after the build side's stream ends.
            tokio::spawn(Arc::clone(self).send(keys));
        }
    }

    /// The keys, with their summaries if the build summarizes them, once every partition is
    /// complete and unless the filter was abandoned.
    fn take_complete_keys(&self) -> Option<Complete> {
        let mut collected = self.collected();
        collected.complete += 1;
        if collected.complete != self.partitions {
            return None;
        }
        match std::mem::replace(&mut collected.keys, Keys::Abandoned) {
            Keys::Abandoned => None,
            keys => {
                let summaries = collected.summaries.take().map(|summaries| {
                    summaries
                        .into_iter()
                        .enumerate()
                        .map(|(column, summary)| {
                            summary.filter(|summary| {
                                informative(summary, min_gap(&self.min_gaps, column))
                            })
                        })
                        .collect()
                });
                let keys_of_scans = ScanKeys {
                    summaries: summaries.unwrap_or_default(),
                    list: self.lister().take().and_then(KeyLister::finish),
                };
                Some((keys, keys_of_scans))
            }
        }
    }

    /// Builds the filter off the runtime's threads and sends it to its producers.
    async fn send(self: Arc<Self>, keys: Complete) {
        let builder = Arc::clone(&self);
        let frames = SpawnedTask::spawn_blocking(move || builder.build(keys)).await;
        self.collected().reservation.free();
        match frames {
            Ok(frames) => send_parts(&self.task, frames).await,
            Err(e) => log::warn!("cannot build a runtime filter: {e}"),
        }
    }

    /// Fills the filter from `rows`, all the rows of a build side that the join took from an
    /// earlier query, as if each partition had been read to its end: off the runtime's threads,
    /// and `batch_size` rows at a time, as the rows of a build side that runs arrive.
    async fn fill(self: Arc<Self>, rows: Vec<RecordBatch>, batch_size: usize) {
        let builder = Arc::clone(&self);
        let observed = SpawnedTask::spawn_blocking(move || {
            let mut hashes = vec![];
            builder.observe_in_slices(&rows, batch_size, &mut hashes);
        });
        if let Err(e) = observed.await {
            log::warn!("cannot build a runtime filter: {e}");
            self.abandon();
            return;
        }
        // The last of the partitions to count as read has the keys.
        let mut keys = None;
        for _ in 0..self.partitions {
            keys = self.take_complete_keys();
        }
        if let Some(keys) = keys {
            self.send(keys).await;
        }
    }

    /// Records the keys of `rows`, at most `batch_size` rows at a time, until the filter is
    /// abandoned.
    fn observe_in_slices(&self, rows: &[RecordBatch], batch_size: usize, hashes: &mut Vec<u64>) {
        for rows in rows {
            let mut offset = 0;
            while offset < rows.num_rows() && !self.abandoned.load(Ordering::Relaxed) {
                let length = batch_size.max(1).min(rows.num_rows() - offset);
                self.observe(&rows.slice(offset, length), hashes);
                offset += length;
            }
        }
    }

    /// Gives up on the filter of `target`: abandoned among this worker's own filters if local,
    /// or else the frames that tell each producer this owner's part will not come, so that
    /// those waiting for it stop rather than wait out their time.
    fn abandoned(&self, target: &Target) -> Vec<(String, Frame)> {
        let key = self.filter_key(target);
        if self.local {
            self.task.local_filters.abandon(&key, 1);
            return vec![];
        }
        let part = RuntimeFilterPart {
            query_id: key.exchange.query.clone(),
            attempt: key.exchange.attempt,
            exchange: key.exchange.exchange,
            owner: self.owner,
            owners: self.owners,
            filter: key.filter,
            abandoned: true,
            ..Default::default()
        };
        let frame = Frame::control(FrameKind::RuntimeFilter, &part);
        target
            .producers
            .iter()
            .map(|producer| (producer.clone(), frame.clone()))
            .collect()
    }

    /// The filter of `keys`: added to this worker's own filters if local, or else the frames
    /// that carry it to each producer.
    fn build(&self, (keys, of_scans): Complete) -> Vec<(String, Frame)> {
        let (keys, bloom) = match keys {
            Keys::Exact(hashes) if hashes.len() > EXACT_HASHES => {
                // Setting a few bits a row counts the distinct keys for less than sorting does.
                let filling = AtomicBloom::for_keys(hashes.len());
                filling.insert_each(&hashes);
                let keys = filling.keys();
                (keys, filling.to_bloom(keys))
            }
            Keys::Exact(mut hashes) => {
                hashes.sort_unstable();
                hashes.dedup();
                let mut bloom = Bloom::for_keys(hashes.len());
                hashes.iter().for_each(|hash| bloom.insert(*hash));
                (hashes.len(), bloom)
            }
            Keys::Bloom(filling) => {
                let keys = filling.keys();
                (keys, filling.to_bloom(keys))
            }
            // Producers that wait for the filter learn that it will not come.
            Keys::Abandoned => {
                return self
                    .targets
                    .iter()
                    .flat_map(|target| self.abandoned(target))
                    .collect();
            }
        };
        self.measured.keys.set(keys);
        self.measured.bytes.set(bloom.bytes());
        let chunks = bloom.to_chunks();
        let mut frames = vec![];
        for target in &self.targets {
            let key = self.filter_key(target);
            if keys > target.max_keys {
                log::debug!(
                    "query {}: not sending a runtime filter of {keys} keys to exchange {}",
                    self.task.query_id,
                    target.exchange
                );
                if self.local {
                    self.task.local_filters.abandon(&key, 1);
                } else {
                    frames.extend(self.abandoned(target));
                }
                continue;
            }
            if self.local {
                self.task
                    .local_filters
                    .add(&key, 0, 1, bloom.clone(), of_scans.clone());
                continue;
            }
            let parts = part_frames(&key, self.owner, self.owners, &bloom, &chunks, &of_scans);
            for producer in &target.producers {
                frames.extend(parts.iter().map(|part| (producer.clone(), part.clone())));
            }
        }
        frames
    }
}

/// The frames that carry `bloom`, whose bytes are `chunks`, to a producer as the part of `owner`
/// of `owners` of the filter `key`, a chunk each; the first carries what `of_scans` tells of the
/// owner's keys.
fn part_frames(
    key: &FilterKey,
    owner: u32,
    owners: u32,
    bloom: &Bloom,
    chunks: &[Bytes],
    of_scans: &ScanKeys,
) -> Vec<Frame> {
    // Without its list, a filter still tests every row.
    let list = of_scans.list.as_ref().and_then(|list| list.to_bytes().ok());
    let parts = chunks
        .iter()
        .enumerate()
        .map(|(chunk, words)| RuntimeFilterPart {
            query_id: key.exchange.query.clone(),
            attempt: key.exchange.attempt,
            exchange: key.exchange.exchange,
            owner,
            owners,
            bits_log2: bloom.bits_log2(),
            words: words.clone(),
            filter: key.filter,
            chunk: chunk as u32,
            chunks: chunks.len() as u32,
            abandoned: false,
            key_list: if chunk == 0 {
                list.clone().unwrap_or_default()
            } else {
                vec![]
            },
            summaries: if chunk == 0 {
                of_scans
                    .summaries
                    .iter()
                    .map(|summary| {
                        summary
                            .as_ref()
                            .map(KeySummary::to_bytes)
                            .unwrap_or_default()
                    })
                    .collect()
            } else {
                vec![]
            },
        });
    parts
        .map(|part| Frame::control(FrameKind::RuntimeFilter, &part))
        .collect()
}

/// Sends each of `frames`, a part of a runtime filter, to the producer it is for.
async fn send_parts(task: &TaskInputs, frames: Vec<(String, Frame)>) {
    let sends = frames.into_iter().map(|(producer, frame)| async move {
        let Some(address) = task.addresses.get(&producer) else {
            return;
        };
        let sent = match task.peers.connect(address, 0).await {
            Ok(mux) => mux.send(frame).await.map_err(|e| e.to_string()),
            Err(e) => Err(e.to_string()),
        };
        if let Err(e) = sent {
            log::debug!("cannot send a runtime filter to worker {producer}: {e}");
        }
    });
    futures::future::join_all(sends).await;
}

/// Completes this worker's parts of the runtime filters of `exchange`, which it reads no row
/// of, as filters that match nothing: a node above the joins that would have built them took
/// its rows from an earlier query. The producers then drop the rows of this worker's partitions,
/// which nothing reads, and filter those of the other workers as soon as their parts arrive
/// instead of sending them all.
///
/// Only a partitioned join's filter is in parts by the owner of each partition. A collected
/// join's is one filter of all the keys that a worker's producers check every row against,
/// those that other workers read too: one that matched nothing would drop rows that they need,
/// so it stays unbuilt, and this worker's producers send their rows unfiltered.
pub(crate) fn unread_filter_parts(task: &Arc<TaskInputs>, exchange: u32) {
    let frames = unread_parts(task, exchange);
    if frames.is_empty() {
        return;
    }
    let task = Arc::clone(task);
    tokio::spawn(async move { send_parts(&task, frames).await });
}

/// The parts of [`unread_filter_parts`], each with the producer it is for.
fn unread_parts(task: &TaskInputs, exchange: u32) -> Vec<(String, Frame)> {
    let nothing = Bloom::for_keys(0);
    let mut frames = vec![];
    for build in &task.filter_builds {
        if build.exchange != exchange || build.local {
            continue;
        }
        let key = FilterKey {
            exchange: ExchangeKey {
                query: task.query_id.clone(),
                attempt: task.attempt,
                exchange,
            },
            filter: build.filter,
        };
        let parts = part_frames(
            &key,
            build.owner,
            build.owners,
            &nothing,
            &nothing.to_chunks(),
            &ScanKeys::default(),
        );
        for producer in &build.producers {
            frames.extend(parts.iter().map(|part| (producer.clone(), part.clone())));
        }
    }
    frames
}

/// A join's build side, unchanged, whose rows also feed this worker's part of a runtime filter.
/// Only a partition read to its end counts, so a partition dropped early leaves the filter unsent.
struct RuntimeFilterBuildExec {
    input: Arc<dyn ExecutionPlan>,
    builder: Arc<RuntimeFilterBuilder>,
}

impl std::fmt::Debug for RuntimeFilterBuildExec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RuntimeFilterBuildExec").finish()
    }
}

impl DisplayAs for RuntimeFilterBuildExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        let exchanges: Vec<u32> = self.builder.targets.iter().map(|t| t.exchange).collect();
        match t {
            DisplayFormatType::Default | DisplayFormatType::Verbose => {
                write!(f, "RuntimeFilterBuildExec: exchanges={exchanges:?}")
            }
            DisplayFormatType::TreeRender => write!(f, "exchanges={exchanges:?}"),
        }
    }
}

impl RuntimeFilterBuildExec {
    /// Starts filling the filter from `rows`, all the rows of the build side; ends once the
    /// filter is sent, or abandoned.
    fn fill_reused(&self, rows: &[RecordBatch], context: &TaskContext) -> JoinHandle<()> {
        let batch_size = context.session_config().batch_size();
        tokio::spawn(Arc::clone(&self.builder).fill(rows.to_vec(), batch_size))
    }
}

impl ExecutionPlan for RuntimeFilterBuildExec {
    fn name(&self) -> &'static str {
        "RuntimeFilterBuildExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.input.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.builder.metrics.clone_inner())
    }

    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
        vec![ChildStats::At(partition)]
    }

    fn statistics_from_inputs(
        &self,
        input_stats: &[Arc<Statistics>],
        _args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        Ok(Arc::clone(&input_stats[0]))
    }

    fn fingerprint(&self, state: &mut Fingerprinter) -> Result<NodeFingerprint, NoFingerprint> {
        // Passes on the rows of its input; what it does with them besides, it does with the
        // rows of a build side taken from an earlier query too.
        let Self { input: _, builder } = self;
        // A reader that producers filter for has a fingerprint only under the join that builds
        // the filter, which reads the rows of this node: which rows pass depends on when the
        // filter arrives.
        for target in &builder.targets {
            state.feed_dynamic(filter_id(target.exchange, target.filter));
        }
        Ok(NodeFingerprint::Transparent)
    }

    fn output_reused(&self, rows: &[RecordBatch], context: &Arc<TaskContext>) -> Result<()> {
        // The join took what an earlier query built of all the partitions: the filter is of
        // the keys of those rows. Detached, as the filter of a build side that runs is sent
        // after its stream ends.
        drop(self.fill_reused(rows, context));
        Ok(())
    }

    fn partitions_by_fingerprint(&self) -> bool {
        self.input.partitions_by_fingerprint()
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn replace_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
        _options: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        assert_eq_or_internal_err!(children.len(), 1, "Wrong number of children");
        Ok(Arc::new(Self {
            input: children.swap_remove(0),
            builder: Arc::clone(&self.builder),
        }))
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
        Ok(Box::pin(BuildSideStream {
            input: self.input.execute(partition, context)?,
            builder: Arc::clone(&self.builder),
            hashes: vec![],
        }))
    }
}

/// A build side's stream, whose rows feed a runtime filter.
struct BuildSideStream {
    input: SendableRecordBatchStream,
    builder: Arc<RuntimeFilterBuilder>,
    hashes: Vec<u64>,
}

impl Stream for BuildSideStream {
    type Item = Result<RecordBatch>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        let poll = this.input.poll_next_unpin(cx);
        match &poll {
            Poll::Ready(Some(Ok(batch))) => this.builder.observe(batch, &mut this.hashes),
            Poll::Ready(Some(Err(_))) => this.builder.abandon(),
            Poll::Ready(None) => this.builder.partition_complete(),
            Poll::Pending => {}
        }
        poll
    }
}

impl RecordBatchStream for BuildSideStream {
    fn schema(&self) -> SchemaRef {
        self.input.schema()
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used, clippy::panic)]
mod tests {
    use std::collections::HashMap;

    use datafusion::arrow::array::{ArrayRef, Int64Array};
    use datafusion::execution::memory_pool::UnboundedMemoryPool;
    use datafusion::physical_expr::expressions::Column;
    use datafusion::physical_plan::empty::EmptyExec;
    use lakeserve_execution::options::DistributedOptions;
    use lakeserve_mesh::{Connection, Mux, Secret};
    use tokio::net::TcpListener;
    use tokio::runtime::Handle;
    use tokio::sync::mpsc;

    use super::*;
    use crate::peers::Peers;
    use crate::runtime_filter::RuntimeFilterRegistry;
    use crate::test::batch;

    fn hash(key: i64) -> u64 {
        let mut hashes = vec![];
        key_hashes(
            &[Arc::new(Column::new("k", 0))],
            &batch(vec![key]),
            &mut hashes,
        )
        .unwrap();
        hashes[0]
    }

    /// The local filter of a build side of `keys`, bounded to `max_keys`.
    fn local_filter(keys: Vec<i64>, max_keys: u64) -> Option<Vec<Bloom>> {
        let task = Arc::new(TaskInputs {
            query_id: "q".into(),
            attempt: 0,
            inputs: HashMap::new(),
            addresses: HashMap::new(),
            peers: Arc::new(Peers::new(Secret::new(b"s"), Handle::current())),
            filter_builds: vec![],
            local_filters: Arc::new(RuntimeFilterRegistry::default()),
        });
        let build = RuntimeFilterBuild {
            exchange: 1,
            max_keys,
            local: true,
            ..Default::default()
        };
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        let builder = RuntimeFilterBuilder::new(
            vec![Arc::new(Column::new("k", 0))],
            1,
            &[&build],
            Arc::clone(&task),
            &pool,
            DistributedOptions::default().runtime_filter_max_size,
        );
        let mut hashes = vec![];
        for keys in keys.chunks(1_000) {
            builder.observe(&batch(keys.to_vec()), &mut hashes);
        }
        if let Some(keys) = builder.take_complete_keys() {
            assert!(builder.build(keys).is_empty());
        }
        let key = FilterKey {
            exchange: ExchangeKey {
                query: "q".into(),
                attempt: 0,
                exchange: 1,
            },
            filter: 0,
        };
        let filter = task.local_filters.filter(&key, 1);
        filter.ready().map(<[Bloom]>::to_vec)
    }

    /// The parts that owner 1 of 2 of a partitioned join's filter that summarizes its keys,
    /// leaving out gaps of at least `min_gap` keys, sends to its producer, having read `keys`.
    fn partitioned_parts(keys: &[i64], min_gap: u64) -> Vec<RuntimeFilterPart> {
        let task = Arc::new(TaskInputs {
            query_id: "q".into(),
            attempt: 0,
            inputs: HashMap::new(),
            addresses: HashMap::new(),
            peers: Arc::new(Peers::new(Secret::new(b"s"), Handle::current())),
            filter_builds: vec![],
            local_filters: Arc::new(RuntimeFilterRegistry::default()),
        });
        let build = RuntimeFilterBuild {
            exchange: 1,
            max_keys: 100_000,
            owner: 1,
            owners: 2,
            summarize: true,
            summary_min_gaps: vec![min_gap],
            producers: vec!["p".into()],
            ..Default::default()
        };
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        let schema = batch(vec![]).schema();
        let builder = RuntimeFilterBuilder::new(
            vec![Arc::new(Column::new("k", 0))],
            1,
            &[&build],
            task,
            &pool,
            DistributedOptions::default().runtime_filter_max_size,
        )
        .with_empty_summaries(&schema);
        let mut hashes = vec![];
        if !keys.is_empty() {
            builder.observe(&batch(keys.to_vec()), &mut hashes);
        }
        let keys = builder.take_complete_keys().unwrap();
        builder
            .build(keys)
            .into_iter()
            .map(|(producer, frame)| {
                assert_eq!(producer, "p");
                frame.decode_message::<RuntimeFilterPart>().unwrap()
            })
            .collect()
    }

    #[tokio::test]
    async fn an_owners_part_of_a_partitioned_filter_carries_the_summaries_of_its_keys() {
        let summary = |part: &RuntimeFilterPart| {
            assert_eq!(part.summaries.len(), 1);
            KeySummary::try_from_bytes(&part.summaries[0]).unwrap()
        };
        let parts = partitioned_parts(&[5, 6, 7, 100], 0);
        assert_eq!(parts.len(), 1);
        assert_eq!((parts[0].owner, parts[0].owners), (1, 2));
        let read = summary(&parts[0]);
        assert!(read.is_exact());
        assert_eq!(read.num_keys(), Some(4));
        // An owner whose partitions hold no rows summarizes no keys, rather than none of the
        // filter's: the producers unite its empty summary with the other owners'.
        let parts = partitioned_parts(&[], 0);
        assert!(summary(&parts[0]).is_empty());
    }

    #[tokio::test]
    async fn a_part_leaves_out_summaries_that_rule_out_little() {
        let sent = |keys: &[i64], min_gap| {
            let parts = partitioned_parts(keys, min_gap);
            let bytes = &parts[0].summaries[0];
            (!bytes.is_empty()).then(|| KeySummary::try_from_bytes(bytes).unwrap())
        };
        // Runs of 95 keys apart by 5: the gaps hold 5% of the range, and the summary is not sent.
        let runs: Vec<i64> = (0..10_000).filter(|key| key % 100 < 95).collect();
        assert!(sent(&runs, 0).is_none());
        // Keys apart by 1,000 in two clusters: the gaps hold most of the range.
        let clusters: Vec<i64> = (0..10).chain(5_000..5_010).collect();
        let clustered = sent(&clusters, 0).unwrap();
        assert_eq!(clustered.num_intervals(), 2);
        // With pages 6,000 values wide, no page fits between them: one interval, the least and
        // greatest key, which the filter tests nowhere else.
        let one = sent(&clusters, 6_000).unwrap();
        assert_eq!(one.num_intervals(), 1);
    }

    #[test]
    fn only_the_first_chunk_of_a_part_carries_its_summaries() {
        let key = FilterKey {
            exchange: ExchangeKey {
                query: "q".into(),
                attempt: 0,
                exchange: 1,
            },
            filter: 0,
        };
        let bloom = Bloom::for_keys(1);
        let words = bloom.to_bytes();
        let half = words.len() / 2;
        let chunks = [words.slice(..half), words.slice(half..)];
        let keys: ArrayRef = Arc::new(Int64Array::from(vec![1, 2]));
        let summaries = [KeySummary::try_new(&[keys], SUMMARY_INTERVALS).unwrap()];
        let frames = part_frames(&key, 0, 2, &bloom, &chunks, &summaries.to_vec().into());
        let parts: Vec<RuntimeFilterPart> = frames
            .iter()
            .map(|frame| frame.decode_message().unwrap())
            .collect();
        assert_eq!(parts.len(), 2);
        assert_eq!(parts[0].summaries.len(), 1);
        assert!(parts[1].summaries.is_empty());
        // A filter without summaries sends none.
        let frames = part_frames(&key, 0, 2, &bloom, &chunks, &ScanKeys::default());
        assert!(frames.iter().all(|frame| {
            frame
                .decode_message::<RuntimeFilterPart>()
                .unwrap()
                .summaries
                .is_empty()
        }));
    }

    #[tokio::test]
    async fn a_build_side_that_repeats_its_keys_is_bounded_by_its_distinct_keys() {
        // 10,000 rows of 50 keys, beyond twice the bound in rows: the keys fit.
        let repeated: Vec<i64> = (0..10_000).map(|row| row % 50).collect();
        let blooms = local_filter(repeated, 100).unwrap();
        assert!((0..50).all(|key| blooms[0].contains(hash(key))));
        // Sized for the distinct keys, not the rows.
        let mut expected = Bloom::for_keys(50);
        (0..50).for_each(|key| expected.insert(hash(key)));
        assert_eq!(blooms[0], expected);
        // 10,000 distinct keys are too many.
        assert!(local_filter((0..10_000).collect(), 100).is_none());
    }

    #[tokio::test]
    async fn a_build_side_taken_from_an_earlier_query_fills_the_filter_as_one_that_ran() {
        let task = Arc::new(TaskInputs {
            query_id: "q".into(),
            attempt: 0,
            inputs: HashMap::new(),
            addresses: HashMap::new(),
            peers: Arc::new(Peers::new(Secret::new(b"s"), Handle::current())),
            filter_builds: vec![],
            local_filters: Arc::new(RuntimeFilterRegistry::default()),
        });
        let build = RuntimeFilterBuild {
            exchange: 1,
            max_keys: 100,
            local: true,
            ..Default::default()
        };
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        // The rows of three partitions, of which the join that takes them reads none.
        let rows = batch((0..10_000).map(|row| row % 50).collect());
        let node = RuntimeFilterBuildExec {
            input: Arc::new(EmptyExec::new(rows.schema()).with_partitions(3)),
            builder: Arc::new(RuntimeFilterBuilder::new(
                vec![Arc::new(Column::new("k", 0))],
                3,
                &[&build],
                Arc::clone(&task),
                &pool,
                DistributedOptions::default().runtime_filter_max_size,
            )),
        };
        assert!(matches!(
            node.fingerprint(&mut Fingerprinter::part()),
            Ok(NodeFingerprint::Transparent)
        ));
        // In as many batches as the join that took them holds them in.
        let halves = [rows.slice(0, 5000), rows.slice(5000, 5000)];
        let filled = node.fill_reused(&halves, &TaskContext::default());
        // The join that took the rows does not wait for their keys to be hashed.
        assert!(matches!(&node.builder.collected().keys, Keys::Exact(keys) if keys.is_empty()));
        filled.await.unwrap();
        let key = FilterKey {
            exchange: ExchangeKey {
                query: "q".into(),
                attempt: 0,
                exchange: 1,
            },
            filter: 0,
        };
        let filter = task.local_filters.filter(&key, 1);
        let mut expected = Bloom::for_keys(50);
        (0..50).for_each(|key| expected.insert(hash(key)));
        assert_eq!(filter.ready().map(<[Bloom]>::to_vec), Some(vec![expected]));
    }

    #[tokio::test]
    async fn a_build_side_taken_whole_is_hashed_a_batch_at_a_time() {
        let task = Arc::new(TaskInputs {
            query_id: "q".into(),
            attempt: 0,
            inputs: HashMap::new(),
            addresses: HashMap::new(),
            peers: Arc::new(Peers::new(Secret::new(b"s"), Handle::current())),
            filter_builds: vec![],
            local_filters: Arc::new(RuntimeFilterRegistry::default()),
        });
        let build = RuntimeFilterBuild {
            exchange: 1,
            max_keys: 100_000,
            local: true,
            ..Default::default()
        };
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        let builder = RuntimeFilterBuilder::new(
            vec![Arc::new(Column::new("k", 0))],
            1,
            &[&build],
            task,
            &pool,
            DistributedOptions::default().runtime_filter_max_size,
        );
        // The rows of a build side in the one batch that the join that took them holds: the
        // hashes held at a time are those of a batch of the session, here of its last rows.
        let rows = batch((0..10_000).collect());
        let mut hashes = vec![];
        builder.observe_in_slices(&[rows], 4096, &mut hashes);
        assert_eq!(hashes.len(), 10_000 - 2 * 4096);
        let Some((Keys::Exact(keys), _)) = builder.take_complete_keys() else {
            panic!("the keys of every row are kept");
        };
        assert_eq!(keys.len(), 10_000);
    }

    /// A producer of exchange 1 of query `q` at the address returned, which adds the parts
    /// of runtime filters that it is sent to `filters` and then passes them on.
    async fn producer(
        filters: Arc<RuntimeFilterRegistry>,
    ) -> (String, mpsc::UnboundedReceiver<RuntimeFilterPart>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let (arrived, parts) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let connection = Connection::accept(stream, &Secret::new(b"s"), &Handle::current())
                .await
                .unwrap();
            let (_mux, mut control) = Mux::new(connection);
            while let Some(frame) = control.recv().await {
                if frame.frame.kind != FrameKind::RuntimeFilter {
                    continue;
                }
                let part = frame.frame.decode_message::<RuntimeFilterPart>().unwrap();
                filters.deliver(&part).unwrap();
                let _ = arrived.send(part);
            }
        });
        (address, parts)
    }

    #[tokio::test]
    async fn an_owner_that_gives_up_while_it_reads_tells_the_producers_at_once() {
        let filters = Arc::new(RuntimeFilterRegistry::default());
        let (address, mut arrived) = producer(Arc::clone(&filters)).await;
        let task = Arc::new(TaskInputs {
            query_id: "q".into(),
            attempt: 0,
            inputs: HashMap::new(),
            addresses: HashMap::from([("p".to_string(), address)]),
            peers: Arc::new(Peers::new(Secret::new(b"s"), Handle::current())),
            filter_builds: vec![],
            local_filters: Arc::new(RuntimeFilterRegistry::default()),
        });
        let build = RuntimeFilterBuild {
            exchange: 1,
            producers: vec!["p".into()],
            owner: 1,
            owners: 2,
            max_keys: 100_000,
            ..Default::default()
        };
        // A pool too small for the keys of the first batch.
        let pool: Arc<dyn MemoryPool> = Arc::new(
            datafusion::execution::memory_pool::GreedyMemoryPool::new(64),
        );
        let builder = RuntimeFilterBuilder::new(
            vec![Arc::new(Column::new("k", 0))],
            2,
            &[&build],
            task,
            &pool,
            DistributedOptions::default().runtime_filter_max_size,
        );
        let key = FilterKey {
            exchange: ExchangeKey {
                query: "q".into(),
                attempt: 0,
                exchange: 1,
            },
            filter: 0,
        };
        let waiting = filters.filter(&key, 2);
        let mut hashes = vec![];
        builder.observe(&batch((0..1_000).collect()), &mut hashes);
        // Neither of the owner's two partitions has ended, and the producer knows already.
        let timeout = std::time::Duration::from_secs(30);
        let part = tokio::time::timeout(timeout, arrived.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(part.abandoned);
        assert_eq!((part.exchange, part.filter), (1, 0));
        assert_eq!((part.owner, part.owners), (1, 2));
        waiting.settled_within(timeout).await;
        assert!(waiting.is_settled());
        assert!(waiting.complete().is_none());
        // Told once: abandoning again sends nothing more.
        builder.abandon();
        let again = tokio::time::timeout(std::time::Duration::from_millis(200), arrived.recv());
        assert!(again.await.is_err());
    }

    #[tokio::test]
    async fn a_reader_that_does_not_run_completes_its_part_of_the_filters_of_its_exchange() {
        use lakeserve_mesh::proto::ShuffleInput;

        use crate::runtime_filter::contains_by_owner;
        use crate::shuffle::reading_in;

        let filters = Arc::new(RuntimeFilterRegistry::default());
        let (address, mut arrived) = producer(Arc::clone(&filters)).await;
        let key = |exchange, filter| FilterKey {
            exchange: ExchangeKey {
                query: "q".into(),
                attempt: 0,
                exchange,
            },
            filter,
        };
        // The second of two workers builds its part of a partitioned join's filter of exchange
        // 1, the filter of a collected join of it, and a filter of another exchange.
        let build = |exchange, filter, local| RuntimeFilterBuild {
            exchange,
            filter,
            local,
            producers: vec!["p".into()],
            owner: 1,
            owners: 2,
            max_keys: 100,
            ..Default::default()
        };
        let task = TaskInputs {
            query_id: "q".into(),
            attempt: 0,
            inputs: HashMap::new(),
            addresses: HashMap::from([("p".to_string(), address)]),
            peers: Arc::new(Peers::new(Secret::new(b"s"), Handle::current())),
            filter_builds: vec![build(1, 0, false), build(1, 1, true), build(2, 0, false)],
            local_filters: Arc::new(RuntimeFilterRegistry::default()),
        };
        // Only the partitioned join's filter of the exchange is completed: a filter that matched
        // nothing would drop the rows that the other worker reads of a collected join's.
        let task = Arc::new(task);
        let parts = unread_parts(&task, 1);
        let [(producer, part)] = parts.as_slice() else {
            panic!("one part to one producer: {}", parts.len());
        };
        let part = part.decode_message::<RuntimeFilterPart>().unwrap();
        assert_eq!(producer, "p");
        assert_eq!((part.exchange, part.filter), (1, 0));
        assert_eq!((part.owner, part.owners), (1, 2));
        let collected = task.local_filters.filter(&key(1, 1), 1);
        assert!(collected.ready().is_none());
        // The producer has the other worker's part, of the key 7, and gets this worker's from
        // its reader of the exchange, which is told that it does not run.
        let filter = filters.filter(&key(1, 0), 2);
        let mut other = Bloom::for_keys(1);
        other.insert(hash(7));
        filters.add(&key(1, 0), 0, 2, other, vec![]);
        assert!(filter.ready().is_none());
        let task = Arc::into_inner(task).unwrap();
        let reader = reading_in(
            task,
            ShuffleInput {
                exchange: 1,
                partitions: vec![1],
                producers: vec!["p".into()],
                partition_count: 2,
                fingerprint: vec![1; 16],
                partial: false,
                filters: vec![],
                history: None,
            },
        );
        reader.not_run(&Arc::new(TaskContext::default())).unwrap();
        let arrived = tokio::time::timeout(std::time::Duration::from_secs(30), arrived.recv());
        assert_eq!(arrived.await.unwrap().unwrap(), part);
        // The rows of the other worker's partition pass by their keys, and no row of the
        // partition that nothing reads.
        let parts = filter.ready().unwrap();
        let hashes = [hash(7), hash(8), hash(7), hash(8)];
        let kept = contains_by_owner(parts, None, &[0, 0, 1, 1], &hashes);
        assert_eq!(kept.iter().collect::<Vec<_>>(), [true, false, false, false]);
    }

    #[tokio::test]
    async fn a_join_fills_the_filter_that_its_probe_side_is_read_through() {
        use datafusion::common::JoinType;
        use datafusion::physical_plan::fingerprint::{Fingerprint, fingerprint_plan, no_rule};
        use lakeserve_mesh::proto::ShuffleInput;

        use crate::shuffle::reading;
        use crate::test::hash_join;

        let task = Arc::new(TaskInputs {
            query_id: "q".into(),
            attempt: 0,
            inputs: HashMap::new(),
            addresses: HashMap::new(),
            peers: Arc::new(Peers::new(Secret::new(b"s"), Handle::current())),
            filter_builds: vec![],
            local_filters: Arc::new(RuntimeFilterRegistry::default()),
        });
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        // A join whose build side collects the keys of filter `built` of exchange 1, and whose
        // probe side reads the exchange through filter `read`, if any.
        let join = |built: u32, read: Option<u32>| {
            let build = RuntimeFilterBuild {
                exchange: 1,
                filter: built,
                max_keys: 100,
                ..Default::default()
            };
            let build_side = RuntimeFilterBuildExec {
                input: Arc::new(EmptyExec::new(batch(vec![]).schema())),
                builder: Arc::new(RuntimeFilterBuilder::new(
                    vec![Arc::new(Column::new("k", 0))],
                    1,
                    &[&build],
                    Arc::clone(&task),
                    &pool,
                    DistributedOptions::default().runtime_filter_max_size,
                )),
            };
            let probe_side = reading(ShuffleInput {
                exchange: 1,
                partitions: vec![0],
                producers: vec!["a".into()],
                partition_count: 1,
                fingerprint: vec![1; 16],
                partial: false,
                filters: read.map(|read| filter_id(1, read)).into_iter().collect(),
                history: None,
            });
            let join = hash_join(
                Arc::new(build_side),
                probe_side,
                JoinType::Inner,
                PartitionMode::Partitioned,
            );
            let join = join.build().unwrap();
            fingerprint_plan(&join, &Fingerprint::from_bytes([0; 16]), &no_rule)
        };
        // The rows that pass the filter are those of the exchange to the join that built it.
        let filtered = join(0, Some(0));
        assert!(filtered.fingerprint.is_ok(), "{filtered:?}");
        assert!(filtered.inputs[1].fingerprint.is_err());
        // Whatever the number of the filter among those of its query.
        assert_eq!(filtered.fingerprint, join(3, Some(3)).fingerprint);
        // A join that reads all the rows of the exchange is another, and one that reads them
        // through a filter that another join built has no rows of its own.
        let unfiltered = join(0, None);
        assert!(unfiltered.fingerprint.is_ok());
        assert_ne!(filtered.fingerprint, unfiltered.fingerprint);
        assert!(join(0, Some(1)).fingerprint.is_err());
    }

    #[tokio::test]
    async fn large_build_side_is_folded_to_distinct_keys() {
        // Four times the exact rows, of 1,000 keys.
        let rows = 4 * EXACT_HASHES as i64;
        let repeated: Vec<i64> = (0..rows).map(|row| row % 1_000).collect();
        let blooms = local_filter(repeated, 10_000).unwrap();
        assert!((0..1_000).all(|key| blooms[0].contains(hash(key))));
        assert_eq!(blooms[0], {
            let mut folded = Bloom::for_keys(1_000);
            (0..1_000).for_each(|key| folded.insert(hash(key)));
            folded
        });
        // As many distinct keys are too many, and abandoned while filling.
        assert!(local_filter((0..rows).collect(), 10_000).is_none());
    }

    #[tokio::test]
    async fn a_filter_that_may_hold_many_keys_is_sized_by_those_it_holds() {
        // Within the rows whose hashes are kept, and past them.
        for rows in [2 * EXACT_HASHES as i64, MOST_KEPT_HASHES as i64 + 1] {
            let repeated = (0..rows).map(|row| row % 1_000).collect();
            let blooms = local_filter(repeated, 5_000_000).unwrap();
            let mut sized = Bloom::for_keys(1_000);
            (0..1_000).for_each(|key| sized.insert(hash(key)));
            assert_eq!(blooms[0], sized, "{rows} rows");
        }
        let rows = 2 * EXACT_HASHES as i64;
        let blooms = local_filter((0..rows).collect(), 5_000_000).unwrap();
        assert!((0..rows).all(|key| blooms[0].contains(hash(key))));
        assert_eq!(blooms[0].bytes(), Bloom::for_keys(rows as usize).bytes());
        // Too many distinct keys among the rows kept are still too many.
        assert!(local_filter((0..rows).collect(), 100_000).is_none());
    }
}
