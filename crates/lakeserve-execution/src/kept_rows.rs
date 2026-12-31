//! The rows that plans return, kept for later queries: a query whose plan has the fingerprint of
//! an earlier query's plan takes the rows that it returned, and runs nothing, and a part of a
//! plan takes the rows that the same part of an earlier plan returned (see
//! [`ReuseRowsExec`](crate::reuse_rows::ReuseRowsExec)).
//!
//! The fingerprint of a plan covers the files that its scans read, so that a query of a table
//! that has changed since has another fingerprint and runs. The rows are kept in the order the
//! plan returned them in, which is an order that any plan with its fingerprint may return, and
//! in the partitions it returned them in.
//!
//! Rows are kept for the time they save: what they took to compute is the time that their plan
//! spent returning them, on the clock of the wall, without the time that their reader held each
//! batch before it asked for the next, and for a plan of several partitions the longest that
//! one of them took.

use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll};
use std::time::Duration;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, RecordBatch, new_empty_array};
use datafusion::arrow::compute::concat;
use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::common::utils::memory::RecordBatchMemoryCounter;
use datafusion::common::{Result, exec_err};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use datafusion::execution::{RecordBatchStream, SendableRecordBatchStream};
use datafusion::physical_expr::Partitioning;
use datafusion::physical_plan::fingerprint::{Fingerprint, Fingerprinter, NoFingerprint};
use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, MetricBuilder};
use datafusion::physical_plan::reuse::{PlanArtifacts, PlanReuse, RowsDigest};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties, displayable};
use datafusion::prelude::{SessionConfig, SessionContext};
use futures::{Stream, StreamExt};
use lakeserve_common_datafusion::fingerprint::fingerprint_in;
use lakeserve_common_datafusion::utils::plan::output_hash_keys;
use tokio::time::Instant;

use crate::optimizer::late_materialization::fetch_on_miss;
use crate::options::{LakeserveOptions, ReuseOptions};

/// What a batch takes beside its buffers for each of its columns, roughly: the array, the
/// headers of its buffers and its place in the batch. The count of buffers does not see them,
/// and they are most of what a batch of a few rows holds.
const COLUMN_BYTES: usize = 256;
/// A column is copied before it is kept if its buffers hold more than this many times the bytes
/// that its rows need. A buffer that grew as rows were added holds up to twice what they need,
/// and copying those would copy most of the batches that pass; one that holds more was
/// allocated for more rows than it has, as an aggregation allocates for a batch of 8192 rows
/// and returns ten, or is shared with the rows that the column was cut from.
const SPARE: usize = 2;
/// Nor is a column copied to save fewer bytes than this: a buffer is at least 64 bytes, which a
/// copy holds too.
const SPARE_BYTES: usize = 1024;

/// The rows that a plan returned, in the partitions and the batches it returned them in.
#[derive(Debug)]
pub struct KeptRows {
    schema: SchemaRef,
    partitions: Vec<Vec<RecordBatch>>,
    /// Whether they are the rows of a query, rather than of a part of a plan.
    of_query: bool,
}

impl KeptRows {
    /// The name users see of what kind of artifact they are.
    pub(crate) fn kind(&self) -> &'static str {
        match self.of_query {
            true => "result",
            false => "part",
        }
    }

    /// The number of rows.
    pub fn rows(&self) -> usize {
        let batches = self.partitions.iter().flatten();
        batches.map(RecordBatch::num_rows).sum()
    }

    /// The number of rows of `partition`.
    pub fn partition_rows(&self, partition: usize) -> usize {
        let batches = self.partitions.get(partition).into_iter().flatten();
        batches.map(RecordBatch::num_rows).sum()
    }

    /// The rows of all the partitions, in their batches.
    pub fn batches(&self) -> Vec<RecordBatch> {
        self.partitions.iter().flatten().cloned().collect()
    }

    /// The rows of `partition`, as the plan returned them. The stream holds all the rows until it
    /// is dropped: the artifacts that keep them count them as in use for as long as a query
    /// reads them, and take none of their memory for freed.
    pub fn stream(self: &Arc<Self>, partition: usize) -> SendableRecordBatchStream {
        let rows = Arc::clone(self);
        let batches = self.partitions.get(partition).map_or(0, Vec::len);
        let batches = (0..batches).map(move |batch| Ok(rows.partitions[partition][batch].clone()));
        Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.schema),
            futures::stream::iter(batches),
        ))
    }
}

/// The artifacts of a session that keep the rows of a plan, and the key they keep them by.
pub struct RowsReuse {
    artifacts: Arc<dyn PlanArtifacts>,
    key: Fingerprint,
    /// Whether the plan is that of a query, rather than a part of one.
    of_query: bool,
    /// Where the rows taken and kept are counted, if they are.
    metrics: Option<ExecutionPlanMetricsSet>,
    /// Whether the rows follow from the plan and its data, rather than being one of several
    /// results that are all valid, such as the first rows of rows that sort alike.
    exact: bool,
    verify: bool,
    /// The most bytes of rows to keep for one plan.
    max_bytes: usize,
    /// Where the rows are counted until the artifacts hold them.
    pool: Arc<dyn MemoryPool>,
    /// The rows that the artifacts hold, which a session that verifies compares with those
    /// computed again.
    expected: Option<Arc<KeptRows>>,
    /// The top node of the plan as plans are shown, for a session that verifies to say whose
    /// rows differ.
    plan: String,
}

impl RowsReuse {
    /// The artifacts that keep the rows of `plan`, the plan of a query, for the session of
    /// `config`: if the session reuses the rows of queries, and `plan` returns the same rows,
    /// or rows as valid, whenever it runs over the same data. The rows are counted in `pool`
    /// while the query returns them.
    pub fn of(
        config: &SessionConfig,
        pool: &Arc<dyn MemoryPool>,
        plan: &Arc<dyn ExecutionPlan>,
    ) -> Option<Self> {
        let options = &LakeserveOptions::of(config.options()).ok()?.reuse;
        if !options.enabled || !options.rows {
            return None;
        }
        // Before any fingerprint: a session whose server keeps no artifacts needs none.
        let artifacts = Arc::clone(&config.get_extension::<PlanReuse>()?.0);
        let fingerprint = fingerprint_in(plan, config);
        // The states of an aggregation are no rows that a query returns.
        if fingerprint.partial {
            return None;
        }
        let mut state = Fingerprinter::part();
        state.write_str("rows");
        state.write_fingerprint(&fingerprint.fingerprint.ok()?);
        state.write_schema(&plan.schema());
        // The rows of a plan of one partition reach the query in the orders that the plan
        // declares, which its fingerprint does not cover: the rows of a plan that declares
        // none are not those of one that sorts them. The partitions of any other plan reach
        // the query in no order.
        let ordered = plan.output_partitioning().partition_count() == 1;
        state.write_bool(ordered);
        if ordered {
            write_orders(&mut state, plan.as_ref()).ok()?;
        }
        // A single copy of the rows is all of a query's result: one of several valid results
        // stands in for another.
        let exact = !fingerprint.any_valid;
        let max_bytes = options.rows_max_size;
        Some(Self::keyed(
            artifacts,
            state.finish(),
            true,
            exact,
            options,
            max_bytes,
            pool,
            plan.as_ref(),
        ))
    }

    /// The artifacts that keep the rows of `plan`, a part of the plan of a query, for the
    /// session of `config`: if the session reuses the rows of parts of plans, and `plan`
    /// returns the same rows whenever it runs over the same data. The rows of a part are kept
    /// for plans that lay them out as it does: in as many partitions, by the same keys, in the
    /// same order. With `states`, the part may return the states of an aggregation that
    /// another node finishes: for a part that only such a node reads, to which the states of
    /// one run are as good as those of another. With `sole`, the part may return one of
    /// several valid results: for a part whose rows are the only copy of them in its query, in
    /// the process that runs all of the plan, and not one of the copies that the workers of a
    /// stage each compute.
    pub fn of_subplan(
        config: &SessionConfig,
        pool: &Arc<dyn MemoryPool>,
        plan: &Arc<dyn ExecutionPlan>,
        states: bool,
        sole: bool,
    ) -> Option<Self> {
        let options = &LakeserveOptions::of(config.options()).ok()?.reuse;
        if !options.enabled || !options.subplans {
            return None;
        }
        // Before any fingerprint: a session whose server keeps no artifacts needs none.
        let artifacts = Arc::clone(&config.get_extension::<PlanReuse>()?.0);
        let fingerprint = fingerprint_in(plan, config);
        if (fingerprint.any_valid && !sole) || (fingerprint.partial && !states) {
            return None;
        }
        // The states of two runs of an aggregation are not the same rows, and finish as the
        // same: a session that verifies has nothing of them to compare, and runs the part.
        if fingerprint.partial && options.verify {
            return None;
        }
        let mut state = Fingerprinter::part();
        state.write_str("subplan");
        state.write_fingerprint(&fingerprint.fingerprint.ok()?);
        state.write_schema(&plan.schema());
        write_layout(&mut state, plan.as_ref()).ok()?;
        let exact = !fingerprint.any_valid;
        let max_bytes = options.subplans_max_size;
        Some(Self::keyed(
            artifacts,
            state.finish(),
            false,
            exact,
            options,
            max_bytes,
            pool,
            plan.as_ref(),
        ))
    }

    fn keyed(
        artifacts: Arc<dyn PlanArtifacts>,
        key: Fingerprint,
        of_query: bool,
        exact: bool,
        options: &ReuseOptions,
        max_bytes: u64,
        pool: &Arc<dyn MemoryPool>,
        plan: &dyn ExecutionPlan,
    ) -> Self {
        Self {
            artifacts,
            key,
            of_query,
            metrics: None,
            exact,
            verify: options.verify,
            max_bytes: usize::try_from(max_bytes).unwrap_or(usize::MAX),
            pool: Arc::clone(pool),
            expected: None,
            plan: match options.verify {
                true => displayable(plan).one_line().to_string().trim().to_string(),
                false => String::new(),
            },
        }
    }

    /// The reuse of the rows of a part that returns the rows of its query, which are kept
    /// once, as those of the part: as many bytes of them as the session of `config` keeps of
    /// the rows of a query, if it keeps those and that is more than it keeps of a part.
    pub fn kept_as_result(mut self, config: &SessionConfig) -> Self {
        if let Ok(options) = LakeserveOptions::of(config.options())
            && options.reuse.rows
        {
            let of_query = usize::try_from(options.reuse.rows_max_size).unwrap_or(usize::MAX);
            self.max_bytes = self.max_bytes.max(of_query);
        }
        self
    }

    /// The reuse of the rows, counting in `metrics` the rows that it takes, as `rows_reused`,
    /// and those that it keeps, as `rows_kept` once the artifacts hold them: for EXPLAIN
    /// ANALYZE to show which it did.
    pub fn counted_in(mut self, metrics: &ExecutionPlanMetricsSet) -> Self {
        self.metrics = Some(metrics.clone());
        self
    }

    /// Whether a part of a plan that lays out its rows as `plan` does has a key: see
    /// [`of_subplan`](Self::of_subplan).
    pub(crate) fn lays_out(plan: &dyn ExecutionPlan) -> bool {
        write_layout(&mut Fingerprinter::part(), plan).is_ok()
    }

    /// The rows that an earlier query kept for the plan, which has `schema`, if any: unless the
    /// session verifies what it takes, in which case the query runs and
    /// [`keep`](Self::keep) compares its rows with them.
    pub fn take(&mut self, schema: &SchemaRef) -> Option<SendableRecordBatchStream> {
        Some(self.take_partitions(schema, 1)?.stream(0))
    }

    /// The rows that an earlier query kept for the plan, which returns rows of `schema` in
    /// `partitions` partitions, if any: unless the session verifies what it takes, as for
    /// [`take`](Self::take).
    pub fn take_partitions(
        &mut self,
        schema: &SchemaRef,
        partitions: usize,
    ) -> Option<Arc<KeptRows>> {
        // Rows that are only compared with those computed again save no time, and count as
        // no use of them.
        let kept = match self.verify {
            true => self.artifacts.peek(&self.key),
            false => self.artifacts.get(&self.key),
        };
        let rows = kept?.downcast::<KeptRows>().ok()?;
        // The key covers both.
        if rows.schema != *schema || rows.partitions.len() != partitions {
            return None;
        }
        if self.verify {
            self.expected = Some(rows);
            return None;
        }
        log::debug!("taking the {} rows kept as {}", rows.rows(), self.key);
        if let Some(metrics) = &self.metrics {
            for partition in 0..partitions {
                MetricBuilder::new(metrics)
                    .counter("rows_reused", partition)
                    .add(rows.partition_rows(partition));
            }
        }
        Some(rows)
    }

    /// `stream`, the rows of the plan, which are kept for later queries once it has returned
    /// them all, if they are few enough.
    pub fn keep(self, stream: SendableRecordBatchStream) -> SendableRecordBatchStream {
        self.keep_partitions(stream.schema(), 1).stream(0, stream)
    }

    /// What keeps the rows of the plan, which returns rows of `schema` in `partitions`
    /// partitions, once every partition has returned all of its rows.
    ///
    /// In a session that verifies, and for a plan whose rows the artifacts hold, it keeps
    /// nothing and compares the rows that the plan returns with those held, whatever their
    /// order and their batches, and the last partition to end fails if they differ. Of a plan
    /// that returns one of several valid results, only the number of rows is compared: every
    /// valid result has as many, and no two need have the same.
    pub fn keep_partitions(mut self, schema: SchemaRef, partitions: usize) -> Arc<Keeper> {
        let expected = self.expected.take();
        // What a session compares, it does not keep again, and rows that the artifacts would
        // not keep now, as while queries are short of the memory, are not held for them.
        let keeps = expected.is_none() && self.artifacts.room() > 0;
        let rows = |_| {
            Mutex::new(keeps.then(|| Buffered {
                batches: vec![],
                counter: RecordBatchMemoryCounter::new(),
                reservation: MemoryConsumer::new("KeptRows").register(&self.pool),
            }))
        };
        Arc::new(Keeper {
            partitions: (0..partitions).map(rows).collect(),
            bytes: AtomicUsize::new(size_of::<KeptRows>()),
            compares: expected.is_some(),
            state: Mutex::new(Keeping {
                whole: true,
                expected,
                digest: RowsDigest::default(),
                begun: vec![false; partitions],
                open: partitions,
                cost: Duration::ZERO,
            }),
            reuse: self,
            schema,
        })
    }
}

/// Writes to `state` how `plan` lays out its rows, which the nodes above it may count on, and
/// which its fingerprint does not cover: the partitions, the keys that tell the partition of a
/// row, and the orders of the rows of a partition. Rows hashed by a column that `plan` dropped are
/// laid out anyhow to the nodes above it.
pub(crate) fn write_layout(
    state: &mut Fingerprinter,
    plan: &dyn ExecutionPlan,
) -> Result<(), NoFingerprint> {
    match plan.output_partitioning() {
        Partitioning::RoundRobinBatch(partitions)
        | Partitioning::UnknownPartitioning(partitions) => {
            state.write_str("any");
            state.write_usize(*partitions);
        }
        Partitioning::Hash(_, partitions) => match output_hash_keys(plan) {
            Some(keys) => {
                state.write_str("hash");
                state.write_usize(*partitions);
                state.write_usize(keys.len());
                keys.iter().try_for_each(|key| state.write_expr(key))?;
            }
            None => {
                state.write_str("any");
                state.write_usize(*partitions);
            }
        },
        other => return Err(NoFingerprint::new(format!("rows laid out by {other}"))),
    }
    write_orders(state, plan)
}

/// Writes to `state` the orders that `plan` returns the rows of each of its partitions in.
fn write_orders(state: &mut Fingerprinter, plan: &dyn ExecutionPlan) -> Result<(), NoFingerprint> {
    let orderings = plan.equivalence_properties().oeq_class().clone();
    for ordering in orderings {
        state.write_bool(true);
        state.write_sort_exprs(ordering.iter())?;
    }
    state.write_bool(false);
    Ok(())
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The rows of a partition of a plan so far, counted in the memory of the server.
struct Buffered {
    batches: Vec<RecordBatch>,
    /// Counts once the buffers that batches share.
    counter: RecordBatchMemoryCounter,
    reservation: MemoryReservation,
}

struct Keeping {
    /// Whether the rows so far are all the rows of the plan so far: none failed, was left
    /// before the end, or was one too many to keep.
    whole: bool,
    /// The rows that the artifacts hold, for a session that verifies, until the rows of the
    /// plan cannot be compared with them.
    expected: Option<Arc<KeptRows>>,
    /// The digest of the rows of the partitions that have ended, for a session that verifies.
    digest: RowsDigest,
    /// The partitions whose rows a reader began to read, and the number of those whose rows
    /// no reader has read to their end.
    begun: Vec<bool>,
    open: usize,
    /// The longest that a partition that has ended took to return its rows.
    cost: Duration,
}

/// The rows of `plan`, the plan of a query of the session of `ctx` or of one of its scalar
/// subqueries: those that an earlier query returned for the same plan over the same data, if
/// the session reuses the rows of queries and they were kept, and then nothing runs, here or on
/// any worker. Otherwise the rows that `run` returns for the plan, which such a session keeps
/// for later queries once they are all returned.
///
/// `run` is told whether the session keeps the rows, and if it does, returns with them whether
/// a part of the plan as it placed it keeps them as those of the query (see
/// [`keep_as_result`](crate::reuse_rows::keep_as_result)): they are then held once, by the
/// part.
///
/// The rows taken, and those kept once the artifacts hold them, are counted in `metrics` if
/// given, as [`RowsReuse::counted_in`] counts them.
pub async fn reusing_rows<Run, Running>(
    ctx: &SessionContext,
    plan: Arc<dyn ExecutionPlan>,
    run: Run,
    metrics: Option<&ExecutionPlanMetricsSet>,
) -> Result<SendableRecordBatchStream>
where
    Run: FnOnce(Arc<dyn ExecutionPlan>, bool) -> Running,
    Running: Future<Output = Result<(SendableRecordBatchStream, bool)>>,
{
    let mut reuse = {
        let state = ctx.state_ref();
        let state = state.read();
        let reuse = RowsReuse::of(state.config(), &state.runtime_env().memory_pool, &plan);
        reuse.map(|reuse| match metrics {
            Some(metrics) => reuse.counted_in(metrics),
            None => reuse,
        })
    };
    if let Some(reuse) = &mut reuse
        && let Some(rows) = reuse.take(&plan.schema())
    {
        return Ok(rows);
    }
    // A late fetch introduced after the lookup has no key for its intermediate
    // row ids. Keep the result here under the original key, never delegate it to a
    // part of the rewritten plan.
    let mut keeps = reuse.is_some();
    let plan = if keeps {
        let state = ctx.state_ref();
        let fetched = fetch_on_miss(Arc::clone(&plan), state.read().config().options())?;
        keeps = Arc::ptr_eq(&plan, &fetched);
        fetched
    } else {
        plan
    };
    let (rows, kept) = run(plan, keeps).await?;
    Ok(match reuse {
        Some(reuse) if !kept => reuse.keep(rows),
        _ => rows,
    })
}

/// Keeps the rows of the partitions of a plan as they pass, and gives them to the artifacts
/// once every partition has ended: rows that fail, or that their reader leaves before the end,
/// are not all the rows of the plan.
pub struct Keeper {
    reuse: RowsReuse,
    schema: SchemaRef,
    /// The rows of each partition so far, unless they are not to be kept. Each partition has
    /// its own, with its own count of memory, so that the partitions of a plan, which run
    /// side by side, do not wait for one another to copy, count and reserve.
    partitions: Vec<Mutex<Option<Buffered>>>,
    /// The bytes of the rows of all the partitions so far, as the artifacts will count them.
    bytes: AtomicUsize,
    /// Whether the rows are compared with those that the artifacts hold.
    compares: bool,
    state: Mutex<Keeping>,
}

impl Keeper {
    /// `input`, the rows of `partition` of the plan, kept as they pass.
    pub fn stream(
        self: &Arc<Self>,
        partition: usize,
        input: SendableRecordBatchStream,
    ) -> SendableRecordBatchStream {
        let begun = {
            let mut state = lock(&self.state);
            let begun = state.begun.get_mut(partition);
            begun.is_some_and(|begun| !std::mem::replace(begun, true))
        };
        // Rows that are read twice are not the rows of the plan once.
        if !begun {
            self.abandon();
        }
        Box::pin(KeepingStream {
            input,
            keeper: Arc::clone(self),
            partition,
            done: false,
            digest: self.compares.then(RowsDigest::default),
            since: None,
            produced: Duration::ZERO,
        })
    }

    /// Gives up the rows of every partition, with the memory counted for them: they are not
    /// all the rows of the plan.
    fn abandon(&self) {
        {
            let mut state = lock(&self.state);
            state.whole = false;
            state.expected = None;
        }
        for rows in &self.partitions {
            let given_up = lock(rows).take();
            drop(given_up);
        }
    }

    fn pass(&self, partition: usize, batch: &RecordBatch) {
        let Some(rows) = self.partitions.get(partition) else {
            return;
        };
        let mut rows = lock(rows);
        let Some(buffered) = rows.as_mut() else {
            return;
        };
        let batch = compact(batch);
        let bytes = buffered.counter.count_batch(&batch)
            + size_of::<RecordBatch>()
            + batch.num_columns() * COLUMN_BYTES;
        let held = self.bytes.fetch_add(bytes, Ordering::Relaxed) + bytes;
        // No more than the session keeps of one plan, nor than the artifacts would keep of
        // one now, which is less while queries are short of memory.
        let most = self.reuse.max_bytes.min(self.reuse.artifacts.room());
        if held <= most && buffered.reservation.try_grow(bytes).is_ok() {
            buffered.batches.push(batch);
            return;
        }
        drop(rows);
        self.abandon();
    }

    /// Adds the rows of `batch` to `digest`, as far as rows are compared: of one of several
    /// valid results, their number.
    fn digest(&self, digest: &mut RowsDigest, batch: &RecordBatch) -> Result<()> {
        let added = match self.reuse.exact {
            true => digest.add(batch),
            false => digest.add(&batch.project(&[])?),
        };
        added.map_err(|e| {
            e.context(format!(
                "The rows kept for reuse of {} cannot be compared with those computed again",
                self.reuse.plan
            ))
        })
    }

    /// At the end of the rows of a partition, which took `produced` to return them and has the
    /// `digest` of them: once every partition has ended, keeps the rows, or compares them with
    /// those kept.
    fn end(&self, produced: Duration, digest: Option<RowsDigest>) -> Result<()> {
        let (expected, computed, rows, cost) = {
            let mut state = lock(&self.state);
            if let Some(digest) = &digest {
                state.digest.merge(digest);
            }
            state.cost = state.cost.max(produced);
            state.open = state.open.saturating_sub(1);
            if state.open > 0 {
                return Ok(());
            }
            let rows = match state.whole {
                true => self
                    .partitions
                    .iter()
                    .map(|rows| lock(rows).take())
                    .collect(),
                false => None,
            };
            (state.expected.take(), state.digest, rows, state.cost)
        };
        if let Some(expected) = expected {
            self.compare(&expected, computed)?;
        }
        let rows: Option<Vec<Buffered>> = rows;
        if let Some(rows) = rows {
            // Counted in the memory of the server until the artifacts hold them.
            let (partitions, _reserved): (Vec<_>, Vec<_>) = rows
                .into_iter()
                .map(|rows| (rows.batches, rows.reservation))
                .unzip();
            let rows = KeptRows {
                schema: Arc::clone(&self.schema),
                partitions,
                of_query: self.reuse.of_query,
            };
            let count = rows.rows();
            // The artifacts count the rows from here on, within their own bounds.
            let kept = self.reuse.artifacts.insert(
                self.reuse.key,
                Arc::new(rows),
                self.bytes.load(Ordering::Relaxed),
                cost,
            );
            if kept && let Some(metrics) = &self.reuse.metrics {
                MetricBuilder::new(metrics)
                    .counter("rows_kept", 0)
                    .add(count);
            }
        }
        Ok(())
    }

    /// Fails unless `expected`, the rows that the artifacts hold, are those `computed` again.
    fn compare(&self, expected: &KeptRows, computed: RowsDigest) -> Result<()> {
        let mut kept = RowsDigest::default();
        for batch in expected.partitions.iter().flatten() {
            self.digest(&mut kept, batch)?;
        }
        let difference = if kept.rows() != computed.rows() {
            format!("{} rows kept and {} computed", kept.rows(), computed.rows())
        } else if kept != computed {
            format!("{} rows of other values", kept.rows())
        } else {
            return Ok(());
        };
        exec_err!(
            "The rows kept for reuse of {} differ from those computed again: {difference}. This \
             is a defect of reuse: report it, and set lakeserve.reuse.enabled = false to run \
             without it.",
            self.reuse.plan
        )
    }
}

/// The rows of a partition of a plan, kept as they pass.
struct KeepingStream {
    input: SendableRecordBatchStream,
    keeper: Arc<Keeper>,
    partition: usize,
    done: bool,
    /// The digest of the rows so far, for a session that verifies.
    digest: Option<RowsDigest>,
    /// When the reader asked for the rows that the input is computing, until it returns them.
    since: Option<Instant>,
    /// The time that the input took to return its rows so far, without the time that the
    /// reader held each batch before it asked for the next.
    produced: Duration,
}

impl Stream for KeepingStream {
    type Item = Result<RecordBatch>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        if this.done {
            return Poll::Ready(None);
        }
        let since = *this.since.get_or_insert_with(Instant::now);
        let poll = this.input.poll_next_unpin(cx);
        if poll.is_ready() {
            this.produced += since.elapsed();
            this.since = None;
        }
        let kept = match &poll {
            Poll::Ready(Some(Ok(batch))) => {
                let digest = this.digest.as_mut();
                let compared = digest.map_or(Ok(()), |digest| this.keeper.digest(digest, batch));
                compared.map(|()| this.keeper.pass(this.partition, batch))
            }
            Poll::Ready(Some(Err(_))) => {
                this.keeper.abandon();
                Ok(())
            }
            Poll::Ready(None) => {
                this.done = true;
                this.keeper.end(this.produced, this.digest.take())
            }
            Poll::Pending => Ok(()),
        };
        match kept {
            Ok(()) => poll,
            Err(e) => {
                this.done = true;
                this.keeper.abandon();
                Poll::Ready(Some(Err(e)))
            }
        }
    }
}

impl Drop for KeepingStream {
    fn drop(&mut self) {
        if !self.done {
            self.keeper.abandon();
        }
    }
}

impl RecordBatchStream for KeepingStream {
    fn schema(&self) -> SchemaRef {
        self.input.schema()
    }
}

/// `batch` without the bytes that its columns hold and its rows do not need: a few rows cut
/// from many, or returned in arrays allocated for many, keep all of those bytes otherwise.
fn compact(batch: &RecordBatch) -> RecordBatch {
    let columns = batch.columns().iter().map(compact_column).collect();
    RecordBatch::try_new(batch.schema(), columns).unwrap_or_else(|_| batch.clone())
}

fn compact_column(column: &ArrayRef) -> ArrayRef {
    match column.data_type() {
        // The bytes that views hold and do not show.
        DataType::Utf8View => return Arc::new(column.as_string_view().gc()),
        DataType::BinaryView => return Arc::new(column.as_binary_view().gc()),
        _ => {}
    }
    let held = column.get_buffer_memory_size();
    let Ok(needed) = column.to_data().get_slice_memory_size() else {
        return Arc::clone(column);
    };
    if held <= SPARE * needed || held - needed <= SPARE_BYTES {
        return Arc::clone(column);
    }
    // Joined with no rows, the rows are copied to buffers of their size.
    let none = new_empty_array(column.data_type());
    concat(&[column.as_ref(), none.as_ref()]).unwrap_or_else(|_| Arc::clone(column))
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::arrow::array::{Int64Array, Int64Builder, StringViewArray};
    use datafusion::arrow::datatypes::{Field, Int64Type, Schema};
    use datafusion::common::exec_err;
    use datafusion::execution::memory_pool::GreedyMemoryPool;
    use datafusion::physical_plan::common::collect;

    use super::*;
    use crate::reuse::ArtifactCache;

    fn batch(values: Vec<i64>) -> RecordBatch {
        let schema = Schema::new(vec![Field::new("v", DataType::Int64, false)]);
        RecordBatch::try_new(Arc::new(schema), vec![Arc::new(Int64Array::from(values))]).unwrap()
    }

    fn stream(batches: Vec<Result<RecordBatch>>) -> SendableRecordBatchStream {
        let schema = batch(vec![]).schema();
        Box::pin(RecordBatchStreamAdapter::new(
            schema,
            futures::stream::iter(batches),
        ))
    }

    fn rows(batches: &[Vec<i64>]) -> SendableRecordBatchStream {
        stream(
            batches
                .iter()
                .map(|values| Ok(batch(values.clone())))
                .collect(),
        )
    }

    fn secs(secs: u64) -> Duration {
        Duration::from_secs(secs)
    }

    /// The rows of `batches`, each returned so many seconds after it is asked for, and then the
    /// end of them after `end` seconds.
    fn slow(batches: &[(u64, Vec<i64>)], end: u64) -> SendableRecordBatchStream {
        let batches = batches
            .iter()
            .map(|(wait, values)| (*wait, Some(Ok(batch(values.clone())))));
        let steps: Vec<_> = batches.chain([(end, None)]).collect();
        let rows = futures::stream::iter(steps)
            .then(|(wait, step)| async move {
                tokio::time::sleep(secs(wait)).await;
                step
            })
            .filter_map(|step| async move { step });
        Box::pin(RecordBatchStreamAdapter::new(batch(vec![]).schema(), rows))
    }

    struct Server {
        cache: Arc<ArtifactCache>,
        pool: Arc<dyn MemoryPool>,
    }

    impl Server {
        fn new() -> Self {
            Self {
                cache: ArtifactCache::new(64 << 20).unwrap(),
                pool: Arc::new(GreedyMemoryPool::new(1 << 20)),
            }
        }

        /// The reuse of the rows of a plan with the fingerprint `key`.
        fn reuse(&self, key: u8) -> RowsReuse {
            RowsReuse {
                artifacts: Arc::clone(&self.cache) as Arc<dyn PlanArtifacts>,
                key: Fingerprint::from_bytes([key; 16]),
                of_query: true,
                metrics: None,
                exact: true,
                verify: false,
                max_bytes: 1 << 20,
                pool: Arc::clone(&self.pool),
                expected: None,
                plan: "the plan".to_string(),
            }
        }

        /// The values that a query of the plan `key` takes, if it takes any.
        async fn taken(&self, key: u8) -> Option<Vec<Vec<i64>>> {
            let taken = self.reuse(key).take(&batch(vec![]).schema())?;
            Some(values(collect(taken).await.unwrap()))
        }

        /// The time that the rows that the cache stored took, by its count.
        fn cost(&self) -> Duration {
            Duration::from_nanos(self.cache.stats().stored_nanos)
        }
    }

    fn values(batches: Vec<RecordBatch>) -> Vec<Vec<i64>> {
        let values = |batch: &RecordBatch| {
            let values = batch.column(0).as_primitive::<Int64Type>();
            values.values().to_vec()
        };
        batches.iter().map(values).collect()
    }

    #[tokio::test]
    async fn a_query_takes_the_rows_that_an_earlier_one_returned_in_their_order() {
        let server = Server::new();
        assert_eq!(server.taken(1).await, None);
        let returned = vec![vec![3, 1], vec![], vec![2]];
        let kept = server.reuse(1).keep(rows(&returned));
        assert_eq!(values(collect(kept).await.unwrap()), returned);
        assert_eq!(server.cache.stats().stored, 1);
        // The rows are the cache's to count, and no longer the server's pool's.
        assert_eq!(server.pool.reserved(), 0);
        assert!(server.cache.held() > 3 * size_of::<i64>());
        assert_eq!(server.taken(1).await, Some(returned.clone()));
        assert_eq!(server.taken(1).await, Some(returned));
        // The rows of another plan are not those of this one.
        assert_eq!(server.taken(2).await, None);
        // A plan of another schema with the same key takes nothing.
        let other = Schema::new(vec![Field::new("w", DataType::Int64, false)]);
        assert!(server.reuse(1).take(&Arc::new(other)).is_none());
        // A query that returns no rows keeps that.
        let kept = server.reuse(3).keep(rows(&[]));
        assert!(collect(kept).await.unwrap().is_empty());
        assert_eq!(server.taken(3).await, Some(vec![]));
    }

    #[tokio::test]
    async fn a_query_counts_the_rows_that_it_takes_and_those_that_the_cache_keeps() {
        let server = Server::new();
        let returned = [vec![3, 1], vec![2]];
        let count = |metrics: &ExecutionPlanMetricsSet, name: &str| {
            let metrics = metrics.clone_inner();
            metrics.sum_by_name(name).map(|count| count.as_usize())
        };
        let keeping = ExecutionPlanMetricsSet::new();
        let kept = server.reuse(1).counted_in(&keeping).keep(rows(&returned));
        // Counted once the cache holds them, at the end of the rows.
        let mut kept = kept;
        kept.next().await.unwrap().unwrap();
        assert_eq!(count(&keeping, "rows_kept"), None);
        collect(kept).await.unwrap();
        assert_eq!(count(&keeping, "rows_kept"), Some(3));
        assert_eq!(count(&keeping, "rows_reused"), None);
        let kinds: Vec<_> = server
            .cache
            .entries()
            .iter()
            .map(|entry| entry.kind)
            .collect();
        assert_eq!(kinds, ["result"]);
        let taking = ExecutionPlanMetricsSet::new();
        let mut reuse = server.reuse(1).counted_in(&taking);
        let taken = reuse.take(&batch(vec![]).schema()).unwrap();
        assert_eq!(values(collect(taken).await.unwrap()), returned);
        assert_eq!(count(&taking, "rows_reused"), Some(3));
        assert_eq!(count(&taking, "rows_kept"), None);
        // Rows of a plan whose rows the cache holds already are not kept again, nor are rows
        // that their reader leaves before the end.
        let again = ExecutionPlanMetricsSet::new();
        let kept_again = server.reuse(1).counted_in(&again).keep(rows(&returned));
        collect(kept_again).await.unwrap();
        let left = ExecutionPlanMetricsSet::new();
        let mut leaving = server.reuse(2).counted_in(&left).keep(rows(&returned));
        leaving.next().await.unwrap().unwrap();
        drop(leaving);
        assert_eq!(
            (count(&again, "rows_kept"), count(&left, "rows_kept")),
            (None, None)
        );
        assert_eq!(server.cache.stats().stored, 1);
    }

    #[tokio::test]
    async fn rows_that_fail_or_are_left_before_their_end_are_not_kept() {
        let server = Server::new();
        let failing = stream(vec![Ok(batch(vec![1])), exec_err!("no more")]);
        assert!(collect(server.reuse(1).keep(failing)).await.is_err());
        assert_eq!(server.taken(1).await, None);
        // A reader that leaves after the first of two batches.
        let mut left = server.reuse(1).keep(rows(&[vec![1], vec![2]]));
        assert!(left.next().await.is_some());
        assert!(server.pool.reserved() > 0);
        drop(left);
        assert_eq!(server.taken(1).await, None);
        // One that reads the last batch and not the end of the rows.
        let mut left = server.reuse(1).keep(rows(&[vec![1]]));
        assert!(left.next().await.is_some());
        drop(left);
        assert_eq!(server.taken(1).await, None);
        assert_eq!(
            (server.cache.stats().stored, server.pool.reserved()),
            (0, 0)
        );
    }

    #[tokio::test]
    async fn the_rows_of_a_plan_are_kept_only_if_all_its_partitions_end() {
        let server = Server::new();
        let schema = batch(vec![]).schema();
        // Two partitions end, and the third fails: what the two returned is given up at once.
        let keeper = server.reuse(1).keep_partitions(Arc::clone(&schema), 3);
        for partition in 0..2 {
            let kept = keeper.stream(partition, rows(&[vec![1, 2]]));
            assert_eq!(collect(kept).await.unwrap().len(), 1);
        }
        assert!(server.pool.reserved() > 0);
        let failing = stream(vec![Ok(batch(vec![3])), exec_err!("no more")]);
        let mut failing = keeper.stream(2, failing);
        assert!(failing.next().await.unwrap().is_ok());
        assert!(failing.next().await.unwrap().is_err());
        assert_eq!(server.pool.reserved(), 0);
        drop((failing, keeper));
        // Two end, and no reader ever begins the third.
        let keeper = server.reuse(1).keep_partitions(Arc::clone(&schema), 3);
        for partition in 0..2 {
            collect(keeper.stream(partition, rows(&[vec![1, 2]])))
                .await
                .unwrap();
        }
        assert!(server.pool.reserved() > 0);
        drop(keeper);
        assert_eq!(
            (server.cache.stats().stored, server.pool.reserved()),
            (0, 0)
        );
        // All three end, in any order: their rows are kept in their partitions.
        let keeper = server.reuse(1).keep_partitions(Arc::clone(&schema), 3);
        for partition in [2, 0, 1] {
            let values = vec![partition as i64; partition];
            collect(keeper.stream(partition, rows(&[values])))
                .await
                .unwrap();
        }
        assert_eq!(server.pool.reserved(), 0);
        let kept = server.reuse(1).take_partitions(&schema, 3).unwrap();
        let partitions = [0, 1, 2].map(|partition| kept.partition_rows(partition));
        assert_eq!((kept.rows(), partitions), (3, [0, 1, 2]));
        // A plan of as many rows in other partitions takes none of them.
        assert!(server.reuse(1).take_partitions(&schema, 2).is_none());
    }

    #[tokio::test]
    async fn rows_beyond_the_bound_or_the_memory_of_the_server_are_returned_and_not_kept() {
        let server = Server::new();
        let returned = vec![vec![1; 100], vec![2; 100]];
        // More bytes than a query may keep.
        let mut reuse = server.reuse(1);
        reuse.max_bytes = 150 * size_of::<i64>();
        let mut kept = reuse.keep(rows(&returned));
        assert!(kept.next().await.is_some());
        assert!(server.pool.reserved() > 0);
        assert!(kept.next().await.is_some());
        // What was kept so far is given up at once.
        assert_eq!(server.pool.reserved(), 0);
        assert!(kept.next().await.is_none());
        assert_eq!(server.taken(1).await, None);
        // A server without the memory for them.
        let server = Server {
            pool: Arc::new(GreedyMemoryPool::new(150 * size_of::<i64>())),
            ..server
        };
        let kept = server.reuse(1).keep(rows(&returned));
        assert_eq!(values(collect(kept).await.unwrap()), returned);
        assert_eq!(server.taken(1).await, None);
        assert_eq!(
            (server.cache.stats().stored, server.pool.reserved()),
            (0, 0)
        );
        // Within both, they are kept.
        let kept = server.reuse(1).keep(rows(&returned[..1]));
        assert_eq!(collect(kept).await.unwrap().len(), 1);
        assert_eq!(server.taken(1).await, Some(returned[..1].to_vec()));
        // The bound is that of all the partitions together, and the rows of one that is over
        // it give up those of the others at once.
        let server = Server::new();
        let mut reuse = server.reuse(2);
        reuse.max_bytes = 350 * size_of::<i64>();
        let keeper = reuse.keep_partitions(batch(vec![]).schema(), 2);
        let mut first = keeper.stream(0, rows(&returned));
        let mut second = keeper.stream(1, rows(&returned));
        assert!(first.next().await.is_some());
        assert!(second.next().await.is_some());
        assert!(server.pool.reserved() > 0);
        assert!(first.next().await.is_some());
        assert_eq!(server.pool.reserved(), 0);
        collect(first).await.unwrap();
        collect(second).await.unwrap();
        assert_eq!(server.cache.stats().stored, 0);
    }

    #[tokio::test]
    async fn rows_that_the_cache_would_not_keep_now_are_not_held_for_it() {
        // A cache that keeps artifacts of at most 2 KiB, less what an entry takes.
        let server = Server {
            cache: ArtifactCache::new(8 << 10).unwrap(),
            ..Server::new()
        };
        let returned = vec![vec![1; 100], vec![2; 100]];
        // Rows within what the session keeps, and more than the cache does: given up as soon
        // as they are, and never offered to it.
        let mut kept = server.reuse(1).keep(rows(&returned));
        assert!(kept.next().await.is_some());
        assert!(server.pool.reserved() > 0);
        assert!(kept.next().await.is_some());
        assert_eq!(server.pool.reserved(), 0);
        assert!(kept.next().await.is_none());
        // The memory governor takes the memory of the cache for queries while rows pass.
        let mut kept = server.reuse(1).keep(rows(&[vec![1], vec![2]]));
        assert!(kept.next().await.is_some());
        assert!(server.pool.reserved() > 0);
        server.cache.resize(0);
        assert!(kept.next().await.is_some());
        assert_eq!(server.pool.reserved(), 0);
        assert!(kept.next().await.is_none());
        // While it has none, no row is held at all.
        let mut kept = server.reuse(1).keep(rows(&[vec![1], vec![2]]));
        assert!(kept.next().await.is_some());
        assert_eq!(server.pool.reserved(), 0);
        assert_eq!(collect(kept).await.unwrap().len(), 1);
        let stats = server.cache.stats();
        assert_eq!(
            (stats.stored, stats.declined_size, stats.declined_room),
            (0, 0, 0)
        );
        // With its memory back, rows that it keeps are held and kept.
        server.cache.resize(usize::MAX);
        collect(server.reuse(1).keep(rows(&[vec![1], vec![2]])))
            .await
            .unwrap();
        assert_eq!(server.cache.stats().stored, 1);
    }

    #[tokio::test]
    async fn rows_that_a_query_reads_are_held_until_it_has_read_them() {
        let server = Server::new();
        let returned = vec![vec![1, 2], vec![3]];
        collect(server.reuse(1).keep(rows(&returned)))
            .await
            .unwrap();
        let held = server.cache.held();
        // A query takes the rows: evicting them would free nothing while it reads them, and
        // the cache gives nothing back for them.
        let mut taken = server.reuse(1).take(&batch(vec![]).schema()).unwrap();
        assert_eq!(server.cache.resize(0), 0);
        assert!(taken.next().await.is_some());
        assert_eq!((server.cache.resize(0), server.cache.held()), (0, held));
        // Once the query has read them, it does.
        assert_eq!(values(collect(taken).await.unwrap()), returned[1..]);
        assert_eq!((server.cache.resize(0), server.cache.held()), (held, 0));
    }

    #[tokio::test]
    async fn a_session_that_verifies_runs_its_query_and_fails_if_the_rows_differ() {
        let server = Server::new();
        let returned = vec![vec![1, 2], vec![3]];
        collect(server.reuse(1).keep(rows(&returned)))
            .await
            .unwrap();
        let stored = server.cache.stats();
        let verifying = |exact: bool| {
            let mut reuse = server.reuse(1);
            (reuse.verify, reuse.exact) = (true, exact);
            // The query runs: it takes no rows.
            assert!(reuse.take(&batch(vec![]).schema()).is_none());
            assert!(reuse.expected.is_some());
            reuse
        };
        // The same rows in other batches and another order.
        let again = verifying(true).keep(rows(&[vec![3, 1], vec![2]]));
        assert_eq!(values(collect(again).await.unwrap()), [vec![3, 1], vec![2]]);
        // Other rows, and the same rows with one of them twice: the error says of which plan,
        // what differs, and what to do about it.
        let differences = [
            (vec![1, 2, 4], "3 rows of other values"),
            (vec![1, 2, 3, 3], "3 rows kept and 4 computed"),
            (vec![1, 2], "3 rows kept and 2 computed"),
        ];
        for (other, difference) in differences {
            let mut differing = verifying(true).keep(rows(&[other]));
            assert!(differing.next().await.unwrap().is_ok());
            let error = differing.next().await.unwrap().unwrap_err().to_string();
            let expected = format!(
                "The rows kept for reuse of the plan differ from those computed again: \
                 {difference}. This is a defect of reuse: report it, and set \
                 lakeserve.reuse.enabled = false to run without it."
            );
            assert!(error.contains(&expected), "{error}");
            assert!(differing.next().await.is_none());
        }
        // One of several valid results is as many rows as any other.
        let valid = verifying(false).keep(rows(&[vec![7, 8, 9]]));
        assert_eq!(collect(valid).await.unwrap().len(), 1);
        assert!(
            collect(verifying(false).keep(rows(&[vec![7, 8]])))
                .await
                .is_err()
        );
        // Nothing is kept again, and what was kept stays, counted as used by no query.
        assert_eq!(server.cache.stats(), stored);
        assert_eq!(server.taken(1).await, Some(returned));
        assert_eq!(server.cache.stats().hits, 1);
    }

    #[tokio::test]
    async fn a_few_rows_cut_from_many_are_kept_without_the_bytes_of_the_others() {
        let server = Server::new();
        let long = |row: i32| format!("a string of more bytes than a view holds: {row:06}");
        let strings = StringViewArray::from_iter_values((0..10_000).map(long));
        let numbers = Int64Array::from_iter_values(0..10_000);
        let schema = Schema::new(vec![
            Field::new("s", DataType::Utf8View, false),
            Field::new("n", DataType::Int64, false),
        ]);
        let schema = Arc::new(schema);
        let columns: Vec<ArrayRef> = vec![Arc::new(strings), Arc::new(numbers)];
        let many = RecordBatch::try_new(Arc::clone(&schema), columns).unwrap();
        assert!(many.get_array_memory_size() > 480_000);
        let few = many.slice(5_000, 2);
        let returned = Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&schema),
            futures::stream::iter([Ok(few.clone())]),
        ));
        collect(server.reuse(1).keep(returned)).await.unwrap();
        assert_eq!(server.cache.stats().stored, 1);
        assert!(server.cache.held() < 4_000, "{}", server.cache.held());
        let taken = server.reuse(1).take(&schema).unwrap();
        assert_eq!(collect(taken).await.unwrap(), [few]);
    }

    #[tokio::test]
    async fn a_few_rows_in_arrays_allocated_for_many_are_kept_in_the_bytes_of_their_rows() {
        let server = Server::new();
        // Ten rows, as an aggregation returns its groups: in an array with room for a batch.
        let mut numbers = Int64Builder::with_capacity(8192);
        numbers.append_slice(&[7; 10]);
        let returned =
            RecordBatch::try_new(batch(vec![]).schema(), vec![Arc::new(numbers.finish())]);
        let returned = returned.unwrap();
        assert!(returned.get_array_memory_size() > 8192 * size_of::<i64>());
        let kept = server.reuse(1).keep(stream(vec![Ok(returned)]));
        assert_eq!(values(collect(kept).await.unwrap()), [vec![7; 10]]);
        let held = server.cache.held();
        assert!(held < 16 << 10, "{held}");
        assert_eq!(server.taken(1).await, Some(vec![vec![7; 10]]));
        // Rows that fill their arrays are kept as they are, in the buffers that the query
        // returns.
        let full = batch((0..8192).collect());
        let kept = server.reuse(2).keep(stream(vec![Ok(full.clone())]));
        collect(kept).await.unwrap();
        let taken = server.reuse(2).take(&full.schema()).unwrap();
        let taken = collect(taken).await.unwrap();
        assert_eq!(
            taken[0].column(0).to_data().buffers()[0].as_ptr(),
            full.column(0).to_data().buffers()[0].as_ptr()
        );
    }

    #[tokio::test]
    async fn many_batches_of_a_few_rows_count_what_each_takes_beside_its_rows() {
        let server = Server::new();
        // A hundred batches of one row of eight columns.
        let fields = (0..8).map(|n| Field::new(format!("c{n}"), DataType::Int64, false));
        let schema = Arc::new(Schema::new(fields.collect::<Vec<_>>()));
        let one = || {
            let columns = (0..8).map(|n| Arc::new(Int64Array::from(vec![n])) as ArrayRef);
            RecordBatch::try_new(Arc::clone(&schema), columns.collect()).unwrap()
        };
        let batches: Vec<_> = (0..100).map(|_| Ok(one())).collect();
        let returned = Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&schema),
            futures::stream::iter(batches),
        ));
        collect(server.reuse(1).keep(returned)).await.unwrap();
        assert_eq!(server.cache.stats().stored, 1);
        // Their 6400 bytes of numbers are the least of what they hold.
        let held = server.cache.held();
        assert!(held > 100 * 8 * COLUMN_BYTES, "{held}");
    }

    #[tokio::test(start_paused = true)]
    async fn rows_cost_the_time_that_they_took_and_not_the_time_that_their_reader_held_them() {
        let server = Server::new();
        // Two batches that take two and three seconds, and a second more to the end.
        let returned = slow(&[(2, vec![1]), (3, vec![2])], 1);
        let mut kept = server.reuse(1).keep(returned);
        // A reader that takes ten seconds before it asks, and over each batch: as a client
        // that pages through a result.
        tokio::time::sleep(secs(10)).await;
        while kept.next().await.is_some() {
            tokio::time::sleep(secs(10)).await;
        }
        let cost = server.cost();
        assert!((secs(6)..secs(7)).contains(&cost), "{cost:?}");
        // A query that takes them saves that time.
        assert!(server.taken(1).await.is_some());
        assert_eq!(
            server.cache.stats().saved_nanos,
            server.cache.stats().stored_nanos
        );
    }

    #[tokio::test(start_paused = true)]
    async fn the_rows_of_several_partitions_cost_the_time_of_the_slowest() {
        let server = Server::new();
        let keeper = server.reuse(1).keep_partitions(batch(vec![]).schema(), 3);
        // Partitions that take one, five and two seconds, read one after the other: each waits
        // for its reader, which is no time that its rows took.
        let partitions = [1, 5, 2].map(|end| slow(&[(0, vec![1])], end));
        let partitions: Vec<_> = partitions
            .into_iter()
            .enumerate()
            .map(|(partition, rows)| keeper.stream(partition, rows))
            .collect();
        for partition in partitions {
            collect(partition).await.unwrap();
        }
        let cost = server.cost();
        assert!((secs(5)..secs(6)).contains(&cost), "{cost:?}");
    }
}
