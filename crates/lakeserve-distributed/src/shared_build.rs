//! Build sides that join pruning evaluated first, sent to each worker of their query once.
//!
//! A build whose rows are too large to ride in every task's plan is registered here when the pass
//! puts its rows in the plan ([`share_build`]). When a stage is encoded, its scan of the rows
//! becomes a [`SharedBuildExec`] that names the build ([`with_shared_references`]), and the stage's
//! tasks list the builds they read. A task's request carries a build's rows to its worker only if
//! no earlier request of the query sent them there; the worker keeps them in its
//! [`SharedBuildStore`], counted against the query's memory, until the query ends there, and binds
//! each reference to them before the stage runs ([`bind_shared_builds`]).

use std::collections::HashMap;
use std::fmt;
use std::io::Cursor;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::Duration;

use bytes::Bytes;
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::Schema;
use datafusion::arrow::ipc::reader::StreamReader;
use datafusion::arrow::ipc::writer::StreamWriter;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{DataFusionError, Result, exec_err, internal_err};
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, ReplaceChildrenOptions,
};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

/// How long a task waits for a build that another request of its query carries.
const WAIT_FOR_ROWS: Duration = Duration::from_secs(120);

/// The rows of a build side shared with the workers, as they are sent.
#[derive(Debug)]
pub(crate) struct SharedRows {
    pub(crate) id: u64,
    /// An Arrow IPC stream of the rows.
    pub(crate) ipc: Bytes,
}

/// The shared builds by the schemas of their scans, which their plans hold.
static SHARED: Mutex<Vec<(Weak<Schema>, Weak<SharedRows>)>> = Mutex::new(Vec::new());
static NEXT_ID: AtomicU64 = AtomicU64::new(1);

/// Registers the rows of `scan`, an evaluated build's scan, to be sent to each worker once rather
/// than in every task's plan. Its schema must be its own, as for `mark_evaluated_build`.
pub(crate) fn share_build(scan: &MemorySourceConfig) -> Result<Arc<SharedRows>> {
    let schema = scan.original_schema();
    let mut ipc = vec![];
    {
        let mut writer = StreamWriter::try_new(&mut ipc, &schema)?;
        for batch in scan.partitions().iter().flatten() {
            writer.write(batch)?;
        }
        writer.finish()?;
    }
    let rows = Arc::new(SharedRows {
        id: NEXT_ID.fetch_add(1, Ordering::Relaxed),
        ipc: ipc.into(),
    });
    let mut shared = SHARED.lock().unwrap_or_else(PoisonError::into_inner);
    shared.retain(|(schema, _)| schema.strong_count() > 0);
    shared.push((Arc::downgrade(&schema), Arc::downgrade(&rows)));
    Ok(rows)
}

/// The shared rows of `scan`, if its build is shared.
fn shared_rows_of(scan: &MemorySourceConfig) -> Option<Arc<SharedRows>> {
    let schema = scan.original_schema();
    SHARED
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .iter()
        .find(|(build, _)| std::ptr::eq(build.as_ptr(), Arc::as_ptr(&schema)))
        .and_then(|(_, rows)| rows.upgrade())
}

/// The shared builds a stage references.
pub(crate) type SharedReferences = Vec<Arc<SharedRows>>;

/// `plan` with the scans of shared builds as references to them, and the builds it references.
pub(crate) fn with_shared_references(
    plan: Arc<dyn ExecutionPlan>,
) -> Result<(Arc<dyn ExecutionPlan>, SharedReferences)> {
    let mut referenced: Vec<Arc<SharedRows>> = vec![];
    let plan = plan
        .transform_up(|node| {
            let Some(scan) = node
                .downcast_ref::<DataSourceExec>()
                .and_then(|source| source.data_source().downcast_ref::<MemorySourceConfig>())
            else {
                return Ok(Transformed::no(node));
            };
            let Some(rows) = shared_rows_of(scan) else {
                return Ok(Transformed::no(node));
            };
            // The scan as the plan declares it, without its rows.
            let placeholder = MemorySourceConfig::try_new(&[vec![]], scan.original_schema(), None)?
                .try_with_sort_information(scan.sort_information().to_vec())?;
            if !referenced.iter().any(|known| known.id == rows.id) {
                referenced.push(Arc::clone(&rows));
            }
            Ok(Transformed::yes(Arc::new(SharedBuildExec::new(
                rows.id,
                DataSourceExec::from_data_source(placeholder),
            )) as Arc<dyn ExecutionPlan>))
        })?
        .data;
    Ok((plan, referenced))
}

/// The rows of a shared build, which a worker binds before its stage runs; in a stage's encoded
/// plan, a reference to them by id.
#[derive(Debug)]
pub(crate) struct SharedBuildExec {
    id: u64,
    /// The scan of the rows, without its rows: the node's schema and properties.
    placeholder: Arc<dyn ExecutionPlan>,
}

impl SharedBuildExec {
    pub(crate) fn new(id: u64, placeholder: Arc<dyn ExecutionPlan>) -> Self {
        Self { id, placeholder }
    }

    pub(crate) fn id(&self) -> u64 {
        self.id
    }

    pub(crate) fn placeholder(&self) -> &Arc<dyn ExecutionPlan> {
        &self.placeholder
    }

    /// The scan of `rows` as the placeholder declares it.
    fn bound(&self, rows: &[RecordBatch]) -> Result<Arc<dyn ExecutionPlan>> {
        let Some(scan) = self
            .placeholder
            .downcast_ref::<DataSourceExec>()
            .and_then(|source| source.data_source().downcast_ref::<MemorySourceConfig>())
        else {
            return internal_err!("the placeholder of a shared build is not an in-memory scan");
        };
        let source = MemorySourceConfig::try_new(&[rows.to_vec()], scan.original_schema(), None)?
            .try_with_sort_information(scan.sort_information().to_vec())?;
        Ok(DataSourceExec::from_data_source(source))
    }
}

impl DisplayAs for SharedBuildExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "SharedBuildExec: build={}", self.id)
    }
}

impl ExecutionPlan for SharedBuildExec {
    fn name(&self) -> &'static str {
        "SharedBuildExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.placeholder.properties()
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
        if !children.is_empty() {
            return internal_err!("a shared build has no children");
        }
        Ok(self)
    }

    fn execute(
        &self,
        _partition: usize,
        _context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        internal_err!("shared build {} was not bound to its rows", self.id)
    }
}

/// The rows of `ipc`.
pub(crate) fn decode_rows(ipc: &[u8]) -> Result<Vec<RecordBatch>> {
    let reader = StreamReader::try_new(Cursor::new(ipc), None)?;
    reader
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(DataFusionError::from)
}

/// One build a worker holds for a query: its rows, once they arrived, counted against the query.
struct Slot {
    rows: Option<Arc<Vec<RecordBatch>>>,
    /// The coordinator whose query it is.
    coordinator: String,
    arrived: Arc<Notify>,
    /// The rows' memory, in the query's pool, whose context the slot keeps alive.
    _reservation: Option<MemoryReservation>,
    _context: Option<Arc<TaskContext>>,
}

/// The shared builds a worker received, by query and build, until their queries end.
#[derive(Default)]
pub(crate) struct SharedBuildStore {
    slots: Mutex<HashMap<(String, u64), Slot>>,
}

impl SharedBuildStore {
    fn slot<'a>(
        slots: &'a mut HashMap<(String, u64), Slot>,
        query: &str,
        id: u64,
        coordinator: &str,
    ) -> &'a mut Slot {
        slots
            .entry((query.to_string(), id))
            .or_insert_with(|| Slot {
                rows: None,
                coordinator: coordinator.to_string(),
                arrived: Arc::new(Notify::new()),
                _reservation: None,
                _context: None,
            })
    }

    /// Keeps the rows of build `id` of `query`, reserved in the query's memory pool of `ctx`;
    /// fails if they do not fit it, or if the query `ended` while they were decoded, as nothing
    /// would let go of them.
    pub(crate) fn put(
        &self,
        query: &str,
        coordinator: &str,
        id: u64,
        rows: Vec<RecordBatch>,
        ctx: &Arc<TaskContext>,
        ended: &CancellationToken,
    ) -> Result<()> {
        let size: usize = rows.iter().map(RecordBatch::get_array_memory_size).sum();
        let reservation =
            MemoryConsumer::new(format!("SharedBuild[{id}]")).register(ctx.memory_pool());
        reservation.try_grow(size)?;
        // The query's end cancels `ended` before it removes the slots.
        let mut slots = self.slots.lock().unwrap_or_else(PoisonError::into_inner);
        if ended.is_cancelled() {
            return exec_err!("query {query} ended before it kept shared build {id}");
        }
        let slot = Self::slot(&mut slots, query, id, coordinator);
        slot.rows = Some(Arc::new(rows));
        slot._reservation = Some(reservation);
        slot._context = Some(Arc::clone(ctx));
        slot.arrived.notify_waiters();
        Ok(())
    }

    /// The rows of build `id` of `query`, waiting for the request that carries them; fails if the
    /// query ends or they do not arrive in time.
    pub(crate) async fn get(
        &self,
        query: &str,
        coordinator: &str,
        id: u64,
        ended: &CancellationToken,
    ) -> Result<Arc<Vec<RecordBatch>>> {
        let deadline = tokio::time::Instant::now() + WAIT_FOR_ROWS;
        loop {
            let notified = {
                let mut slots = self.slots.lock().unwrap_or_else(PoisonError::into_inner);
                if ended.is_cancelled() {
                    return exec_err!("query {query} ended before shared build {id} arrived");
                }
                let slot = Self::slot(&mut slots, query, id, coordinator);
                if let Some(rows) = &slot.rows {
                    return Ok(Arc::clone(rows));
                }
                Arc::clone(&slot.arrived).notified_owned()
            };
            tokio::select! {
                () = notified => {}
                () = ended.cancelled() => {
                    return exec_err!("query {query} ended before shared build {id} arrived");
                }
                () = tokio::time::sleep_until(deadline) => {
                    return exec_err!("shared build {id} of query {query} did not arrive");
                }
            }
        }
    }

    /// The builds whose rows the store holds.
    #[cfg(test)]
    fn held(&self) -> usize {
        self.slots
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .values()
            .filter(|slot| slot.rows.is_some())
            .count()
    }

    /// Lets go of the builds of `query`, which has ended here.
    pub(crate) fn end_query(&self, query: &str) {
        self.slots
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .retain(|(owner, _), _| owner != query);
    }

    /// Lets go of the builds of the queries of `coordinator`, which this worker lost.
    pub(crate) fn end_coordinator(&self, coordinator: &str) {
        self.slots
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .retain(|_, slot| slot.coordinator != coordinator);
    }

    /// Lets go of every build, as the worker stops.
    pub(crate) fn end_all(&self) {
        self.slots
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
    }
}

/// `plan` with each shared build it references bound to its rows, from `store`.
pub(crate) async fn bind_shared_builds(
    plan: Arc<dyn ExecutionPlan>,
    store: &SharedBuildStore,
    query: &str,
    coordinator: &str,
    ended: &CancellationToken,
) -> Result<Arc<dyn ExecutionPlan>> {
    let mut ids = vec![];
    plan.apply(|node| {
        if let Some(shared) = node.downcast_ref::<SharedBuildExec>() {
            ids.push(shared.id());
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    if ids.is_empty() {
        return Ok(plan);
    }
    let mut rows = HashMap::new();
    for id in ids {
        if let std::collections::hash_map::Entry::Vacant(entry) = rows.entry(id) {
            entry.insert(store.get(query, coordinator, id, ended).await?);
        }
    }
    plan.transform_up(|node| {
        let Some(shared) = node.downcast_ref::<SharedBuildExec>() else {
            return Ok(Transformed::no(node));
        };
        let bound = shared.bound(&rows[&shared.id()])?;
        Ok(Transformed::yes(bound))
    })
    .map(|transformed| transformed.data)
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::arrow::array::Int64Array;
    use datafusion::arrow::datatypes::{DataType, Field};
    use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;
    use datafusion::physical_plan::collect;
    use datafusion::prelude::SessionContext;

    use super::*;

    fn scan(values: Vec<i64>) -> MemorySourceConfig {
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, true)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(values))],
        )
        .unwrap();
        MemorySourceConfig::try_new(&[vec![batch]], schema, None).unwrap()
    }

    fn context(pool: Arc<dyn MemoryPool>) -> Arc<TaskContext> {
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(pool)
            .build_arc()
            .unwrap();
        SessionContext::new_with_config_rt(Default::default(), runtime).task_ctx()
    }

    #[test]
    fn the_registry_releases_rows_when_their_query_ends() {
        let source = scan(vec![1, 2, 3]);
        let rows = share_build(&source).unwrap();
        assert!(shared_rows_of(&source).is_some());
        drop(rows);
        assert!(shared_rows_of(&source).is_none());
    }

    /// A shared build's scan becomes a reference in the encoded stage, whose rows a worker binds
    /// it to; the rows count against the query until it ends.
    #[tokio::test]
    async fn references_bind_to_the_rows_a_worker_received() {
        let source = scan(vec![1, 2, 3]);
        let rows = share_build(&source).unwrap();
        let plan: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(source);
        let (referenced, ids) = with_shared_references(Arc::clone(&plan)).unwrap();
        assert_eq!(ids.len(), 1);
        assert!(referenced.is::<SharedBuildExec>());
        assert_eq!(referenced.schema(), plan.schema());

        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1 << 20));
        let ctx = context(Arc::clone(&pool));
        let store = SharedBuildStore::default();
        let ended = CancellationToken::new();
        // A task waits for the rows that another request carries.
        let waiting = bind_shared_builds(Arc::clone(&referenced), &store, "q", "c", &ended);
        let put = async {
            tokio::time::sleep(Duration::from_millis(20)).await;
            store
                .put(
                    "q",
                    "c",
                    rows.id,
                    decode_rows(&rows.ipc).unwrap(),
                    &ctx,
                    &ended,
                )
                .unwrap();
        };
        let (bound, ()) = tokio::join!(waiting, put);
        let bound = bound.unwrap();
        assert!(pool.reserved() > 0);
        let batches = collect(bound, Arc::clone(&ctx)).await.unwrap();
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);
        assert_eq!(store.held(), 1);
        // The query's end lets the rows go, and their memory.
        store.end_query("q");
        assert_eq!(store.held(), 0);
        drop(ctx);
        assert_eq!(pool.reserved(), 0);
    }

    /// A build that does not fit the query's memory is refused; a lost coordinator's builds and
    /// a stopping worker's are let go; a query that ends stops a task waiting for rows.
    #[tokio::test]
    async fn builds_go_with_their_queries() {
        let source = scan((0..1000).collect());
        let rows = decode_rows(&share_build(&source).unwrap().ipc).unwrap();
        let tiny: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(16));
        let store = SharedBuildStore::default();
        let ended = CancellationToken::new();
        assert!(
            store
                .put("q", "c", 7, rows.clone(), &context(tiny), &ended)
                .is_err()
        );

        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1 << 20));
        let ctx = context(Arc::clone(&pool));
        (store.put("q1", "c1", 1, rows.clone(), &ctx, &ended)).unwrap();
        (store.put("q2", "c2", 2, rows.clone(), &ctx, &ended)).unwrap();
        // A query may end while a task of it decodes the rows its request carries.
        let over = CancellationToken::new();
        over.cancel();
        let late = store.put("q3", "c2", 3, rows.clone(), &ctx, &over);
        assert!(late.unwrap_err().to_string().contains("ended before"));
        assert_eq!(store.held(), 2);
        store.end_coordinator("c1");
        let kept = store.get("q2", "c2", 2, &ended).await.unwrap();
        assert_eq!(kept.len(), rows.len());
        store.end_all();
        drop((kept, ctx));
        assert_eq!(pool.reserved(), 0);

        ended.cancel();
        let waiting = store.get("q1", "c1", 1, &ended).await;
        assert!(waiting.is_err());
    }
}
