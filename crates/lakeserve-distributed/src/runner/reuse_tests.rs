#![expect(clippy::unwrap_used)]

//! Queries on real workers that keep what their stages compute, and take what earlier queries
//! kept: on the coordinator above the stages, and on each worker above what it reads of an
//! exchange.

use std::fmt::{Display, Formatter};
use std::ops::Range;
use std::sync::Arc;

use datafusion::arrow::array::{Int64Array, RecordBatch};
use datafusion::arrow::compute::SortOptions;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::common::JoinType;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::{FileScanConfigBuilder, ParquetSource};
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::functions_aggregate::sum::sum_udaf;
use datafusion::logical_expr::Operator;
use datafusion::logical_expr::physical_planning_context::{ScalarSubqueryResults, SubqueryIndex};
use datafusion::object_store::memory::InMemory;
use datafusion::object_store::path::Path;
use datafusion::object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::physical_expr::aggregate::{AggregateExprBuilder, AggregateFunctionExpr};
use datafusion::physical_expr::expressions::{BinaryExpr, Column, lit};
use datafusion::physical_expr::scalar_subquery::ScalarSubqueryExpr;
use datafusion::physical_expr::{LexOrdering, Partitioning, PhysicalExprRef, PhysicalSortExpr};
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::filter::{FilterExec, FilterExecBuilder};
use datafusion::physical_plan::joins::{HashJoinExecBuilder, PartitionMode};
use datafusion::physical_plan::limit::{GlobalLimitExec, LocalLimitExec};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::reuse::PlanReuse;
use datafusion::physical_plan::scalar_subquery::{ScalarSubqueryExec, ScalarSubqueryLink};
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::{ExecutionPlan, collect, common};
use datafusion::prelude::SessionConfig;
use futures::stream::BoxStream;
use lakeserve_common_datafusion::utils::plan::node_id;
use lakeserve_execution::options::default_session_options;
use lakeserve_execution::reuse::{ArtifactCache, ArtifactCacheStats};
use lakeserve_execution::reuse_rows::ReuseRowsExec;
use lakeserve_execution::shared_subplans::repeated_parts;
use lakeserve_mesh::{Coordinator, MeshCompression, MeshError, Secret};
use tokio::runtime::Handle;
use tokio::sync::watch;
use tokio::task::JoinSet;

use super::*;
use crate::query::QueryEnd;
use crate::runtime_filter::READY;
use crate::shuffle::UNREAD;
use crate::worker::{WorkerOptions, run_worker};

/// The files of the workers, of which the reads of those that are closed wait until they are
/// open: a stage that scans them returns no row until then.
#[derive(Debug, Default)]
struct Gate {
    files: InMemory,
    /// The files numbered below this are closed.
    closed_below: watch::Sender<usize>,
    /// The reads that wait.
    waiting: watch::Sender<usize>,
}

struct Waiting<'a>(&'a watch::Sender<usize>);

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.0.send_modify(|waiting| *waiting -= 1);
    }
}

impl Gate {
    /// Closes the files numbered below `below`, and opens the others.
    fn close(&self, below: usize) {
        self.closed_below.send_replace(below);
    }

    /// Waits for reads to wait if `some`, and otherwise for none to.
    async fn waits(&self, some: bool) {
        let mut waiting = self.waiting.subscribe();
        let reached = waiting.wait_for(|waiting| (*waiting > 0) == some);
        tokio::time::timeout(SOON, reached).await.unwrap().unwrap();
    }
}

impl Display for Gate {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "Gate")
    }
}

#[async_trait::async_trait]
impl ObjectStore for Gate {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> datafusion::object_store::Result<PutResult> {
        self.files.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> datafusion::object_store::Result<Box<dyn MultipartUpload>> {
        self.files.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> datafusion::object_store::Result<GetResult> {
        let file = location
            .filename()
            .and_then(|name| name.split('.').next()?.parse().ok());
        let file: usize = file.unwrap_or(usize::MAX);
        let mut closed = self.closed_below.subscribe();
        let waits = file < *closed.borrow();
        if waits {
            self.waiting.send_modify(|waiting| *waiting += 1);
            let _waiting = Waiting(&self.waiting);
            let _ = closed.wait_for(|below| file >= *below).await;
        }
        self.files.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, datafusion::object_store::Result<Path>>,
    ) -> BoxStream<'static, datafusion::object_store::Result<Path>> {
        self.files.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&Path>,
    ) -> BoxStream<'static, datafusion::object_store::Result<ObjectMeta>> {
        self.files.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&Path>,
    ) -> datafusion::object_store::Result<ListResult> {
        self.files.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> datafusion::object_store::Result<()> {
        self.files.copy_opts(from, to, options).await
    }
}

/// A coordinator and its workers, each with a cache of its own, over a table of the rows
/// `(i % 8, i)` for `i` under 128, in 16 files that only the workers hold.
struct Servers {
    cluster: Cluster,
    gate: Arc<Gate>,
    /// The bytes of each file.
    sizes: Vec<u64>,
    scan: Arc<dyn ExecutionPlan>,
    /// What each worker keeps.
    kept: Vec<Arc<ArtifactCache>>,
    _workers: JoinSet<std::result::Result<(), MeshError>>,
}

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("v", DataType::Int64, true),
    ]))
}

fn url() -> ObjectStoreUrl {
    ObjectStoreUrl::parse("memory://source").unwrap()
}

/// The file numbered `file` of the table, with `v` of each `i` in place of `i`.
fn file_bytes(file: i64, v: impl Fn(i64) -> i64) -> Vec<u8> {
    let rows = file * 8..(file + 1) * 8;
    let batch = RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from_iter_values(rows.clone().map(|i| i % 8))),
            Arc::new(Int64Array::from_iter_values(rows.map(v))),
        ],
    )
    .unwrap();
    let mut writer = ArrowWriter::try_new(Vec::new(), schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.into_inner().unwrap()
}

fn file_path(file: usize) -> String {
    format!("input/{file}.parquet")
}

/// The scan of the files numbered in `files`, which have as many bytes each as `sizes` gives.
fn scan_of(sizes: &[u64], files: Range<usize>) -> Arc<dyn ExecutionPlan> {
    let files = files.map(|file| {
        let mut entry = PartitionedFile::new(file_path(file), sizes[file]);
        entry.object_meta.e_tag = Some(format!("test-file-{file}"));
        entry
    });
    let scan = FileScanConfigBuilder::new(url(), Arc::new(ParquetSource::new(schema())))
        .with_file_group(files.collect())
        .build();
    DataSourceExec::from_data_source(scan)
}

/// A session that reuses what its queries compute.
const REUSE: [(&str, &str); 1] = [("lakeserve.reuse.enabled", "true")];

/// The options of a session of the servers, which keeps in `kept` what it reuses.
fn config(options: &[(&str, &str)], kept: &Arc<ArtifactCache>) -> SessionConfig {
    let mut config = default_session_options();
    let defaults = [
        ("lakeserve.distributed.single_worker_threshold", "0"),
        ("lakeserve.reuse.subplans", "true"),
        ("lakeserve.reuse.join_builds", "true"),
    ];
    for (option, value) in defaults.iter().chain(options) {
        config.set(option, value).unwrap();
    }
    SessionConfig::from(config)
        .with_extension(Arc::clone(kept))
        .with_extension(Arc::new(PlanReuse(Arc::clone(kept) as _)))
}

/// The rows of `batches`, in order.
fn sorted(batches: Vec<RecordBatch>) -> Vec<Vec<i64>> {
    let mut rows = Vec::new();
    for batch in batches {
        let columns = batch
            .columns()
            .iter()
            .map(|column| column.as_any().downcast_ref::<Int64Array>().unwrap())
            .collect::<Vec<_>>();
        rows.extend(
            (0..batch.num_rows())
                .map(|row| columns.iter().map(|column| column.value(row)).collect()),
        );
    }
    rows.sort_unstable();
    rows
}

/// A query as the coordinator placed it for a session, which is open on the workers until
/// this is dropped.
struct Placed {
    session: SessionContext,
    plan: Arc<dyn ExecutionPlan>,
    _end: Option<QueryEnd>,
}

impl Placed {
    fn count(&self, of: impl Fn(&Arc<dyn ExecutionPlan>) -> bool) -> usize {
        let mut count = 0;
        self.plan
            .apply(|node| {
                count += usize::from(of(node));
                Ok(TreeNodeRecursion::Continue)
            })
            .unwrap();
        count
    }

    /// The first stage that the coordinator gathers.
    fn gather(&self) -> &GatherExec {
        let mut gather = None;
        self.plan
            .apply(|node| {
                gather = gather.or(node.downcast_ref::<GatherExec>());
                Ok(TreeNodeRecursion::Continue)
            })
            .unwrap();
        // The plan runs on the workers.
        gather.unwrap()
    }

    /// The stages of which the coordinator started a task.
    fn started(&self) -> usize {
        self.count(|node| {
            let metrics = node.downcast_ref::<GatherExec>().and_then(|g| g.metrics());
            metrics.is_some_and(|metrics| metrics.iter().next().is_some())
        })
    }

    /// The rows of the query, in order.
    async fn rows(&self) -> Result<Vec<Vec<i64>>> {
        let rows = collect(Arc::clone(&self.plan), self.session.task_ctx());
        Ok(sorted(tokio::time::timeout(SOON, rows).await.unwrap()?))
    }
}

impl Servers {
    /// The servers with two workers, which each keep up to as many bytes as `limits` gives
    /// them.
    async fn new(name: &[u8], limits: [usize; 2]) -> Self {
        let kept = limits.map(|limit| ArtifactCache::new(limit).unwrap());
        Self::with(name, kept.into()).await
    }

    /// The servers with a worker that keeps in each of `kept`.
    async fn with(name: &[u8], kept: Vec<Arc<ArtifactCache>>) -> Self {
        let gate = Arc::new(Gate::default());
        let mut sizes = Vec::new();
        for file in 0..16 {
            let bytes = file_bytes(file as i64, |i| i);
            sizes.push(bytes.len() as u64);
            let path = Path::from(file_path(file));
            gate.files.put(&path, bytes.into()).await.unwrap();
        }
        let secret = Secret::new(name);
        let (coordinator, address) =
            Coordinator::bind("127.0.0.1:0", secret.clone(), Handle::current())
                .await
                .unwrap();
        let mut membership = coordinator.membership();
        let mut workers = JoinSet::new();
        for (id, kept) in ["a", "b", "c"].into_iter().zip(&kept) {
            let options = WorkerOptions {
                id: id.into(),
                coordinators: vec![address.to_string()],
                secret: secret.clone(),
                mesh_address: "127.0.0.1:0".parse().unwrap(),
                compression: MeshCompression::None,
                connections_per_peer: 1,
                mesh: Handle::current(),
                background: Handle::current(),
            };
            // A worker reuses what the session of a query is set to, which comes with the query.
            let session = SessionContext::new_with_config(config(&[], kept));
            session
                .runtime_env()
                .register_object_store(url().as_ref(), Arc::clone(&gate) as _);
            workers.spawn(run_worker(session.state(), options));
        }
        let joined = membership.wait_for(|membership| membership.workers.len() == kept.len());
        tokio::time::timeout(SOON, joined).await.unwrap().unwrap();
        Self {
            cluster: Cluster::new(coordinator),
            gate,
            scan: scan_of(&sizes, 0..16),
            sizes,
            kept,
            _workers: workers,
        }
    }

    /// The scan of the files numbered in `files`.
    fn scan_of(&self, files: Range<usize>) -> Arc<dyn ExecutionPlan> {
        scan_of(&self.sizes, files)
    }

    /// Puts `v` of each `i` in place of `i` in the file numbered `file`, which no plan can
    /// tell from the file it was.
    async fn rewrite(&self, file: usize, v: impl Fn(i64) -> i64) {
        let bytes = file_bytes(file as i64, v);
        assert_eq!(bytes.len() as u64, self.sizes[file]);
        let path = Path::from(file_path(file));
        self.gate.files.put(&path, bytes.into()).await.unwrap();
    }

    /// A session of the coordinator with `options`, which keeps in `kept` and holds no file.
    fn session(&self, options: &[(&str, &str)], kept: &Arc<ArtifactCache>) -> SessionContext {
        let session = SessionContext::new_with_config(config(options, kept));
        session
            .runtime_env()
            .register_object_store(url().as_ref(), Arc::new(InMemory::new()));
        session
    }

    /// `plan` as the coordinator places it on the workers for a session with `options` that
    /// keeps in `kept`.
    fn placed(
        &self,
        plan: &Arc<dyn ExecutionPlan>,
        options: &[(&str, &str)],
        kept: &Arc<ArtifactCache>,
    ) -> Placed {
        let session = self.session(options, kept);
        let plan = reset_for_rerun(Arc::clone(plan)).unwrap();
        let placed = distribute(&self.cluster, Arc::clone(&plan), session.state().config())
            .map(Distributed::into_plan)
            .unwrap()
            .unwrap();
        let (plan, _) = reusing_subplans(&session, &plan, placed, false).unwrap();
        let end = QueryEnd::of(&self.cluster, &plan).unwrap();
        let placed = Placed {
            session,
            plan,
            _end: end,
        };
        placed.gather();
        placed
    }

    /// The rows that `plan` returns to a session of the coordinator that keeps in `kept`, and
    /// reuses what its queries compute if `reuse`, with the query.
    async fn returned(
        &self,
        plan: &Arc<dyn ExecutionPlan>,
        reuse: bool,
        kept: &Arc<ArtifactCache>,
    ) -> (Vec<Vec<i64>>, Placed) {
        let options: &[(&str, &str)] = if reuse {
            &REUSE
        } else {
            &[("lakeserve.reuse.enabled", "false")]
        };
        let placed = self.placed(plan, options, kept);
        (placed.rows().await.unwrap(), placed)
    }

    /// The rows that `plan` returns as a query of `session`, as the coordinator runs the
    /// queries of its sessions.
    async fn executed(
        &self,
        session: &SessionContext,
        plan: &Arc<dyn ExecutionPlan>,
    ) -> Vec<Vec<i64>> {
        let background = BackgroundOptions {
            runtime: Handle::current(),
            scan_bytes_threshold: u64::MAX,
            max_waiting: 1,
        };
        let runner = DistributedJobRunnerFactory::new(Some(self.cluster.clone()), background)
            .create("reuse".into())
            .unwrap();
        let plan = reset_for_rerun(Arc::clone(plan)).unwrap();
        let rows = runner.execute(session, plan).await.unwrap();
        let rows = tokio::time::timeout(SOON, common::collect(rows));
        sorted(rows.await.unwrap().unwrap())
    }

    /// The rows that `plan` returns as a query of `session` that EXPLAIN ANALYZE runs, as the
    /// coordinator runs it on the workers or, without `cluster`, as a server without workers
    /// runs it over the files of the workers; with what the runner recorded of the run.
    async fn analyzed(
        &self,
        session: &SessionContext,
        plan: &Arc<dyn ExecutionPlan>,
        cluster: bool,
    ) -> (Vec<Vec<i64>>, Arc<JobAnalysis>) {
        let background = BackgroundOptions {
            runtime: Handle::current(),
            scan_bytes_threshold: u64::MAX,
            max_waiting: 1,
        };
        let cluster = cluster.then(|| self.cluster.clone());
        let runner = DistributedJobRunnerFactory::new(cluster, background)
            .create("reuse".into())
            .unwrap();
        let plan = reset_for_rerun(Arc::clone(plan)).unwrap();
        let analysis = Arc::new(JobAnalysis::default());
        let rows = async {
            let rows = runner.execute_analyzed(session, plan, Arc::clone(&analysis));
            common::collect(rows.await?).await
        };
        let rows = sorted(tokio::time::timeout(SOON, rows).await.unwrap().unwrap());
        (rows, analysis)
    }

    fn stats(&self) -> Vec<ArtifactCacheStats> {
        self.kept.iter().map(|kept| kept.stats()).collect()
    }

    /// What the workers took and kept, each.
    fn reuse(&self) -> Vec<(u64, u64)> {
        let stats = self.stats();
        stats.iter().map(|kept| (kept.hits, kept.stored)).collect()
    }

    /// What the workers asked their caches for, each: what they took, and what was not there.
    /// A stage that starts on a worker asks before it returns a row.
    fn asked(&self) -> Vec<(u64, u64)> {
        let stats = self.stats();
        stats.iter().map(|kept| (kept.hits, kept.misses)).collect()
    }

    /// Waits for as many writers of the exchanges of `query` as `writers` to have stopped
    /// because no worker reads what they write.
    async fn unread(&self, query: &Placed, writers: usize) {
        let query = Arc::clone(&query.gather().query().id);
        let mut unread = UNREAD.subscribe();
        let stopped = unread.wait_for(|unread| {
            let of_query = unread.iter().filter(|key| *key.query == *query);
            of_query.count() == writers
        });
        tokio::time::timeout(SOON, stopped).await.unwrap().unwrap();
    }
}

fn sum(of: &str, input: &SchemaRef) -> Arc<AggregateFunctionExpr> {
    let column = Arc::new(Column::new_with_schema(of, input).unwrap());
    let sum = AggregateExprBuilder::new(sum_udaf(), vec![column])
        .schema(Arc::clone(input))
        .alias(of)
        .build();
    Arc::new(sum.unwrap())
}

/// The sum of `v` for each `k`, computed by the workers that read the rows of each `k` from
/// those that scan the files.
fn sums(scan: &Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
    let k = Arc::new(Column::new("k", 0));
    let rows = RepartitionExec::try_new(Arc::clone(scan), Partitioning::Hash(vec![k.clone()], 16));
    let sums = AggregateExec::try_new(
        AggregateMode::SinglePartitioned,
        PhysicalGroupBy::new_single(vec![(k, "k".to_string())]),
        vec![sum("v", &schema())],
        vec![None],
        Arc::new(rows.unwrap()),
        schema(),
    );
    Arc::new(sums.unwrap())
}

/// The sum of the [`sums`], which the coordinator finishes.
fn total(scan: &Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
    let sums = sums(scan);
    let input = sums.schema();
    let partial = AggregateExec::try_new(
        AggregateMode::Partial,
        PhysicalGroupBy::default(),
        vec![sum("v", &input)],
        vec![None],
        sums,
        Arc::clone(&input),
    );
    let total = AggregateExec::try_new(
        AggregateMode::Final,
        PhysicalGroupBy::default(),
        vec![sum("v", &input)],
        vec![None],
        Arc::new(CoalescePartitionsExec::new(Arc::new(partial.unwrap()))),
        input,
    );
    Arc::new(total.unwrap())
}

fn expected_sums() -> Vec<Vec<i64>> {
    (0..8).map(|k| vec![k, 16 * k + 960]).collect()
}

/// The first `fetch` of the [`sums`], whichever the workers return first.
fn first(scan: &Arc<dyn ExecutionPlan>, fetch: usize) -> Arc<dyn ExecutionPlan> {
    let each = Arc::new(LocalLimitExec::new(sums(scan), fetch));
    let gathered = CoalescePartitionsExec::new(each).with_fetch(Some(fetch));
    Arc::new(GlobalLimitExec::new(Arc::new(gathered), 0, Some(fetch)))
}

/// The rows of `build` with those of `probe` that have the same value in the column at `on`,
/// joined by the workers that read the rows of each value from those that scan the files.
fn joined(
    build: &Arc<dyn ExecutionPlan>,
    probe: &Arc<dyn ExecutionPlan>,
    on: usize,
) -> Arc<dyn ExecutionPlan> {
    let key = |plan: &Arc<dyn ExecutionPlan>| -> PhysicalExprRef {
        Arc::new(Column::new(plan.schema().field(on).name(), on))
    };
    let hashed = |plan: &Arc<dyn ExecutionPlan>| -> Arc<dyn ExecutionPlan> {
        let by = Partitioning::Hash(vec![key(plan)], 16);
        Arc::new(RepartitionExec::try_new(Arc::clone(plan), by).unwrap())
    };
    let on = vec![(key(build), key(probe))];
    let join = HashJoinExecBuilder::new(hashed(build), hashed(probe), on, JoinType::Inner)
        .with_partition_mode(PartitionMode::Partitioned);
    Arc::new(join.build().unwrap())
}

/// The [`sums`] that are less than the value that `subquery` returns.
fn sums_below(
    scan: &Arc<dyn ExecutionPlan>,
    subquery: &Arc<dyn ExecutionPlan>,
) -> Arc<dyn ExecutionPlan> {
    let (results, index) = (ScalarSubqueryResults::new(1), SubqueryIndex::new(0));
    let value = ScalarSubqueryExpr::new(DataType::Int64, true, index, results.clone());
    let v = Arc::new(Column::new("v", 1));
    let below = Arc::new(BinaryExpr::new(v, Operator::Lt, Arc::new(value)));
    let rows = Arc::new(FilterExec::try_new(below, sums(scan)).unwrap());
    let rows = Arc::new(CoalescePartitionsExec::new(rows));
    let subquery = ScalarSubqueryLink {
        plan: Arc::clone(subquery),
        index,
    };
    Arc::new(ScalarSubqueryExec::new(rows, vec![subquery], results))
}

/// Longer than anything here takes: what is waited for comes, or the test fails.
const SOON: Duration = Duration::from_secs(30);

/// What a coordinator that has run no query keeps: it takes nothing, and asks the workers.
fn nothing() -> Arc<ArtifactCache> {
    ArtifactCache::new(64 << 20).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn workers_take_what_they_kept_of_an_exchange_and_stop_those_that_feed_it() {
    let servers = Servers::new(b"reuse-exchange", [64 << 20; 2]).await;
    let plan = sums(&servers.scan);
    let (rows, query) = servers.returned(&plan, true, &nothing()).await;
    assert_eq!(rows, expected_sums());
    drop(query);
    // Each worker keeps the sums of the keys whose rows it read; the scans are not kept.
    assert_eq!(servers.reuse(), [(0, 1), (0, 1)]);
    // No file can be read: the workers that scan them have no row to send, and each worker
    // returns the sums it kept without the rows.
    servers.gate.close(usize::MAX);
    let (rows, query) = servers.returned(&plan, true, &nothing()).await;
    assert_eq!(rows, expected_sums());
    assert_eq!(servers.reuse(), [(1, 1), (1, 1)]);
    // The scans of both workers stop while the query is still open, because no worker reads
    // their rows, and with them the reads of the files.
    servers.unread(&query, 2).await;
    servers.gate.waits(false).await;
    drop(query);
    // A session that reuses nothing reads the files, and returns its rows once it can.
    let query = servers.placed(&plan, &[("lakeserve.reuse.enabled", "false")], &nothing());
    let rows = tokio::spawn(async move { query.rows().await });
    servers.gate.waits(true).await;
    assert_eq!(servers.reuse(), [(1, 1), (1, 1)]);
    servers.gate.close(0);
    assert_eq!(rows.await.unwrap().unwrap(), expected_sums());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_worker_that_kept_nothing_reads_the_exchange_that_the_other_does_not() {
    // The second worker has no room for what it computes.
    let servers = Servers::new(b"reuse-one-worker", [64 << 20, 1]).await;
    let plan = sums(&servers.scan);
    for taken in [0, 1, 2] {
        let (rows, _query) = servers.returned(&plan, true, &nothing()).await;
        assert_eq!(rows, expected_sums());
        // The first worker takes its sums and reads no row; the scans go on for the second.
        assert_eq!(servers.reuse(), [(taken, 1), (0, 0)]);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_coordinator_takes_what_it_kept_above_the_stages_and_starts_no_task() {
    let servers = Servers::new(b"reuse-coordinator", [64 << 20; 2]).await;
    let coordinator = ArtifactCache::new(64 << 20).unwrap();
    let plan = total(&servers.scan);
    let (rows, query) = servers.returned(&plan, true, &coordinator).await;
    assert_eq!(rows, [[8128]]);
    assert_eq!(query.started(), 1);
    drop(query);
    // The coordinator keeps the total, and each worker the sums and what its stage returns of
    // them.
    let stats = coordinator.stats();
    assert_eq!((stats.hits, stats.stored), (0, 1));
    assert_eq!(servers.reuse(), [(0, 2), (0, 2)]);
    let asked = servers.asked();
    servers.gate.close(usize::MAX);
    let (rows, query) = servers.returned(&plan, true, &coordinator).await;
    assert_eq!(rows, [[8128]]);
    assert_eq!(coordinator.stats().hits, 1);
    // No task of the stage was started, and no worker was asked for anything.
    assert_eq!(query.started(), 0);
    assert_eq!(servers.asked(), asked);
    drop(query);
    // A coordinator that kept nothing asks the workers, which return what their stages kept
    // and read no file.
    let another = ArtifactCache::new(64 << 20).unwrap();
    let (rows, query) = servers.returned(&plan, true, &another).await;
    assert_eq!(rows, [[8128]]);
    assert_eq!(servers.reuse(), [(1, 2), (1, 2)]);
    servers.unread(&query, 2).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_query_on_several_workers_counts_once_until_ended_or_cancelled() {
    let servers = Servers::new(b"scan-load", [1 << 20; 2]).await;
    let coordinator = ArtifactCache::new(1 << 20).unwrap();
    let session = servers.session(&[("lakeserve.reuse.enabled", "false")], &coordinator);
    let plan = total(&servers.scan);
    let cluster = &servers.cluster;
    let background = BackgroundOptions {
        runtime: Handle::current(),
        scan_bytes_threshold: u64::MAX,
        max_waiting: 1,
    };
    let runner = DistributedJobRunnerFactory::new(Some(cluster.clone()), background)
        .create("scan-load".into())
        .unwrap();
    let execute = || runner.execute(&session, reset_for_rerun(Arc::clone(&plan)).unwrap());
    let mut stream = execute().await.unwrap();
    assert!(!cluster.quiet(false));
    assert!(cluster.quiet(true));
    let rows = tokio::time::timeout(SOON, stream.by_ref().try_collect::<Vec<_>>())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(sorted(rows), [[8128]]);
    // The exhausted stream may be dropped much later.
    assert!(cluster.quiet(false));
    let cancelled = execute().await.unwrap();
    assert!(!cluster.quiet(false));
    drop(cancelled);
    assert!(cluster.quiet(false));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_rows_of_a_query_are_held_once_by_the_part_that_returns_them() {
    let servers = Servers::new(b"reuse-result", [64 << 20; 2]).await;
    let coordinator = ArtifactCache::new(64 << 20).unwrap();
    let session = || servers.session(&REUSE, &coordinator);
    let plan = total(&servers.scan);
    assert_eq!(servers.executed(&session(), &plan).await, [[8128]]);
    // The total is what the query returns and what the part above the stage does: it is held
    // as the rows of the part, and not as those of the query as well.
    let stats = coordinator.stats();
    assert_eq!((stats.hits, stats.stored), (0, 1));
    let asked = servers.asked();
    // The same query takes it there, and starts no stage.
    assert_eq!(servers.executed(&session(), &plan).await, [[8128]]);
    let stats = coordinator.stats();
    assert_eq!((stats.hits, stats.stored), (1, 1));
    // So does a query that orders the total.
    let v = Arc::new(Column::new("v", 0));
    let ordering = LexOrdering::new(vec![PhysicalSortExpr::new_default(v)]).unwrap();
    let ordered: Arc<dyn ExecutionPlan> = Arc::new(SortExec::new(ordering, plan));
    assert_eq!(servers.executed(&session(), &ordered).await, [[8128]]);
    assert_eq!(servers.asked(), asked);
    // No part returns the rows of that query, which are held as such.
    let stats = coordinator.stats();
    assert_eq!((stats.hits, stats.stored), (2, 2));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_prepared_join_advertises_its_resident_table_using_the_coordinators_key() {
    use lakeserve_common_datafusion::scan::{ParquetRowGroup, ParquetScanMetadata};

    let servers = Servers::new(b"prepared-build", [1 << 20; 2]).await;
    let size = servers.sizes[0];
    let mut file = PartitionedFile::new(file_path(0), size);
    file.object_meta.e_tag = Some("test-file-0".into());
    let file = file.with_extension(ParquetScanMetadata {
        pages: None,
        row_groups: vec![ParquetRowGroup {
            offset: 4,
            compressed_size: size,
            num_rows: 8,
            column_sizes: vec![size / 2; 2],
        }],
        columns: vec!["k".to_string(), "v".to_string()].into(),
    });
    let scan = FileScanConfigBuilder::new(url(), Arc::new(ParquetSource::new(schema())))
        .with_file_group(vec![file].into())
        .build();
    let build: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(scan);
    let plan = joined(&build, &servers.scan_of(1..2), 0);
    let options = [
        REUSE[0],
        ("lakeserve.reuse.rows", "false"),
        ("lakeserve.reuse.subplans", "false"),
        ("lakeserve.distributed.single_worker_threshold", "1048576"),
    ];
    let query = servers.placed(&plan, &options, &nothing());
    assert_eq!(query.gather().tasks().len(), 1);
    let builds = &query.gather().tasks()[0].routing_builds;
    assert_eq!(builds.len(), 1);
    // Adaptive and eager sessions can use the same resident build. A session
    // opting out should spend no scan locality on reaching that worker.
    for (policy, expected_keys) in [("auto", builds.as_slice()), ("false", &[][..])] {
        let mut settings = options.to_vec();
        settings.push(("lakeserve.reuse.join_builds", policy));
        let placed = servers.placed(&plan, &settings, &nothing());
        assert_eq!(
            placed.gather().tasks()[0].routing_builds.as_slice(),
            expected_keys
        );
    }
    let key = &builds[0];
    let expected: Vec<_> = (0..8).map(|i| vec![i, i, i, i + 8]).collect();
    assert_eq!(query.rows().await.unwrap(), expected);
    let advertised: Vec<_> = servers
        .kept
        .iter()
        .flat_map(|cache| cache.cached_builds())
        .collect();
    assert_eq!(advertised.len(), 1);
    assert_eq!(advertised[0].1.as_bytes().as_slice(), key);
    let (cold, warm) = if servers.kept[0].cached_builds().is_empty() {
        ("a", "b")
    } else {
        ("b", "a")
    };
    let live = servers.cluster.workers();
    let chosen = |cold_bytes| {
        let ranking = [(cold.to_owned(), cold_bytes), (warm.to_owned(), 0)];
        servers
            .cluster
            .start_single(&ranking, builds, &live, None, false)
            .unwrap()
            .0
    };
    tokio::time::timeout(SOON, async {
        while chosen(1) != warm {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(chosen(u64::MAX), cold);
    // Row-group planning metadata is absent on the wire. Cache lookups still use the
    // worker's own key, even when it differs from the key used for placement.
    let resident: Vec<_> = servers
        .kept
        .iter()
        .flat_map(|cache| cache.entries())
        .collect();
    assert_eq!(resident.len(), 1);
    assert_ne!(resident[0].key.as_bytes().as_slice(), key);
    assert_eq!(
        servers
            .placed(&plan, &options, &nothing())
            .rows()
            .await
            .unwrap(),
        expected
    );
    assert_eq!(
        servers
            .kept
            .iter()
            .map(|cache| cache.stats().hits)
            .sum::<u64>(),
        1
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn joins_take_their_tables_above_an_exchange_in_a_session_that_keeps_no_rows_of_parts() {
    let servers = Servers::new(b"reuse-tables", [64 << 20; 2]).await;
    let plan = joined(&servers.scan, &servers.scan, 0);
    let (expected, _) = servers.returned(&plan, false, &nothing()).await;
    assert_eq!(expected.len(), 128 * 16);
    let tables = [REUSE[0], ("lakeserve.reuse.subplans", "false")];
    for taken in [0, 1] {
        let query = servers.placed(&plan, &tables, &nothing());
        assert_eq!(query.rows().await.unwrap(), expected);
        // Each worker keeps the tables of its join, and nothing else; no rows are kept or
        // taken on the coordinator.
        assert_eq!(servers.reuse(), [(taken, 1), (taken, 1)]);
        assert_eq!(query.count(|node| node.is::<ReuseRowsExec>()), 0);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_worker_that_takes_what_it_kept_of_a_join_completes_its_part_of_the_filter() {
    // Whether the first worker takes the rows of its stage, or the tables of its join; the
    // second worker has no room for what it computes.
    let rows: &[(&str, &str)] = &REUSE;
    let tables = [REUSE[0], ("lakeserve.reuse.subplans", "false")];
    for (name, options) in [
        (b"reuse-filter-rows", rows),
        (b"reuse-filter-join", &tables),
    ] {
        let servers = Servers::new(name, [64 << 20, 1]).await;
        // The files of the build side are the last four, of which the probe side reads two.
        let plan = joined(&servers.scan_of(12..16), &servers.scan_of(0..14), 1);
        let (expected, _) = servers.returned(&plan, false, &nothing()).await;
        assert_eq!(expected.len(), 16);
        let query = servers.placed(&plan, options, &nothing());
        assert_eq!(query.rows().await.unwrap(), expected);
        drop(query);
        assert_eq!(servers.reuse()[1], (0, 0));
        // The probe side cannot be read to its end.
        servers.gate.close(12);
        let query = servers.placed(&plan, options, &nothing());
        let filtered = &query.gather().tasks()[0].filter_builds;
        assert_eq!(filtered.len(), 1, "the join filters its probe side");
        let id = Arc::clone(&query.gather().query().id);
        let rows = tokio::spawn(async move { query.rows().await });
        // Both workers that scan the probe side have every part of the filter before they
        // have its rows: that of the worker that builds its tables, and that of the worker
        // that takes what it kept.
        let mut ready = READY.subscribe();
        let complete = ready.wait_for(|ready| {
            let of_query = ready.iter().filter(|key| *key.exchange.query == *id);
            of_query.count() == 2
        });
        tokio::time::timeout(SOON, complete).await.unwrap().unwrap();
        servers.gate.close(0);
        assert_eq!(rows.await.unwrap().unwrap(), expected);
        let reuse = servers.reuse();
        assert!(reuse[0].0 > 0 && reuse[1] == (0, 0), "{reuse:?}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn workers_take_nothing_that_they_kept_of_other_partitions_of_an_exchange() {
    let kept: Vec<_> = (0..3).map(|_| nothing()).collect();
    let three = Servers::with(b"reuse-three", kept.clone()).await;
    let (rows, _) = three.returned(&sums(&three.scan), true, &nothing()).await;
    assert_eq!(rows, expected_sums());
    assert_eq!(three.reuse(), [(0, 1), (0, 1), (0, 1)]);
    // Two workers that kept the sums of a third of the keys each read half of them each.
    let two = Servers::with(b"reuse-two", kept[..2].to_vec()).await;
    let plan = sums(&two.scan);
    let (rows, _) = two.returned(&plan, true, &nothing()).await;
    assert_eq!(rows, expected_sums());
    assert_eq!(two.reuse(), [(0, 2), (0, 2)]);
    let (rows, _) = two.returned(&plan, true, &nothing()).await;
    assert_eq!(rows, expected_sums());
    assert_eq!(two.reuse(), [(1, 2), (1, 2)]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_first_rows_of_a_stage_are_kept_once_by_the_coordinator_and_by_no_worker() {
    let servers = Servers::new(b"reuse-first", [64 << 20; 2]).await;
    let coordinator = ArtifactCache::new(64 << 20).unwrap();
    // More rows than there are: every worker returns all of its sums.
    let plan = first(&servers.scan, 100);
    let (rows, query) = servers.returned(&plan, true, &coordinator).await;
    assert_eq!(rows, expected_sums());
    drop(query);
    // Each worker keeps its sums, and not the first of them, which are one of several valid
    // results: the coordinator keeps the only copy of those.
    assert_eq!(servers.reuse(), [(0, 1), (0, 1)]);
    let stats = coordinator.stats();
    assert_eq!((stats.hits, stats.stored), (0, 1));
    let (rows, query) = servers.returned(&plan, true, &coordinator).await;
    assert_eq!(rows, expected_sums());
    assert_eq!((coordinator.stats().hits, query.started()), (1, 0));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_scalar_subquery_is_kept_as_a_query_and_its_value_tells_the_rows_that_read_it_apart() {
    let servers = Servers::new(b"reuse-subquery", [64 << 20; 2]).await;
    let coordinator = ArtifactCache::new(64 << 20).unwrap();
    let session = || servers.session(&REUSE, &coordinator);
    // The total of all files is above every sum, and that of the last file above two.
    let all = total(&servers.scan);
    let last = total(&servers.scan_of(15..16));
    let below_all = sums_below(&servers.scan, &all);
    assert_eq!(
        servers.executed(&session(), &below_all).await,
        expected_sums()
    );
    // The subquery as a query of its own takes the total, and starts no stage.
    let (asked, hits) = (servers.asked(), coordinator.stats().hits);
    assert_eq!(servers.executed(&session(), &all).await, [[8128]]);
    assert_eq!(servers.asked(), asked);
    assert!(coordinator.stats().hits > hits);
    // The same plan over another value returns other rows, here and on the workers.
    let below_last = sums_below(&servers.scan, &last);
    assert_eq!(
        servers.executed(&session(), &below_last).await,
        expected_sums()[..2]
    );
    assert_eq!(
        servers.executed(&session(), &below_all).await,
        expected_sums()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_session_that_verifies_fails_a_query_whose_worker_kept_other_rows() {
    let servers = Servers::new(b"reuse-verify", [64 << 20; 2]).await;
    let plan = sums(&servers.scan);
    let (rows, _) = servers.returned(&plan, true, &nothing()).await;
    assert_eq!(rows, expected_sums());
    // One row of one key changes in a file that no plan can tell from the file it was: what
    // the worker that read the key kept is no longer what it computes.
    servers.rewrite(0, |i| if i == 3 { 1003 } else { i }).await;
    let (rows, _) = servers.returned(&plan, true, &nothing()).await;
    assert_eq!(rows, expected_sums());
    assert_eq!(servers.reuse(), [(1, 1), (1, 1)]);
    let verifying = [REUSE[0], ("lakeserve.reuse.verify", "true")];
    let query = servers.placed(&plan, &verifying, &nothing());
    let error = query.rows().await.unwrap_err().to_string();
    assert!(
        error.contains("differ from those computed again"),
        "{error}"
    );
}

/// The `fetch` rows after the first `skip` in the descending order of `v`, as limit pushdown
/// plans them: a top-N of each partition of the scan, which the workers run, and a merge of
/// the first rows of all.
fn page(scan: &Arc<dyn ExecutionPlan>, skip: usize, fetch: usize) -> Arc<dyn ExecutionPlan> {
    let v = Arc::new(Column::new("v", 1)) as PhysicalExprRef;
    let order = LexOrdering::new([PhysicalSortExpr::new(v, SortOptions::new(true, false))]);
    let order = order.unwrap();
    let first = Some(skip + fetch);
    let sorted = SortExec::new(order.clone(), Arc::clone(scan))
        .with_fetch(first)
        .with_preserve_partitioning(true);
    let merged = SortPreservingMergeExec::new(order, Arc::new(sorted)).with_fetch(first);
    Arc::new(GlobalLimitExec::new(Arc::new(merged), skip, Some(fetch)))
}

/// The rows of [`page`], sorted.
fn page_rows(skip: i64, fetch: i64) -> Vec<Vec<i64>> {
    let mut rows = (127 - skip - fetch + 1..=127 - skip)
        .map(|v| vec![v % 8, v])
        .collect::<Vec<_>>();
    rows.sort_unstable();
    rows
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_coordinator_cuts_a_page_from_the_window_it_kept_and_asks_no_worker() {
    let servers = Servers::new(b"reuse-pages", [64 << 20; 2]).await;
    let coordinator = ArtifactCache::new(64 << 20).unwrap();
    let paging = [REUSE[0], ("lakeserve.reuse.pagination_window", "40")];
    let session = servers.session(&paging, &coordinator);
    let first = servers
        .executed(&session, &page(&servers.scan, 0, 10))
        .await;
    assert_eq!(first, page_rows(0, 10));
    let asked = servers.asked();
    // No file can be read: a page that started a task would wait for its rows.
    servers.gate.close(usize::MAX);
    let hits = coordinator.stats().hits;
    for skip in [10, 30, 25] {
        let rows = servers
            .executed(&session, &page(&servers.scan, skip, 10))
            .await;
        assert_eq!(rows, page_rows(skip as i64, 10), "{skip}");
    }
    // Each took the window of the first forty rows, and no worker was asked for anything.
    assert_eq!(coordinator.stats().hits, hits + 3);
    assert_eq!(servers.asked(), asked);
}

/// The first node of `plan` that is a `T`, and not one that only stands for it.
fn first_of<T: ExecutionPlan + 'static>(plan: &Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
    let mut first = None;
    plan.apply(|node| {
        let itself = node.downcast_delegate().is_none();
        if first.is_none() && itself && node.downcast_ref::<T>().is_some() {
            first = Some(Arc::clone(node));
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .unwrap();
    first.unwrap()
}

/// The nodes of `plan` that the run that `analysis` recorded did not tell that they do not run,
/// but for those that only stand for their input, as a node that traces its input does.
fn nodes_that_ran(analysis: &JobAnalysis, plan: &Arc<dyn ExecutionPlan>) -> Vec<String> {
    let mut ran = vec![];
    plan.apply(|node| {
        if node.downcast_delegate().is_none() && !analysis.not_run().contains(node) {
            ran.push(node.name().to_string());
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .unwrap();
    ran
}

/// The count `name` of `node` as it ran, if it counted it.
fn count_of(node: &Arc<dyn ExecutionPlan>, name: &str) -> Option<usize> {
    let metrics = node.metrics()?;
    metrics.sum_by_name(name).map(|count| count.as_usize())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_query_that_is_analyzed_records_what_the_coordinator_took_and_kept() {
    let servers = Servers::new(b"reuse-analyzed", [64 << 20; 2]).await;
    let coordinator = ArtifactCache::new(64 << 20).unwrap();
    let session = || servers.session(&REUSE, &coordinator);
    let plan = total(&servers.scan);
    let (rows, first) = servers.analyzed(&session(), &plan, true).await;
    assert_eq!(rows, [[8128]]);
    // The part above the stage kept the total, which the stage computed.
    let ran = first.plan().unwrap();
    let part = first_of::<ReuseRowsExec>(&ran);
    assert_eq!(count_of(&part, "rows_kept"), Some(1));
    assert!(!first.not_run().contains(&first_of::<GatherExec>(&ran)));
    // The same query takes the total, which the part says, and starts no task of the stage,
    // which is recorded as not run.
    let (rows, second) = servers.analyzed(&session(), &plan, true).await;
    assert_eq!(rows, [[8128]]);
    let ran = second.plan().unwrap();
    let part = first_of::<ReuseRowsExec>(&ran);
    assert_eq!(
        (count_of(&part, "rows_reused"), count_of(&part, "rows_kept")),
        (Some(1), None)
    );
    assert_eq!(
        nodes_that_ran(&second, part.children()[0]),
        Vec::<String>::new()
    );
    assert_eq!(coordinator.stats().hits, 1);
    // The rows of a query that orders the total are its own: the query keeps them, and then
    // takes them and runs no plan.
    let v = Arc::new(Column::new("v", 0));
    let ordering = LexOrdering::new(vec![PhysicalSortExpr::new_default(v)]).unwrap();
    let ordered: Arc<dyn ExecutionPlan> = Arc::new(SortExec::new(ordering, plan));
    let (rows, third) = servers.analyzed(&session(), &ordered, true).await;
    assert_eq!(rows, [[8128]]);
    let of_query = |analysis: &JobAnalysis, name: &str| {
        let metrics = analysis.metrics().clone_inner();
        metrics.sum_by_name(name).map(|count| count.as_usize())
    };
    assert_eq!(of_query(&third, "rows_kept"), Some(1));
    assert!(third.plan().is_some());
    let (rows, fourth) = servers.analyzed(&session(), &ordered, true).await;
    assert_eq!(rows, [[8128]]);
    assert_eq!(of_query(&fourth, "rows_reused"), Some(1));
    assert!(fourth.plan().is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn explain_analyze_waits_for_no_stage_under_rows_it_took() {
    let servers = Servers::new(b"reuse-explained", [64 << 20; 2]).await;
    let coordinator = ArtifactCache::new(64 << 20).unwrap();
    let background = BackgroundOptions {
        runtime: Handle::current(),
        scan_bytes_threshold: u64::MAX,
        max_waiting: 1,
    };
    let runner = DistributedJobRunnerFactory::new(Some(servers.cluster.clone()), background)
        .create("reuse".into())
        .unwrap();
    let plan = total(&servers.scan);
    let explain = async || {
        let session = servers.session(&REUSE, &coordinator);
        let plan = reset_for_rerun(Arc::clone(&plan)).unwrap();
        let analysis = Arc::new(JobAnalysis::default());
        let started = std::time::Instant::now();
        let analyzed = runner.analyze_reusing(&session, plan, Arc::clone(&analysis));
        let analyzed = tokio::time::timeout(SOON, analyzed).await.unwrap().unwrap();
        (analyzed.elsewhere.unwrap(), started.elapsed(), analysis)
    };
    // The stages compute the total, which the part above them keeps, and show what they measured.
    let (first, _, analysis) = explain().await;
    let ran = analysis.plan().unwrap();
    assert!(!analysis.not_run().contains(&first_of::<GatherExec>(&ran)));
    assert!(first.contains("Task on worker"), "{first}");
    assert!(!first.contains("sent no metrics"), "{first}");
    // The same query takes the total and starts no stage, so it waits for no stage's metrics.
    let (second, took, analysis) = explain().await;
    let ran = analysis.plan().unwrap();
    assert_eq!(
        count_of(&first_of::<ReuseRowsExec>(&ran), "rows_reused"),
        Some(1)
    );
    assert!(analysis.not_run().contains(&first_of::<GatherExec>(&ran)));
    assert!(second.contains("on workers: none ran"), "{second}");
    assert!(!second.contains("Task on worker"), "{second}");
    assert!(!second.contains("sent no metrics"), "{second}");
    assert!(took < Duration::from_secs(2), "{took:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_query_that_a_server_without_workers_analyzes_records_what_it_took_and_kept() {
    let servers = Servers::new(b"reuse-analyzed-alone", [64 << 20; 2]).await;
    let kept = ArtifactCache::new(64 << 20).unwrap();
    let session = || {
        let session = SessionContext::new_with_config(config(&REUSE, &kept));
        let files = Arc::clone(&servers.gate) as Arc<dyn ObjectStore>;
        session
            .runtime_env()
            .register_object_store(url().as_ref(), files);
        session
    };
    let plan = total(&servers.scan);
    let (rows, first) = servers.analyzed(&session(), &plan, false).await;
    assert_eq!(rows, [[8128]]);
    let ran = first.plan().unwrap();
    // The node above the total kept it, and the one above the sums under it kept those.
    let part = first_of::<ReuseRowsExec>(&ran);
    assert_eq!(count_of(&part, "rows_kept"), Some(1));
    assert_eq!(kept.stats().stored, 2);
    assert!(!first.not_run().contains(&part));
    let kept_first = kept.stats();
    let (rows, second) = servers.analyzed(&session(), &plan, false).await;
    assert_eq!(rows, [[8128]]);
    let ran = second.plan().unwrap();
    let part = first_of::<ReuseRowsExec>(&ran);
    assert_eq!(count_of(&part, "rows_reused"), Some(1));
    // Nothing under the part ran: not the aggregation, nor the scan of the files.
    assert_eq!(
        nodes_that_ran(&second, part.children()[0]),
        Vec::<String>::new()
    );
    assert_eq!(kept.stats().hits, kept_first.hits + 1);
    assert_eq!(servers.reuse(), [(0, 0), (0, 0)]);
}

/// The options of a session that evaluates first a part that a query computes more than once,
/// however few bytes it reads, if `on`; with `max_bytes` of its rows at most.
fn repeated_parts_options(on: bool, max_bytes: &'static str) -> [(&'static str, &'static str); 4] {
    [
        ("lakeserve.reuse.enabled", "false"),
        ("lakeserve.distributed.build_once_min_bytes", "0"),
        (
            "lakeserve.distributed.repeated_parts",
            if on { "true" } else { "false" },
        ),
        ("lakeserve.distributed.repeated_parts_max_bytes", max_bytes),
    ]
}

/// The [`sums`] joined to the sums joined to the rows of `scan`, by their keys.
fn repeated_sums(scan: &Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
    joined(&sums(scan), &joined(&sums(scan), scan, 0), 0)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_part_that_a_query_computes_twice_is_evaluated_once_for_both_copies() {
    use std::sync::atomic::Ordering;
    let servers = Servers::new(b"repeated-parts", [64 << 20; 2]).await;
    let kept = nothing();
    // The sums joined to themselves joined to the rows: two copies of one part, on stages of
    // their own, and a scan that the query reads besides them.
    let plan = repeated_sums(&servers.scan);
    let off = servers.session(&repeated_parts_options(false, "268435456"), &kept);
    let expected = servers.executed(&off, &plan).await;
    assert_eq!(expected.len(), 128);
    let (evaluated, replaced) = (
        REPEATED_PARTS.evaluated.load(Ordering::Relaxed),
        REPEATED_PARTS.copies_replaced.load(Ordering::Relaxed),
    );
    let on = servers.session(&repeated_parts_options(true, "268435456"), &kept);
    assert_eq!(servers.executed(&on, &plan).await, expected);
    assert!(REPEATED_PARTS.evaluated.load(Ordering::Relaxed) > evaluated);
    assert!(REPEATED_PARTS.copies_replaced.load(Ordering::Relaxed) >= replaced + 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_part_that_drops_the_keys_its_rows_are_hashed_by_is_evaluated_once() {
    use std::sync::atomic::Ordering;
    let servers = Servers::new(b"repeated-parts-keyless", [64 << 20; 2]).await;
    let kept = nothing();
    // The sums that pass a filter, without the keys that the workers grouped them by, as TPC-DS
    // q23 reads the items sold often: no node above the filter can name what hashed its rows.
    let scan = servers.scan_of(4..12);
    let passed = || -> Arc<dyn ExecutionPlan> {
        let sums = sums(&scan);
        let v = Arc::new(Column::new_with_schema("v", &sums.schema()).unwrap());
        let some = BinaryExpr::new(v, Operator::Gt, lit(0i64));
        let filter = FilterExecBuilder::new(Arc::new(some), sums)
            .apply_projection(Some(vec![1]))
            .unwrap();
        Arc::new(filter.build().unwrap())
    };
    let copies = [passed(), passed()];
    // The query makes another column of each copy, so that nothing above them is equal, and
    // reads a scan besides them, which keeps it on the workers.
    let joinable = |copy: &Arc<dyn ExecutionPlan>, name: &str| -> Arc<dyn ExecutionPlan> {
        let v = Arc::new(Column::new_with_schema("v", &copy.schema()).unwrap());
        let key = Arc::new(BinaryExpr::new(v, Operator::Modulo, lit(7i64)));
        let expr = vec![(key as PhysicalExprRef, name.to_string())];
        Arc::new(ProjectionExec::try_new(expr, Arc::clone(copy)).unwrap())
    };
    let (a, b) = (joinable(&copies[0], "a"), joinable(&copies[1], "b"));
    let plan = joined(&a, &joined(&b, &scan, 0), 0);
    let off = servers.session(&repeated_parts_options(false, "268435456"), &kept);
    let expected = servers.executed(&off, &plan).await;
    assert!(!expected.is_empty());
    let on = servers.session(&repeated_parts_options(true, "268435456"), &kept);
    // The filters are the copies, and not only the sums below them.
    let options = on.state_ref().read().config().options().clone();
    let parts = repeated_parts(&plan, &options, &|_| false).unwrap();
    assert_eq!(parts.len(), 2);
    assert!(copies.iter().all(|copy| parts.contains_key(&node_id(copy))));
    let replaced = REPEATED_PARTS.copies_replaced.load(Ordering::Relaxed);
    assert_eq!(servers.executed(&on, &plan).await, expected);
    assert!(REPEATED_PARTS.copies_replaced.load(Ordering::Relaxed) >= replaced + 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_joins_that_build_on_a_part_collect_its_rows_and_run_on_the_workers() {
    let servers = Servers::new(b"repeated-parts-collected", [64 << 20; 2]).await;
    let kept = nothing();
    // Partitioned joins that build on the copies of the sums, hashed by their keys: other files
    // than the tests above, so that what those evaluated or let go of this one does not skip.
    let plan = repeated_sums(&servers.scan_of(8..16));
    let off = servers.session(&repeated_parts_options(false, "268435456"), &kept);
    let expected = servers.executed(&off, &plan).await;
    let on = servers.session(&repeated_parts_options(true, "268435456"), &kept);
    let (rows, analysis) = servers.analyzed(&on, &plan, true).await;
    assert_eq!(rows, expected);
    // The joins collect the rows of the part, which no stage could hash for them, and run in
    // the workers' stages rather than on the coordinator over gathered rows.
    let ran = analysis.plan().unwrap();
    assert_eq!(
        crate::planner::coordinator_residue(&ran).unwrap(),
        Vec::<String>::new()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_part_whose_rows_pass_the_cap_is_let_go_and_its_copies_run_as_planned() {
    use std::sync::atomic::Ordering;
    let servers = Servers::new(b"repeated-parts-cap", [64 << 20; 2]).await;
    let kept = nothing();
    // Sums over other files than the test above, so that what one let go of the other does
    // not skip.
    let plan = repeated_sums(&servers.scan_of(0..8));
    let off = servers.session(&repeated_parts_options(false, "1"), &kept);
    let expected = servers.executed(&off, &plan).await;
    let let_go = REPEATED_PARTS.let_go.load(Ordering::Relaxed);
    let on = servers.session(&repeated_parts_options(true, "1"), &kept);
    assert_eq!(servers.executed(&on, &plan).await, expected);
    assert!(REPEATED_PARTS.let_go.load(Ordering::Relaxed) > let_go);
    // The process remembers the part it let go of, and runs its copies as planned at once.
    let let_go = REPEATED_PARTS.let_go.load(Ordering::Relaxed);
    assert_eq!(servers.executed(&on, &plan).await, expected);
    assert_eq!(REPEATED_PARTS.let_go.load(Ordering::Relaxed), let_go);
}
