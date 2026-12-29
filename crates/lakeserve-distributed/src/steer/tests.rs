#![expect(clippy::unwrap_used)]

//! Steered scans on real workers: every row is read once however the pieces move, a slow worker
//! gives pieces to the others, and no query waits on a scan that stopped early.

use std::fmt::{Display, Formatter};
use std::sync::Arc;
use std::time::{Duration, Instant};

use datafusion::arrow::array::{Int64Array, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::{FileScanConfigBuilder, ParquetSource};
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::functions_aggregate::sum::sum_udaf;
use datafusion::object_store::memory::InMemory;
use datafusion::object_store::path::Path;
use datafusion::object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::physical_expr::Partitioning;
use datafusion::physical_expr::aggregate::{AggregateExprBuilder, AggregateFunctionExpr};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::limit::GlobalLimitExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{ExecutionPlan, collect};
use datafusion::prelude::{SessionConfig, SessionContext};
use futures::stream::BoxStream;
use lakeserve_execution::options::default_session_options;
use lakeserve_mesh::{Coordinator, MeshCompression, MeshError, Secret};
use tokio::runtime::Handle;
use tokio::task::{AbortHandle, JoinSet};

use crate::cluster::Cluster;
use crate::gather::GatherExec;
use crate::planner::{Distributed, distribute};
use crate::query::QueryEnd;
use crate::steer::broker::Ledger;
use crate::worker::{WorkerOptions, run_worker};

const SOON: Duration = Duration::from_secs(20);

/// Rows per file.
const ROWS: i64 = 512;

/// A store that waits `delay` before each read: a worker that is slow, as one that shares its
/// host with other work, or that reads from farther away.
#[derive(Debug)]
struct Slow {
    files: Arc<InMemory>,
    delay: Duration,
}

impl Display for Slow {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "Slow({:?})", self.delay)
    }
}

#[async_trait::async_trait]
impl ObjectStore for Slow {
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
        if !self.delay.is_zero() {
            tokio::time::sleep(self.delay).await;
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

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("v", DataType::Int64, true),
    ]))
}

fn url() -> ObjectStoreUrl {
    ObjectStoreUrl::parse("memory://source").unwrap()
}

/// The file numbered `file`: rows `(i % 8, i)` for its `ROWS` values of `i`.
fn file_bytes(file: i64) -> Vec<u8> {
    let rows = file * ROWS..(file + 1) * ROWS;
    let batch = RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from_iter_values(rows.clone().map(|i| i % 8))),
            Arc::new(Int64Array::from_iter_values(rows)),
        ],
    )
    .unwrap();
    let mut writer = ArrowWriter::try_new(Vec::new(), schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.into_inner().unwrap()
}

/// Options that steer every scan the planner may, and move pieces at the least gain.
const STEERED: [(&str, &str); 6] = [
    ("lakeserve.distributed.single_worker_threshold", "0"),
    ("lakeserve.distributed.scan_partitions_per_core", "1"),
    ("lakeserve.distributed.dynamic_scans_min_bytes", "0"),
    ("lakeserve.distributed.dynamic_scans_tail", "0.5"),
    ("lakeserve.distributed.dynamic_scans_cold_us", "0"),
    ("lakeserve.distributed.dynamic_scans_cold_percent", "100"),
];

fn session(options: &[(&str, &str)], store: Arc<dyn ObjectStore>) -> SessionContext {
    let mut config = default_session_options();
    for (option, value) in options {
        config.set(option, value).unwrap();
    }
    let session = SessionContext::new_with_config(SessionConfig::from(config));
    session
        .runtime_env()
        .register_object_store(url().as_ref(), store);
    session
}

/// A coordinator and workers over a table of files that only the workers hold; each worker
/// reads its store with the delay `delays` gives it.
struct Servers {
    cluster: Cluster,
    files: Vec<PartitionedFile>,
    workers: JoinSet<Result<(), MeshError>>,
    /// Each worker's task, in the order of the delays: aborting one loses that worker.
    handles: Vec<AbortHandle>,
}

impl Servers {
    async fn new(name: &[u8], delays: &[Duration], files: usize) -> Self {
        let stored = Arc::new(InMemory::new());
        let mut entries = vec![];
        for file in 0..files {
            let bytes = file_bytes(file as i64);
            let path = format!("input/{file}.parquet");
            entries.push(PartitionedFile::new(&path, bytes.len() as u64));
            stored.put(&Path::from(path), bytes.into()).await.unwrap();
        }
        let secret = Secret::new(name);
        let (coordinator, address) =
            Coordinator::bind("127.0.0.1:0", secret.clone(), Handle::current())
                .await
                .unwrap();
        let mut membership = coordinator.membership();
        let mut workers = JoinSet::new();
        let mut handles = vec![];
        for (index, delay) in delays.iter().enumerate() {
            let store = Arc::new(Slow {
                files: Arc::clone(&stored),
                delay: *delay,
            });
            let options = WorkerOptions {
                id: format!("steer-{index}"),
                coordinators: vec![address.to_string()],
                secret: secret.clone(),
                mesh_address: "127.0.0.1:0".parse().unwrap(),
                compression: MeshCompression::None,
                connections_per_peer: 1,
                mesh: Handle::current(),
                background: Handle::current(),
            };
            handles.push(workers.spawn(run_worker(session(&[], store).state(), options)));
        }
        let count = delays.len();
        tokio::time::timeout(
            Duration::from_secs(10),
            membership.wait_for(|membership| membership.workers.len() == count),
        )
        .await
        .unwrap()
        .unwrap();
        Self {
            cluster: Cluster::new(coordinator),
            files: entries,
            workers,
            handles,
        }
    }

    fn scan(&self) -> Arc<dyn ExecutionPlan> {
        let config = FileScanConfigBuilder::new(url(), Arc::new(ParquetSource::new(schema())))
            .with_file_group(self.files.iter().cloned().collect())
            .build();
        DataSourceExec::from_data_source(config)
    }

    /// Places `plan` for a session with `options` and runs it: its rows, and the ledgers of its
    /// steered scans once it ran.
    async fn run(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        options: &[(&str, &str)],
    ) -> (Vec<RecordBatch>, Vec<Ledger>) {
        let context = session(options, Arc::new(InMemory::new()));
        let placed = distribute(&self.cluster, plan, context.state().config())
            .map(Distributed::into_plan)
            .unwrap()
            .unwrap();
        let ended = QueryEnd::of(&self.cluster, &placed).unwrap();
        let batches = tokio::time::timeout(SOON, collect(Arc::clone(&placed), context.task_ctx()))
            .await
            .unwrap()
            .unwrap();
        let ledgers = ledgers(&placed);
        drop(ended);
        (batches, ledgers)
    }
}

impl Drop for Servers {
    fn drop(&mut self) {
        self.workers.abort_all();
    }
}

/// The ledgers of the steered scans of the gathers of `plan`.
fn ledgers(plan: &Arc<dyn ExecutionPlan>) -> Vec<Ledger> {
    let mut brokers = vec![];
    plan.apply(|node| {
        if let Some(gather) = node.downcast_ref::<GatherExec>() {
            for task in gather.tasks() {
                for steered in &task.steering {
                    if !brokers.iter().any(|known: &Arc<crate::steer::ScanBroker>| {
                        Arc::ptr_eq(known, &steered.broker)
                    }) {
                        brokers.push(Arc::clone(&steered.broker));
                    }
                }
            }
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .unwrap();
    brokers.iter().map(|broker| broker.ledger()).collect()
}

/// The values of column `column` of `batches`, sorted.
fn values(batches: &[RecordBatch], column: usize) -> Vec<i64> {
    let mut values: Vec<i64> = batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(column)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .to_vec()
        })
        .collect();
    values.sort_unstable();
    values
}

/// Enough files that each worker's share holds several pieces per stream, as many as the
/// worker's cores make.
fn files_for(workers: usize) -> usize {
    #[expect(clippy::disallowed_methods, reason = "the workers run in this process")]
    let cores = std::thread::available_parallelism().map_or(2, |n| n.get());
    workers * cores * 4
}

fn sum_of(column: &str, index: usize) -> Arc<AggregateFunctionExpr> {
    Arc::new(
        AggregateExprBuilder::new(sum_udaf(), vec![Arc::new(Column::new(column, index))])
            .schema(schema())
            .alias(format!("sum({column})"))
            .build()
            .unwrap(),
    )
}

/// `sum(v)` of `input` by `k`, partial on the workers.
fn sum_by_k(input: Arc<dyn ExecutionPlan>, hashed: bool) -> Arc<dyn ExecutionPlan> {
    let group = PhysicalGroupBy::new_single(vec![(Arc::new(Column::new("k", 0)), "k".into())]);
    let partial = Arc::new(
        AggregateExec::try_new(
            AggregateMode::Partial,
            group.clone(),
            vec![sum_of("v", 1)],
            vec![None],
            Arc::clone(&input),
            schema(),
        )
        .unwrap(),
    );
    let combined: Arc<dyn ExecutionPlan> = match hashed {
        true => Arc::new(
            RepartitionExec::try_new(
                partial,
                Partitioning::Hash(vec![Arc::new(Column::new("k", 0))], 4),
            )
            .unwrap(),
        ),
        false => Arc::new(CoalescePartitionsExec::new(partial)),
    };
    let mode = match hashed {
        true => AggregateMode::FinalPartitioned,
        false => AggregateMode::Final,
    };
    let last = Arc::new(
        AggregateExec::try_new(
            mode,
            group.as_final(),
            vec![sum_of("v", 1)],
            vec![None],
            combined,
            schema(),
        )
        .unwrap(),
    );
    match hashed {
        true => Arc::new(CoalescePartitionsExec::new(last)),
        false => last,
    }
}

/// Each `k`'s sum of the values `0..rows` whose `i % 8` is `k`.
fn expected_sums(rows: i64) -> Vec<i64> {
    let mut sums = vec![0; 8];
    for i in 0..rows {
        sums[(i % 8) as usize] += i;
    }
    sums.sort_unstable();
    sums
}

fn assert_once(ledgers: &[Ledger]) {
    assert!(!ledgers.is_empty(), "no scan was steered");
    for ledger in ledgers {
        assert!(ledger.once, "{ledger:?}");
        assert_eq!(ledger.tail, 0, "{ledger:?}");
        assert!(ledger.done.iter().all(|done| *done), "{ledger:?}");
    }
}

/// Whether a piece moved away from the task it was planned for: one holds fewer than its plan
/// and its tail.
fn moved(ledgers: &[Ledger]) -> bool {
    ledgers.iter().any(|ledger| {
        ledger
            .held
            .iter()
            .zip(&ledger.planned)
            .any(|(held, planned)| held < planned)
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_row_is_read_once_while_a_slow_worker_gives_up_pieces() {
    // Slow enough that moving a piece pays even where other work slows the other workers too.
    let delays = [Duration::from_millis(100), Duration::ZERO, Duration::ZERO];
    let files = files_for(delays.len());
    let servers = Servers::new(b"steer-rows", &delays, files).await;
    let plan = Arc::new(CoalescePartitionsExec::new(servers.scan()));
    let (batches, ledgers) = servers.run(plan, &STEERED).await;
    let rows = files as i64 * ROWS;
    assert_eq!(values(&batches, 1), (0..rows).collect::<Vec<_>>());
    assert_once(&ledgers);
    // The slow worker's task ends with fewer pieces than were planned for it, the others with
    // more.
    let ledger = &ledgers[0];
    assert_eq!(ledger.held.iter().sum::<usize>(), ledger.pieces);
    assert!(moved(&ledgers), "no piece moved: {ledgers:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_plan_executed_again_reads_every_row_once_again() {
    // As the term of a recursive query runs each round: each run of a task is a new one, that
    // reads what the ledger holds for it.
    let delays = [Duration::from_millis(15), Duration::ZERO, Duration::ZERO];
    let files = files_for(delays.len());
    let servers = Servers::new(b"steer-again", &delays, files).await;
    let plan: Arc<dyn ExecutionPlan> = Arc::new(CoalescePartitionsExec::new(servers.scan()));
    let context = session(&STEERED, Arc::new(InMemory::new()));
    let placed = distribute(&servers.cluster, plan, context.state().config())
        .map(Distributed::into_plan)
        .unwrap()
        .unwrap();
    let ended = QueryEnd::of(&servers.cluster, &placed).unwrap();
    let rows = files as i64 * ROWS;
    for run in 0..3 {
        let batches = tokio::time::timeout(SOON, collect(Arc::clone(&placed), context.task_ctx()))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            values(&batches, 1),
            (0..rows).collect::<Vec<_>>(),
            "run {run}"
        );
        let ledgers = ledgers(&placed);
        assert_once(&ledgers);
        assert!(
            ledgers[0].instances.iter().all(|i| *i == run),
            "{ledgers:?}"
        );
    }
    drop(ended);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sums_are_exact_however_the_pieces_move() {
    let delays = [
        Duration::from_millis(5),
        Duration::from_millis(1),
        Duration::ZERO,
    ];
    let files = files_for(delays.len());
    let servers = Servers::new(b"steer-sums", &delays, files).await;
    let rows = files as i64 * ROWS;
    for tail in ["0", "0.25", "1"] {
        for hashed in [false, true] {
            let mut options = STEERED.to_vec();
            options.push(("lakeserve.distributed.dynamic_scans_tail", tail));
            let (batches, ledgers) = servers
                .run(sum_by_k(servers.scan(), hashed), &options)
                .await;
            assert_eq!(
                values(&batches, 1),
                expected_sums(rows),
                "tail {tail}, hashed {hashed}"
            );
            assert_once(&ledgers);
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_steered_scans_of_one_stage_each_read_their_rows_once() {
    let delays = [Duration::from_millis(5), Duration::ZERO];
    let files = files_for(delays.len());
    let servers = Servers::new(b"steer-union", &delays, files).await;
    let union = UnionExec::try_new(vec![servers.scan(), servers.scan()]).unwrap();
    let plan = Arc::new(CoalescePartitionsExec::new(union));
    let (batches, ledgers) = servers.run(plan, &STEERED).await;
    let rows = files as i64 * ROWS;
    let mut expected: Vec<i64> = (0..rows).chain(0..rows).collect();
    expected.sort_unstable();
    assert_eq!(values(&batches, 1), expected);
    assert_once(&ledgers);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_limit_ends_the_query_without_waiting_for_the_slow_worker() {
    let delays = [Duration::from_millis(200), Duration::ZERO, Duration::ZERO];
    let files = files_for(delays.len());
    let servers = Servers::new(b"steer-limit", &delays, files).await;
    let plan = Arc::new(GlobalLimitExec::new(
        Arc::new(CoalescePartitionsExec::new(servers.scan())),
        0,
        Some(10),
    ));
    let started = Instant::now();
    let (batches, _) = servers.run(plan, &STEERED).await;
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 10);
    assert!(started.elapsed() < Duration::from_secs(20));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_scan_too_small_to_steer_is_placed_as_before() {
    let delays = [Duration::ZERO, Duration::ZERO];
    let servers = Servers::new(b"steer-small", &delays, 8).await;
    let plan = Arc::new(CoalescePartitionsExec::new(servers.scan()));
    let defaults = [("lakeserve.distributed.single_worker_threshold", "0")];
    let (batches, ledgers) = servers.run(plan, &defaults).await;
    assert_eq!(values(&batches, 1), (0..8 * ROWS).collect::<Vec<_>>());
    assert!(ledgers.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn turned_off_no_scan_is_steered() {
    let delays = [Duration::ZERO, Duration::ZERO];
    let files = files_for(delays.len());
    let servers = Servers::new(b"steer-off", &delays, files).await;
    let plan = Arc::new(CoalescePartitionsExec::new(servers.scan()));
    let mut options = STEERED.to_vec();
    options.push(("lakeserve.distributed.dynamic_scans", "false"));
    let (batches, ledgers) = servers.run(plan, &options).await;
    assert_eq!(
        values(&batches, 1),
        (0..files as i64 * ROWS).collect::<Vec<_>>()
    );
    assert!(ledgers.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_task_whose_worker_is_lost_mid_scan_reruns_what_it_held() {
    // Each read of the slow worker outlasts the time it is lost at: its task still reads.
    let delays = [Duration::from_secs(2), Duration::ZERO, Duration::ZERO];
    let files = files_for(delays.len());
    let servers = Servers::new(b"steer-lost", &delays, files).await;
    // The slow worker is lost while its task still reads, before the task passed on any of its
    // partial sums.
    let slow = servers.handles[0].clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(400)).await;
        slow.abort();
    });
    let (batches, ledgers) = servers.run(sum_by_k(servers.scan(), false), &STEERED).await;
    assert_eq!(values(&batches, 1), expected_sums(files as i64 * ROWS));
    assert_once(&ledgers);
    assert!(
        ledgers
            .iter()
            .any(|ledger| ledger.instances.iter().any(|run| *run > 0)),
        "no task reran: {ledgers:?}"
    );
}

/// The partitions of the first exchange that each task of the gathers of `plan` reads, by task.
fn owned_partitions(plan: &Arc<dyn ExecutionPlan>) -> Vec<usize> {
    let mut owned = vec![];
    plan.apply(|node| {
        if let Some(gather) = node.downcast_ref::<GatherExec>()
            && owned.is_empty()
        {
            owned = gather
                .tasks()
                .iter()
                .filter_map(|task| task.inputs.first().map(|input| input.partitions.len()))
                .collect();
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .unwrap();
    owned
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sums_are_exact_when_workers_own_unequal_shares_of_an_exchange() {
    let delays = [Duration::ZERO, Duration::ZERO, Duration::ZERO];
    let files = files_for(delays.len());
    let servers = Servers::new(b"owners-sums", &delays, files).await;
    servers.cluster.weigh_owners(vec![4.0, 1.0, 1.0]);
    let rows = files as i64 * ROWS;
    for options in [
        &STEERED[..],
        &[("lakeserve.distributed.single_worker_threshold", "0")],
    ] {
        let context = session(options, Arc::new(InMemory::new()));
        let placed = distribute(
            &servers.cluster,
            sum_by_k(servers.scan(), true),
            context.state().config(),
        )
        .map(Distributed::into_plan)
        .unwrap()
        .unwrap();
        let owned = owned_partitions(&placed);
        assert_eq!(owned.len(), 3, "{owned:?}");
        assert!(owned[0] >= 3 * owned[1], "{owned:?}");
        let (batches, _) = servers.run(sum_by_k(servers.scan(), true), options).await;
        assert_eq!(values(&batches, 1), expected_sums(rows));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_partitioned_join_finds_every_match_when_workers_own_unequal_shares() {
    use datafusion::physical_plan::joins::{HashJoinExecBuilder, PartitionMode};

    // Slow reads keep the probe side's producers writing once the join's filter arrives.
    let delays = [Duration::from_millis(30); 3];
    let files = files_for(delays.len());
    let servers = Servers::new(b"owners-join", &delays, files).await;
    servers.cluster.weigh_owners(vec![1.0, 3.0, 1.0]);
    let v = || Arc::new(Column::new("v", 1)) as Arc<dyn datafusion::physical_expr::PhysicalExpr>;
    let hashed = |plan: Arc<dyn ExecutionPlan>| -> Arc<dyn ExecutionPlan> {
        Arc::new(RepartitionExec::try_new(plan, Partitioning::Hash(vec![v()], 4)).unwrap())
    };
    // The rows of the first files, each joined to its row of the whole table by value.
    const BUILD_FILES: usize = 3;
    let config = FileScanConfigBuilder::new(url(), Arc::new(ParquetSource::new(schema())))
        .with_file_group(servers.files[..BUILD_FILES].iter().cloned().collect())
        .build();
    let build = DataSourceExec::from_data_source(config);
    let join = HashJoinExecBuilder::new(
        hashed(build),
        hashed(servers.scan()),
        vec![(v(), v())],
        datafusion::common::JoinType::Inner,
    )
    .with_partition_mode(PartitionMode::Partitioned)
    .build()
    .unwrap();
    let plan: Arc<dyn ExecutionPlan> = Arc::new(CoalescePartitionsExec::new(Arc::new(join)));
    // The join's runtime filter checks each probe row against the part of its partition's owner,
    // which the producers learn from the filter's use.
    let context = session(&STEERED, Arc::new(InMemory::new()));
    let placed = distribute(
        &servers.cluster,
        Arc::clone(&plan),
        context.state().config(),
    )
    .map(Distributed::into_plan)
    .unwrap()
    .unwrap();
    let mut owners = vec![];
    placed
        .apply(|node| {
            if let Some(gather) = node.downcast_ref::<GatherExec>() {
                for task in gather.tasks() {
                    owners.extend(
                        task.filter_uses
                            .iter()
                            .filter(|used| used.owners > 1)
                            .map(|used| used.partition_owners.len()),
                    );
                }
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
    assert!(
        !owners.is_empty() && owners.iter().all(|n| *n > 0),
        "{owners:?}"
    );
    let (batches, _) = servers.run(plan, &STEERED).await;
    let expected: Vec<i64> = (0..BUILD_FILES as i64 * ROWS).collect();
    assert_eq!(values(&batches, 3), expected);
}
