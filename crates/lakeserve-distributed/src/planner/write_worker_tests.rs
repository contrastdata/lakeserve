#![expect(clippy::unwrap_used)]

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use datafusion::arrow::array::{Int64Array, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::datasource::physical_plan::{FileScanConfigBuilder, ParquetSource};
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::object_store::memory::InMemory;
use datafusion::object_store::path::Path;
use datafusion::object_store::{ObjectStore, ObjectStoreExt};
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use datafusion::physical_expr::Partitioning;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::{ExecutionPlan, collect, execute_stream};
use datafusion::prelude::{SessionConfig, SessionContext};
use futures::{StreamExt, TryStreamExt};
use lakeserve_execution::options::default_session_options;
use lakeserve_iceberg::physical_plan::action_schema::decode_actions_and_meta_from_batch;
use lakeserve_iceberg::physical_plan::writer_completion::WriterCompletions;
use lakeserve_mesh::proto::StartTask;
use lakeserve_mesh::{Coordinator, FrameKind, MeshCompression, Secret};
use tokio::runtime::Handle;
use tokio::task::JoinSet;

use super::write_tests::{commit, writer, writer_with_options};
use super::*;
use crate::codec::StageCodec;
use crate::fingerprint::build_fingerprint;
use crate::ipc::BatchEncoder;
use crate::proto::decode_remote_physical_plan;
use crate::worker::{WorkerOptions, run_worker};

struct Fixture {
    source: Arc<InMemory>,
    output: Arc<InMemory>,
    scan: Arc<dyn ExecutionPlan>,
}

impl Fixture {
    async fn new() -> Self {
        let source = Arc::new(InMemory::new());
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, true)]));
        let mut files = Vec::new();
        for file in 0..16 {
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int64Array::from_iter_values(
                    file * 8..(file + 1) * 8,
                ))],
            )
            .unwrap();
            let mut writer = ArrowWriter::try_new(Vec::new(), Arc::clone(&schema), None).unwrap();
            writer.write(&batch).unwrap();
            let bytes = writer.into_inner().unwrap();
            let path = format!("input/{file}.parquet");
            files.push(PartitionedFile::new(&path, bytes.len() as u64));
            source.put(&Path::from(path), bytes.into()).await.unwrap();
        }
        let config = FileScanConfigBuilder::new(
            ObjectStoreUrl::parse("memory://source").unwrap(),
            Arc::new(ParquetSource::new(schema)),
        )
        .with_file_group(files.into_iter().collect())
        .build();
        Self {
            source,
            output: Arc::new(InMemory::new()),
            scan: DataSourceExec::from_data_source(config),
        }
    }

    fn session(&self, on_worker: bool, threshold: u64) -> SessionContext {
        let mut options = default_session_options();
        options
            .set(
                "lakeserve.distributed.single_worker_threshold",
                &threshold.to_string(),
            )
            .unwrap();
        let session = SessionContext::new_with_config(SessionConfig::from(options));
        let source: Arc<dyn ObjectStore> = if on_worker {
            self.source.clone()
        } else {
            Arc::new(InMemory::new())
        };
        session.runtime_env().register_object_store(
            ObjectStoreUrl::parse("memory://source").unwrap().as_ref(),
            source,
        );
        session.runtime_env().register_object_store(
            ObjectStoreUrl::local_filesystem().as_ref(),
            self.output.clone(),
        );
        session
    }

    async fn read_files(&self, paths: impl IntoIterator<Item = String>) -> Vec<i64> {
        let mut rows = Vec::new();
        for path in paths {
            let path = Path::from(path.strip_prefix("file:///").unwrap_or(&path));
            let bytes = self.output.get(&path).await.unwrap().bytes().await.unwrap();
            let reader = ParquetRecordBatchReaderBuilder::try_new(bytes)
                .unwrap()
                .build()
                .unwrap();
            for batch in reader {
                let batch = batch.unwrap();
                rows.extend(
                    batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap()
                        .values()
                        .iter()
                        .copied(),
                );
            }
        }
        rows.sort_unstable();
        rows
    }
}

fn assert_worker_writers(plan: &Arc<dyn ExecutionPlan>) {
    let mut gathers = 0;
    plan.apply(|node| {
        assert!(!qualify::is_writer(node));
        if let Some(gather) = node.downcast_ref::<GatherExec>() {
            assert_eq!(effects(gather.stage()).unwrap(), Effects::Staged);
            gathers += 1;
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .unwrap();
    assert_eq!(gathers, 1);
}

#[tokio::test]
async fn real_workers_write_leaf_and_hash_stages_before_coordinator_commit() {
    for (hash, buffered) in [(false, false), (true, false), (true, true)] {
        let fixture = Fixture::new().await;
        let secret = Secret::new(b"writer-execution");
        let (coordinator, address) =
            Coordinator::bind("127.0.0.1:0", secret.clone(), Handle::current())
                .await
                .unwrap();
        let mut membership = coordinator.membership();
        let mut workers = JoinSet::new();
        for id in ["writer-a", "writer-b"] {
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
            workers.spawn(run_worker(fixture.session(true, 0).state(), options));
        }
        tokio::time::timeout(
            Duration::from_secs(10),
            membership.wait_for(|membership| membership.workers.len() == 2),
        )
        .await
        .unwrap()
        .unwrap();
        let cluster = Cluster::new(coordinator);
        let context = fixture.session(false, 0);
        let partitioning = if hash {
            Partitioning::Hash(vec![Arc::new(Column::new("a", 0))], 3)
        } else {
            Partitioning::RoundRobinBatch(3)
        };
        let input: Arc<dyn ExecutionPlan> = if hash {
            Arc::new(
                RepartitionExec::try_new(
                    Arc::clone(&fixture.scan),
                    Partitioning::Hash(vec![Arc::new(Column::new("a", 0))], 16),
                )
                .unwrap(),
            )
        } else {
            Arc::clone(&fixture.scan)
        };
        let mut state = context.state();
        let plan = if buffered {
            let batches = (0..4)
                .map(|i| {
                    RecordBatch::try_new(
                        fixture.scan.schema(),
                        vec![Arc::new(Int64Array::from_iter_values(i * 32..(i + 1) * 32))],
                    )
                    .unwrap()
                })
                .collect::<Vec<_>>();
            let source: Arc<dyn ExecutionPlan> =
                MemorySourceConfig::try_new_exec(&[batches], fixture.scan.schema(), None).unwrap();
            state
                .config_mut()
                .options_mut()
                .set("lakeserve.distributed.buffered_write_min_size", "1")
                .unwrap();
            let ordinary = commit(writer(Arc::clone(&source), partitioning.clone()));
            assert!(matches!(
                distribute(&cluster, ordinary, state.config()).unwrap(),
                Distributed::Unplaced(..)
            ));
            commit(writer_with_options(
                source,
                partitioning,
                lakeserve_iceberg::physical_plan::IcebergWriterExecOptions {
                    buffered_writer_id: Some(uuid::Uuid::new_v4()),
                    ..Default::default()
                },
            ))
        } else {
            commit(writer(input, partitioning))
        };
        let placed = distribute(&cluster, plan, state.config())
            .map(Distributed::into_plan)
            .unwrap()
            .unwrap();
        assert!(placed.is::<lakeserve_iceberg::physical_plan::IcebergCommitExec>());
        assert_worker_writers(&placed);
        let ended = crate::query::QueryEnd::of(&cluster, &placed).unwrap();
        let result =
            tokio::time::timeout(Duration::from_secs(30), collect(placed, context.task_ctx()))
                .await
                .unwrap()
                .unwrap();
        assert!(!result.is_empty());
        drop(ended);
        let files = fixture
            .output
            .list(None)
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert!(
            files
                .iter()
                .any(|file| file.location.as_ref().ends_with(".metadata.json"))
        );
        let paths = files
            .into_iter()
            .filter(|file| file.location.as_ref().ends_with(".parquet"))
            .map(|file| file.location.to_string());
        assert_eq!(
            fixture.read_files(paths).await,
            (0..128).collect::<Vec<_>>()
        );
        workers.abort_all();
    }
}

/// The policy of a query run again after running out of memory.
fn retry() -> QueryPolicy {
    QueryPolicy {
        memory_retry: true,
        ..QueryPolicy::default()
    }
}

#[tokio::test]
async fn failed_worker_attempts_do_not_publish_their_data_files() {
    retry_writer(false).await;
}

#[tokio::test]
async fn buffered_writer_replays_its_source_and_preserves_planned_completions() {
    retry_writer(true).await;
}

async fn retry_writer(buffered: bool) {
    let fixture = Fixture::new().await;
    let secret = Secret::new(b"writer-fault");
    let (coordinator, address) =
        Coordinator::bind("127.0.0.1:0", secret.clone(), Handle::current())
            .await
            .unwrap();
    let fail = Arc::new(AtomicBool::new(true));
    let attempts = Arc::new(AtomicUsize::new(0));
    // The requests that carried the coordinator's policy, for a stage of the query.
    let with_policy = Arc::new(AtomicUsize::new(0));
    let mut workers = JoinSet::new();
    for index in 0..2 {
        let mut info = crate::test::worker(&format!("writer-{index}"), 2);
        info.build_fingerprint = build_fingerprint();
        let mut registration = lakeserve_mesh::register(address, &secret, info, &Handle::current())
            .await
            .unwrap();
        let context = fixture.session(true, 0).task_ctx();
        let (fail, attempts) = (Arc::clone(&fail), Arc::clone(&attempts));
        let with_policy = Arc::clone(&with_policy);
        workers.spawn(async move {
            while let Some(control) = registration.control.recv().await {
                if control.frame.kind != FrameKind::StartTask {
                    continue;
                }
                attempts.fetch_add(1, Ordering::SeqCst);
                let request = control.frame.decode_message::<StartTask>().unwrap();
                if crate::query::decode_policy(request.policy.as_ref()) == retry()
                    && crate::query::decode_role(request.role)
                        == if buffered {
                            Role::WorkerWhole
                        } else {
                            Role::WorkerStage
                        }
                {
                    with_policy.fetch_add(1, Ordering::SeqCst);
                }
                let plan =
                    decode_remote_physical_plan(&context, &StageCodec, &request.plan).unwrap();
                let plan = if buffered {
                    assert!(request.input_bytes > 1 << 20);
                    assert!(request.plan.len() < 32 << 10);
                    let input = control
                        .stream
                        .as_ref()
                        .unwrap()
                        .request_input()
                        .await
                        .unwrap();
                    crate::write_input::bind(plan, input).unwrap()
                } else {
                    plan
                };
                let mut completions = WriterCompletions::for_plan(&plan).unwrap();
                let mut output = execute_stream(plan, Arc::clone(&context)).unwrap();
                let mut sender = control.stream;
                while let Some(batch) = output.next().await {
                    let batch = batch.unwrap();
                    for meta in decode_actions_and_meta_from_batch(&batch).unwrap().2 {
                        completions.observe(&meta).unwrap();
                    }
                    let encoded = BatchEncoder::new(MeshCompression::None)
                        .encode(&batch)
                        .unwrap();
                    sender.as_mut().unwrap().send(encoded).await.unwrap();
                    if fail.swap(false, Ordering::SeqCst) {
                        drop(sender.take());
                        break;
                    }
                }
                if let Some(sender) = sender {
                    completions.finish().unwrap();
                    sender.finish().await.unwrap();
                }
            }
        });
    }
    let cluster = Cluster::new(coordinator);
    // A rerun after running out of memory: its workers' writers spill as the coordinator's do.
    let mut state = fixture.session(false, 0).state();
    retry().install(state.config_mut());
    let n = if buffered { 160_000 } else { 128 };
    let plan = if buffered {
        let values = Arc::new(Int64Array::from_iter_values(0..n));
        let batch = RecordBatch::try_new(fixture.scan.schema(), vec![values]).unwrap();
        let source =
            MemorySourceConfig::try_new_exec(&[vec![batch]], fixture.scan.schema(), None).unwrap();
        let plan = writer_with_options(
            source,
            Partitioning::RoundRobinBatch(3),
            lakeserve_iceberg::physical_plan::IcebergWriterExecOptions {
                buffered_writer_id: Some(uuid::Uuid::new_v4()),
                ..Default::default()
            },
        );
        let options = DistributedOptions {
            buffered_write_min_size: Some(u64::MAX),
            ..Default::default()
        };
        assert!(write::Buffered::of(&plan, &options).is_none());
        assert!(write::Buffered::of(&plan, &DistributedOptions::default()).is_none());

        // An isolated append, then a second writer with workers idle, then
        // the same choice once both workers have filled their two cores.
        let options = DistributedOptions {
            buffered_write_min_size: Some(1),
            ..Default::default()
        };
        assert!(keep_writer_here(&cluster, &plan, &options, 0, 2));
        assert!(!keep_writer_here(&cluster, &plan, &options, 1, 2));
        let busy = ["writer-0", "writer-1"].map(|id| cluster.load().start(id, 2));
        assert!(keep_writer_here(&cluster, &plan, &options, 1, 2));
        drop(busy);
        assert!(!keep_writer_here(&cluster, &plan, &options, 1, 2));
        state
            .config_mut()
            .options_mut()
            .set("lakeserve.distributed.buffered_write_min_size", "1")
            .unwrap();
        plan
    } else {
        writer(Arc::clone(&fixture.scan), Partitioning::RoundRobinBatch(3))
    };
    let mut completions = if buffered {
        WriterCompletions::for_plan(&plan).unwrap()
    } else {
        WriterCompletions::default()
    };
    let context = SessionContext::new_with_state(state);
    let placed = distribute(&cluster, plan, context.state().config())
        .map(Distributed::into_plan)
        .unwrap()
        .unwrap();
    assert_worker_writers(&placed);
    let batches =
        tokio::time::timeout(Duration::from_secs(30), collect(placed, context.task_ctx()))
            .await
            .unwrap()
            .unwrap();
    assert!(!fail.load(Ordering::SeqCst));
    let expected = if buffered { 2 } else { 3 };
    assert_eq!(attempts.load(Ordering::SeqCst), expected);
    // Every request, the one rerun on another worker too, ran with the query's policy.
    assert_eq!(with_policy.load(Ordering::SeqCst), expected);
    let mut paths = Vec::new();
    let mut rows = 0;
    for batch in batches {
        let (files, deletes, metadata) = decode_actions_and_meta_from_batch(&batch).unwrap();
        assert!(deletes.is_empty());
        paths.extend(files.into_iter().map(|file| file.file_path));
        for meta in metadata {
            rows += meta.row_count;
            completions.observe(&meta).unwrap();
        }
    }
    completions.finish().unwrap();
    assert_eq!(rows, n as u64);
    assert_eq!(paths.iter().collect::<HashSet<_>>().len(), paths.len());
    assert_eq!(fixture.read_files(paths).await, (0..n).collect::<Vec<_>>());
    workers.abort_all();
}

#[tokio::test]
async fn small_writes_stay_local_while_small_reads_still_ship() {
    let fixture = Fixture::new().await;
    let secret = Secret::new(b"small-write");
    let (coordinator, address) =
        Coordinator::bind("127.0.0.1:0", secret.clone(), Handle::current())
            .await
            .unwrap();
    let mut info = crate::test::worker("writer", 2);
    info.build_fingerprint = build_fingerprint();
    let _registration = lakeserve_mesh::register(address, &secret, info, &Handle::current())
        .await
        .unwrap();
    let cluster = Cluster::new(coordinator);
    let context = fixture.session(false, u64::MAX);
    let write = commit(writer(
        Arc::clone(&fixture.scan),
        Partitioning::RoundRobinBatch(3),
    ));
    assert!(
        distribute(&cluster, write, context.state().config())
            .map(Distributed::into_plan)
            .unwrap()
            .is_none()
    );
    let read = distribute(
        &cluster,
        Arc::clone(&fixture.scan),
        context.state().config(),
    )
    .map(Distributed::into_plan)
    .unwrap()
    .unwrap();
    assert!(read.is::<GatherExec>());
}

/// A read with storage credentials of its own stays on the coordinator, where its store is: the
/// same scan of a store the workers could read ships.
#[tokio::test]
async fn reads_with_storage_credentials_stay_local() {
    let fixture = Fixture::new().await;
    let secret = Secret::new(b"scoped-read");
    let (coordinator, address) =
        Coordinator::bind("127.0.0.1:0", secret.clone(), Handle::current())
            .await
            .unwrap();
    let mut info = crate::test::worker("reader", 2);
    info.build_fingerprint = build_fingerprint();
    let _registration = lakeserve_mesh::register(address, &secret, info, &Handle::current())
        .await
        .unwrap();
    let cluster = Cluster::new(coordinator);
    let context = fixture.session(false, u64::MAX);
    let (config, _) = parquet_scan(&fixture.scan).unwrap();
    let mut config = config.clone();
    config.object_store_url = ObjectStoreUrl::parse("s3+scoped-0000000000000001://bucket").unwrap();
    let scoped: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(config);
    assert!(reads_scoped_store(&scoped).unwrap());
    assert!(!reads_scoped_store(&fixture.scan).unwrap());
    let plan: Arc<dyn ExecutionPlan> = Arc::new(
        datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec::new(scoped),
    );
    assert!(matches!(
        distribute(&cluster, plan, context.state().config()).unwrap(),
        Distributed::Unplaced(Unplaced::ScopedStore, _)
    ));
    let read = distribute(
        &cluster,
        Arc::clone(&fixture.scan),
        context.state().config(),
    )
    .map(Distributed::into_plan)
    .unwrap()
    .unwrap();
    assert!(read.is::<GatherExec>());
}
