//! Joins whose stage splits their build side between the workers, run on real workers in this
//! process: their rows are those of the same plan run in one process.
#![expect(clippy::unwrap_used)]

use std::sync::Arc;
use std::time::Duration;

use datafusion::arrow::array::{Int64Array, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::common::JoinType;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::{FileScanConfigBuilder, ParquetSource};
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::object_store::memory::InMemory;
use datafusion::object_store::path::Path;
use datafusion::object_store::{ObjectStore, ObjectStoreExt};
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_optimizer::filter_pushdown::FilterPushdown;
use datafusion::physical_plan::execution_plan::reset_plan_states;
use datafusion::physical_plan::joins::PartitionMode;
use datafusion::physical_plan::{ExecutionPlan, collect};
use datafusion::prelude::{SessionConfig, SessionContext};
use lakeserve_execution::options::default_session_options;
use lakeserve_mesh::{Coordinator, MeshCompression, Secret};
use tokio::runtime::Handle;
use tokio::task::JoinSet;

use super::*;
use crate::test::hash_join;
use crate::worker::{WorkerOptions, run_worker};

const STORE: &str = "memory://source";

/// A scan of `files` Parquet files of `rows` rows each in `store`, in up to four groups: a key
/// `k`, the row's number modulo `keys`, NULL in every seventh row, and the row's number `v`.
async fn table(
    store: &InMemory,
    name: &str,
    files: i64,
    rows: i64,
    keys: i64,
) -> Arc<dyn ExecutionPlan> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("v", DataType::Int64, true),
    ]));
    let mut scanned = vec![];
    for file in 0..files {
        let numbers = || file * rows..(file + 1) * rows;
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(
                    numbers()
                        .map(|row| (row % 7 != 6).then_some(row % keys))
                        .collect::<Int64Array>(),
                ),
                Arc::new(Int64Array::from_iter_values(numbers())),
            ],
        )
        .unwrap();
        let mut writer = ArrowWriter::try_new(Vec::new(), Arc::clone(&schema), None).unwrap();
        writer.write(&batch).unwrap();
        let bytes = writer.into_inner().unwrap();
        let path = format!("{name}/{file}.parquet");
        scanned.push(PartitionedFile::new(&path, bytes.len() as u64));
        store.put(&Path::from(path), bytes.into()).await.unwrap();
    }
    let config = FileScanConfigBuilder::new(
        ObjectStoreUrl::parse(STORE).unwrap(),
        Arc::new(ParquetSource::new(schema)),
    )
    .with_file_groups(
        scanned
            .chunks(scanned.len().div_ceil(4))
            .map(|group| group.iter().cloned().collect())
            .collect(),
    )
    .build();
    DataSourceExec::from_data_source(config)
}

fn session(store: Option<Arc<InMemory>>) -> SessionContext {
    let mut options = default_session_options();
    // No single-worker shortcut: the plan is cut into stages.
    options
        .set("lakeserve.distributed.single_worker_threshold", "0")
        .unwrap();
    let session = SessionContext::new_with_config(SessionConfig::from(options));
    let store: Arc<dyn ObjectStore> = store.unwrap_or_default();
    session
        .runtime_env()
        .register_object_store(ObjectStoreUrl::parse(STORE).unwrap().as_ref(), store);
    session
}

/// The rows of `plan`, sorted.
async fn rows(plan: Arc<dyn ExecutionPlan>, context: &SessionContext) -> Vec<Vec<String>> {
    let batches = tokio::time::timeout(Duration::from_secs(30), collect(plan, context.task_ctx()))
        .await
        .unwrap()
        .unwrap();
    let mut rows: Vec<Vec<String>> = batches
        .iter()
        .flat_map(|batch| {
            (0..batch.num_rows()).map(|row| {
                batch
                    .columns()
                    .iter()
                    .map(|column| array_value_to_string(column, row).unwrap())
                    .collect()
            })
        })
        .collect();
    rows.sort_unstable();
    rows
}

/// `join_type` of `build`, collected from its partitions as in a planned query, and `probe`.
fn join(
    build: &Arc<dyn ExecutionPlan>,
    probe: &Arc<dyn ExecutionPlan>,
    join_type: JoinType,
) -> Arc<dyn ExecutionPlan> {
    hash_join(
        Arc::new(CoalescePartitionsExec::new(Arc::clone(build))),
        Arc::clone(probe),
        join_type,
        PartitionMode::CollectLeft,
    )
    .build_exec()
    .unwrap()
}

fn inner(build: &Arc<dyn ExecutionPlan>, probe: &Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
    join(build, probe, JoinType::Inner)
}

#[tokio::test]
async fn joins_that_split_their_build_side_return_the_rows_of_one_process() {
    let store = Arc::new(InMemory::new());
    let secret = Secret::new(b"split-build");
    let (coordinator, address) =
        Coordinator::bind("127.0.0.1:0", secret.clone(), Handle::current())
            .await
            .unwrap();
    let mut membership = coordinator.membership();
    let mut workers = JoinSet::new();
    for id in ["split-a", "split-b"] {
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
        workers.spawn(run_worker(
            session(Some(Arc::clone(&store))).state(),
            options,
        ));
    }
    tokio::time::timeout(
        Duration::from_secs(10),
        membership.wait_for(|membership| membership.workers.len() == 2),
    )
    .await
    .unwrap()
    .unwrap();
    let cluster = Cluster::new(coordinator);

    // The fact table is the largest, and `none` has no rows.
    let fact = table(&store, "fact", 16, 60, 40).await;
    let dimension = table(&store, "dimension", 1, 30, 25).await;
    let second = table(&store, "second", 2, 40, 960).await;
    let none = table(&store, "none", 3, 0, 1).await;
    let cases = [
        // Keys that both sides repeat, and NULL keys on both.
        ("inner", inner(&fact, &dimension), true),
        // The fact table under the build sides of two joins, the probe side of the lower's.
        ("chain", inner(&inner(&second, &fact), &dimension), true),
        ("empty probe side", inner(&fact, &none), true),
        // With no rows to build from on any worker.
        (
            "empty build side",
            inner(&inner(&none, &fact), &dimension),
            true,
        ),
        // Below a join that keeps its own build side, and one that keeps its probe side.
        (
            "under a left join",
            join(&inner(&fact, &dimension), &second, JoinType::Left),
            true,
        ),
        (
            "under a right semi join",
            join(&second, &inner(&fact, &dimension), JoinType::RightSemi),
            true,
        ),
        // The build side of these keeps nothing of its own, so each worker needs all of it.
        ("right", join(&fact, &dimension, JoinType::Right), false),
        (
            "right semi",
            join(&fact, &dimension, JoinType::RightSemi),
            false,
        ),
        (
            "right anti",
            join(&fact, &dimension, JoinType::RightAnti),
            false,
        ),
    ];
    for (name, plan, splits_fact) in cases {
        let plan: Arc<dyn ExecutionPlan> = Arc::new(CoalescePartitionsExec::new(plan));
        // One process, with the files, and the coordinator, which cannot read them. A scan gives
        // its files out once, so that each run takes a plan of its own.
        let (local, remote) = (session(Some(Arc::clone(&store))), session(None));
        let expected = rows(reset_plan_states(Arc::clone(&plan)).unwrap(), &local).await;
        // With the filters that the joins fill for their probe sides' scans.
        let config = remote.state().config().options().as_ref().clone();
        let plan = FilterPushdown::new_post_optimization()
            .optimize(plan, &config)
            .unwrap();
        let mut repeats_fact = false;
        let repeated = replicated_scans(&plan, 0);
        plan.apply(|node| {
            if let Some((config, _)) = parquet_scan(node)
                && config.file_groups.iter().map(|g| g.len()).sum::<usize>() == 16
            {
                repeats_fact |= repeated.contains(&node_id(node));
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
        assert_eq!(!repeats_fact, splits_fact, "{name}");
        let placed = distribute(&cluster, plan, remote.state().config())
            .map(Distributed::into_plan)
            .unwrap()
            .unwrap();
        assert!(coordinator_residue(&placed).unwrap().is_empty(), "{name}");
        let ended = crate::query::QueryEnd::of(&cluster, &placed).unwrap();
        assert_eq!(rows(placed, &remote).await, expected, "{name}");
        drop(ended);
        assert_eq!(expected.is_empty(), name.starts_with("empty"), "{name}");
    }
    workers.abort_all();
}
