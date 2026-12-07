#![expect(clippy::unwrap_used)]

use std::time::Duration;

use datafusion::arrow::array::{Int64Array, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::datasource::file_format::options::ParquetReadOptions;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::functions_aggregate::expr_fn::count;
use datafusion::logical_expr::{col, lit};
use datafusion::object_store::memory::InMemory;
use datafusion::object_store::path::Path;
use datafusion::object_store::{ObjectStore, ObjectStoreExt};
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::prelude::SessionConfig;
use lakeserve_execution::options::default_session_options;
use lakeserve_mesh::{Coordinator, MeshCompression, Secret};
use tokio::runtime::Handle;
use tokio::task::JoinSet;

use super::*;
use crate::worker::{WorkerOptions, run_worker};

const WORKERS: [&str; 2] = ["analyze-a", "analyze-b"];

/// A session that reads `store` as `memory://source` and places every query on the workers.
fn session(store: &Arc<InMemory>) -> SessionContext {
    let mut options = default_session_options();
    options
        .set("lakeserve.distributed.single_worker_threshold", "0")
        .unwrap();
    let session = SessionContext::new_with_config(SessionConfig::from(options));
    session.runtime_env().register_object_store(
        ObjectStoreUrl::parse("memory://source").unwrap().as_ref(),
        Arc::clone(store) as Arc<dyn ObjectStore>,
    );
    session
}

/// 16 Parquet files of 8 rows each, the values 0 to 127 of column `a`.
async fn files() -> Arc<InMemory> {
    let store = Arc::new(InMemory::new());
    let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, true)]));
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
        let path = Path::from(format!("t/{file}.parquet"));
        store
            .put(&path, writer.into_inner().unwrap().into())
            .await
            .unwrap();
    }
    store
}

/// The rows that the scans of `plan`, as shown with its metrics, output.
fn scanned_rows(plan: &str) -> usize {
    plan.lines()
        .filter(|line| line.trim_start().starts_with("DataSourceExec"))
        .map(|line| {
            let rows = line.split("output_rows=").nth(1).unwrap();
            let end = rows.find(|c: char| !c.is_ascii_digit()).unwrap();
            rows[..end].parse::<usize>().unwrap()
        })
        .sum()
}

#[tokio::test]
async fn explain_analyze_measures_the_stages_that_the_workers_ran() {
    let store = files().await;
    let secret = Secret::new(b"analyze");
    let (coordinator, address) =
        Coordinator::bind("127.0.0.1:0", secret.clone(), Handle::current())
            .await
            .unwrap();
    let mut membership = coordinator.membership();
    let mut workers = JoinSet::new();
    for id in WORKERS {
        let options = WorkerOptions {
            id: id.into(),
            coordinators: vec![address.to_string()],
            secret: secret.clone(),
            mesh_address: "127.0.0.1:0".parse().unwrap(),
            compression: MeshCompression::None,
            connections_per_peer: 1,
            mesh: Handle::current(),
            background: Handle::current(),
            clear_caches: None,
        };
        workers.spawn(run_worker(session(&store).state(), options));
    }
    tokio::time::timeout(
        Duration::from_secs(10),
        membership.wait_for(|membership| membership.workers.len() == WORKERS.len()),
    )
    .await
    .unwrap()
    .unwrap();
    let runner = DistributedJobRunner {
        local: Arc::new(LocalJobRunner::new("analyze-test".into())),
        cluster: Some(Cluster::new(coordinator)),
        background: Arc::new(Background::new(
            BackgroundOptions {
                runtime: Handle::current(),
                scan_bytes_threshold: u64::MAX,
                max_waiting: 1,
            },
            0,
        )),
        local_queries: Arc::default(),
        here: lakeserve_common_datafusion::session::topology::ProcessResources::with_cores(4),
        warm_written: true,
        analysis: None,
    };
    let context = session(&store);
    let table = context
        .read_parquet(
            "memory://source/t/",
            ParquetReadOptions::default().schema(&Schema::new(vec![Field::new(
                "a",
                DataType::Int64,
                true,
            )])),
        )
        .await
        .unwrap();
    for (sql, query, exchanges) in [
        (
            "SELECT a FROM t WHERE a >= 0",
            table.clone().filter(col("a").gt_eq(lit(0_i64))).unwrap(),
            false,
        ),
        (
            "SELECT a % 5, count(*) FROM t GROUP BY a % 5",
            table
                .clone()
                .aggregate(vec![col("a") % lit(5_i64)], vec![count(lit(1_i64))])
                .unwrap(),
            true,
        ),
    ] {
        let plan = query.create_physical_plan().await.unwrap();
        let analyzed =
            tokio::time::timeout(Duration::from_secs(30), runner.analyze(&context, plan))
                .await
                .unwrap()
                .unwrap();

        let coordinator = DisplayableExecutionPlan::with_metrics(analyzed.plan.as_ref())
            .indent(true)
            .to_string();
        assert!(coordinator.contains("GatherExec"), "{sql}:\n{coordinator}");
        assert!(
            !coordinator.contains("DataSourceExec"),
            "{sql}:\n{coordinator}"
        );

        let elsewhere = analyzed.elsewhere.unwrap();
        for worker in WORKERS {
            assert!(
                elsewhere.contains(&format!("Task on worker {worker}")),
                "{sql}:\n{elsewhere}"
            );
        }
        assert_eq!(
            elsewhere.contains("Exchange "),
            exchanges,
            "{sql}:\n{elsewhere}"
        );
        assert!(
            !elsewhere.contains("sent no metrics"),
            "{sql}:\n{elsewhere}"
        );
        assert!(!elsewhere.contains("stopped before"), "{sql}:\n{elsewhere}");
        // The workers' scans read every row once, as the query's own run reads them.
        assert_eq!(scanned_rows(&elsewhere), 128, "{sql}:\n{elsewhere}");
    }
    workers.abort_all();
}
