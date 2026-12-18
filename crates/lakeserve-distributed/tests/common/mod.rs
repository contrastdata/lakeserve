//! A cluster of workers in this process, and tables on local disk, for the crate's integration
//! tests.
#![expect(clippy::unwrap_used)]

use std::fs::File;
use std::path::Path;
use std::sync::Arc;

use datafusion::arrow::array::{Int64Array, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::execution::SessionStateBuilder;
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::prelude::SessionConfig;
use lakeserve_common_datafusion::session::job::JobRunner;
use lakeserve_distributed::{
    BackgroundOptions, Cluster, DistributedJobRunnerFactory, ExecutionCodecs, WorkerOptions,
    run_worker,
};
use lakeserve_mesh::{Coordinator, MeshCompression, Secret};
use lakeserve_session::session_factory::SessionJobRunnerFactory;
use tokio::runtime::Handle;

/// Writes `files` files of `k` (`id` modulo 100) and `id`, 10,000 rows each.
pub fn write_table(dir: &Path, files: i64) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("id", DataType::Int64, false),
    ]));
    for file in 0..files {
        let ids = (file * 10_000)..((file + 1) * 10_000);
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from_iter_values(ids.clone().map(|id| id % 100))),
                Arc::new(Int64Array::from_iter_values(ids)),
            ],
        )
        .unwrap();
        let path = dir.join(format!("{file}.parquet"));
        let mut writer =
            ArrowWriter::try_new(File::create(path).unwrap(), Arc::clone(&schema), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
    }
}

/// The background options of the tests' job runners: every query is interactive.
pub fn background() -> BackgroundOptions {
    BackgroundOptions {
        runtime: Handle::current(),
        scan_bytes_threshold: u64::MAX,
        max_waiting: 1,
    }
}

/// A coordinator with `workers` workers that reach each other on this runtime, and the job
/// runner of a session on it.
pub async fn start_cluster(workers: usize) -> (Box<dyn JobRunner>, Cluster) {
    start_cluster_with_codecs(Arc::default(), vec![Arc::default(); workers]).await
}

pub async fn start_cluster_with_codecs(
    codecs: Arc<ExecutionCodecs>,
    workers: Vec<Arc<ExecutionCodecs>>,
) -> (Box<dyn JobRunner>, Cluster) {
    let secret = Secret::new(b"a secret of the test cluster");
    let runtime = Handle::current();
    let (coordinator, address) = Coordinator::bind("127.0.0.1:0", secret.clone(), runtime.clone())
        .await
        .unwrap();
    let mut membership = coordinator.membership();
    let count = workers.len();
    for (id, worker_codecs) in workers.into_iter().enumerate() {
        let worker = SessionStateBuilder::new()
            .with_config(SessionConfig::new().with_extension(worker_codecs))
            .with_default_features()
            .build();
        tokio::spawn(run_worker(
            worker,
            WorkerOptions {
                id: format!("worker-{id}"),
                coordinators: vec![address.to_string()],
                secret: secret.clone(),
                mesh_address: "127.0.0.1:0".parse().unwrap(),
                compression: MeshCompression::None,
                connections_per_peer: 1,
                mesh: runtime.clone(),
                background: runtime.clone(),
            },
        ));
    }
    membership
        .wait_for(|membership| {
            membership.workers.len() == count
                && membership.workers.iter().all(|w| !w.address.is_empty())
        })
        .await
        .unwrap();
    let cluster = Cluster::with_codecs(coordinator, None, Arc::default(), codecs);
    let runner = DistributedJobRunnerFactory::new(Some(cluster.clone()), background())
        .create("session".to_string())
        .unwrap();
    (runner, cluster)
}
