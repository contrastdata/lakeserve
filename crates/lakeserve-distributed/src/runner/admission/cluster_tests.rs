//! A coordinator and workers in this process: a query fanned out over the workers is admitted
//! with a grant on each, which each reports once it ended there, with what the query held.
#![expect(clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::time::Duration;

use datafusion::arrow::array::{Int64Array, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::datasource::file_format::options::ParquetReadOptions;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::functions_aggregate::expr_fn::count;
use datafusion::logical_expr::{col, lit};
use datafusion::object_store::memory::InMemory;
use datafusion::object_store::path::Path;
use datafusion::object_store::{ObjectStore, ObjectStoreExt};
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::prelude::{SessionConfig, SessionContext};
use lakeserve_common_datafusion::session::job::JobRunner;
use lakeserve_execution::options::default_session_options;
use lakeserve_mesh::{Coordinator, MeshCompression, Secret};
use tokio::runtime::Handle;
use tokio::task::JoinSet;

use super::*;
use crate::cluster::Cluster;
use crate::runner::{BackgroundOptions, DistributedJobRunnerFactory};
use crate::test::server_pool;
use crate::worker::{WorkerOptions, run_worker};

const WORKERS: [&str; 2] = ["grants-a", "grants-b"];

/// What each process's queries may hold together.
const BUDGET: usize = 1 << 30;

/// A session that reads `store` as `memory://source`, whose queries run in a server's pool of
/// [`BUDGET`], and that places every query on the workers.
fn session(store: &Arc<InMemory>) -> SessionContext {
    let mut options = default_session_options();
    options
        .set("lakeserve.distributed.single_worker_threshold", "0")
        .unwrap();
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(server_pool(BUDGET))
        .build_arc()
        .unwrap();
    let session = SessionContext::new_with_config_rt(SessionConfig::from(options), runtime);
    session.runtime_env().register_object_store(
        ObjectStoreUrl::parse("memory://source").unwrap().as_ref(),
        Arc::clone(store) as Arc<dyn ObjectStore>,
    );
    session
}

/// 16 Parquet files of 64 rows each, the values 0 to 1023 of column `a`.
async fn files() -> Arc<InMemory> {
    let store = Arc::new(InMemory::new());
    let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, true)]));
    for file in 0..16 {
        let values = Int64Array::from_iter_values(file * 64..(file + 1) * 64);
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(values)]).unwrap();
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

/// The sites of a cluster, which keeps a copy of each grant that ended.
struct Recording {
    sites: ClusterSites,
    ended: Mutex<Vec<(Site, Ended)>>,
}

impl Sites for Recording {
    fn memory(&self) -> Option<Vec<SiteMemory>> {
        self.sites.memory()
    }

    fn takes(
        &self,
        need: Need,
        placement: PlacementKind,
        free: &HashMap<Site, usize>,
    ) -> Vec<(Site, usize)> {
        self.sites.takes(need, placement, free)
    }

    fn ended(&self) -> Vec<(Site, Ended)> {
        let ended = self.sites.ended();
        self.ended.lock().unwrap().extend(ended.iter().copied());
        ended
    }

    fn reached(&self, id: u64) -> Option<Vec<Site>> {
        self.sites.reached(id)
    }

    fn limits(&self) -> Limits {
        self.sites.limits()
    }
}

/// Waits until `done`, at most a few seconds.
async fn eventually(mut done: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while !done() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fanned_out_query_holds_a_grant_on_each_worker_which_learns_its_need_there() {
    let store = files().await;
    let secret = Secret::new(b"memory grants");
    let (coordinator, address) =
        Coordinator::bind("127.0.0.1:0", secret.clone(), Handle::current())
            .await
            .unwrap();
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
        };
        workers.spawn(run_worker(session(&store).state(), options));
    }
    let cluster = Cluster::new(coordinator);
    // The workers report their memory once they hold a grant of this coordinator's.
    eventually(|| cluster.workers().len() == WORKERS.len()).await;
    let factory = DistributedJobRunnerFactory::new(
        Some(cluster.clone()),
        BackgroundOptions {
            runtime: Handle::current(),
            scan_bytes_threshold: u64::MAX,
            max_waiting: 1,
        },
    );
    let admission = factory.memory.clone().unwrap();
    let runner = factory.runner("grants".into());
    let ctx = session(&store);
    let plan = ctx
        .read_parquet(
            "memory://source/t/",
            ParquetReadOptions::default().schema(&Schema::new(vec![Field::new(
                "a",
                DataType::Int64,
                true,
            )])),
        )
        .await
        .unwrap()
        .aggregate(vec![col("a") % lit(5_i64)], vec![count(lit(1_i64))])
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    let pool = ServerMemoryPool::of(&ctx.runtime_env().memory_pool).unwrap();
    let sites = Arc::new(Recording {
        sites: ClusterSites::new(Arc::clone(&pool), cluster.clone()),
        ended: Mutex::default(),
    });
    let keys = PlanKeys::of(&plan, PlacementKind::FanOut);
    let workers_count = WORKERS.len();
    let (need, source) = admission.need(
        sites.as_ref(),
        &plan,
        keys,
        PlacementKind::FanOut,
        workers_count,
        || None,
    );
    // The plan holds state: before it ran, it needs on each worker a share of what it decodes.
    assert_eq!(source, NeedSource::Prior);
    assert!(need.worker > 0, "{need:?}");

    // The query runs as `execute_at_priority` runs it, under the grants it was admitted with.
    let query = Query {
        keys,
        need,
        placement: PlacementKind::FanOut,
        priority: QueryPriority::Interactive,
    };
    let admitted = admission
        .admitted(Arc::clone(&sites) as Arc<dyn Sites>, query)
        .await;
    let grants = admitted.grants();
    let worker_grant = grants.worker.unwrap();
    assert_eq!(worker_grant.bytes, need.worker as u64);
    let (stream, _) = with_grant(
        grants,
        runner.execute_placed(&ctx, Arc::clone(&plan), query.priority, None, false),
    )
    .await
    .unwrap();
    let batches = datafusion::physical_plan::common::collect(stream)
        .await
        .unwrap();
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 5);
    admitted.finished(true);

    // Here and on each worker, the query's pool held its grant and reported what it held once
    // it ended; the plan's need is then what the worker that held the most held.
    let sites_of = || {
        let mut held = BTreeMap::new();
        for (site, ended) in sites.ended.lock().unwrap().iter() {
            if ended.id == worker_grant.id {
                held.insert(*site, ended.peak);
            }
        }
        held
    };
    eventually(|| {
        let _ = admission.need(
            sites.as_ref(),
            &plan,
            keys,
            PlacementKind::FanOut,
            workers_count,
            || None,
        );
        sites_of().len() == 1 + WORKERS.len()
    })
    .await;
    let held = sites_of();
    for worker in WORKERS {
        let peak = held[&ClusterSites::site(worker)];
        assert!(peak > 0, "{worker} held nothing: {held:?}");
    }
    let most = WORKERS
        .iter()
        .map(|worker| held[&ClusterSites::site(worker)])
        .max()
        .unwrap();
    let (learned, source) = admission.need(
        sites.as_ref(),
        &plan,
        keys,
        PlacementKind::FanOut,
        workers_count,
        || None,
    );
    assert_eq!((learned.worker, source), (most, NeedSource::Exact));

    // The next run starts with the need learned, and runs as the job runner runs it.
    let stream = runner.execute(&ctx, Arc::clone(&plan)).await.unwrap();
    let batches = datafusion::physical_plan::common::collect(stream)
        .await
        .unwrap();
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 5);
    workers.abort_all();
}
