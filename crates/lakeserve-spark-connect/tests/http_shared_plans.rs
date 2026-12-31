//! Send the HTTP endpoint queries that differ in a constant alone.
#![expect(clippy::unwrap_used)]

use std::fs::File;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch};
use datafusion::common::Result;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::{SessionConfig, SessionContext};
use lakeserve_common::config::AppConfig;
use lakeserve_common::runtime::RuntimeHandle;
use lakeserve_common_datafusion::session::job::JobRunner;
use lakeserve_common_datafusion::session::topology::{Classification, Topology};
use lakeserve_execution::job_runner::LocalJobRunner;
use lakeserve_plan::KeptPlans;
use lakeserve_session::error::SessionResult;
use lakeserve_session::session_factory::SessionJobRunnerFactory;
use lakeserve_spark_connect::entrypoint::{ServerServices, serve};
use lakeserve_spark_connect::http::{AllowedHosts, HttpEndpoint};
use lakeserve_telemetry::telemetry::init_telemetry;
use parquet::arrow::ArrowWriter;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::runtime::Handle;

/// Runs queries here, and tells how many so far were given a shared plan by the time they ran.
struct Jobs {
    runner: LocalJobRunner,
    shared: Arc<AtomicU64>,
}

#[async_trait::async_trait]
impl JobRunner for Jobs {
    async fn execute(
        &self,
        ctx: &SessionContext,
        plan: Arc<dyn ExecutionPlan>,
    ) -> Result<SendableRecordBatchStream> {
        let plans = ctx.state().config().get_extension::<KeptPlans>().unwrap();
        self.shared
            .store(plans.templates_filled(), Ordering::Relaxed);
        self.runner.execute(ctx, plan).await
    }

    fn explain(
        &self,
        ctx: &SessionContext,
        plan: Arc<dyn ExecutionPlan>,
    ) -> Result<Option<String>> {
        self.runner.explain(ctx, plan)
    }

    fn topology(&self) -> Arc<Topology> {
        self.runner.topology()
    }

    fn classify(
        &self,
        plan: &Arc<dyn ExecutionPlan>,
        config: &SessionConfig,
    ) -> Result<Classification> {
        self.runner.classify(plan, config)
    }

    async fn stop(&self) {
        self.runner.stop().await;
    }
}

struct CountedJobs(Arc<AtomicU64>);

impl SessionJobRunnerFactory for CountedJobs {
    fn create(&self, session_id: String) -> SessionResult<Box<dyn JobRunner>> {
        Ok(Box::new(Jobs {
            runner: LocalJobRunner::new(session_id),
            shared: Arc::clone(&self.0),
        }))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queries_that_differ_in_a_constant_share_a_plan() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("t.parquet");
    let a: ArrayRef = Arc::new(Int64Array::from_iter_values(0..100));
    let batch = RecordBatch::try_from_iter([("a", a)]).unwrap();
    let mut writer =
        ArrowWriter::try_new(File::create(&path).unwrap(), batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();

    let config = Arc::new(AppConfig::load(None).unwrap());
    init_telemetry(&config.telemetry, &config.catalog.system).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = http.local_addr().unwrap();
    let shared = Arc::<AtomicU64>::default();
    let requests = async {
        for n in 0..5u64 {
            let sql = format!(
                "SELECT a + 1 FROM parquet.`{}` WHERE a = {n}",
                path.display()
            );
            let body = json!({ "sql": sql }).to_string();
            let request = format!(
                "POST /v1/query HTTP/1.1\r\nhost: {address}\r\ncontent-length: {}\r\n\
                 connection: close\r\n\r\n{body}",
                body.len()
            );
            let mut stream = TcpStream::connect(address).await.unwrap();
            stream.write_all(request.as_bytes()).await.unwrap();
            let mut response = String::new();
            stream.read_to_string(&mut response).await.unwrap();
            let (_, body) = response.split_once("\r\n\r\n").unwrap();
            let body: Value = serde_json::from_str(body).unwrap();
            assert_eq!(body["rows"], json!([[(n + 1).to_string()]]), "{body}");
            // The first tells nothing of what will come, and the second makes the plan to share.
            assert_eq!(shared.load(Ordering::Relaxed), n.saturating_sub(1), "{n}");
        }
    };
    let services = ServerServices {
        runtime: RuntimeHandle::new(Handle::current(), Handle::current()),
        resources: Default::default(),
        job_runners: Box::new(CountedJobs(Arc::clone(&shared))),
        admission: Arc::new(|_| Box::pin(async { Ok(Box::new(()) as Box<dyn Send + Sync>) })),
        queries: Arc::default(),
        password: None,
        inserts: None,
        maintenance: Default::default(),
    };
    let endpoint = HttpEndpoint {
        listener: http,
        allowed_hosts: AllowedHosts::default(),
        contrast_link: true,
    };
    serve(listener, Some(endpoint), requests, config, services)
        .await
        .unwrap();
}
