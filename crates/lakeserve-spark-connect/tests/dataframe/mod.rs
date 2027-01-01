//! Runs the relations that Spark's DataFrame API sends, through the Spark Connect service.

use std::future::Future;
use std::sync::{Arc, LazyLock};

use datafusion::arrow::ipc::reader::StreamReader;
use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};
use lakeserve_common::config::AppConfig;
use lakeserve_common::runtime::RuntimeHandle;
use lakeserve_common_datafusion::session::job::JobRunner;
use lakeserve_execution::job_runner::LocalJobRunner;
use lakeserve_session::error::SessionResult;
use lakeserve_session::session_factory::SessionJobRunnerFactory;
use lakeserve_spark_connect::entrypoint::{ServerServices, serve};
use lakeserve_spark_connect::spark::connect as sc;
use lakeserve_spark_connect::spark::connect::execute_plan_response::ResponseType;
use lakeserve_spark_connect::spark::connect::relation::RelType;
use lakeserve_spark_connect::spark::connect::spark_connect_service_client::SparkConnectServiceClient;
use lakeserve_telemetry::telemetry::init_telemetry;
use tokio::net::TcpListener;
use tokio::runtime::Runtime;
use tokio::sync::oneshot;
use tonic::transport::Channel;

struct LocalJobs;

impl SessionJobRunnerFactory for LocalJobs {
    fn create(&self, session_id: String) -> SessionResult<Box<dyn JobRunner>> {
        Ok(Box::new(LocalJobRunner::new(session_id)))
    }
}

/// A client with a session of its own.
pub struct Client {
    pub service: SparkConnectServiceClient<Channel>,
    pub session: String,
}

/// Runs the servers of all tests, on threads with the stack of a server's. Telemetry is set up
/// once in a process, and outlives the test that did it.
static SERVERS: LazyLock<Runtime> = LazyLock::new(|| {
    let config = AppConfig::load(None).unwrap();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .thread_stack_size(config.runtime.stack_size)
        .enable_all()
        .build()
        .unwrap();
    {
        let _entered = runtime.enter();
        init_telemetry(&config.telemetry, &config.catalog.system).unwrap();
    }
    runtime
});

/// Runs `requests` with a client of a new server.
pub async fn with_client<F: Future<Output = ()>>(requests: impl FnOnce(Client) -> F) {
    let config = Arc::new(AppConfig::load(None).unwrap());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    let listener = listener.into_std().unwrap();
    let services = ServerServices {
        runtime: RuntimeHandle::new(SERVERS.handle().clone(), SERVERS.handle().clone()),
        resources: Default::default(),
        job_runners: Box::new(LocalJobs),
        admission: Arc::new(|_| Box::pin(async { Ok(Box::new(()) as Box<dyn Send + Sync>) })),
        queries: Arc::default(),
        password: None,
        inserts: None,
        maintenance: Default::default(),
    };
    let (stop, stopped) = oneshot::channel::<()>();
    let server = SERVERS.spawn_blocking(move || {
        SERVERS.block_on(async {
            let listener = TcpListener::from_std(listener).unwrap();
            let stopped = async {
                stopped.await.ok();
            };
            let served = serve(listener, None, stopped, config, services).await;
            served.map_err(|error| error.to_string())
        })
    });
    let channel = Channel::from_shared(address)
        .unwrap()
        .connect()
        .await
        .unwrap();
    // The plans that a test sends are large values, which a test's stack has no room to copy.
    let requests = Box::pin(requests(Client {
        service: SparkConnectServiceClient::new(channel),
        session: uuid::Uuid::new_v4().to_string(),
    }));
    requests.await;
    drop(stop);
    server.await.unwrap().unwrap();
}

pub fn relation(rel_type: RelType) -> sc::Relation {
    sc::Relation {
        common: None,
        rel_type: Some(rel_type),
    }
}

/// The rows of a query, to use as the input of another relation.
pub fn sql(query: &str) -> sc::Relation {
    relation(RelType::Sql(sc::Sql {
        query: query.to_string(),
        ..Default::default()
    }))
}

impl Client {
    /// The responses to `relation`, or the message of the error.
    pub async fn responses(
        &mut self,
        relation: sc::Relation,
    ) -> Result<Vec<sc::ExecutePlanResponse>, String> {
        self.execute(sc::plan::OpType::Root(relation)).await
    }

    /// The responses to a plan, or the message of the error.
    pub async fn execute(
        &mut self,
        plan: sc::plan::OpType,
    ) -> Result<Vec<sc::ExecutePlanResponse>, String> {
        let request = sc::ExecutePlanRequest {
            session_id: self.session.clone(),
            plan: Some(sc::Plan {
                op_type: Some(plan),
            }),
            ..Default::default()
        };
        let error = |status: tonic::Status| status.message().to_string();
        let mut stream = self
            .service
            .execute_plan(request)
            .await
            .map_err(error)?
            .into_inner();
        let mut responses = vec![];
        while let Some(response) = stream.message().await.map_err(error)? {
            responses.push(response);
        }
        Ok(responses)
    }

    /// The rows of `relation`, each with its values joined by `|`, or the message of the error.
    pub async fn rows(&mut self, relation: sc::Relation) -> Result<Vec<String>, String> {
        let mut rows = vec![];
        for response in self.responses(relation).await? {
            let Some(ResponseType::ArrowBatch(batch)) = response.response_type else {
                continue;
            };
            for batch in StreamReader::try_new(batch.data.as_slice(), None).unwrap() {
                let batch = batch.unwrap();
                let options = FormatOptions::default().with_null("NULL");
                let columns = batch
                    .columns()
                    .iter()
                    .map(|column| ArrayFormatter::try_new(column, &options).unwrap())
                    .collect::<Vec<_>>();
                rows.extend((0..batch.num_rows()).map(|row| {
                    let values = columns.iter().map(|column| column.value(row).to_string());
                    values.collect::<Vec<_>>().join("|")
                }));
            }
        }
        Ok(rows)
    }

    /// Runs statements that must not fail.
    pub async fn run(&mut self, statements: &[&str]) {
        for statement in statements {
            let outcome = self.rows(sql(statement)).await;
            assert!(outcome.is_ok(), "{statement}: {:?}", outcome.err());
        }
    }
}
