//! Exercise the RPC tracing layer and query execution with a process-local span reporter.
#![expect(clippy::unwrap_used)]

use std::sync::Arc;

use fastrace::collector::{SpanContext, SpanId, TestReporter, TraceId};
use futures::future::join_all;
use lakeserve_common::config::AppConfig;
use lakeserve_common::runtime::RuntimeHandle;
use lakeserve_common_datafusion::session::job::JobRunner;
use lakeserve_execution::job_runner::LocalJobRunner;
use lakeserve_session::error::SessionResult;
use lakeserve_session::session_factory::SessionJobRunnerFactory;
use lakeserve_spark_connect::entrypoint::{ServerServices, serve};
use lakeserve_spark_connect::spark::connect::execute_plan_response::ResponseType;
use lakeserve_spark_connect::spark::connect::spark_connect_service_client::SparkConnectServiceClient;
use lakeserve_spark_connect::spark::connect::{
    ExecutePlanRequest, Plan, Relation, Sql, plan, relation,
};
use lakeserve_telemetry::telemetry::init_telemetry;
use tokio::net::TcpListener;
use tokio::runtime::Handle;
use tonic::Request;
use tonic::transport::Channel;

struct LocalJobs;

impl SessionJobRunnerFactory for LocalJobs {
    fn create(&self, session_id: String) -> SessionResult<Box<dyn JobRunner>> {
        Ok(Box::new(LocalJobRunner::new(session_id)))
    }
}

async fn query(channel: Channel, parent: Option<SpanContext>) {
    let mut request = Request::new(ExecutePlanRequest {
        session_id: uuid::Uuid::new_v4().to_string(),
        plan: Some(Plan {
            op_type: Some(plan::OpType::Root(Relation {
                rel_type: Some(relation::RelType::Sql(Sql {
                    query: "SELECT 42".to_string(),
                    ..Default::default()
                })),
                ..Default::default()
            })),
        }),
        ..Default::default()
    });
    if let Some(parent) = parent {
        request.metadata_mut().insert(
            "traceparent",
            parent.encode_w3c_traceparent().parse().unwrap(),
        );
    }
    let mut stream = SparkConnectServiceClient::new(channel)
        .execute_plan(request)
        .await
        .unwrap()
        .into_inner();
    let mut rows = 0;
    while let Some(response) = stream.message().await.unwrap() {
        if let Some(ResponseType::ArrowBatch(batch)) = response.response_type {
            rows += batch.row_count;
        }
    }
    assert_eq!(rows, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn execute_plan_preserves_the_callers_trace() {
    let config = Arc::new(AppConfig::load(None).unwrap());
    init_telemetry(&config.telemetry, &config.catalog.system).unwrap();
    let (reporter, spans) = TestReporter::new();
    fastrace::set_reporter(reporter, Default::default());

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint =
        Channel::from_shared(format!("http://{}", listener.local_addr().unwrap())).unwrap();
    let callers = [true, true, false]
        .map(|sampled| SpanContext::new(TraceId::random(), SpanId::random()).sampled(sampled));
    let requests = async {
        let channel = endpoint.connect().await.unwrap();
        join_all(
            callers
                .map(Some)
                .into_iter()
                .chain([None])
                .map(|parent| query(channel.clone(), parent)),
        )
        .await;
    };
    let services = ServerServices {
        runtime: RuntimeHandle::new(Handle::current(), Handle::current()),
        resources: Default::default(),
        job_runners: Box::new(LocalJobs),
        maintenance: Default::default(),
        admission: Arc::new(|_| Box::pin(async { Ok(Box::new(()) as Box<dyn Send + Sync>) })),
        queries: Arc::default(),
        password: None,
        ingest: Default::default(),
    };
    serve(listener, None, requests, config, services)
        .await
        .unwrap();
    fastrace::flush();
    let spans = spans.lock();
    for caller in &callers[..2] {
        let named = |name: &str| {
            spans
                .iter()
                .find(|s| s.trace_id == caller.trace_id && s.name == name)
                .unwrap()
        };
        let rpc = named("/spark.connect.SparkConnectService/ExecutePlan");
        let plan = named("handle_execute_plan");
        assert_eq!(rpc.parent_id, caller.span_id);
        assert_eq!(
            named("SessionManager::create_session_context").parent_id,
            rpc.span_id
        );
        assert_eq!(plan.parent_id, rpc.span_id);
        assert_eq!(named("JobRunner::execute").parent_id, plan.span_id);
    }
    assert!(!spans.iter().any(|s| s.trace_id == callers[2].trace_id));
    for name in [
        "handle_execute_plan",
        "SessionManager::create_session_context",
    ] {
        let matching: Vec<_> = spans.iter().filter(|s| s.name == name).collect();
        assert_eq!(matching.len(), 3, "{name}");
        assert_eq!(
            matching.iter().filter(|s| s.parent_id == SpanId(0)).count(),
            1,
            "{name}"
        );
    }
}
