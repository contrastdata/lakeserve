//! A server with a password refuses clients of both endpoints that do not present it, and checks
//! no more passwords from an address that has tried too many, except the one it has accepted.
#![expect(clippy::unwrap_used)]

use std::net::SocketAddr;
use std::sync::Arc;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use lakeserve_common::config::AppConfig;
use lakeserve_common::runtime::RuntimeHandle;
use lakeserve_common_datafusion::session::job::JobRunner;
use lakeserve_execution::job_runner::LocalJobRunner;
use lakeserve_session::error::SessionResult;
use lakeserve_session::session_factory::SessionJobRunnerFactory;
use lakeserve_spark_connect::auth::{Password, SOURCE_ATTEMPTS};
use lakeserve_spark_connect::entrypoint::{ServerServices, serve};
use lakeserve_spark_connect::http::{AllowedHosts, HttpEndpoint};
use lakeserve_spark_connect::spark::connect::execute_plan_response::ResponseType;
use lakeserve_spark_connect::spark::connect::spark_connect_service_client::SparkConnectServiceClient;
use lakeserve_spark_connect::spark::connect::{
    ExecutePlanRequest, Plan, Relation, Sql, plan, relation,
};
use lakeserve_telemetry::telemetry::init_telemetry;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::runtime::Handle;
use tonic::transport::Channel;
use tonic::{Code, Request};

const PASSWORD: &str = "pw:with:colons";

struct LocalJobs;

impl SessionJobRunnerFactory for LocalJobs {
    fn create(&self, session_id: String) -> SessionResult<Box<dyn JobRunner>> {
        Ok(Box::new(LocalJobRunner::new(session_id)))
    }
}

/// The status and body of an HTTP/1.1 request to `address`, with `authorization` if given.
async fn http(
    address: SocketAddr,
    method: &str,
    path: &str,
    authorization: Option<&str>,
    body: &str,
) -> (u16, String) {
    let mut stream = TcpStream::connect(address).await.unwrap();
    let authorization = authorization
        .map(|value| format!("Authorization: {value}\r\n"))
        .unwrap_or_default();
    let request = format!(
        "{method} {path} HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n{authorization}\
         Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).await.unwrap();
    let status = response
        .split(' ')
        .nth(1)
        .and_then(|status| status.parse().ok())
        .unwrap_or_default();
    (status, response)
}

/// The rows of `SELECT 42` on Spark Connect, with the metadata entry `key: value` if given.
async fn select(channel: Channel, entry: Option<(&'static str, &str)>) -> Result<i64, Code> {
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
    if let Some((key, value)) = entry {
        request.metadata_mut().insert(key, value.parse().unwrap());
    }
    let mut stream = SparkConnectServiceClient::new(channel)
        .execute_plan(request)
        .await
        .map_err(|status| status.code())?
        .into_inner();
    let mut rows = 0;
    while let Some(response) = stream.message().await.map_err(|status| status.code())? {
        if let Some(ResponseType::ArrowBatch(batch)) = response.response_type {
            rows += batch.row_count;
        }
    }
    Ok(rows)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn both_endpoints_ask_for_the_password() {
    let config = Arc::new(AppConfig::load(None).unwrap());
    init_telemetry(&config.telemetry, &config.catalog.system).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint =
        Channel::from_shared(format!("http://{}", listener.local_addr().unwrap())).unwrap();
    let address = http_listener.local_addr().unwrap();
    let requests = async {
        let basic = format!("Basic {}", STANDARD.encode(format!("anyone:{PASSWORD}")));
        let bearer = format!("Bearer {PASSWORD}");
        let query = r#"{"sql": "SELECT 1 AS a"}"#;
        assert_eq!(http(address, "GET", "/", None, "").await.0, 401);
        assert_eq!(
            http(address, "GET", "/", Some("Bearer wrong"), "").await.0,
            401
        );
        assert_eq!(
            http(address, "GET", "/", Some(basic.as_str()), "").await.0,
            200
        );
        assert_eq!(http(address, "POST", "/v1/query", None, query).await.0, 401);
        let (status, body) = http(address, "POST", "/v1/query", Some(bearer.as_str()), query).await;
        assert_eq!(status, 200, "{body}");
        assert!(body.contains(r#""rows":[["1"]]"#), "{body}");

        let channel = endpoint.connect().await.unwrap();
        assert_eq!(
            select(channel.clone(), None).await,
            Err(Code::Unauthenticated)
        );
        assert_eq!(
            select(channel.clone(), Some(("password", "wrong"))).await,
            Err(Code::Unauthenticated)
        );
        assert_eq!(
            select(channel.clone(), Some(("password", PASSWORD))).await,
            Ok(1)
        );
        assert_eq!(
            select(channel.clone(), Some(("authorization", bearer.as_str()))).await,
            Ok(1)
        );

        // Wrong passwords from this address soon stop being checked, on both endpoints.
        let wrong = Some("Bearer wrong");
        let mut answer = http(address, "POST", "/v1/query", wrong, query).await;
        for _ in 0..SOURCE_ATTEMPTS {
            if answer.0 != 401 {
                break;
            }
            answer = http(address, "POST", "/v1/query", wrong, query).await;
        }
        let (status, body) = answer;
        assert_eq!(status, 429, "{body}");
        assert!(
            body.to_ascii_lowercase().contains("retry-after: "),
            "{body}"
        );
        assert!(body.contains("too many password attempts"), "{body}");
        assert_eq!(
            select(channel.clone(), Some(("password", "wrong"))).await,
            Err(Code::Unavailable)
        );
        // The password accepted before is still recognised.
        assert_eq!(
            http(address, "POST", "/v1/query", Some(bearer.as_str()), query)
                .await
                .0,
            200
        );
        assert_eq!(select(channel, Some(("password", PASSWORD))).await, Ok(1));
    };
    let services = ServerServices {
        runtime: RuntimeHandle::new(Handle::current(), Handle::current()),
        resources: Default::default(),
        job_runners: Box::new(LocalJobs),
        maintenance: Default::default(),
        admission: Arc::new(|_| Box::pin(async { Ok(Box::new(()) as Box<dyn Send + Sync>) })),
        queries: Arc::default(),
        // Few iterations keep the test quick; the stored form is the same.
        password: Some(Password::with_iterations(PASSWORD, 1_000).unwrap()),
        ingest: Default::default(),
    };
    let http = HttpEndpoint {
        listener: http_listener,
        allowed_hosts: AllowedHosts::default(),
        contrast_link: true,
    };
    serve(listener, Some(http), requests, config, services)
        .await
        .unwrap();
}
