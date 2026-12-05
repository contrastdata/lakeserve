//! Serve with table maintenance on, write small files through the HTTP endpoint, and read what
//! maintenance did from `GET /v1/maintenance`.
#![expect(clippy::unwrap_used, clippy::panic)]

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use lakeserve_common::config::AppConfig;
use lakeserve_common::runtime::RuntimeHandle;
use lakeserve_common_datafusion::session::job::JobRunner;
use lakeserve_execution::job_runner::LocalJobRunner;
use lakeserve_session::error::SessionResult;
use lakeserve_session::session_factory::SessionJobRunnerFactory;
use lakeserve_spark_connect::entrypoint::{ServerServices, serve};
use lakeserve_spark_connect::http::{AllowedHosts, HttpEndpoint};
use lakeserve_spark_connect::maintenance::MaintenanceHooks;
use lakeserve_telemetry::telemetry::init_telemetry;
use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::runtime::Handle;

/// The longest a response may take to arrive, and maintenance to act.
const TIMEOUT: Duration = Duration::from_secs(120);

struct LocalJobs;

impl SessionJobRunnerFactory for LocalJobs {
    fn create(&self, session_id: String) -> SessionResult<Box<dyn JobRunner>> {
        Ok(Box::new(LocalJobRunner::new(session_id)))
    }
}

/// The stack of each thread of a server, which planning needs in a debug build.
const STACK: usize = 8 << 20;

/// Runs a test on a runtime whose threads have the stacks of a server's.
fn on_server<F: Future<Output = ()>>(test: impl FnOnce() -> F + Send + 'static) {
    let thread = std::thread::Builder::new()
        .stack_size(STACK)
        .spawn(move || {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(4)
                .thread_stack_size(STACK)
                .enable_all()
                .build()
                .unwrap()
                .block_on(test());
        })
        .unwrap();
    if let Err(panic) = thread.join() {
        std::panic::resume_unwind(panic);
    }
}

/// Sends a request and returns the response's status line and its body as JSON.
async fn send(address: SocketAddr, head: &str, body: &str) -> (String, Value) {
    let mut stream = TcpStream::connect(address).await.unwrap();
    let request = format!(
        "{head}\r\nhost: {address}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut response = Vec::new();
    let _ = tokio::time::timeout(TIMEOUT, stream.read_to_end(&mut response))
        .await
        .unwrap();
    let response = String::from_utf8_lossy(&response);
    let (head, body) = response.split_once("\r\n\r\n").unwrap();
    let status = head.lines().next().unwrap().to_ascii_lowercase();
    let body = serde_json::from_str(body).unwrap_or_else(|_| panic!("{status}: {body}"));
    (status, body)
}

/// Runs a statement and returns its rows.
async fn sql(address: SocketAddr, sql: &str) -> Value {
    let request = serde_json::json!({ "sql": sql }).to_string();
    let (status, body) = send(address, "POST /v1/query HTTP/1.1", &request).await;
    assert!(status.starts_with("http/1.1 200"), "{sql}: {status} {body}");
    body["rows"].clone()
}

#[test]
fn a_server_maintains_its_tables_and_says_so() {
    on_server(|| async {
        let dir = tempfile::tempdir().unwrap();
        let warehouse = dir.path().join("warehouse");
        std::fs::create_dir_all(warehouse.join("default")).unwrap();
        let defaults = [
            (
                "catalog.list",
                format!(
                    "[{{name=\"local\", type=\"iceberg_local\", warehouse={:?}}}]",
                    warehouse.to_str().unwrap()
                ),
            ),
            ("catalog.default_catalog", "local".to_string()),
            ("maintenance.enabled", "true".to_string()),
            ("maintenance.l0_soft_files", "4".to_string()),
            ("maintenance.sweep_interval_ms", "200".to_string()),
            ("maintenance.min_check_interval_ms", "20".to_string()),
        ];
        let figment =
            AppConfig::figment("LAKESERVE_MAINTENANCE_TEST_", &[], &defaults, None).unwrap();
        let config = Arc::new(AppConfig::from_figment(&figment).unwrap());
        init_telemetry(&config.telemetry, &config.catalog.system).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = http.local_addr().unwrap();
        let hooks = MaintenanceHooks::default();
        let running = Arc::clone(&hooks.running);

        let requests = async {
            // Maintenance starts with the server, before a client comes.
            let (status, body) = send(address, "GET /v1/maintenance HTTP/1.1", "").await;
            assert!(status.starts_with("http/1.1 200"), "{status} {body}");
            assert_eq!(body["catalogs"], serde_json::json!(["local"]));
            assert!(running.get().is_some());

            sql(address, "CREATE TABLE t (id BIGINT NOT NULL) USING iceberg").await;
            for id in 0..12 {
                sql(address, &format!("INSERT INTO t VALUES ({id})")).await;
            }
            let deadline = tokio::time::Instant::now() + TIMEOUT;
            let table = loop {
                let (_, body) = send(address, "GET /v1/maintenance HTTP/1.1", "").await;
                let table = body["tables"][0].clone();
                let rewritten = table["counters"]["rewritten_data_files"].as_u64();
                if rewritten.is_some_and(|files| files >= 4) {
                    break table;
                }
                assert!(tokio::time::Instant::now() < deadline, "{body}");
                tokio::time::sleep(Duration::from_millis(100)).await;
            };
            assert_eq!(table["table"], "local.default.t");
            // The commits of the inserts reached the scheduler, whichever came after the table
            // was first listed.
            assert!(table["counters"]["notified_commits"].as_u64().unwrap() >= 1, "{table}");
            let run = &table["recent_runs"][0];
            assert_eq!(run["procedure"], "rewrite_data_files", "{table}");
            let files = sql(address, "SELECT count(*) FROM t.files").await;
            assert!(files[0][0].as_str().unwrap().parse::<u64>().unwrap() < 12, "{files}");
            let rows = sql(address, "SELECT count(*), sum(id) FROM t").await;
            assert_eq!(rows, serde_json::json!([["12", "66"]]));
        };
        let services = ServerServices {
            runtime: RuntimeHandle::new(Handle::current(), Handle::current()),
            resources: Default::default(),
            job_runners: Box::new(LocalJobs),
            maintenance: hooks,
            admission: Arc::new(|_| Box::pin(async { Ok(Box::new(()) as Box<dyn Send + Sync>) })),
            queries: Arc::default(),
            password: None,
            ingest: Default::default(),
        };
        let endpoint = HttpEndpoint {
            listener: http,
            allowed_hosts: AllowedHosts::default(),
            contrast_link: false,
        };
        serve(listener, Some(endpoint), requests, config, services)
            .await
            .unwrap();
        // The server stopped its maintenance with itself.
        let stopped = running.get().unwrap();
        let before = stopped.metrics();
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(stopped.metrics(), before);
    });
}
