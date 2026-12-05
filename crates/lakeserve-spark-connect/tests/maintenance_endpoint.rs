//! Serve with table maintenance on, write small files through the HTTP endpoint, with SQL and
//! with buffered ingest, and read what maintenance did from `GET /v1/maintenance`.
#![expect(clippy::unwrap_used, clippy::panic)]

use std::net::SocketAddr;
use std::path::Path;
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
use lakeserve_spark_connect::ingest::IngestHooks;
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
        // The first telemetry of the process stays.
        let _ = init_telemetry(&config.telemetry, &config.catalog.system);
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
            assert!(
                table["counters"]["notified_commits"].as_u64().unwrap() >= 1,
                "{table}"
            );
            let run = &table["recent_runs"][0];
            assert_eq!(run["procedure"], "rewrite_data_files", "{table}");
            let files = sql(address, "SELECT count(*) FROM t.files").await;
            assert!(
                files[0][0].as_str().unwrap().parse::<u64>().unwrap() < 12,
                "{files}"
            );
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

/// The configuration of a server whose default catalog is a warehouse in `dir`, with
/// maintenance on, buffered ingest on with its journals in `dir`, and `settings`.
fn ingest_config(dir: &Path, settings: &[(&str, &str)]) -> Arc<AppConfig> {
    let warehouse = dir.join("warehouse");
    std::fs::create_dir_all(warehouse.join("default")).unwrap();
    let mut defaults = vec![
        (
            "catalog.list",
            format!(
                "[{{name=\"local\", type=\"iceberg_local\", warehouse={:?}}}]",
                warehouse.to_str().unwrap()
            ),
        ),
        ("catalog.default_catalog", "local".to_string()),
        ("maintenance.enabled", "true".to_string()),
        ("maintenance.sweep_interval_ms", "200".to_string()),
        ("maintenance.min_check_interval_ms", "20".to_string()),
        ("ingest.enabled", "true".to_string()),
        (
            "ingest.directory",
            dir.join("ingest").to_str().unwrap().to_string(),
        ),
        ("ingest.publish_interval_ms", "100".to_string()),
    ];
    defaults.extend(
        settings
            .iter()
            .map(|(key, value)| (*key, value.to_string())),
    );
    let figment = AppConfig::figment("LAKESERVE_MAINTENANCE_TEST_", &[], &defaults, None).unwrap();
    let config = Arc::new(AppConfig::from_figment(&figment).unwrap());
    let _ = init_telemetry(&config.telemetry, &config.catalog.system);
    config
}

/// Serves with `config` until `requests`, which gets the HTTP endpoint's address, is done, with
/// ingest held back by maintenance's gate and telling no one of its commits, as the server is.
async fn serving_ingest<F, R>(config: Arc<AppConfig>, requests: F)
where
    F: FnOnce(SocketAddr) -> R,
    R: Future<Output = ()>,
{
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = http.local_addr().unwrap();
    let maintenance = MaintenanceHooks::default();
    let ingest = IngestHooks {
        gate: maintenance.running.gate(),
        observer: None,
        running: Arc::default(),
    };
    let services = ServerServices {
        runtime: RuntimeHandle::new(Handle::current(), Handle::current()),
        resources: Default::default(),
        job_runners: Box::new(LocalJobs),
        maintenance,
        admission: Arc::new(|_| Box::pin(async { Ok(Box::new(()) as Box<dyn Send + Sync>) })),
        queries: Arc::default(),
        password: None,
        ingest,
    };
    let endpoint = HttpEndpoint {
        listener: http,
        allowed_hosts: AllowedHosts::default(),
        contrast_link: false,
    };
    serve(
        listener,
        Some(endpoint),
        requests(address),
        config,
        services,
    )
    .await
    .unwrap();
}

/// Posts the rows of `ids` to the table `spans` as lines of JSON, with `query` after its name.
async fn ingest(address: SocketAddr, query: &str, ids: std::ops::Range<i64>) -> Value {
    let lines = ids
        .map(|id| format!("{{\"id\": {id}, \"name\": \"n{id}\"}}\n"))
        .collect::<String>();
    let head = format!("POST /v1/ingest?table=spans{query} HTTP/1.1");
    let (status, body) = send(address, &head, &lines).await;
    assert!(status.starts_with("http/1.1 200"), "{status} {body}");
    body
}

/// What `GET /v1/maintenance` says of the table `spans`, once it is maintained.
async fn maintained(address: SocketAddr) -> Value {
    let deadline = tokio::time::Instant::now() + TIMEOUT;
    loop {
        let (_, body) = send(address, "GET /v1/maintenance HTTP/1.1", "").await;
        let tables = body["tables"].as_array().cloned().unwrap_or_default();
        if let Some(table) = tables
            .into_iter()
            .find(|table| table["table"] == "local.default.spans")
        {
            return table;
        }
        assert!(tokio::time::Instant::now() < deadline, "{body}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The one value of a query's one row, as a number.
async fn number(address: SocketAddr, query: &str) -> u64 {
    let rows = sql(address, query).await;
    rows[0][0].as_str().unwrap().parse().unwrap()
}

const CREATE: &str = "CREATE TABLE spans (id BIGINT NOT NULL, name STRING) USING iceberg";

/// Ingest's commits reach maintenance through the server's commit observers, as every commit
/// of its sessions does, and so once each: ingest itself tells no one.
#[test]
fn each_publication_of_ingest_reaches_maintenance_once() {
    on_server(|| async {
        let dir = tempfile::tempdir().unwrap();
        // Twelve small files are fewer than the default threshold: every snapshot of the table
        // is a publication.
        let config = ingest_config(dir.path(), &[]);
        serving_ingest(config, |address| async move {
            sql(address, CREATE).await;
            let table = maintained(address).await;
            assert_eq!(table["counters"]["notified_commits"], 0, "{table}");
            const REQUESTS: i64 = 12;
            for request in 0..REQUESTS {
                let body = ingest(address, "&wait=published", request * 5..request * 5 + 5).await;
                assert_eq!(body["published"], true, "{body}");
            }
            let publications = number(
                address,
                "SELECT count(*) FROM spans.snapshots WHERE operation = 'append'",
            )
            .await;
            assert_eq!(publications, REQUESTS as u64);
            let files = number(
                address,
                "SELECT sum(cast(summary['added-data-files'] AS BIGINT)) FROM spans.snapshots",
            )
            .await;
            let bytes = number(
                address,
                "SELECT sum(cast(summary['added-files-size'] AS BIGINT)) FROM spans.snapshots",
            )
            .await;
            let table = maintained(address).await;
            let counters = &table["counters"];
            assert_eq!(counters["notified_commits"], publications, "{table}");
            assert_eq!(counters["notified_files"], files, "{table}");
            assert_eq!(counters["notified_bytes"], bytes, "{table}");
            assert_eq!(
                sql(address, "SELECT count(*), count(DISTINCT id) FROM spans").await,
                serde_json::json!([["60", "60"]])
            );
        })
        .await;
    });
}

/// Rows that clients keep sending end in a few files, each row once, while maintenance merges
/// the files that each publication leaves.
#[test]
fn continuous_ingest_ends_with_few_files_and_every_row() {
    on_server(|| async {
        let dir = tempfile::tempdir().unwrap();
        let config = ingest_config(dir.path(), &[("maintenance.l0_soft_files", "4")]);
        serving_ingest(config, |address| async move {
            sql(address, CREATE).await;
            const CLIENTS: i64 = 4;
            const REQUESTS: i64 = 200;
            const ROWS: i64 = 10;
            let clients = (0..CLIENTS)
                .map(|client| {
                    tokio::spawn(async move {
                        for request in 0..REQUESTS {
                            let first = (client * REQUESTS + request) * ROWS;
                            ingest(address, "", first..first + ROWS).await;
                            tokio::time::sleep(Duration::from_millis(40)).await;
                        }
                    })
                })
                .collect::<Vec<_>>();
            // Queries during ingest and maintenance see whole publications, each row once.
            let mut seen = 0;
            while !clients.iter().all(|client| client.is_finished()) {
                let rows = sql(address, "SELECT count(*), count(DISTINCT id) FROM spans").await;
                let count = rows[0][0].as_str().unwrap().parse::<i64>().unwrap();
                assert_eq!(rows[0][0], rows[0][1], "{rows}");
                assert_eq!(count % ROWS, 0, "{rows}");
                assert!(count >= seen, "{count} after {seen}");
                seen = count;
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            for client in clients {
                client.await.unwrap();
            }
            let total = CLIENTS * REQUESTS * ROWS;
            let body = ingest(address, "&wait=published", total..total + 1).await;
            assert_eq!(body["published"], true, "{body}");
            let total = total + 1;
            let publications = number(
                address,
                "SELECT count(*) FROM spans.snapshots WHERE operation = 'append'",
            )
            .await;
            let deadline = tokio::time::Instant::now() + TIMEOUT;
            let files = loop {
                let files = number(address, "SELECT count(*) FROM spans.files").await;
                if files <= 4 {
                    break files;
                }
                assert!(tokio::time::Instant::now() < deadline, "{files} files");
                tokio::time::sleep(Duration::from_millis(200)).await;
            };
            let table = maintained(address).await;
            assert!(
                table["counters"]["rewritten_data_files"].as_u64().unwrap() > files,
                "{table}"
            );
            let sum = total * (total - 1) / 2;
            assert_eq!(
                sql(
                    address,
                    "SELECT count(*), sum(id), count(DISTINCT id) FROM spans"
                )
                .await,
                serde_json::json!([[total.to_string(), sum.to_string(), total.to_string()]])
            );
            eprintln!("{publications} publications ended in {files} files: {table}");
        })
        .await;
    });
}
