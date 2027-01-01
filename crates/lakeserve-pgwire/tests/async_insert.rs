//! Async insert end to end: Spark Connect, PostgreSQL and HTTP clients insert into Iceberg tables
//! in a temporary directory, and the server buffers their rows and commits them together.
#![expect(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::future::Future;
use std::io::{Cursor, Write};
use std::net::SocketAddr;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::ipc::reader::StreamReader;
use flate2::Compression;
use flate2::write::GzEncoder;
use lakeserve_common::config::{AppConfig, ENV_VAR_PREFIX};
use lakeserve_common::runtime::{RuntimeHandle, RuntimeManager};
use lakeserve_common_datafusion::session::job::JobRunner;
use lakeserve_execution::job_runner::LocalJobRunner;
use lakeserve_iceberg::cache::{IcebergMetadataCache, IcebergMetadataCacheOptions};
use lakeserve_iceberg::file_counts::FileCounts;
use lakeserve_maintenance::{InsertPressure, Policy, insert_pressure};
use lakeserve_pgwire::{PgEndpoint, endpoint};
use lakeserve_session::error::SessionResult;
use lakeserve_session::runtime::ServerResources;
use lakeserve_session::session_factory::SessionJobRunnerFactory;
use lakeserve_source::otlp::proto::collector::trace::v1::{
    ExportTraceServiceRequest, ExportTraceServiceResponse,
};
use lakeserve_spark_connect::entrypoint::{AdmissionControl, Endpoint, ServerServices, serve_with};
use lakeserve_spark_connect::http::{AllowedHosts, HttpEndpoint};
use lakeserve_spark_connect::insert::{AsyncInserts, buffer_options};
use lakeserve_spark_connect::local::LocalServer;
use lakeserve_spark_connect::server::SparkConnectServer;
use lakeserve_spark_connect::spark::connect::execute_plan_response::{
    ResponseType, SqlCommandResult,
};
use lakeserve_spark_connect::spark::connect::spark_connect_service_client::SparkConnectServiceClient;
use lakeserve_spark_connect::spark::connect::{
    Command, ExecutePlanRequest, LocalRelation, Plan, Relation, Sql, SqlCommand, command, plan,
    relation,
};
use lakeserve_telemetry::telemetry::init_telemetry;
use prost::Message;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::runtime::Handle;
use tokio_postgres::error::SqlState;
use tokio_postgres::{Client, NoTls, SimpleQueryMessage};
use tonic::transport::Channel;

/// The longest a test may take.
const TIMEOUT: Duration = Duration::from_secs(120);

struct LocalJobs;

impl SessionJobRunnerFactory for LocalJobs {
    fn create(&self, session_id: String) -> SessionResult<Box<dyn JobRunner>> {
        Ok(Box::new(LocalJobRunner::new(session_id)))
    }
}

/// The configuration of a server whose tables are Iceberg tables under `dir`, which commits
/// buffered inserts every `interval` and holds at most `buffer_size` bytes of them.
fn config(dir: &Path, interval: Duration, buffer_size: u64) -> Arc<AppConfig> {
    let warehouse = dir.join("warehouse");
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
    ];
    let figment = AppConfig::figment(ENV_VAR_PREFIX, &[], &defaults, None).unwrap();
    let mut config = AppConfig::from_figment(&figment).unwrap();
    config.insert.interval_ms = u64::try_from(interval.as_millis()).unwrap();
    config.insert.buffer_size = buffer_size;
    Arc::new(config)
}

/// Where a server's clients reach it.
#[derive(Clone, Copy)]
struct Addresses {
    spark: SocketAddr,
    pg: SocketAddr,
    http: SocketAddr,
}

fn admit_all() -> AdmissionControl {
    Arc::new(|_| Box::pin(async { Ok(Box::new(()) as Box<dyn Send + Sync>) }))
}

fn services(config: &AppConfig) -> (ServerServices, Arc<AsyncInserts>) {
    let resources = ServerResources {
        iceberg_cache: Arc::new(IcebergMetadataCache::new(&IcebergMetadataCacheOptions {
            text_indexes: config.iceberg.text_indexes,
            ..Default::default()
        })),
        ..Default::default()
    };
    let inserts = AsyncInserts::new(
        buffer_options(&config.insert),
        &resources.memory_pool,
        admit_all(),
    );
    let services = ServerServices {
        runtime: RuntimeHandle::new(Handle::current(), Handle::current()),
        resources,
        job_runners: Box::new(LocalJobs),
        admission: admit_all(),
        queries: Arc::default(),
        password: None,
        inserts: Some(Arc::clone(&inserts)),
        maintenance: Arc::default(),
    };
    (services, inserts)
}

#[test]
fn local_sql_buffers_eligible_inserts_by_default() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = config(dir.path(), Duration::from_millis(500), 256 << 20);
    run(&cfg, || async {
        let (services, _) = services(&cfg);
        let server = LocalServer::try_new(Arc::clone(&cfg), services).unwrap();
        for sql in [
            "CREATE TABLE t (id BIGINT)",
            "INSERT INTO t VALUES (1), (2)",
            "SET lakeserve.async_insert = false",
            "INSERT INTO t VALUES (3)",
        ] {
            server.run(sql.to_string(), |_| Ok(())).await.unwrap();
        }
        let stats = server.insert_stats();
        assert_eq!((stats.statements, stats.rows, stats.commits), (1, 2, 1));
        assert_eq!(stats.tables, 0);
        server.shutdown().await.unwrap();
    });
}

#[test]
fn local_script_batches_1000_sequential_inserts_without_waiting_on_interval() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();
    let cfg = config(dir.path(), Duration::from_millis(500), 256 << 20);
    run(&cfg, || async {
        let (services, _) = services(&cfg);
        let server = LocalServer::try_new(Arc::clone(&cfg), services).unwrap();
        server
            .run("CREATE TABLE t (id BIGINT)".to_string(), |_| Ok(()))
            .await
            .unwrap();
        let started = Instant::now();
        for id in 0..1_000_i64 {
            server
                .run(format!("INSERT INTO t VALUES ({id})"), |_| Ok(()))
                .await
                .unwrap();
        }
        let mut seen = Vec::new();
        server
            .run("SELECT COUNT(*), SUM(id) FROM t".to_string(), |batch| {
                let count = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<datafusion::arrow::array::Int64Array>()
                    .unwrap()
                    .value(0);
                let sum = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<datafusion::arrow::array::Int64Array>()
                    .unwrap()
                    .value(0);
                seen.push((count, sum));
                Ok(())
            })
            .await
            .unwrap();
        let elapsed = started.elapsed();
        let stats = server.insert_stats();
        server.shutdown().await.unwrap();

        assert_eq!(seen, vec![(1_000, 499_500)]);
        assert_eq!(stats.statements, 1_000);
        assert_eq!(stats.rows, 1_000);
        let snaps = snapshots(&path, "t").len();
        // With 500 ms interval, commits happen only as wall-clock intervals elapse — never once
        // per statement and with zero idle sleep between sequential INSERTs.
        let max_interval_commits = (elapsed.as_millis() / 500) as usize + 3;
        assert!(
            snaps >= 1 && snaps <= max_interval_commits.min(100),
            "expected far fewer than 1000 snapshots (<= {max_interval_commits}), got {snaps} (commits={}, elapsed={elapsed:?})",
            stats.commits
        );
        // 1,000 sequential waits on a 500 ms interval would take ~500 s.
        assert!(
            elapsed < Duration::from_secs(250),
            "sequential local inserts waited on insert.interval_ms: {elapsed:?}"
        );
    });

    // With a long interval, all 1,000 sequential INSERTs land in a single snapshot and finish
    // without waiting on the interval at all.
    let dir2 = tempfile::tempdir().unwrap();
    let path2 = dir2.path().to_path_buf();
    let cfg2 = config(dir2.path(), Duration::from_secs(600), 256 << 20);
    run(&cfg2, || async {
        let (services, _) = services(&cfg2);
        let server = LocalServer::try_new(Arc::clone(&cfg2), services).unwrap();
        server
            .run("CREATE TABLE t (id BIGINT)".to_string(), |_| Ok(()))
            .await
            .unwrap();
        let started = Instant::now();
        for id in 0..1_000_i64 {
            server
                .run(format!("INSERT INTO t VALUES ({id})"), |_| Ok(()))
                .await
                .unwrap();
        }
        let mut count = None;
        server
            .run("SELECT COUNT(*) FROM t".to_string(), |batch| {
                count = Some(
                    batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<datafusion::arrow::array::Int64Array>()
                        .unwrap()
                        .value(0),
                );
                Ok(())
            })
            .await
            .unwrap();
        let elapsed = started.elapsed();
        server.shutdown().await.unwrap();
        assert_eq!(count, Some(1_000));
        assert_eq!(snapshots(&path2, "t").len(), 1);
        assert!(
            elapsed < Duration::from_secs(600),
            "1000 local inserts waited on the interval: {elapsed:?}"
        );
    });
}

#[test]
fn local_insert_fitting_errors_fail_immediately_and_commit_errors_name_lost_statements() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();
    let cfg = config(dir.path(), Duration::from_secs(60), 256 << 20);
    run(&cfg, || async {
        let (services, _) = services(&cfg);
        let server = LocalServer::try_new(Arc::clone(&cfg), services).unwrap();
        server
            .run(
                "CREATE TABLE t (id BIGINT NOT NULL)".to_string(),
                |_| Ok(()),
            )
            .await
            .unwrap();
        // Buffer two valid inserts (not yet committed because interval is 60s).
        server
            .run("INSERT INTO t VALUES (10)".to_string(), |_| Ok(()))
            .await
            .unwrap();
        server
            .run("INSERT INTO t VALUES (20)".to_string(), |_| Ok(()))
            .await
            .unwrap();
        assert_eq!(server.insert_stats().commits, 0);

        // NOT NULL violation fails immediately on this statement without losing the buffered rows.
        let err = server
            .run("INSERT INTO t VALUES (NULL)".to_string(), |_| Ok(()))
            .await
            .unwrap_err();
        assert!(
            err.contains("NOT_NULL") || err.contains("null") || err.contains("NULL"),
            "expected NOT NULL error, got: {err}"
        );

        // SELECT flushes the two valid buffered inserts and sees both rows.
        let mut count = None;
        server
            .run("SELECT COUNT(*) FROM t".to_string(), |batch| {
                count = Some(
                    batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<datafusion::arrow::array::Int64Array>()
                        .unwrap()
                        .value(0),
                );
                Ok(())
            })
            .await
            .unwrap();
        assert_eq!(count, Some(2));
        assert_eq!(server.insert_stats().commits, 1);

        // Buffer two more inserts, then break the table directory so the commit triggered by SELECT
        // fails and names the lost statements.
        server
            .run("INSERT INTO t VALUES (30)".to_string(), |_| Ok(()))
            .await
            .unwrap();
        server
            .run("INSERT INTO t VALUES (40)".to_string(), |_| Ok(()))
            .await
            .unwrap();
        let table_dir = path.join("warehouse").join("default").join("t");
        std::fs::remove_dir_all(&table_dir).unwrap();
        let err = server
            .run("SELECT COUNT(*) FROM t".to_string(), |_| Ok(()))
            .await
            .unwrap_err();
        assert!(
            err.contains("INSERT INTO t VALUES (30)") && err.contains("INSERT INTO t VALUES (40)"),
            "expected lost statements to be named in statement-triggered commit error, got: {err}"
        );
        server.shutdown().await.unwrap();
    });

    // Also verify exit-time commit failure reports the lost statements from shutdown().
    let dir2 = tempfile::tempdir().unwrap();
    let path2 = dir2.path().to_path_buf();
    let config2 = config(dir2.path(), Duration::from_secs(60), 256 << 20);
    run(&config2, || async {
        let (services, _) = services(&config2);
        let server = LocalServer::try_new(Arc::clone(&config2), services).unwrap();
        server
            .run("CREATE TABLE t (id BIGINT)".to_string(), |_| Ok(()))
            .await
            .unwrap();
        server
            .run("INSERT INTO t VALUES (101)".to_string(), |_| Ok(()))
            .await
            .unwrap();
        server
            .run("INSERT INTO t VALUES (102)".to_string(), |_| Ok(()))
            .await
            .unwrap();
        std::fs::remove_dir_all(path2.join("warehouse").join("default").join("t")).unwrap();
        let err = server.shutdown().await.unwrap_err().to_string();
        assert!(
            err.contains("INSERT INTO t VALUES (101)")
                && err.contains("INSERT INTO t VALUES (102)"),
            "expected lost statements to be named in exit commit error, got: {err}"
        );
    });
}

/// Serves Spark Connect, PostgreSQL and HTTP with a buffer of inserts, runs `test` with their
/// addresses and returns once the server has stopped.
async fn with_server<F, Fut>(config: Arc<AppConfig>, test: F)
where
    F: FnOnce(Addresses) -> Fut,
    Fut: Future<Output = ()>,
{
    with_server_counting(config, |at, _, _| test(at)).await;
}

/// Serves as [`with_server`] does, and runs `test` with the addresses and the server's counts of
/// table files.
async fn with_server_counting<F, Fut>(config: Arc<AppConfig>, test: F)
where
    F: FnOnce(Addresses, Arc<FileCounts>, Arc<AsyncInserts>) -> Fut,
    Fut: Future<Output = ()>,
{
    with_server_inspecting(config, |at, server, inserts| {
        test(at, Arc::clone(server.file_counts()), inserts)
    })
    .await;
}

async fn with_server_inspecting<F, Fut>(config: Arc<AppConfig>, test: F)
where
    F: FnOnce(Addresses, Arc<SparkConnectServer>, Arc<AsyncInserts>) -> Fut,
    Fut: Future<Output = ()>,
{
    with_admission(config, admit_all(), test).await;
}

async fn with_admission<F, Fut>(config: Arc<AppConfig>, admission: AdmissionControl, test: F)
where
    F: FnOnce(Addresses, Arc<SparkConnectServer>, Arc<AsyncInserts>) -> Fut,
    Fut: Future<Output = ()>,
{
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let pg_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addresses = Addresses {
        spark: listener.local_addr().unwrap(),
        pg: pg_listener.local_addr().unwrap(),
        http: http_listener.local_addr().unwrap(),
    };
    let (mut services, inserts) = services(&config);
    services.admission = admission;
    let stopped = Arc::downgrade(&inserts);
    let http = HttpEndpoint {
        listener: http_listener,
        allowed_hosts: AllowedHosts::default(),
        contrast_link: false,
    };
    let (server_tx, server_rx) = tokio::sync::oneshot::channel();
    let pg = endpoint(pg_listener, PgEndpoint::default());
    let pg: Endpoint = Box::new(
        move |server: Arc<SparkConnectServer>, authenticator, shutdown| {
            let _ = server_tx.send(Arc::clone(&server));
            pg(server, authenticator, shutdown)
        },
    );
    let test = async move {
        let server = server_rx.await.unwrap();
        tokio::time::timeout(TIMEOUT, test(addresses, server, inserts))
            .await
            .expect("the test timed out");
    };
    serve_with(listener, Some(http), vec![pg], test, config, services)
        .await
        .unwrap();
    assert!(
        stopped.upgrade().is_none(),
        "a stopped server still holds its insert buffer"
    );
}

/// Runs the future that `test` makes on a thread with room for its deep futures, on runtimes
/// like the server's.
fn run<F, Fut>(config: &AppConfig, test: F)
where
    F: FnOnce() -> Fut + Send,
    Fut: Future<Output = ()>,
{
    static RUNTIME: OnceLock<RuntimeManager> = OnceLock::new();
    let runtime = RUNTIME.get_or_init(|| {
        let runtime = RuntimeManager::try_new(&config.runtime).unwrap();
        runtime.handle().primary().block_on(async {
            init_telemetry(&config.telemetry, &config.catalog.system).unwrap();
        });
        runtime
    });
    let primary = runtime.handle().primary().clone();
    std::thread::scope(|scope| {
        std::thread::Builder::new()
            .stack_size(64 << 20)
            .spawn_scoped(scope, || primary.block_on(test()))
            .unwrap()
            .join()
            .unwrap();
    });
}

async fn connect(address: SocketAddr) -> Client {
    let (client, connection) = tokio_postgres::connect(
        &format!(
            "host={} port={} user=tester dbname=default",
            address.ip(),
            address.port()
        ),
        NoTls,
    )
    .await
    .unwrap();
    tokio::spawn(connection);
    client
}

/// The rows that the statement `sql` affected, as its command tag counts them.
async fn affected(client: &Client, sql: &str) -> Result<u64, tokio_postgres::Error> {
    Ok(client
        .simple_query(sql)
        .await?
        .into_iter()
        .find_map(|message| match message {
            SimpleQueryMessage::CommandComplete(rows) => Some(rows),
            _ => None,
        })
        .unwrap())
}

/// The single value of the query `sql`, as text.
async fn value(client: &Client, sql: &str) -> String {
    client
        .simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e:?}"))
        .into_iter()
        .find_map(|message| match message {
            SimpleQueryMessage::Row(row) => Some(row.get(0).unwrap().to_string()),
            _ => None,
        })
        .unwrap()
}

fn code(error: &tokio_postgres::Error) -> SqlState {
    error
        .code()
        .cloned()
        .unwrap_or_else(|| panic!("no SQLSTATE: {error:?}"))
}

/// Runs `sql` as a Spark Connect client's SQL command in `session`, and returns the batches it
/// answers.
async fn spark_sql(
    address: SocketAddr,
    session: &str,
    sql: &str,
) -> Result<Vec<RecordBatch>, tonic::Status> {
    let channel = Channel::from_shared(format!("http://{address}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let request = ExecutePlanRequest {
        session_id: session.to_string(),
        plan: Some(Plan {
            op_type: Some(plan::OpType::Command(Command {
                command_type: Some(command::CommandType::SqlCommand(SqlCommand {
                    input: Some(Relation {
                        common: None,
                        rel_type: Some(relation::RelType::Sql(Sql {
                            query: sql.to_string(),
                            ..Default::default()
                        })),
                    }),
                    ..Default::default()
                })),
            })),
        }),
        ..Default::default()
    };
    let mut stream = SparkConnectServiceClient::new(channel)
        .execute_plan(request)
        .await?
        .into_inner();
    let mut batches = Vec::new();
    while let Some(response) = stream.message().await? {
        let data = match response.response_type {
            Some(ResponseType::ArrowBatch(batch)) => batch.data,
            Some(ResponseType::SqlCommandResult(SqlCommandResult {
                relation:
                    Some(Relation {
                        rel_type:
                            Some(relation::RelType::LocalRelation(LocalRelation {
                                data: Some(data),
                                ..
                            })),
                        ..
                    }),
            })) => data,
            _ => continue,
        };
        for batch in StreamReader::try_new(Cursor::new(data), None).unwrap() {
            batches.push(batch.unwrap());
        }
    }
    Ok(batches)
}

/// The response to `POST /v1/ingest?table=<table>` with `body` and `headers`: its status and
/// its body.
async fn ingest(
    address: SocketAddr,
    table: &str,
    headers: &[(&str, &str)],
    body: &[u8],
) -> (u16, serde_json::Value) {
    let path = format!("/v1/ingest?table={table}");
    let (status, body) = post(address, &path, headers, body).await;
    let text = || serde_json::json!(String::from_utf8_lossy(&body));
    let body = serde_json::from_slice(&body).unwrap_or_else(|_| text());
    (status, body)
}

/// The response to a POST of `body` to `path`: its status and its body.
async fn post(
    address: SocketAddr,
    path: &str,
    headers: &[(&str, &str)],
    body: &[u8],
) -> (u16, Vec<u8>) {
    let mut stream = TcpStream::connect(address).await.unwrap();
    let mut head = format!(
        "POST {path} HTTP/1.1\r\nhost: {address}\r\ncontent-length: {}\r\n\
         connection: close\r\n",
        body.len()
    );
    for (name, value) in headers {
        head.push_str(&format!("{name}: {value}\r\n"));
    }
    head.push_str("\r\n");
    stream.write_all(head.as_bytes()).await.unwrap();
    // A server that refuses the request can answer, and close, before it has read the body.
    let _ = stream.write_all(body).await;
    let mut response = Vec::new();
    let _ = stream.read_to_end(&mut response).await;
    let end = response.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
    let head = String::from_utf8_lossy(&response[..end]).into_owned();
    let status = head.split(' ').nth(1).unwrap().parse().unwrap();
    (status, response.split_off(end + 4))
}

const NDJSON: (&str, &str) = ("content-type", "application/x-ndjson");

fn latest_metadata(dir: &Path, name: &str) -> serde_json::Value {
    let metadata = dir
        .join("warehouse")
        .join("default")
        .join(name)
        .join("metadata");
    let version = |path: &Path| -> u64 {
        let file = path.file_name().unwrap().to_str().unwrap();
        file.trim_start_matches('v')
            .split(|c: char| !c.is_ascii_digit())
            .next()
            .unwrap()
            .parse()
            .unwrap_or(0)
    };
    let latest = std::fs::read_dir(&metadata)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.to_str().unwrap().ends_with(".metadata.json"))
        .max_by_key(|path| version(path))
        .unwrap();
    serde_json::from_slice(&std::fs::read(latest).unwrap()).unwrap()
}

/// The snapshots of the table `name` in the warehouse under `dir`, oldest first.
fn snapshots(dir: &Path, name: &str) -> Vec<i64> {
    latest_metadata(dir, name)["snapshots"]
        .as_array()
        .map(|snapshots| {
            snapshots
                .iter()
                .map(|snapshot| snapshot["snapshot-id"].as_i64().unwrap())
                .collect()
        })
        .unwrap_or_default()
}

/// A VALUES list of `rows` rows `(id, 'padding')` from `from`.
fn values(from: usize, rows: usize) -> String {
    (from..from + rows)
        .map(|id| format!("({id}, 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa')"))
        .collect::<Vec<_>>()
        .join(", ")
}

#[test]
fn large_values_planning_is_charged_before_execution_on_every_endpoint() {
    let dir = tempfile::tempdir().unwrap();
    let config = config(dir.path(), Duration::from_secs(3), 256 << 20);
    lakeserve_execution::admission::CpuSlotsConfig::default().install(4);
    run(&config, || {
        with_server_inspecting(Arc::clone(&config), |at, server, _| async move {
            let sql = format!("INSERT INTO missing VALUES ('{}", "x".repeat(128 << 10));
            let client = connect(at.pg).await;
            let first = server
                .plan_request(sql.len(), async {
                    Arc::clone(lakeserve_memory::current().unwrap().slots())
                })
                .await;
            let second = server
                .plan_request(sql.len(), async {
                    Arc::clone(lakeserve_memory::current().unwrap().slots())
                })
                .await;
            assert!(
                !Arc::ptr_eq(&first, &second),
                "each large request must get its own CPU-slot identity"
            );
            let large_plans = || server.large_plans();
            let before = large_plans();
            assert!(
                client
                    .simple_query("INSERT INTO missing VALUES ('x')")
                    .await
                    .is_err()
            );
            assert_eq!(
                large_plans(),
                before,
                "small queries bypass the planning slot"
            );
            let small = format!("SELECT $1::text /* {} */", "$".repeat(4096));
            let prepared = client.prepare(&small).await.unwrap();
            assert_eq!(large_plans(), before, "only parameter tokens expand");
            let row = client.query_one(&prepared, &[&"small"]).await.unwrap();
            assert_eq!(row.get::<_, String>(0), "small");
            let before = large_plans();
            assert!(client.simple_query(&sql).await.is_err());
            assert!(large_plans() > before, "PostgreSQL simple query");
            let before = large_plans();
            assert!(client.prepare(&sql).await.is_err());
            assert!(large_plans() > before, "PostgreSQL extended query");
            let before = large_plans();
            assert!(
                spark_sql(at.spark, &uuid::Uuid::new_v4().to_string(), &sql)
                    .await
                    .is_err()
            );
            assert!(large_plans() > before, "Spark Connect SQL command");
            let body = serde_json::json!({"sql": sql}).to_string();
            let mut http = TcpStream::connect(at.http).await.unwrap();
            let request = format!(
                "POST /v1/query HTTP/1.1\r\nhost: {}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                at.http,
                body.len()
            );
            let before = large_plans();
            http.write_all(request.as_bytes()).await.unwrap();
            let mut response = String::new();
            http.read_to_string(&mut response).await.unwrap();
            assert!(response.starts_with("HTTP/1.1 400"), "{response}");
            assert!(large_plans() > before, "HTTP SQL");
        })
    });
}

#[test]
fn large_select_is_not_slowed_by_other_clients_large_inserts() {
    let dir = tempfile::tempdir().unwrap();
    let config = config(dir.path(), Duration::from_millis(50), 256 << 20);
    lakeserve_execution::admission::CpuSlotsConfig::default().install(4);
    run(&config, || {
        with_server(Arc::clone(&config), |at| async move {
            let setup = connect(at.pg).await;
            setup
                .batch_execute("CREATE TABLE items (id INT, note VARCHAR) USING iceberg")
                .await
                .unwrap();
            setup
                .batch_execute("CREATE TABLE flood (id INT, body VARCHAR) USING iceberg")
                .await
                .unwrap();
            let tag =
                |id: usize| format!("item-{id:06}-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa");
            let seed = (1..=100)
                .map(|id| format!("({id}, '{}')", tag(id)))
                .collect::<Vec<_>>()
                .join(", ");
            setup
                .batch_execute(&format!("INSERT INTO items VALUES {seed}"))
                .await
                .unwrap();

            // ~105 KiB SELECT ... WHERE note IN (...)
            let in_list = (1..=1_800)
                .map(|id| format!("'{}'", tag(id)))
                .collect::<Vec<_>>()
                .join(", ");
            let select_sql = format!("SELECT COUNT(*) FROM items WHERE note IN ({in_list})");
            assert!(
                select_sql.len() >= 100 << 10,
                "expected ~100 KiB SELECT, got {} bytes",
                select_sql.len()
            );

            // Warm up and measure solo latency.
            let reader = connect(at.pg).await;
            assert_eq!(value(&reader, &select_sql).await, "100");
            let mut solo = Vec::new();
            for _ in 0..3 {
                let start = Instant::now();
                assert_eq!(value(&reader, &select_sql).await, "100");
                solo.push(start.elapsed());
            }
            solo.sort();
            let solo_median = solo[solo.len() / 2];

            // Flood the server from other clients with ~128 KiB INSERT ... VALUES statements.
            let large_insert = format!("INSERT INTO flood VALUES {}", values(0, 2200));
            assert!(large_insert.len() >= 120 << 10);
            let stop = Arc::new(AtomicBool::new(false));
            let inserts_done = Arc::new(AtomicUsize::new(0));
            let mut writers = Vec::new();
            for _ in 0..4 {
                let addr = at.pg;
                let sql = large_insert.clone();
                let stop = Arc::clone(&stop);
                let done = Arc::clone(&inserts_done);
                writers.push(tokio::spawn(async move {
                    let client = connect(addr).await;
                    while !stop.load(Ordering::Relaxed) {
                        if client.batch_execute(&sql).await.is_ok() {
                            done.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                }));
            }

            // Wait until the writers are actively submitting large inserts.
            let deadline = Instant::now() + Duration::from_secs(15);
            while inserts_done.load(Ordering::Relaxed) < 4 && Instant::now() < deadline {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            assert!(
                inserts_done.load(Ordering::Relaxed) >= 4,
                "writers should have completed large inserts"
            );

            let mut contended = Vec::new();
            for _ in 0..3 {
                let start = Instant::now();
                assert_eq!(value(&reader, &select_sql).await, "100");
                contended.push(start.elapsed());
            }
            stop.store(true, Ordering::Relaxed);
            for writer in writers {
                let _ = writer.await;
            }

            contended.sort();
            let contended_median = contended[contended.len() / 2];
            let limit = solo_median
                .mul_f64(3.0)
                .max(solo_median + Duration::from_millis(250));
            assert!(
                contended_median <= limit,
                "large SELECT median slowed under concurrent large INSERTs: solo={solo_median:?}, contended={contended_median:?}, limit={limit:?}"
            );
        })
    });
}

#[test]
fn inserts_from_every_client_land_in_one_commit() {
    let dir = tempfile::tempdir().unwrap();
    let config = config(dir.path(), Duration::from_secs(3), 256 << 20);
    let path = dir.path().to_path_buf();
    run(&config, || {
        with_server(Arc::clone(&config), |at| async move {
            let client = connect(at.pg).await;
            client
                .batch_execute("CREATE TABLE t (id BIGINT, src TEXT)")
                .await
                .unwrap();
            // The first insert into a table commits at once; the next wait for the interval.
            assert_eq!(
                affected(&client, "INSERT INTO t VALUES (0, 'first')")
                    .await
                    .unwrap(),
                1
            );
            assert_eq!(snapshots(&path, "t").len(), 1);

            let other = connect(at.pg).await;
            let pg = affected(
                &other,
                "INSERT INTO t VALUES (1, 'pg'), (2, 'pg'), (3, 'pg')",
            );
            let spark = spark_sql(
                at.spark,
                "8f2a3b52-46d0-4bd4-8e43-1a4f9f0a3c11",
                "INSERT INTO t VALUES (4, 'spark'), (5, 'spark')",
            );
            let body = (6..10)
                .map(|id| format!("{{\"id\": {id}, \"src\": \"http\"}}\n"))
                .collect::<String>();
            let http = ingest(at.http, "t", &[NDJSON], body.as_bytes());
            let (pg, spark, (status, answer)) = tokio::join!(pg, spark, http);
            assert_eq!(pg.unwrap(), 3);
            spark.unwrap();
            assert_eq!(status, 200, "{answer}");
            assert_eq!(answer["rows"], 4);
            assert_eq!(answer["table"], "t");

            let snapshots = snapshots(&path, "t");
            assert_eq!(snapshots.len(), 2, "{snapshots:?}");
            assert_eq!(answer["snapshot_id"].as_i64(), snapshots.last().copied());
            assert_eq!(value(&other, "SELECT count(*) FROM t").await, "10");
            assert_eq!(
                value(&client, "SELECT count(*) FROM t WHERE src = 'spark'").await,
                "2"
            );
        })
    });
}

/// A server without a configured catalog gives each session one of its own, in memory. The
/// buffer's session has none of its tables.
#[test]
fn tables_of_one_session_do_not_use_the_buffer() {
    let dir = tempfile::tempdir().unwrap();
    let config = Arc::new(AppConfig::load(None).unwrap());
    let location = dir.path().join("t").display().to_string();
    run(&config, || {
        with_server(Arc::clone(&config), |at| async move {
            let client = connect(at.pg).await;
            client
                .batch_execute(&format!(
                    "CREATE TABLE t (id BIGINT) USING iceberg LOCATION '{location}'"
                ))
                .await
                .unwrap();
            for insert in [
                "INSERT INTO t VALUES (1), (2)",
                "INSERT INTO t VALUES (3), (4)",
            ] {
                assert_eq!(affected(&client, insert).await.unwrap(), 2);
            }
            assert_eq!(value(&client, "SELECT sum(id) FROM t").await, "10");

            let session = uuid::Uuid::new_v4().to_string();
            let other = dir.path().join("u").display().to_string();
            for sql in [
                &format!("CREATE TABLE u (id BIGINT) USING iceberg LOCATION '{other}'"),
                "INSERT INTO u VALUES (1)",
            ] {
                spark_sql(at.spark, &session, sql).await.unwrap();
            }
        })
    });
}

#[test]
fn a_session_reads_its_insert_at_once() {
    let dir = tempfile::tempdir().unwrap();
    let config = config(dir.path(), Duration::from_millis(500), 256 << 20);
    run(&config, || {
        with_server(Arc::clone(&config), |at| async move {
            let client = connect(at.pg).await;
            client
                .batch_execute("CREATE TABLE t (id BIGINT)")
                .await
                .unwrap();
            for id in 0..4 {
                assert_eq!(
                    value(&client, "SELECT count(*) FROM t").await,
                    id.to_string()
                );
                affected(&client, &format!("INSERT INTO t VALUES ({id})"))
                    .await
                    .unwrap();
            }
            assert_eq!(value(&client, "SELECT count(*) FROM t").await, "4");
        })
    });
}

#[test]
fn a_shared_commit_preserves_column_names_after_a_reorder() {
    let dir = tempfile::tempdir().unwrap();
    let config = config(dir.path(), Duration::from_secs(4), 256 << 20);
    run(&config, || {
        with_server(Arc::clone(&config), |at| async move {
            let client = connect(at.pg).await;
            client
                .batch_execute("CREATE TABLE t (a BIGINT, b BIGINT)")
                .await
                .unwrap();
            affected(&client, "INSERT INTO t VALUES (0, 0)")
                .await
                .unwrap();
            let waiting = connect(at.pg).await;
            let pending = tokio::spawn(async move {
                affected(&waiting, "INSERT INTO t (a,b) VALUES (1,10)").await
            });
            tokio::time::sleep(Duration::from_millis(500)).await;
            client
                .batch_execute("ALTER TABLE t ALTER COLUMN b FIRST")
                .await
                .unwrap();
            affected(&client, "INSERT INTO t (a,b) VALUES (2,20)")
                .await
                .unwrap();
            pending.await.unwrap().unwrap();
            assert_eq!(
                value(&client, "SELECT count(*) FROM t WHERE b = 10 * a").await,
                "3"
            );
        })
    });
}

#[test]
fn a_bad_row_fails_its_statement_alone() {
    let dir = tempfile::tempdir().unwrap();
    let config = config(dir.path(), Duration::from_secs(2), 256 << 20);
    let path = dir.path().to_path_buf();
    run(&config, || {
        with_server(Arc::clone(&config), |at| async move {
            let client = connect(at.pg).await;
            client
                .batch_execute("CREATE TABLE t (id BIGINT, src TEXT)")
                .await
                .unwrap();
            affected(&client, "INSERT INTO t VALUES (0, 'first')")
                .await
                .unwrap();
            let (a, b, c) = (
                connect(at.pg).await,
                connect(at.pg).await,
                connect(at.pg).await,
            );
            let (good, bad, also_good, (status, answer)) = tokio::join!(
                affected(&a, "INSERT INTO t VALUES (1, 'a'), (2, 'a')"),
                affected(
                    &b,
                    "INSERT INTO t VALUES (3, 'b'), (raise_error('bad row'), 'b')"
                ),
                affected(&c, "INSERT INTO t VALUES (4, 'c')"),
                ingest(
                    at.http,
                    "t",
                    &[NDJSON],
                    b"{\"id\": 5}\n{\"id\": \"five\"}\n"
                ),
            );
            assert_eq!(good.unwrap(), 2);
            let bad = bad.unwrap_err();
            assert!(format!("{bad:?}").contains("bad row"), "{bad:?}");
            assert_eq!(also_good.unwrap(), 1);
            assert_eq!(status, 400, "{answer}");
            assert_eq!(value(&client, "SELECT count(*) FROM t").await, "4");
            assert_eq!(snapshots(&path, "t").len(), 2);
        })
    });
}

#[test]
fn two_servers_append_to_one_table() {
    concurrent_appends("");
}

#[test]
fn two_coordinators_each_collect_their_own_group_before_committing() {
    concurrent_appends(
        "TBLPROPERTIES ('lakeserve.ingest.batch-wait-ms'='60000', \
                        'lakeserve.ingest.batch-statements'='2')",
    );
}

fn concurrent_appends(properties: &str) {
    let dir = tempfile::tempdir().unwrap();
    let config = config(dir.path(), Duration::from_millis(200), 256 << 20);
    let other = Arc::clone(&config);
    run(&config, || {
        with_server(Arc::clone(&config), |one| async move {
            with_server(other, |two| async move {
                connect(one.pg)
                    .await
                    .batch_execute(&format!(
                        "CREATE TABLE t (id BIGINT, src TEXT) {properties}"
                    ))
                    .await
                    .unwrap();
                let insert = |at: Addresses, from: usize| async move {
                    let client = connect(at.pg).await;
                    for i in 0..10 {
                        let sql = format!("INSERT INTO t VALUES {}", values(from + i * 3, 3));
                        // A busy peer can win all five Iceberg attempts. Only a confirmed
                        // rejection permits resubmitting this statement. Never retry a lost reply.
                        let mut result = affected(&client, &sql).await;
                        for _ in 0..3 {
                            if !matches!(&result, Err(e) if code(e) == SqlState::T_R_SERIALIZATION_FAILURE) {
                                break;
                            }
                            tokio::time::sleep(Duration::from_secs(1)).await;
                            result = affected(&client, &sql).await;
                        }
                        assert_eq!(result.unwrap(), 3);
                    }
                };
                let concurrent =
                    (0..4).map(|n| insert(if n % 2 == 0 { one } else { two }, n * 100));
                futures::future::join_all(concurrent).await;
                for at in [one, two] {
                    let client = connect(at.pg).await;
                    client
                        .batch_execute("SET lakeserve.max_staleness_secs = 0")
                        .await
                        .unwrap();
                    assert_eq!(value(&client, "SELECT count(*) FROM t").await, "120");
                    assert_eq!(
                        value(&client, "SELECT count(DISTINCT id) FROM t").await,
                        "120"
                    );
                }
            })
            .await;
        })
    });
    if !properties.is_empty() {
        // Two clients per server, each waiting for its commit before sending again.
        assert_eq!(snapshots(dir.path(), "t").len(), 2 * 10);
    }
}

#[test]
fn two_oversized_inserts_and_a_buffered_insert_rebase_without_losing_rows() {
    let dir = tempfile::tempdir().unwrap();
    let config = config(dir.path(), Duration::ZERO, 8 << 10);
    run(&config, || {
        with_server_inspecting(Arc::clone(&config), |at, server, inserts| async move {
            let client = connect(at.pg).await;
            client
                .batch_execute("CREATE TABLE t (id INT, v TEXT) USING iceberg PARTITIONED BY (id)")
                .await
                .unwrap();
            let table = dir.path().join("warehouse/default/t");
            let url = lakeserve_iceberg::IcebergLakeSource::parse_table_url(vec![
                table.to_str().unwrap().to_string(),
            ])
            .await
            .unwrap();
            let ctx = server
                .session_manager()
                .get_or_create_session_context(uuid::Uuid::new_v4().to_string(), "test".into())
                .await
                .unwrap();
            let turn = lakeserve_iceberg::operations::commit_retry::commit_turn(
                ctx.state().config(),
                url.as_str(),
            )
            .await
            .unwrap();
            let mut writes = Vec::new();
            for (id, size) in [(1, 10), (2, 32768), (3, 49152)] {
                let pg = connect(at.pg).await;
                let sql = format!("INSERT INTO t VALUES ({id}, '{}')", "v".repeat(size));
                let write = tokio::spawn(async move { affected(&pg, &sql).await });
                let partition = table.join(format!("data/id={id}"));
                while !std::fs::read_dir(&partition).is_ok_and(|files| {
                    files
                        .flatten()
                        .any(|f| f.path().extension().is_some_and(|e| e == "parquet"))
                }) {
                    if write.is_finished() {
                        panic!("insert returned before its commit turn: {:?}", write.await);
                    }
                    tokio::task::yield_now().await;
                }
                writes.push(write);
            }
            assert!(snapshots(dir.path(), "t").is_empty());
            drop(turn);
            for write in writes {
                assert_eq!(write.await.unwrap().unwrap(), 1);
            }
            assert_eq!(inserts.stats().statements, 1);
            assert_eq!(snapshots(dir.path(), "t").len(), 3);
            assert_eq!(value(&client, "SELECT count(*) FROM t").await, "3");
            for (id, size) in [(1, 10), (2, 32768), (3, 49152)] {
                assert_eq!(
                    value(&client, &format!("SELECT length(v) FROM t WHERE id = {id}")).await,
                    size.to_string()
                );
            }
        })
    });
}

#[test]
fn a_replaced_table_fails_waiting_statements_as_not_found() {
    let dir = tempfile::tempdir().unwrap();
    let config = config(dir.path(), Duration::from_secs(4), 256 << 20);
    run(&config, || {
        with_server(Arc::clone(&config), |at| async move {
            let client = connect(at.pg).await;
            client
                .batch_execute("CREATE TABLE t (id BIGINT)")
                .await
                .unwrap();
            affected(&client, "INSERT INTO t VALUES (0)").await.unwrap();
            let waiting = connect(at.pg).await;
            let waiting =
                tokio::spawn(
                    async move { affected(&waiting, "INSERT INTO t VALUES (1), (2)").await },
                );
            tokio::time::sleep(Duration::from_millis(500)).await;
            client.batch_execute("DROP TABLE t").await.unwrap();
            client
                .batch_execute("CREATE TABLE t (id BIGINT)")
                .await
                .unwrap();
            let error = waiting.await.unwrap().unwrap_err();
            assert_eq!(code(&error), SqlState::UNDEFINED_TABLE, "{error:?}");
            assert_eq!(value(&client, "SELECT count(*) FROM t").await, "0");
            assert_eq!(
                affected(&client, "INSERT INTO t VALUES (3)").await.unwrap(),
                1
            );
            assert_eq!(value(&client, "SELECT count(*) FROM t").await, "1");
        })
    });
}

#[test]
fn a_replacement_with_different_columns_still_reports_the_missing_table() {
    let dir = tempfile::tempdir().unwrap();
    let config = config(dir.path(), Duration::from_secs(4), 256 << 20);
    run(&config, || {
        with_server_counting(Arc::clone(&config), |at, _, inserts| async move {
            let client = connect(at.pg).await;
            client
                .batch_execute("CREATE TABLE t (id BIGINT)")
                .await
                .unwrap();
            affected(&client, "INSERT INTO t VALUES (0)").await.unwrap();
            let other = connect(at.pg).await;
            let waiting =
                tokio::spawn(async move { affected(&other, "INSERT INTO t VALUES (1)").await });
            while inserts.stats().buffered_bytes == 0 {
                tokio::task::yield_now().await;
            }
            client.batch_execute("DROP TABLE t").await.unwrap();
            client
                .batch_execute("CREATE TABLE t (replacement TEXT)")
                .await
                .unwrap();
            let error = waiting.await.unwrap().unwrap_err();
            assert_eq!(code(&error), SqlState::UNDEFINED_TABLE, "{error:?}");
            assert_eq!(value(&client, "SELECT count(*) FROM t").await, "0");
        })
    });
}

#[test]
fn a_buffered_insert_does_not_write_a_replacement_column() {
    let dir = tempfile::tempdir().unwrap();
    let config = config(dir.path(), Duration::from_secs(4), 256 << 20);
    run(&config, || {
        with_server(Arc::clone(&config), |at| async move {
            let client = connect(at.pg).await;
            client
                .batch_execute("CREATE TABLE t (id BIGINT, x BIGINT)")
                .await
                .unwrap();
            affected(&client, "INSERT INTO t VALUES (0, 0)")
                .await
                .unwrap();
            let other = connect(at.pg).await;
            let waiting =
                tokio::spawn(async move { affected(&other, "INSERT INTO t VALUES (1, 42)").await });
            tokio::time::sleep(Duration::from_millis(500)).await;
            client
                .batch_execute("ALTER TABLE t DROP COLUMN x")
                .await
                .unwrap();
            client
                .batch_execute("ALTER TABLE t ADD COLUMN x BIGINT")
                .await
                .unwrap();
            assert!(waiting.await.unwrap().is_err());
            assert_eq!(value(&client, "SELECT count(x) FROM t").await, "0");
        })
    });
}

#[test]
fn a_stopped_buffer_does_not_fall_back_to_a_direct_insert() {
    let dir = tempfile::tempdir().unwrap();
    let config = config(dir.path(), Duration::ZERO, 256 << 20);
    run(&config, || {
        with_server_counting(Arc::clone(&config), |at, _, inserts| async move {
            let client = connect(at.pg).await;
            client
                .batch_execute("CREATE TABLE t (id BIGINT)")
                .await
                .unwrap();
            inserts.close().await;
            let error = affected(&client, "INSERT INTO t VALUES (1)")
                .await
                .unwrap_err();
            assert_eq!(code(&error), SqlState::TOO_MANY_CONNECTIONS);
            assert_eq!(value(&client, "SELECT count(*) FROM t").await, "0");
        })
    });
}

#[test]
fn immediate_shutdown_releases_the_insert_buffer_even_if_already_drained() {
    let dir = tempfile::tempdir().unwrap();
    let config = config(dir.path(), Duration::from_secs(60), 4 << 20);
    run(&config, || async {
        // With no clients to wait for, endpoint shutdown can finish before a
        // spawned drain gets a turn. The server helper checks the last strong
        // reference synchronously on return, without polling for cleanup.
        for drained in [false, true].into_iter().cycle().take(8) {
            with_server_counting(Arc::clone(&config), move |_, _, inserts| async move {
                if drained {
                    inserts.close().await;
                }
            })
            .await;
        }
    });
}

#[test]
fn stopping_commits_what_is_buffered() {
    let dir = tempfile::tempdir().unwrap();
    let config = config(dir.path(), Duration::from_secs(60), 256 << 20);
    let path = dir.path().to_path_buf();
    let started = Instant::now();
    run(&config, || {
        with_server_counting(Arc::clone(&config), |at, _, inserts| async move {
            let client = connect(at.pg).await;
            client
                .batch_execute("CREATE TABLE t (id BIGINT)")
                .await
                .unwrap();
            affected(&client, "INSERT INTO t VALUES (0)").await.unwrap();
            let waiting = connect(at.pg).await;
            tokio::spawn(async move {
                let _ = affected(&waiting, "INSERT INTO t VALUES (1), (2)").await;
            });
            // The server stops only after it took the rows of the second statement.
            while inserts.stats().statements < 2 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            assert_eq!(snapshots(&path, "t").len(), 1);
        })
    });
    assert!(started.elapsed() < Duration::from_secs(30));
    assert_eq!(snapshots(dir.path(), "t").len(), 2);
    run(&config, || {
        with_server(Arc::clone(&config), |at| async move {
            let client = connect(at.pg).await;
            assert_eq!(value(&client, "SELECT count(*) FROM t").await, "3");
        })
    });
}

#[test]
fn a_full_buffer_answers_retry_and_a_large_insert_commits_alone() {
    let dir = tempfile::tempdir().unwrap();
    let config = config(dir.path(), Duration::from_secs(60), 256 << 10);
    let path = dir.path().to_path_buf();
    run(&config, || {
        with_server_counting(Arc::clone(&config), |at, _, inserts| async move {
            let client = connect(at.pg).await;
            client
                .batch_execute("CREATE TABLE t (id BIGINT, padding TEXT)")
                .await
                .unwrap();
            affected(&client, "INSERT INTO t VALUES (0, 'first')")
                .await
                .unwrap();
            let waiting = connect(at.pg).await;
            let held = format!("INSERT INTO t VALUES {}", values(1, 2500));
            let held = tokio::spawn(async move { affected(&waiting, &held).await });
            // Either large statement can finish planning first. Wait until the
            // intended holder has joined the queue after the initial insert.
            while inserts.stats().statements < 2 {
                assert!(!held.is_finished());
                tokio::task::yield_now().await;
            }
            assert!(inserts.stats().buffered_bytes > 0);

            let refused = affected(
                &client,
                &format!("INSERT INTO t VALUES {}", values(3000, 2500)),
            )
            .await
            .unwrap_err();
            assert_eq!(
                code(&refused),
                SqlState::TOO_MANY_CONNECTIONS,
                "{refused:?}"
            );
            assert!(format!("{refused:?}").contains("retry"), "{refused:?}");
            assert!(refused.as_db_error().unwrap().hint().is_some());

            let large = format!("INSERT INTO t VALUES {}", values(6000, 6000));
            assert_eq!(affected(&client, &large).await.unwrap(), 6000);
            assert_eq!(snapshots(&path, "t").len(), 2);
            assert!(!held.is_finished());
        })
    });
    assert_eq!(snapshots(dir.path(), "t").len(), 3);
}

#[test]
fn a_maintained_tables_backlog_refuses_inserts_with_retry() {
    let dir = tempfile::tempdir().unwrap();
    let config = config(dir.path(), Duration::from_millis(100), 8 << 10);
    run(&config, || {
        with_server(Arc::clone(&config), |at| async move {
            spark_sql(
                at.spark,
                "0c1f5f53-2b0f-4f53-9a3c-7d1a8f0e2b44",
                "CREATE TABLE t (id BIGINT) TBLPROPERTIES (\
                 'lakeserve.maintenance.enabled' = 'true', \
                 'lakeserve.maintenance.slow-inserts-files' = '2', \
                 'lakeserve.maintenance.reject-inserts-files' = '3', \
                 'lakeserve.maintenance.reject-retry-after-ms' = '200')",
            )
            .await
            .unwrap();
            let client = connect(at.pg).await;
            let mut refused = None;
            for id in 0..10 {
                match affected(&client, &format!("INSERT INTO t VALUES ({id})")).await {
                    Ok(rows) => assert_eq!(rows, 1),
                    Err(e) => {
                        refused = Some((id, e));
                        break;
                    }
                }
            }
            let (id, refused) = refused.expect("no insert was refused");
            assert!(id >= 3, "{id}");
            assert_eq!(
                code(&refused),
                SqlState::TOO_MANY_CONNECTIONS,
                "{refused:?}"
            );
            assert!(
                format!("{refused:?}").contains("small files"),
                "{refused:?}"
            );
            assert_eq!(
                refused.as_db_error().unwrap().hint(),
                Some("Retry after 200 ms.")
            );
            let rows = (0..2048)
                .map(|i| format!("({i})"))
                .collect::<Vec<_>>()
                .join(",");
            let oversized = affected(&client, &format!("INSERT INTO t VALUES {rows}"))
                .await
                .unwrap_err();
            assert_eq!(code(&oversized), SqlState::TOO_MANY_CONNECTIONS);
            assert!(
                oversized
                    .as_db_error()
                    .unwrap()
                    .message()
                    .contains("small files")
            );
            assert_eq!(
                value(&client, "SELECT count(*) FROM t").await,
                id.to_string()
            );

            let unmaintained = connect(at.pg).await;
            unmaintained
                .batch_execute(
                    "ALTER TABLE t SET TBLPROPERTIES ('lakeserve.maintenance.enabled' = 'false')",
                )
                .await
                .unwrap();
            tokio::time::sleep(Duration::from_millis(250)).await;
            assert_eq!(
                affected(&client, "INSERT INTO t VALUES (99)")
                    .await
                    .unwrap(),
                1
            );
            unmaintained
                .batch_execute("CREATE TABLE u (id BIGINT)")
                .await
                .unwrap();
            for id in 0..6 {
                let sql = format!("INSERT INTO u VALUES ({id})");
                assert_eq!(affected(&unmaintained, &sql).await.unwrap(), 1);
            }
        })
    });
}

#[test]
fn a_partition_specific_insert_does_not_use_the_buffer() {
    let dir = tempfile::tempdir().unwrap();
    let config = config(dir.path(), Duration::ZERO, 256 << 20);
    run(&config, || {
        with_server_counting(Arc::clone(&config), |at, counts, _| async move {
            let client = connect(at.pg).await;
            client
                .batch_execute("CREATE TABLE t (id BIGINT, p INT) USING iceberg PARTITIONED BY (p)")
                .await
                .unwrap();
            affected(&client, "INSERT INTO t PARTITION (p = 7) VALUES (42)")
                .await
                .unwrap();
            assert!(counts.all().is_empty());
            assert_eq!(value(&client, "SELECT p FROM t").await, "7");
        })
    });
}

#[test]
fn oversized_inserts_respect_partition_backpressure() {
    let dir = tempfile::tempdir().unwrap();
    let config = config(dir.path(), Duration::ZERO, 1);
    run(&config, || {
        with_server(Arc::clone(&config), |at| async move {
            let client = connect(at.pg).await;
            client.batch_execute("CREATE TABLE t (id BIGINT) TBLPROPERTIES ('lakeserve.maintenance.enabled'='true', 'lakeserve.maintenance.slow-inserts-files'='2', 'lakeserve.maintenance.reject-inserts-files'='3')").await.unwrap();
            for _ in 0..4 {
                if let Err(error) = affected(&client, "INSERT INTO t VALUES (1)").await {
                    assert_eq!(code(&error), SqlState::TOO_MANY_CONNECTIONS);
                    return;
                }
            }
            panic!("oversized inserts were never backpressured");
        })
    });
}

#[test]
fn a_session_may_turn_async_insert_off() {
    let dir = tempfile::tempdir().unwrap();
    let config = config(dir.path(), Duration::from_secs(60), 256 << 20);
    let path = dir.path().to_path_buf();
    run(&config, || {
        with_server(Arc::clone(&config), |at| async move {
            let client = connect(at.pg).await;
            client
                .batch_execute("CREATE TABLE t (id BIGINT)")
                .await
                .unwrap();
            client
                .batch_execute("SET lakeserve.async_insert = false")
                .await
                .unwrap();
            let started = Instant::now();
            for id in 0..3 {
                affected(&client, &format!("INSERT INTO t VALUES ({id})"))
                    .await
                    .unwrap();
            }
            assert!(started.elapsed() < Duration::from_secs(30));
            assert_eq!(snapshots(&path, "t").len(), 3);
        })
    });
}

#[test]
fn ingest_closes_a_connection_when_refusing_before_reading_the_body() {
    use tokio::io::{AsyncBufReadExt, BufReader};

    let dir = tempfile::tempdir().unwrap();
    let config = config(dir.path(), Duration::ZERO, 1 << 20);
    run(&config, || {
        with_server(Arc::clone(&config), |at| async move {
            connect(at.pg)
                .await
                .batch_execute("CREATE TABLE t (id BIGINT)")
                .await
                .unwrap();
            // A missing table is rejected before the upload, just like a
            // refusal at admission. Malformed rows consume the entire body.
            let body = "x".repeat(40 << 10);
            for (table, status, closes) in [("missing", 404, true), ("t", 400, false)] {
                let mut stream = BufReader::new(TcpStream::connect(at.http).await.unwrap());
                let request = format!(
                    "POST /v1/ingest?table={table} HTTP/1.1\r\nHost: {}\r\n\
                     Content-Type: application/x-ndjson\r\nContent-Length: {}\r\n\r\n{body}",
                    at.http,
                    body.len()
                );
                stream.write_all(request.as_bytes()).await.unwrap();
                let mut head = String::new();
                while !head.ends_with("\r\n\r\n") {
                    assert_ne!(stream.read_line(&mut head).await.unwrap(), 0, "{head}");
                }
                assert!(head.starts_with(&format!("HTTP/1.1 {status} ")), "{head}");
                assert_eq!(
                    head.lines()
                        .any(|s| s.eq_ignore_ascii_case("connection: close")),
                    closes,
                    "{head}"
                );
            }
        })
    });
}

#[test]
fn ingest_refuses_requests_it_cannot_take() {
    let dir = tempfile::tempdir().unwrap();
    let config = config(dir.path(), Duration::from_millis(100), 1 << 20);
    run(&config, || {
        with_server(Arc::clone(&config), |at| async move {
            connect(at.pg)
                .await
                .batch_execute("CREATE TABLE t (id BIGINT, src TEXT)")
                .await
                .unwrap();
            let (status, answer) = ingest(at.http, "missing", &[NDJSON], b"{\"id\": 1}\n").await;
            assert_eq!(status, 404, "{answer}");
            let (status, answer) =
                ingest(at.http, "t", &[("content-type", "text/csv")], b"1\n").await;
            assert_eq!(status, 415, "{answer}");
            let (status, answer) = ingest(at.http, "t", &[NDJSON], b"{\"other\": 1}\n").await;
            assert_eq!(status, 400, "{answer}");
            let large = vec![b' '; (1 << 20) + 1];
            let (status, answer) = ingest(at.http, "t", &[NDJSON], &large).await;
            assert_eq!(status, 413, "{answer}");

            let mut gzip = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
            std::io::Write::write_all(&mut gzip, b"{\"id\": 1, \"src\": \"gzip\"}\n{\"id\": 2}\n")
                .unwrap();
            let body = gzip.finish().unwrap();
            let (status, answer) =
                ingest(at.http, "t", &[NDJSON, ("content-encoding", "gzip")], &body).await;
            assert_eq!(status, 200, "{answer}");
            assert_eq!(answer["rows"], 2);
            assert!(answer["snapshot_id"].is_i64());
            assert_eq!(
                value(&connect(at.pg).await, "SELECT count(*) FROM t").await,
                "2"
            );
        })
    });
}

#[test]
fn irreducible_files_do_not_block_buffered_inserts_at_zero_threshold() {
    let dir = tempfile::tempdir().unwrap();
    let config = config(dir.path(), Duration::ZERO, 1 << 20);
    run(&config, || {
        with_server(Arc::clone(&config), |at| async move {
            let client = connect(at.pg).await;
            client
                .batch_execute(
                    "CREATE TABLE t (id BIGINT) TBLPROPERTIES (\
                'lakeserve.maintenance.enabled'='true', \
                'lakeserve.maintenance.max-bytes-per-compaction'='1', \
                'lakeserve.maintenance.reject-inserts-files'='0', \
                'lakeserve.maintenance.slow-inserts-files'='0')",
                )
                .await
                .unwrap();
            for _ in 0..4 {
                assert_eq!(
                    affected(&client, "INSERT INTO t VALUES (1)").await.unwrap(),
                    1
                );
            }
        })
    });
}

#[test]
fn a_maintained_table_of_many_partitions_is_not_pushed_back_on() {
    let dir = tempfile::tempdir().unwrap();
    let config = config(dir.path(), Duration::from_millis(100), 256 << 20);
    run(&config, || {
        with_server_counting(Arc::clone(&config), |at, counts, _| async move {
            spark_sql(
                at.spark,
                "6a7c1e0d-5d2b-4c8e-9f3a-0b1c2d3e4f50",
                "CREATE TABLE p (k INT, v BIGINT) PARTITIONED BY (k) \
                 TBLPROPERTIES ('lakeserve.maintenance.enabled' = 'true')",
            )
            .await
            .unwrap();
            let client = connect(at.pg).await;
            for round in 0..4 {
                let values = (0..1024)
                    .map(|k| format!("({k}, {round})"))
                    .collect::<Vec<_>>()
                    .join(", ");
                let started = Instant::now();
                let sql = format!("INSERT INTO p VALUES {values}");
                assert_eq!(affected(&client, &sql).await.unwrap(), 1024);
                assert!(
                    started.elapsed() < Duration::from_secs(30),
                    "{:?}",
                    started.elapsed()
                );
            }
            let table = counts
                .all()
                .into_iter()
                .find(|table| table.name.last().map(String::as_str) == Some("p"))
                .expect("the server counted no files of the table");
            assert!(table.maintained);
            assert_eq!(table.partitions.len(), 1024);
            assert!(
                table.unfinished_files() >= 3 * 1024,
                "{}",
                table.unfinished_files()
            );
            let policy = Policy::for_table(&table.properties);
            assert!(table.unfinished_files() > policy.slow_files);
            assert_eq!(insert_pressure(&table, &policy), InsertPressure::None);
            assert_eq!(value(&client, "SELECT count(*) FROM p").await, "4096");
        })
    });
}

#[test]
fn a_closed_buffer_does_not_fall_back_to_an_ordinary_insert() {
    let dir = tempfile::tempdir().unwrap();
    let config = config(dir.path(), Duration::ZERO, 1 << 20);
    run(&config, || {
        with_server_counting(Arc::clone(&config), |at, _, inserts| async move {
            let client = connect(at.pg).await;
            client
                .batch_execute("CREATE TABLE t (id BIGINT)")
                .await
                .unwrap();
            inserts.close().await;
            let error = affected(&client, "INSERT INTO t VALUES (1)")
                .await
                .unwrap_err();
            assert_eq!(code(&error), SqlState::TOO_MANY_CONNECTIONS);
            let (status, _) = ingest(at.http, "t", &[NDJSON], br#"{"id":2}"#).await;
            assert_eq!(status, 503);
            assert_eq!(value(&client, "SELECT count(*) FROM t").await, "0");
        })
    });
}

#[test]
fn buffered_commits_but_not_http_clients_are_exempt_from_the_session_limit() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = (*config(dir.path(), Duration::ZERO, 1 << 20)).clone();
    config.spark.max_sessions = 1;
    let config = Arc::new(config);
    run(&config, || {
        with_server(Arc::clone(&config), |at| async move {
            let client = connect(at.pg).await;
            client
                .batch_execute("CREATE TABLE t (id BIGINT)")
                .await
                .unwrap();
            assert_eq!(
                affected(&client, "INSERT INTO t VALUES (1)").await.unwrap(),
                1
            );
            let (status, answer) = ingest(at.http, "t", &[NDJSON], br#"{"id":2}"#).await;
            assert_eq!(status, 503, "{answer}");
            assert_eq!(value(&client, "SELECT count(*) FROM t").await, "1");
        })
    });
}

#[test]
fn ingest_requests_share_one_session() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = (*config(dir.path(), Duration::from_millis(50), 256 << 20)).clone();
    config.spark.max_sessions = 4;
    let config = Arc::new(config);
    run(&config, || {
        with_server(Arc::clone(&config), |at| async move {
            let client = connect(at.pg).await;
            client
                .batch_execute("CREATE TABLE t (id BIGINT)")
                .await
                .unwrap();
            for id in 0..20 {
                let body = format!("{{\"id\": {id}}}\n");
                let (status, answer) = ingest(at.http, "t", &[NDJSON], body.as_bytes()).await;
                assert_eq!(status, 200, "{answer}");
                assert!(answer.get("session").is_none(), "{answer}");
            }
            assert_eq!(value(&client, "SELECT count(*) FROM t").await, "20");
        })
    });
}

#[test]
fn ingest_does_not_retarget_a_request_when_its_table_is_recreated() {
    let dir = tempfile::tempdir().unwrap();
    let config = config(dir.path(), Duration::ZERO, 1 << 20);
    run(&config, || {
        with_server_counting(Arc::clone(&config), |at, _, inserts| async move {
            let client = connect(at.pg).await;
            let create = "CREATE TABLE t (id BIGINT)";
            client.batch_execute(create).await.unwrap();
            let mut request = TcpStream::connect(at.http).await.unwrap();
            let body = br#"{"id":1}"#;
            let head = format!(
                "POST /v1/ingest?table=t HTTP/1.1\r\nHost: {}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                at.http,
                body.len()
            );
            request.write_all(head.as_bytes()).await.unwrap();
            while inserts.stats().tables == 0 {
                tokio::task::yield_now().await;
            }
            client.batch_execute("DROP TABLE t").await.unwrap();
            client.batch_execute(create).await.unwrap();
            request.write_all(body).await.unwrap();
            let mut response = String::new();
            request.read_to_string(&mut response).await.unwrap();
            assert!(response.starts_with("HTTP/1.1 404"), "{response}");
            assert_eq!(value(&client, "SELECT count(*) FROM t").await, "0");
        })
    });
}

#[test]
fn ingest_survives_the_idle_session_timeout() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = (*config(dir.path(), Duration::ZERO, 1 << 20)).clone();
    config.spark.session_timeout_secs = 1;
    let config = Arc::new(config);
    run(&config, || {
        with_server(Arc::clone(&config), |at| async move {
            let client = connect(at.pg).await;
            client
                .batch_execute("CREATE TABLE t (id BIGINT)")
                .await
                .unwrap();
            for _ in 0..2 {
                let (status, answer) = ingest(at.http, "t", &[NDJSON], br#"{"id":1}"#).await;
                assert_eq!(status, 200, "{answer}");
                tokio::time::sleep(Duration::from_secs(2)).await;
            }
        })
    });
}

fn ipc_payload(batch: RecordBatch) -> Vec<u8> {
    use datafusion::arrow::ipc::writer::StreamWriter;

    let mut writer = StreamWriter::try_new(Vec::new(), &batch.schema()).unwrap();
    writer.write(&batch).unwrap();
    writer.into_inner().unwrap()
}

#[test]
fn http_fitting_preserves_column_order_and_rejects_bad_rows_before_batching() {
    use datafusion::arrow::array::{ArrayRef, Int32Array, Int64Array};

    let dir = tempfile::tempdir().unwrap();
    let config = config(dir.path(), Duration::ZERO, 1 << 20);
    run(&config, || {
        with_server_counting(Arc::clone(&config), |at, _, inserts| async move {
            let client = connect(at.pg).await;
            client
                .batch_execute(
                    "CREATE TABLE events (id INT NOT NULL, part INT) TBLPROPERTIES (\
                     'lakeserve.ingest.batch-wait-ms'='5000', \
                     'lakeserve.ingest.batch-statements'='2')",
                )
                .await
                .unwrap();
            let headers = [("content-type", "application/vnd.apache.arrow.stream")];
            let part: ArrayRef = Arc::new(Int32Array::from(vec![7]));
            let overflow: ArrayRef = Arc::new(Int64Array::from(vec![i64::MAX]));
            let bad = ipc_payload(
                RecordBatch::try_from_iter([("id", overflow), ("part", Arc::clone(&part))])
                    .unwrap(),
            );
            let id: ArrayRef = Arc::new(Int32Array::from(vec![3]));
            let reversed =
                ipc_payload(RecordBatch::try_from_iter([("part", part), ("id", id)]).unwrap());
            let ((status, answer), (null_status, null_answer)) = tokio::join!(
                ingest(at.http, "events", &headers, &bad),
                ingest(at.http, "events", &[NDJSON], br#"{"id":null,"part":1}"#),
            );
            assert_eq!(status, 400, "{answer}");
            assert_eq!(null_status, 400, "{null_answer}");
            assert_eq!(inserts.stats().statements, 0);

            let ((s1, first), (s2, second)) = tokio::join!(
                ingest(at.http, "events", &headers, &reversed),
                ingest(at.http, "events", &[NDJSON], br#"{"id":4,"part":8}"#),
            );
            assert_eq!((s1, s2), (200, 200), "{first} / {second}");
            assert_eq!(first["snapshot_id"], second["snapshot_id"]);
            assert_eq!(
                value(&client, "SELECT sum(id * 100 + part) FROM events").await,
                "715"
            );
        })
    });
}

#[test]
fn large_ipc_batches_share_a_commit_under_the_table_memory_limit() {
    use datafusion::arrow::array::{ArrayRef, Int32Array, Int64Array, StringArray};

    let dir = tempfile::tempdir().unwrap();
    let config = config(dir.path(), Duration::ZERO, 16 << 20);
    let path = dir.path().to_path_buf();
    let payload = |start: i64| {
        let ids: ArrayRef = Arc::new(Int64Array::from_iter_values(start..start + 100_000));
        let parts: ArrayRef = Arc::new(Int32Array::from(vec![0; 100_000]));
        let body: ArrayRef = Arc::new(StringArray::from_iter_values(
            (start..start + 100_000).map(|id| format!("event {id:016}")),
        ));
        let batch =
            RecordBatch::try_from_iter([("id", ids), ("part", parts), ("body", body)]).unwrap();
        ipc_payload(batch)
    };
    let (a, b) = (payload(0), payload(100_000));
    run(&config, || {
        with_server_counting(Arc::clone(&config), |at, _, inserts| async move {
            let client = connect(at.pg).await;
            client
                .batch_execute(
                    "CREATE TABLE events (id BIGINT, part INT, body STRING) TBLPROPERTIES (\
                     'lakeserve.ingest.batch-wait-ms'='5000', \
                     'lakeserve.ingest.batch-statements'='2', \
                     'lakeserve.ingest.buffer-bytes'='8388608')",
                )
                .await
                .unwrap();
            // Both 3.8 MB statements must fit. Counting each execution
            // slice separately would either reject the second or bypass the queue.
            let headers = [("content-type", "application/vnd.apache.arrow.stream")];
            let ((s1, first), (s2, second)) = tokio::join!(
                ingest(at.http, "events", &headers, &a),
                ingest(at.http, "events", &headers, &b),
            );
            assert_eq!((s1, s2), (200, 200), "{first} / {second}");
            assert_eq!(first["rows"], 100_000);
            assert_eq!(second["rows"], 100_000);
            assert_eq!(first["snapshot_id"], second["snapshot_id"]);
            assert_eq!(
                snapshots(&path, "events"),
                vec![first["snapshot_id"].as_i64().unwrap()]
            );
            assert_eq!(inserts.stats().statements, 2);
            assert_eq!(inserts.stats().buffered_bytes, 0);
            assert_eq!(
                value(&client, "SELECT count(DISTINCT id) FROM events").await,
                "200000"
            );
        })
    });
}

#[test]
fn table_windows_cross_protocols_but_never_tables_or_a_policy_change() {
    let dir = tempfile::tempdir().unwrap();
    let config = config(dir.path(), Duration::ZERO, 16 << 20);
    let path = dir.path().to_path_buf();
    run(&config, || {
        with_server_counting(Arc::clone(&config), |at, counts, inserts| async move {
            let client = connect(at.pg).await;
            client
                .batch_execute(
                    "CREATE TABLE events (id BIGINT) TBLPROPERTIES (\
                 'lakeserve.ingest.batch-wait-ms'='60000', \
                 'lakeserve.ingest.batch-statements'='3')",
                )
                .await
                .unwrap();
            client
                .batch_execute(
                    "CREATE TABLE fast (id BIGINT) TBLPROPERTIES (\
                 'lakeserve.ingest.batch-wait-ms'='60000', \
                 'lakeserve.ingest.batch-bytes'='1')",
                )
                .await
                .unwrap();

            let first = tokio::spawn(ingest(at.http, "events", &[NDJSON], b"{\"id\":1}\n"));
            while inserts.stats().statements == 0 {
                tokio::task::yield_now().await;
            }
            assert_eq!(
                affected(&client, "INSERT INTO fast VALUES (1)")
                    .await
                    .unwrap(),
                1
            );
            assert_eq!(value(&client, "SELECT count(*) FROM fast").await, "1");
            assert_eq!(value(&client, "SELECT count(*) FROM events").await, "0");
            assert!(!first.is_finished());

            let (pg, spark) = tokio::join!(
                affected(&client, "INSERT INTO events VALUES (2)"),
                spark_sql(
                    at.spark,
                    "73f50a47-1789-40e0-8da0-f2e91bf1ff9c",
                    "INSERT INTO events VALUES (3)"
                ),
            );
            assert_eq!(pg.unwrap(), 1);
            spark.unwrap();
            let (status, answer) = first.await.unwrap();
            assert_eq!(status, 200, "{answer}");
            assert_eq!(
                snapshots(&path, "events"),
                vec![answer["snapshot_id"].as_i64().unwrap()]
            );
            assert_eq!(value(&client, "SELECT sum(id) FROM events").await, "6");

            // The ALTER has no data to commit. Its next insert must wake the old group
            // and start a separate one with the new policy, in order.
            let waiting = tokio::spawn(ingest(at.http, "events", &[NDJSON], b"{\"id\":4}\n"));
            while inserts.stats().statements < 5 {
                tokio::task::yield_now().await;
            }
            client
                .batch_execute(
                    "ALTER TABLE events SET TBLPROPERTIES (\
                'lakeserve.ingest.batch-wait-ms'='0')",
                )
                .await
                .unwrap();
            let (status, after) = ingest(at.http, "events", &[NDJSON], b"{\"id\":5}\n").await;
            assert_eq!(status, 200, "{after}");
            let (status, before) = waiting.await.unwrap();
            assert_eq!(status, 200, "{before}");
            let ids = snapshots(&path, "events");
            assert_eq!(ids.len(), 3, "{ids:?}");
            assert_eq!(before["snapshot_id"].as_i64(), Some(ids[1]));
            assert_eq!(after["snapshot_id"].as_i64(), Some(ids[2]));
            assert_eq!(value(&client, "SELECT count(*) FROM events").await, "5");
            assert_eq!(inserts.stats().buffered_bytes, 0);
            assert!(
                counts.all().is_empty(),
                "unmanaged tables need no manifest counts"
            );
        })
    });
}

#[test]
fn a_table_can_fill_its_own_buffer_without_filling_the_server() {
    let dir = tempfile::tempdir().unwrap();
    let config = config(dir.path(), Duration::ZERO, 4 << 20);
    run(&config, || {
        with_server_counting(Arc::clone(&config), |at, _, inserts| async move {
            let client = connect(at.pg).await;
            client
                .batch_execute(
                    "CREATE TABLE hot (id BIGINT, padding TEXT) TBLPROPERTIES (\
                 'lakeserve.ingest.batch-wait-ms'='60000', \
                 'lakeserve.ingest.buffer-bytes'='262144')",
                )
                .await
                .unwrap();
            let sender = connect(at.pg).await;
            let held = format!("INSERT INTO hot VALUES {}", values(0, 2500));
            let held = tokio::spawn(async move { affected(&sender, &held).await });
            while inserts.stats().statements == 0 {
                tokio::task::yield_now().await;
            }
            let refused = affected(
                &client,
                &format!("INSERT INTO hot VALUES {}", values(2500, 2500)),
            )
            .await
            .unwrap_err();
            assert_eq!(code(&refused), SqlState::TOO_MANY_CONNECTIONS);
            assert!(refused.as_db_error().unwrap().hint().is_some());
            assert_eq!(inserts.stats().table_full, 1);
            client
                .batch_execute("CREATE TABLE cold (id BIGINT)")
                .await
                .unwrap();
            assert_eq!(
                affected(&client, "INSERT INTO cold VALUES (1)")
                    .await
                    .unwrap(),
                1
            );

            // One statement that cannot ever fit is admitted as a direct write.
            assert_eq!(
                affected(
                    &client,
                    &format!("INSERT INTO hot VALUES {}", values(5000, 6000))
                )
                .await
                .unwrap(),
                6000
            );
            assert!(!held.is_finished());
            assert_eq!(inserts.stats().statements, 2);
            inserts.close().await;
            assert_eq!(held.await.unwrap().unwrap(), 2500);
            assert_eq!(value(&client, "SELECT count(*) FROM hot").await, "8500");
        })
    });
}

#[test]
fn invalid_batch_settings_fail_before_any_rows_enter_the_queue() {
    let dir = tempfile::tempdir().unwrap();
    let config = config(dir.path(), Duration::ZERO, 4 << 20);
    run(&config, || {
        with_server_counting(Arc::clone(&config), |at, _, inserts| async move {
            let client = connect(at.pg).await;
            client.batch_execute(
                "CREATE TABLE t (id BIGINT) TBLPROPERTIES ('lakeserve.ingest.batch-statements'='0')"
            ).await.unwrap();
            let err = affected(&client, "INSERT INTO t VALUES (1)")
                .await
                .unwrap_err();
            assert!(
                err.as_db_error()
                    .unwrap()
                    .message()
                    .contains("lakeserve.ingest.batch-statements")
            );
            let (status, _) = ingest(at.http, "t", &[NDJSON], b"{\"id\":2}\n").await;
            assert_eq!(status, 400);
            assert_eq!(inserts.stats().statements, 0);
            assert_eq!(value(&client, "SELECT count(*) FROM t").await, "0");
        })
    });
}

#[test]
fn prepared_files_are_invisible_and_one_snapshot_answers_all_clients() {
    let dir = tempfile::tempdir().unwrap();
    let config = config(dir.path(), Duration::ZERO, 16 << 20);
    let path = dir.path().to_path_buf();
    run(&config, || {
        with_server_counting(Arc::clone(&config), |at, _, inserts| async move {
            let client = connect(at.pg).await;
            client.batch_execute(
                "CREATE TABLE events (id BIGINT, day INT) USING iceberg PARTITIONED BY (day) TBLPROPERTIES (\
                 'lakeserve.ingest.write-bytes'='1',\
                 'lakeserve.ingest.batch-wait-ms'='60000',\
                 'lakeserve.ingest.batch-statements'='3')",
            ).await.unwrap();
            let a = tokio::spawn(ingest(
                at.http,
                "events",
                &[NDJSON],
                b"{\"id\":1,\"day\":1}\n{\"id\":2,\"day\":2}\n",
            ));
            while inserts.stats().writer_jobs == 0 {
                assert!(
                    !a.is_finished(),
                    "first write ended before the publication trigger"
                );
                tokio::task::yield_now().await;
            }
            assert!(snapshots(&path, "events").is_empty());
            assert_eq!(value(&client, "SELECT count(*) FROM events").await, "0");
            let b = tokio::spawn(ingest(
                at.http,
                "events",
                &[NDJSON],
                b"{\"id\":3,\"day\":1}\n",
            ));
            while inserts.stats().writer_jobs < 2 {
                assert!(
                    !b.is_finished(),
                    "second write ended before the publication trigger"
                );
                tokio::task::yield_now().await;
            }
            assert!(!a.is_finished());
            assert!(!b.is_finished());
            assert_eq!(inserts.stats().staged_files, 3);
            assert!(snapshots(&path, "events").is_empty());
            assert_eq!(
                affected(&client, "INSERT INTO events VALUES (4, 2)")
                    .await
                    .unwrap(),
                1
            );
            let (status, first) = a.await.unwrap();
            let (other, second) = b.await.unwrap();
            assert_eq!((status, other), (200, 200), "{first} {second}");
            assert_eq!(first["rows"], 2);
            assert_eq!(second["rows"], 1);
            assert_eq!(first["snapshot_id"], second["snapshot_id"]);
            assert_eq!(
                snapshots(&path, "events"),
                vec![first["snapshot_id"].as_i64().unwrap()]
            );
            assert_eq!(
                value(&client, "SELECT count(DISTINCT id) FROM events").await,
                "4"
            );
            assert_eq!(value(&client, "SELECT sum(day) FROM events").await, "6");
            let stats = inserts.stats();
            assert_eq!(stats.writer_jobs, 3);
            assert_eq!(stats.combined_commits, 1);
            let metadata = latest_metadata(&path, "events");
            let summary = &metadata["snapshots"][0]["summary"];
            assert_eq!(stats.staged_files, 4);
            assert!(stats.staged_input_bytes > 0 && stats.staged_data_bytes > 0);
            assert_eq!(
                summary["added-files-size"],
                stats.staged_data_bytes.to_string()
            );
            assert_eq!(stats.buffered_bytes, 0);
        })
    });
}

#[test]
fn prepared_inserts_build_text_indexes_only_while_enabled() {
    let dir = tempfile::tempdir().unwrap();
    for (prior, enabled) in [true, false].into_iter().enumerate() {
        let mut config = config(dir.path(), Duration::ZERO, 16 << 20);
        Arc::get_mut(&mut config).unwrap().iceberg.text_indexes = enabled;
        let path = dir.path();
        run(&config, || {
            with_server_counting(Arc::clone(&config), |at, _, inserts| async move {
                let client = connect(at.pg).await;
                if enabled {
                    client
                        .batch_execute(
                            "CREATE TABLE events (message TEXT) USING iceberg TBLPROPERTIES (\
                             'lakeserve.ingest.write-bytes'='1',\
                             'lakeserve.ingest.batch-wait-ms'='60000',\
                             'lakeserve.ingest.batch-statements'='2')",
                        )
                        .await
                        .unwrap();
                    client
                        .batch_execute("CREATE INDEX words ON events USING text (message)")
                        .await
                        .unwrap();
                }
                let writer = connect(at.pg).await;
                let pending = tokio::spawn(async move {
                    affected(&writer, "INSERT INTO events VALUES ('request-timeout')").await
                });
                while inserts.stats().writer_jobs == 0 {
                    assert!(!pending.is_finished());
                    tokio::task::yield_now().await;
                }
                // The index cannot expose a staged file before the shared commit.
                let count = "SELECT count(*) FROM events WHERE has_token(message, 'timeout')";
                assert_eq!(value(&client, count).await, prior.to_string());
                affected(&client, "INSERT INTO events VALUES ('ok')")
                    .await
                    .unwrap();
                assert_eq!(pending.await.unwrap().unwrap(), 1);
                assert_eq!(inserts.stats().combined_commits, 1);
                assert_eq!(snapshots(path, "events").len(), prior + 1);
                assert_eq!(value(&client, count).await, (prior + 1).to_string());
                let data = path.join("warehouse/default/events/data");
                let files = std::fs::read_dir(data)
                    .unwrap()
                    .map(|entry| entry.unwrap().path())
                    .filter(|p| p.extension().is_some_and(|ext| ext == "parquet"))
                    .collect::<Vec<_>>();
                assert_eq!(files.len(), 2 * (prior + 1));
                assert_eq!(
                    files
                        .iter()
                        .filter(|p| p.with_extension("puffin").is_file())
                        .count(),
                    2
                );
            })
        });
    }
}

#[test]
fn unequal_writers_of_the_first_snapshot_keep_frequency_statistics() {
    use datafusion::arrow::array::{ArrayRef, Int64Array};

    let dir = tempfile::tempdir().unwrap();
    let config = config(dir.path(), Duration::ZERO, 16 << 20);
    let path = dir.path().to_path_buf();
    run(&config, || {
        with_server_counting(Arc::clone(&config), |at, _, inserts| async move {
            let client = connect(at.pg).await;
            client
                .batch_execute(
                    "CREATE TABLE events (id BIGINT) USING iceberg TBLPROPERTIES (\
                 'lakeserve.ingest.write-bytes'='1',\
                 'lakeserve.ingest.batch-wait-ms'='60000',\
                 'lakeserve.ingest.batch-statements'='2')",
                )
                .await
                .unwrap();
            // In isolation the first writer would sample every other row,
            // the second every row. Only like samples can be merged.
            let first = tokio::spawn(async move {
                let ids: ArrayRef = Arc::new(Int64Array::from_iter_values(0..131_072));
                let payload = ipc_payload(RecordBatch::try_from_iter([("id", ids)]).unwrap());
                ingest(
                    at.http,
                    "events",
                    &[("content-type", "application/vnd.apache.arrow.stream")],
                    &payload,
                )
                .await
            });
            while inserts.stats().writer_jobs == 0 {
                assert!(!first.is_finished());
                tokio::task::yield_now().await;
            }
            let (status, tail) = ingest(at.http, "events", &[NDJSON], b"{\"id\":131072}\n").await;
            let (other, head) = first.await.unwrap();
            assert_eq!((status, other), (200, 200), "{head} {tail}");
            assert_eq!(head["snapshot_id"], tail["snapshot_id"]);
            assert_eq!(inserts.stats().combined_commits, 1);
            let metadata = latest_metadata(&path, "events");
            let stats = &metadata["statistics"][0];
            assert_eq!(stats["snapshot-id"], head["snapshot_id"]);
            assert_eq!(
                stats["blob-metadata"][0]["properties"]["lakeserve.frequent-items-stride"],
                "2"
            );
            assert_eq!(
                value(&client, "SELECT count(*) FROM events").await,
                "131073"
            );
        })
    });
}

#[test]
fn waiting_rows_are_published_in_a_table_that_starts_write_audit_publish() {
    let dir = tempfile::tempdir().unwrap();
    let config = config(dir.path(), Duration::ZERO, 16 << 20);
    let path = dir.path().to_path_buf();
    run(&config, || {
        with_server_counting(Arc::clone(&config), |at, _, inserts| async move {
            let client = connect(at.pg).await;
            client
                .batch_execute(
                    "CREATE TABLE events (id BIGINT) USING iceberg TBLPROPERTIES (\
                     'lakeserve.ingest.write-bytes'='1',\
                     'lakeserve.ingest.batch-wait-ms'='60000')",
                )
                .await
                .unwrap();
            let mut waiting = Vec::new();
            for id in [1, 2] {
                waiting.push(tokio::spawn(async move {
                    let body = format!("{{\"id\":{id}}}\n");
                    ingest(at.http, "events", &[NDJSON], body.as_bytes()).await
                }));
                while inserts.stats().writer_jobs < id {
                    assert!(waiting.iter().all(|request| !request.is_finished()));
                    tokio::task::yield_now().await;
                }
            }
            let data = path.join("warehouse/default/events/data");
            assert_eq!(std::fs::read_dir(&data).unwrap().count(), 2);
            client
                .batch_execute("ALTER TABLE events SET TBLPROPERTIES ('write.wap.enabled'='true')")
                .await
                .unwrap();
            inserts.close().await;
            for request in waiting {
                let (status, response) = request.await.unwrap();
                assert_eq!(status, 200, "{response}");
            }
            // Only the sessions that set `spark.wap.*` stage their rows, and inserts have none.
            assert_eq!(snapshots(&path, "events").len(), 1);
            let count = "SELECT count(*) FROM events";
            assert_eq!(value(&client, count).await, "2");
            assert_eq!(inserts.stats().buffered_bytes, 0);
        })
    });
}

#[test]
fn prepared_files_survive_orphan_cleanup_but_cannot_cross_a_schema_change() {
    let dir = tempfile::tempdir().unwrap();
    let config = config(dir.path(), Duration::ZERO, 16 << 20);
    let path = dir.path().to_path_buf();
    run(&config, || {
        with_server_counting(Arc::clone(&config), |at, _, inserts| async move {
            let client = connect(at.pg).await;
            client
                .batch_execute(
                    "CREATE TABLE events (id BIGINT, x BIGINT) USING iceberg TBLPROPERTIES (\
                 'lakeserve.ingest.write-bytes'='1',\
                 'lakeserve.ingest.batch-wait-ms'='60000')",
                )
                .await
                .unwrap();
            let writer = connect(at.pg).await;
            let waiting = tokio::spawn(async move {
                affected(&writer, "INSERT INTO events VALUES (1, 42)").await
            });
            while inserts.stats().writer_jobs == 0 {
                assert!(
                    !waiting.is_finished(),
                    "insert ended before the schema change"
                );
                tokio::task::yield_now().await;
            }
            let data = path.join("warehouse/default/events/data");
            let files = || {
                std::fs::read_dir(&data)
                    .unwrap()
                    .map(|entry| entry.unwrap().path())
                    .filter(|file| file.extension().is_some_and(|ext| ext == "parquet"))
                    .collect::<Vec<_>>()
            };
            let [prepared]: [_; 1] = files().try_into().unwrap();
            // Make both files old enough to sweep. Only the prepared file
            // belongs to an in-flight statement while its writer is idle.
            let orphan = data.join("abandoned.parquet");
            std::fs::write(&orphan, b"abandoned").unwrap();
            let old = std::time::SystemTime::now() - Duration::from_secs(5 * 86400);
            for file in [&orphan, &prepared] {
                std::fs::File::options()
                    .write(true)
                    .open(file)
                    .unwrap()
                    .set_modified(old)
                    .unwrap();
            }
            client
                .batch_execute("CALL local.system.remove_orphan_files(table => 'default.events')")
                .await
                .unwrap();
            assert_eq!(files(), vec![prepared]);
            assert!(!waiting.is_finished());
            client
                .batch_execute("ALTER TABLE events DROP COLUMN x")
                .await
                .unwrap();
            client
                .batch_execute("ALTER TABLE events ADD COLUMN x BIGINT")
                .await
                .unwrap();
            inserts.close().await;
            assert!(waiting.await.unwrap().is_err());
            assert_eq!(value(&client, "SELECT count(x) FROM events").await, "0");
            assert!(snapshots(&path, "events").is_empty());
            assert!(files().is_empty());
            assert_eq!(inserts.stats().buffered_bytes, 0);
        })
    });
}

#[test]
fn incomplete_uploads_compete_for_memory_before_decode_and_release_it_on_disconnect() {
    let dir = tempfile::tempdir().unwrap();
    let config = config(dir.path(), Duration::ZERO, 1 << 20);
    run(&config, || {
        let slot = Arc::new(tokio::sync::Semaphore::new(1));
        let admit: AdmissionControl = Arc::new(move |_| {
            let slot = Arc::clone(&slot);
            Box::pin(async move {
                Ok(Box::new(slot.acquire_owned().await.unwrap()) as Box<dyn Send + Sync>)
            })
        });
        with_admission(Arc::clone(&config), admit, |at, _, inserts| async move {
            let client = connect(at.pg).await;
            client
                .batch_execute("CREATE TABLE t (id BIGINT)")
                .await
                .unwrap();
            let start = |framing: &'static str| async move {
                let mut stream = TcpStream::connect(at.http).await.unwrap();
                let request = format!(
                    "POST /v1/ingest?table=t HTTP/1.1\r\nHost: {}\r\nConnection: close\r\n{framing}\r\n\r\n",
                    at.http,
                );
                stream.write_all(request.as_bytes()).await.unwrap();
                stream
            };
            let charged = |bytes| {
                let inserts = &inserts;
                async move {
                    while inserts.stats().buffered_bytes != bytes {
                        tokio::task::yield_now().await;
                    }
                }
            };
            let held = start("Content-Length: 1048576").await;
            charged(1 << 20).await;
            // Even with just one execution slot, a stalled sender must
            // leave room for both a query and a definite refusal.
            assert_eq!(value(&client, "SELECT 6 * 7").await, "42");
            // A client waiting for 100 Continue must get a final answer
            // without sending anything. No statement has entered the queue.
            let mut refused = start("Content-Length: 20\r\nExpect: 100-continue").await;
            let mut response = String::new();
            refused.read_to_string(&mut response).await.unwrap();
            let response = response.to_ascii_lowercase();
            assert!(response.starts_with("http/1.1 503 "), "{response}");
            assert!(response.contains("retry-after: 1\r\n"), "{response}");
            assert!(response.contains("\"retry_after_ms\":1000"), "{response}");
            assert!(response.contains("connection: close"), "{response}");
            assert_eq!(inserts.stats().statements, 0);
            drop(held);
            charged(0).await;

            // No length hint. Grow as data arrives, then fail a truncated
            // JSON object and give the reservation back.
            let mut chunked = start("Transfer-Encoding: chunked").await;
            chunked.write_all(b"8\r\n{\"id\": 1\r\n").await.unwrap();
            charged(8).await;
            chunked.write_all(b"0\r\n\r\n").await.unwrap();
            let mut response = String::new();
            chunked.read_to_string(&mut response).await.unwrap();
            assert!(response.starts_with("HTTP/1.1 400"), "{response}");
            charged(0).await;

            // Split a JSON object across receive blocks and HTTP chunks.
            let mut chunked = start("Transfer-Encoding: chunked").await;
            let mut prefix = vec![b' '; (2 << 16) - 1];
            prefix.extend_from_slice(br#"{"id":"#);
            let length = format!("{:x}\r\n", prefix.len());
            chunked.write_all(length.as_bytes()).await.unwrap();
            chunked.write_all(&prefix).await.unwrap();
            chunked
                .write_all(b"\r\n2\r\n2}\r\n0\r\n\r\n")
                .await
                .unwrap();
            let mut response = String::new();
            chunked.read_to_string(&mut response).await.unwrap();
            assert!(response.starts_with("HTTP/1.1 200"), "{response}");
            assert_eq!(value(&client, "SELECT sum(id) FROM t").await, "2");
            assert_eq!(inserts.stats().overlap_bytes, 0);
            assert_eq!(inserts.stats().statements, 1);
            let mut stalled = start("Content-Length: 300").await;
            charged(300).await;
            inserts.close().await;
            let mut response = String::new();
            stalled.read_to_string(&mut response).await.unwrap();
            assert!(response.starts_with("HTTP/1.1 503"), "{response}");
            charged(0).await;
        })
    });
}

#[test]
fn expansion_is_bounded_across_representations_and_never_enqueues_partial_rows() {
    let dir = tempfile::tempdir().unwrap();
    let config = config(dir.path(), Duration::ZERO, 64 << 10);
    run(&config, || {
        with_server_counting(Arc::clone(&config), |at, _, inserts| async move {
            let client = connect(at.pg).await;
            client
                .batch_execute("CREATE TABLE t (id BIGINT, n BIGINT)")
                .await
                .unwrap();
            let mut gzip = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
            std::io::Write::write_all(&mut gzip, &b"{}\n".repeat(30_000)).unwrap();
            let compressed = gzip.finish().unwrap();
            let (code, answer) = ingest(
                at.http,
                "t",
                &[NDJSON, ("content-encoding", "gzip")],
                &compressed,
            )
            .await;
            assert_eq!(code, 413, "{answer}");
            // Short JSON can decode to many more bytes of null columns.
            let (code, answer) = ingest(at.http, "t", &[NDJSON], &b"{}\n".repeat(10_000)).await;
            assert_eq!(code, 413, "{answer}");
            let ids = datafusion::arrow::array::Int32Array::from(vec![7; 10_000]);
            let nums = datafusion::arrow::array::Int8Array::from(vec![3; 10_000]);
            let batch = RecordBatch::try_from_iter([
                ("id", Arc::new(ids) as _),
                ("n", Arc::new(nums) as _),
            ])
            .unwrap();
            let data = ipc_payload(batch);
            assert!(data.len() < 64 << 10);
            // The wire and the source Arrow buffers fit. The cast to BIGINT does not.
            let (code, answer) = ingest(
                at.http,
                "t",
                &[("content-type", "application/vnd.apache.arrow.stream")],
                &data,
            )
            .await;
            assert_eq!(code, 413, "{answer}");
            assert_eq!(inserts.stats().buffered_bytes, 0);
            assert_eq!(inserts.stats().overlap_bytes, 0);
            assert_eq!(inserts.stats().statements, 0);
            assert_eq!(value(&client, "SELECT count(*) FROM t").await, "0");
        })
    });
}

#[test]
fn staged_producers_and_an_ordinary_statement_share_one_commit() {
    check_mixed_publication(true);
}

#[test]
fn producer_checkpoints_do_not_force_a_separate_job() {
    check_mixed_publication(false);
}

fn check_mixed_publication(staged: bool) {
    let dir = tempfile::tempdir().unwrap();
    let config = config(dir.path(), Duration::ZERO, 16 << 20);
    let path = dir.path().to_path_buf();
    run(&config, || {
        with_server_counting(Arc::clone(&config), |at, _, inserts| async move {
            let client = connect(at.pg).await;
            let threshold = u8::from(staged);
            client
                .batch_execute(&format!(
                    "CREATE TABLE events (id BIGINT) USING iceberg TBLPROPERTIES (\
                 'lakeserve.ingest.write-bytes'='{threshold}',\
                 'lakeserve.ingest.batch-wait-ms'='30000',\
                 'lakeserve.ingest.batch-statements'='3')",
                ))
                .await
                .unwrap();
            let meta = latest_metadata(&path, "events");
            let uuid = meta["table-uuid"].as_str().unwrap();
            let query = |p| {
                format!(
                    "events&table_uuid={uuid}&producer=9a1d3000-b8b3-49a7-9566-6fb3af3629a{p}&sequence=0"
                )
            };
            let a = query(1);
            let b = query(2);
            let body = br#"{"id":1}"#;
            let send = a.clone();
            let first = tokio::spawn(async move { ingest(at.http, &send, &[NDJSON], body).await });
            while inserts.stats().statements == 0 || (staged && inserts.stats().writer_jobs == 0) {
                assert!(!first.is_finished());
                tokio::task::yield_now().await;
            }
            assert_eq!(ingest(at.http, &a, &[NDJSON], body).await.0, 503);
            assert!(snapshots(&path, "events").is_empty());
            let (second, ordinary) = tokio::join!(
                ingest(at.http, &b, &[NDJSON], body),
                affected(&client, "INSERT INTO events VALUES (2)"),
            );
            let first = first.await.unwrap();
            assert_eq!(ordinary.unwrap(), 1);
            assert_eq!((first.0, second.0), (200, 200));
            assert_eq!(first.1["snapshot_id"], second.1["snapshot_id"]);
            assert_eq!(ingest(at.http, &a, &[NDJSON], body).await, first);
            assert_eq!(ingest(at.http, &b, &[NDJSON], body).await, second);
            assert_eq!(value(&client, "SELECT count(*) FROM events").await, "3");
            assert_eq!(snapshots(&path, "events").len(), 1);
            assert_eq!(inserts.stats().statements, 3);
            assert_eq!(inserts.stats().writer_jobs > 0, staged);
            assert_eq!(inserts.stats().staged_commits, u64::from(staged));
            assert_eq!(inserts.stats().buffered_bytes, 0);
        })
    });
}

const JSON: (&str, &str) = ("content-type", "application/json");

#[test]
fn the_first_otlp_request_creates_a_table_that_later_ones_append_to() {
    let dir = tempfile::tempdir().unwrap();
    let config = config(dir.path(), Duration::from_millis(50), 64 << 20);
    run(&config.clone(), move || {
        with_server(config, |addresses| async move {
            let client = connect(addresses.pg).await;
            let span = |id: &str, extra: &str| {
                format!(
                    r#"{{"traceId": "0102030405060708090a0b0c0d0e0f10", "spanId": "{id}",
                    "name": "chat", "startTimeUnixNano": "1700000000000000000"{extra}}}"#
                )
            };
            let request = |spans: &str| {
                format!(
                    r#"{{"resourceSpans": [{{
                    "resource": {{"attributes": [
                        {{"key": "service.name", "value": {{"stringValue": "agent"}}}}]}},
                    "scopeSpans": [{{"scope": {{"name": "sdk", "version": "1",
                        "attributes": [{{"key": "s", "value": {{"boolValue": true}}}}]}},
                        "spans": [{spans}]}}]}}]}}"#
                )
            };
            let full = r#", "parentSpanId": "00000000000000aa", "traceState": "a=b", "kind": 3,
            "endTimeUnixNano": "1700000001000000005",
            "status": {"code": 2, "message": "limit"},
            "attributes": [
                {"key": "text", "value": {"stringValue": "a \"b\""}},
                {"key": "cost", "value": {"doubleValue": 0.5}},
                {"key": "raw", "value": {"bytesValue": "AQI="}},
                {"key": "messages", "value": {"arrayValue": {"values": [
                    {"kvlistValue": {"values": [
                        {"key": "role", "value": {"stringValue": "user"}},
                        {"key": "n", "value": {"intValue": "1"}}]}}]}}}],
            "events": [{"timeUnixNano": "1700000000000001000", "name": "retry",
                "attributes": [{"key": "try", "value": {"intValue": "2"}}]}],
            "links": [{"traceId": "ffffffffffffffffffffffffffffffff",
                "spanId": "bbbbbbbbbbbbbbbb", "traceState": "c=d"}]"#;
            let body = request(&span("00000000000000ab", full));
            let (status, answer) =
                post(addresses.http, "/v1/traces", &[JSON], body.as_bytes()).await;
            assert_eq!((status, answer), (200, b"{}".to_vec()));

            // PostgreSQL clients count from one.
            for (sql, expected) in [
                ("date_format(Timestamp, 'yyyy-MM-dd')", "2023-11-14"),
                ("TraceId", "0102030405060708090a0b0c0d0e0f10"),
                ("SpanId || ParentSpanId", "00000000000000ab00000000000000aa"),
                ("TraceState || SpanName || SpanKind", "a=bchatClient"),
                (
                    "ServiceName || ResourceAttributes['service.name']",
                    "agentagent",
                ),
                (
                    "ScopeName || ScopeVersion || ScopeAttributes['s']",
                    "sdk1true",
                ),
                ("SpanAttributes['text']", r#"a "b""#),
                ("SpanAttributes['cost'] || SpanAttributes['raw']", "0.5AQI="),
                ("SpanAttributes['messages']", r#"[{"role":"user","n":1}]"#),
                (
                    "Duration || StatusCode || StatusMessage",
                    "1000000005Errorlimit",
                ),
                (
                    "size(Events) || Events[1].Name || Events[1].Attributes['try']",
                    "1retry2",
                ),
                ("Events[1].Timestamp > Timestamp", "t"),
                (
                    "Links[1].SpanId || Links[1].TraceState || size(Links[1].Attributes)",
                    "bbbbbbbbbbbbbbbbc=d0",
                ),
            ] {
                let sql = format!("SELECT {sql} FROM otel_traces");
                assert_eq!(value(&client, &sql).await, expected, "{sql}");
            }

            // Protobuf, compressed. One of the spans has no ID.
            let decoded: ExportTraceServiceRequest = serde_json::from_str(&request(
                &[span("00000000000000ac", ""), span("0000000000000000", "")].join(","),
            ))
            .unwrap();
            let mut gzip = GzEncoder::new(Vec::new(), Compression::fast());
            gzip.write_all(&decoded.encode_to_vec()).unwrap();
            let headers = [
                ("content-type", "application/x-protobuf"),
                ("content-encoding", "gzip"),
            ];
            let body = gzip.finish().unwrap();
            let (status, answer) = post(addresses.http, "/v1/traces", &headers, &body).await;
            let answer = ExportTraceServiceResponse::decode(answer.as_slice()).unwrap();
            assert_eq!(status, 200);
            assert_eq!(answer.partial_success.unwrap().rejected_spans, 1);
            let sql = "SELECT count(*) || '/' || sum(Duration) FROM otel_traces";
            assert_eq!(value(&client, sql).await, "2/1000000005");

            // A table of one's own can leave columns out, but not the IDs.
            for sql in [
                "CREATE TABLE mine (spanname STRING, traceid STRING, note STRING, spanid STRING) USING iceberg",
                "CREATE TABLE other (id BIGINT) USING iceberg",
            ] {
                client.batch_execute(sql).await.unwrap();
            }
            let body = request(&span("00000000000000ad", full));
            for (table, expected) in [("mine", 200), ("other", 400), ("missing", 404)] {
                let path = format!("/v1/traces?table={table}");
                let (status, answer) = post(addresses.http, &path, &[JSON], body.as_bytes()).await;
                assert_eq!(status, expected, "{}", String::from_utf8_lossy(&answer));
            }
            let sql = "SELECT spanname || spanid || (note IS NULL) FROM mine";
            assert_eq!(value(&client, sql).await, "chat00000000000000adtrue");
            let (status, _) = post(
                addresses.http,
                "/v1/traces",
                &[JSON],
                b"{\"resourceSpans\": 1}",
            )
            .await;
            assert_eq!(status, 400);
            let (status, _) = post(addresses.http, "/v1/traces", &[NDJSON], b"").await;
            assert_eq!(status, 415);
        })
    });
}

#[test]
fn a_small_otlp_request_cannot_expand_past_the_insert_budget() {
    let dir = tempfile::tempdir().unwrap();
    let config = config(dir.path(), Duration::from_millis(50), 32 << 20);
    run(&config.clone(), move || {
        with_server(config, |addresses| async move {
            // Each of the rows would repeat a megabyte of the resource.
            let span =
                r#"{"traceId": "01010101010101010101010101010101", "spanId": "0202020202020202"}"#;
            let body = format!(
                r#"{{"resourceSpans": [{{"resource": {{"attributes": [{{"key": "big", "value":
                {{"stringValue": "{}"}}}}]}}, "scopeSpans": [{{"spans": [{}]}}]}}]}}"#,
                "x".repeat(1 << 20),
                [span; 10_000].join(",")
            );
            let (status, answer) =
                post(addresses.http, "/v1/traces", &[JSON], body.as_bytes()).await;
            assert_eq!(status, 413, "{}", String::from_utf8_lossy(&answer));
            let client = connect(addresses.pg).await;
            assert_eq!(
                value(&client, "SELECT count(*) FROM otel_traces").await,
                "0"
            );
        })
    });
}
