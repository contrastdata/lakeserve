//! Serve the HTTP endpoint with ingest on, over an `iceberg_local` warehouse in a temporary
//! directory, and send it rows as clients do.
#![expect(clippy::unwrap_used)]

use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use datafusion::arrow::array::{Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::ipc::writer::StreamWriter;
use lakeserve_common::config::AppConfig;
use lakeserve_common::runtime::RuntimeHandle;
use lakeserve_common_datafusion::session::job::JobRunner;
use lakeserve_execution::job_runner::LocalJobRunner;
use lakeserve_session::error::SessionResult;
use lakeserve_session::session_factory::SessionJobRunnerFactory;
use lakeserve_spark_connect::entrypoint::{ServerServices, serve};
use lakeserve_spark_connect::http::{AllowedHosts, HttpEndpoint};
use lakeserve_spark_connect::ingest::{IngestHooks, Pressure, PublishGate, TableId};
use lakeserve_telemetry::telemetry::init_telemetry;
use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::runtime::Handle;

/// The longest a response may take to arrive.
const TIMEOUT: Duration = Duration::from_secs(60);

const CREATE: &str = "CREATE TABLE spans (id BIGINT NOT NULL, name STRING) USING iceberg";

struct LocalJobs;

impl SessionJobRunnerFactory for LocalJobs {
    fn create(&self, session_id: String) -> SessionResult<Box<dyn JobRunner>> {
        Ok(Box::new(LocalJobRunner::new(session_id)))
    }
}

/// A response: its status, its head in lower case, and its body as JSON.
struct Answer {
    status: u16,
    head: String,
    json: Value,
}

/// Sends `head`, the request line and headers but for `Host`, `Content-Length` and `Connection`,
/// with `body` to `address`.
async fn send(address: SocketAddr, head: &str, body: &[u8]) -> Answer {
    let mut stream = TcpStream::connect(address).await.unwrap();
    let mut request = format!(
        "{head}\r\nhost: {address}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
        body.len()
    )
    .into_bytes();
    request.extend_from_slice(body);
    // A server that answers before it reads the body may reset the connection: what arrived
    // before is the response.
    let _ = stream.write_all(&request).await;
    let mut response = Vec::new();
    let _ = tokio::time::timeout(TIMEOUT, stream.read_to_end(&mut response))
        .await
        .unwrap();
    let response = String::from_utf8_lossy(&response);
    let (head, body) = response.split_once("\r\n\r\n").unwrap();
    let status = head.split(' ').nth(1).unwrap().parse().unwrap();
    Answer {
        status,
        head: head.to_ascii_lowercase(),
        json: serde_json::from_str(body).unwrap_or(Value::Null),
    }
}

/// Posts lines of JSON to the table `spans`, with `query` after the table's name.
async fn post(address: SocketAddr, query: &str, lines: &str) -> Answer {
    let head = format!("POST /v1/ingest?table=spans{query} HTTP/1.1");
    send(address, &head, lines.as_bytes()).await
}

/// Runs a statement and returns its rows, the values of each joined by `|`.
async fn sql(address: SocketAddr, sql: &str) -> Vec<String> {
    let body = serde_json::json!({ "sql": sql }).to_string();
    let answer = send(address, "POST /v1/query HTTP/1.1", body.as_bytes()).await;
    assert_eq!(answer.status, 200, "{sql}: {}", answer.json);
    let rows = answer.json["rows"].as_array().unwrap();
    rows.iter()
        .map(|row| {
            let values = row.as_array().unwrap().iter();
            values
                .map(|value| value.as_str().unwrap_or("NULL"))
                .collect::<Vec<_>>()
                .join("|")
        })
        .collect()
}

/// The state of the table `spans` in `GET /v1/ingest`.
async fn state(address: SocketAddr) -> Value {
    let answer = send(address, "GET /v1/ingest HTTP/1.1", b"").await;
    assert_eq!(answer.status, 200, "{}", answer.json);
    let tables = answer.json["tables"].as_array().unwrap();
    assert_eq!(tables.len(), 1, "{tables:?}");
    assert_eq!(tables[0]["table"], "local.default.spans");
    tables[0].clone()
}

fn lines(ids: std::ops::Range<i64>) -> String {
    ids.map(|id| format!("{{\"id\": {id}, \"name\": \"n{id}\"}}\n"))
        .collect()
}

fn arrow_stream(ids: std::ops::Range<i64>) -> Vec<u8> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, true),
    ]));
    let names: Vec<String> = ids.clone().map(|id| format!("n{id}")).collect();
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(ids.collect::<Vec<_>>())),
            Arc::new(StringArray::from(names)),
        ],
    )
    .unwrap();
    let mut writer = StreamWriter::try_new(Vec::new(), &schema).unwrap();
    writer.write(&batch).unwrap();
    writer.into_inner().unwrap()
}

/// The configuration of a server whose default catalog is a warehouse in `dir`, with `ingest`
/// set as given.
fn config(dir: &Path, ingest: &[(&str, &str)]) -> Arc<AppConfig> {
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
    ];
    defaults.extend(ingest.iter().map(|(key, value)| (*key, value.to_string())));
    let figment = AppConfig::figment("LAKESERVE_INGEST_ENDPOINT_TEST_", &[], &defaults, None);
    let config = Arc::new(AppConfig::from_figment(&figment.unwrap()).unwrap());
    // The first telemetry of the process stays.
    let _ = init_telemetry(&config.telemetry, &config.catalog.system);
    config
}

/// The settings that turn ingest on with its journals in `dir`, publishing a tenth of a second
/// after an append.
fn on(dir: &Path) -> Vec<(&'static str, String)> {
    vec![
        ("ingest.enabled", "true".to_string()),
        (
            "ingest.directory",
            dir.join("ingest").to_str().unwrap().to_string(),
        ),
        ("ingest.publish_interval_ms", "100".to_string()),
    ]
}

/// Serves with `config` until `requests`, which gets the HTTP endpoint's address, is done.
async fn serving<F, R>(config: Arc<AppConfig>, hooks: IngestHooks, requests: F)
where
    F: FnOnce(SocketAddr) -> R,
    R: Future<Output = ()> + Send + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = http.local_addr().unwrap();
    let services = ServerServices {
        runtime: RuntimeHandle::new(Handle::current(), Handle::current()),
        resources: Default::default(),
        job_runners: Box::new(LocalJobs),
        maintenance: Default::default(),
        admission: Arc::new(|_| Box::pin(async { Ok(Box::new(()) as Box<dyn Send + Sync>) })),
        queries: Arc::default(),
        password: None,
        ingest: hooks,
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

fn settings<'a>(
    on: &'a [(&'static str, String)],
    more: &[(&'a str, &'a str)],
) -> Vec<(&'a str, &'a str)> {
    let mut all: Vec<_> = on
        .iter()
        .map(|(key, value)| (*key, value.as_str()))
        .collect();
    all.extend_from_slice(more);
    all
}

/// A gate that holds publication back while it is set.
struct Held(AtomicBool);

impl PublishGate for Held {
    fn pressure(&self, _table: &TableId) -> Pressure {
        match self.0.load(Ordering::Acquire) {
            true => Pressure::Stop,
            false => Pressure::None,
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rows_posted_by_many_clients_are_in_the_table_once_and_stay_so_over_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let on = on(dir.path());
    let config = config(dir.path(), &settings(&on, &[]));
    const CLIENTS: i64 = 16;
    const REQUESTS: i64 = 20;
    const ROWS: i64 = 25;
    serving(
        Arc::clone(&config),
        IngestHooks::default(),
        |address| async move {
            sql(address, CREATE).await;
            let clients = (0..CLIENTS).map(|client| {
                tokio::spawn(async move {
                    let (mut rows, mut last) = (0, 0);
                    for request in 0..REQUESTS {
                        let first = (client * REQUESTS + request) * ROWS;
                        let ids = first..first + ROWS;
                        // Every other client sends Arrow.
                        let answer = match client % 2 {
                            0 => post(address, "", &lines(ids)).await,
                            _ => {
                                let head = "POST /v1/ingest?table=local.default.spans HTTP/1.1\r\n\
                                        content-type: application/vnd.apache.arrow.stream";
                                send(address, head, &arrow_stream(ids)).await
                            }
                        };
                        assert_eq!(answer.status, 200, "{}", answer.json);
                        assert_eq!(answer.json["table"], "local.default.spans");
                        assert_eq!(answer.json["rows"], ROWS);
                        rows += answer.json["rows"].as_i64().unwrap();
                        last = last.max(answer.json["sequence"].as_i64().unwrap());
                    }
                    (rows, last)
                })
            });
            let mut acknowledged = 0;
            let mut sequences = Vec::new();
            for client in clients.collect::<Vec<_>>() {
                let (rows, last) = client.await.unwrap();
                acknowledged += rows;
                sequences.push(last);
            }
            assert_eq!(acknowledged, CLIENTS * REQUESTS * ROWS);
            assert_eq!(sequences.iter().max(), Some(&(CLIENTS * REQUESTS)));
            // An append that waits for its publication answers when a query sees it, and all that
            // was acknowledged before it.
            let next = acknowledged;
            let answer = post(address, "&wait=published", &lines(next..next + 1)).await;
            assert_eq!(answer.status, 200, "{}", answer.json);
            assert_eq!(answer.json["published"], true);
            assert_eq!(answer.json["sequence"], CLIENTS * REQUESTS + 1);
            let total = acknowledged + 1;
            let sum = total * (total - 1) / 2;
            assert_eq!(
                sql(
                    address,
                    "SELECT count(*), sum(id), count(DISTINCT id) FROM spans"
                )
                .await,
                [format!("{total}|{sum}|{total}")]
            );
            let state = state(address).await;
            assert_eq!(state["state"], "active");
            assert_eq!(state["published_sequence"], state["accepted_sequence"]);
            assert_eq!(state["buffered_rows"], 0);
            assert_eq!(
                (&state["paused"], &state["stalled"]),
                (&false.into(), &false.into())
            );
            // Far fewer commits than requests.
            let snapshots = sql(address, "SELECT count(*) FROM spans.snapshots").await;
            assert!(
                snapshots[0].parse::<i64>().unwrap() < CLIENTS * REQUESTS / 2,
                "{snapshots:?}"
            );
            // Rows that the server acknowledges as it stops are published before it has stopped.
            let answer = post(address, "", &lines(total..total + 4)).await;
            assert_eq!(answer.status, 200, "{}", answer.json);
        },
    )
    .await;
    serving(config, IngestHooks::default(), |address| async move {
        let total = CLIENTS * REQUESTS * ROWS + 5;
        let sum = total * (total - 1) / 2;
        assert_eq!(
            sql(
                address,
                "SELECT count(*), sum(id), count(DISTINCT id) FROM spans"
            )
            .await,
            [format!("{total}|{sum}|{total}")]
        );
        // The sequences go on where they were.
        let answer = post(address, "&wait=published", &lines(total..total + 1)).await;
        assert_eq!(answer.status, 200, "{}", answer.json);
        assert_eq!(answer.json["sequence"], CLIENTS * REQUESTS + 3);
        assert_eq!(
            sql(address, "SELECT count(*), count(DISTINCT id) FROM spans").await,
            [format!("{}|{}", total + 1, total + 1)]
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_request_that_cannot_be_taken_says_why_with_its_status() {
    let dir = tempfile::tempdir().unwrap();
    let on = on(dir.path());
    let config = config(
        dir.path(),
        &settings(&on, &[("ingest.max_request_bytes", "4096")]),
    );
    serving(config, IngestHooks::default(), |address| async move {
        sql(address, CREATE).await;
        let refused = |answer: Answer, status: u16, why: &str| {
            assert_eq!(answer.status, status, "{}", answer.json);
            let error = answer.json["error"].as_str().unwrap_or_default();
            assert!(error.contains(why), "{why}: {}", answer.json);
        };
        let good = lines(0..1);
        let to = |query: &str| format!("POST /v1/ingest{query} HTTP/1.1");
        // Rows that do not fit the table, and requests that do not say what they ask.
        refused(
            post(address, "", r#"{"id": 1, "nam": "x"}"#).await,
            400,
            "nam",
        );
        refused(post(address, "", r#"{"id": "one"}"#).await, 400, "id");
        refused(post(address, "", r#"{"name": "no id"}"#).await, 400, "id");
        refused(post(address, "", r#"{"id": 1"#).await, 400, "JSON");
        refused(
            send(address, &to(""), good.as_bytes()).await,
            400,
            "table=<name>",
        );
        refused(post(address, "&wait=visible", &good).await, 400, "wait");
        refused(post(address, "&mode=upsert", &good).await, 400, "mode");
        refused(
            send(address, &to("?table=a+b"), good.as_bytes()).await,
            400,
            "a b",
        );
        // A table that does not exist, in a catalog that does or not.
        for table in ["missing", "local.default.missing", "nowhere.default.spans"] {
            let answer = send(address, &to(&format!("?table={table}")), good.as_bytes()).await;
            refused(answer, 404, "does not exist");
        }
        // A body in a form that the endpoint does not read.
        let parquet = format!(
            "{}\r\ncontent-type: application/vnd.apache.parquet",
            to("?table=spans")
        );
        refused(
            send(address, &parquet, b"PAR1").await,
            415,
            "application/vnd.apache.parquet",
        );
        let gzip = format!("{}\r\ncontent-encoding: gzip", to("?table=spans"));
        refused(send(address, &gzip, good.as_bytes()).await, 415, "gzip");
        let arrow = format!(
            "{}\r\ncontent-type: application/vnd.apache.arrow.stream",
            to("?table=spans")
        );
        refused(send(address, &arrow, b"not arrow").await, 400, "Arrow");
        // A body over the limit.
        refused(
            post(address, "", &lines(0..400)).await,
            413,
            "ingest.max_request_bytes",
        );
        // A request that a page of another site makes a browser send.
        let other_site = format!("{}\r\norigin: https://evil.example", to("?table=spans"));
        refused(
            send(address, &other_site, good.as_bytes()).await,
            403,
            "another site",
        );
        // None of it reached the table or its journal.
        let state = state(address).await;
        assert_eq!(state["accepted_sequence"], 0, "{state}");
        assert_eq!(
            (&state["buffered_rows"], &state["journal_bytes"]),
            (&0.into(), &0.into())
        );
        let answer = post(address, "&wait=published", &good).await;
        assert_eq!((answer.status, &answer.json["sequence"]), (200, &1.into()));
        assert_eq!(sql(address, "SELECT count(*) FROM spans").await, ["1"]);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn held_publication_fills_the_journal_and_the_rows_are_published_after_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let on = on(dir.path());
    let config = config(
        dir.path(),
        &settings(
            &on,
            &[
                ("ingest.max_journal_bytes", "16384"),
                ("ingest.shutdown_timeout_secs", "1"),
            ],
        ),
    );
    let gate = Arc::new(Held(AtomicBool::new(true)));
    let hooks = IngestHooks {
        gate: Arc::clone(&gate) as _,
        ..Default::default()
    };
    let acknowledged = serving_with(Arc::clone(&config), hooks, |address| async move {
        sql(address, CREATE).await;
        // The wait for a publication that does not come ends at its bound: the rows are
        // accepted, and the answer says that queries do not see them yet.
        let answer = post(address, "&wait=published&max_wait_ms=300", &lines(0..10)).await;
        assert_eq!(answer.status, 202, "{}", answer.json);
        assert_eq!(answer.json["published"], false);
        assert_eq!(
            (&answer.json["rows"], &answer.json["sequence"]),
            (&10.into(), &1.into())
        );
        assert_eq!(sql(address, "SELECT count(*) FROM spans").await, ["0"]);
        let mut acknowledged = 10;
        let busy = loop {
            let answer = post(address, "", &lines(acknowledged..acknowledged + 10)).await;
            if answer.status != 200 {
                break answer;
            }
            acknowledged += 10;
            assert!(acknowledged < 100_000);
        };
        assert_eq!(busy.status, 429, "{}", busy.json);
        assert!(busy.head.contains("\r\nretry-after: "), "{}", busy.head);
        assert!(
            busy.json["retry_after_ms"].as_u64().unwrap() > 0,
            "{}",
            busy.json
        );
        let error = busy.json["error"].as_str().unwrap();
        assert!(error.contains("local.default.spans is busy"), "{error}");
        let state = state(address).await;
        assert_eq!(state["paused"], true);
        assert_eq!(state["published_sequence"], 0);
        assert_eq!(state["buffered_rows"], acknowledged);
        acknowledged
    })
    .await;
    // The server stopped with the rows in the journal. The next one publishes them.
    serving(config, IngestHooks::default(), move |address| async move {
        // The journal is as full as it was until the rows in it are published.
        let deadline = tokio::time::Instant::now() + TIMEOUT;
        let answer = loop {
            let ids = acknowledged..acknowledged + 1;
            let answer = post(address, "&wait=published", &lines(ids)).await;
            if answer.status != 429 {
                break answer;
            }
            assert!(tokio::time::Instant::now() < deadline, "{}", answer.json);
            tokio::time::sleep(Duration::from_millis(100)).await;
        };
        assert_eq!(answer.status, 200, "{}", answer.json);
        let total = acknowledged + 1;
        assert_eq!(
            sql(
                address,
                "SELECT count(*), sum(id), count(DISTINCT id) FROM spans"
            )
            .await,
            [format!("{total}|{}|{total}", total * (total - 1) / 2)]
        );
    })
    .await;
}

/// As [`serving`], and returns what `requests` does.
async fn serving_with<F, R>(config: Arc<AppConfig>, hooks: IngestHooks, requests: F) -> i64
where
    F: FnOnce(SocketAddr) -> R,
    R: Future<Output = i64> + Send + 'static,
{
    let (sender, receiver) = tokio::sync::oneshot::channel();
    serving(config, hooks, |address| {
        let requests = requests(address);
        async move {
            let _ = sender.send(requests.await);
        }
    })
    .await;
    receiver.await.unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_table_whose_sequence_another_writer_moved_refuses_rows() {
    let dir = tempfile::tempdir().unwrap();
    let on = on(dir.path());
    let config = config(dir.path(), &settings(&on, &[]));
    serving(config, IngestHooks::default(), |address| async move {
        sql(address, CREATE).await;
        let answer = post(address, "&wait=published", &lines(0..2)).await;
        assert_eq!(answer.status, 200, "{}", answer.json);
        sql(
            address,
            "ALTER TABLE spans SET TBLPROPERTIES ('lakeserve.ingest.sequence' = '40')",
        )
        .await;
        // The rows that are accepted before ingest finds out stay in the journal: the table
        // does not get them, and the answer says so.
        let answer = post(address, "&wait=published&max_wait_ms=2000", &lines(2..4)).await;
        assert_eq!(answer.status, 202, "{}", answer.json);
        assert_eq!(answer.json["published"], false);
        let deadline = tokio::time::Instant::now() + TIMEOUT;
        let refused = loop {
            let answer = post(address, "", &lines(4..5)).await;
            if answer.status != 200 {
                break answer;
            }
            assert!(tokio::time::Instant::now() < deadline);
            tokio::time::sleep(Duration::from_millis(100)).await;
        };
        assert_eq!(refused.status, 503, "{}", refused.json);
        let error = refused.json["error"].as_str().unwrap();
        assert!(
            error.contains("stalled") && error.contains("local.default.spans"),
            "{error}"
        );
        let state = state(address).await;
        assert_eq!(state["stalled"], true);
        assert_eq!(state["published_sequence"], 1);
        assert!(
            state["last_error"].as_str().unwrap().contains("40"),
            "{state}"
        );
        assert_eq!(sql(address, "SELECT count(*) FROM spans").await, ["2"]);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_server_without_ingest_says_that_it_is_off() {
    let dir = tempfile::tempdir().unwrap();
    let config = config(dir.path(), &[]);
    serving(config, IngestHooks::default(), |address| async move {
        sql(address, CREATE).await;
        for answer in [
            post(address, "", &lines(0..1)).await,
            send(address, "GET /v1/ingest HTTP/1.1", b"").await,
        ] {
            assert_eq!(answer.status, 503, "{}", answer.json);
            let error = answer.json["error"].as_str().unwrap();
            assert!(error.contains("ingest is off"), "{error}");
        }
        assert_eq!(sql(address, "SELECT count(*) FROM spans").await, ["0"]);
    })
    .await;
    assert!(!dir.path().join("ingest").exists());
}
