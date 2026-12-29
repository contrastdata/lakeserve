//! A server killed while clients insert loses no answered statement and commits none in part:
//! runs `lakeserve start` as a child process, sends inserts over PostgreSQL and HTTP, kills it
//! with SIGKILL at several points and restarts it on the same data directory.
#![expect(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::Semaphore;
use tokio_postgres::{Client, NoTls, SimpleQueryMessage};

/// How long a server may take to start answering.
const STARTUP: Duration = Duration::from_secs(120);

/// A port of the server's choice on this host. A port that the test chose, free until the server
/// listens on it, may by then belong to another server or to a client's connection.
const ANY_PORT: &str = "127.0.0.1:0";

/// The address that a server whose log is `log` says its `endpoint` listens on.
fn listening(log: &str, endpoint: &str) -> Option<SocketAddr> {
    let message = format!("] {endpoint} endpoint listening on ");
    log.split_inclusive('\n')
        .filter_map(|line| line.strip_suffix('\n'))
        .find_map(|line| line.split_once(&message)?.1.parse().ok())
}

/// A running coordinator with PostgreSQL and HTTP endpoints.
struct Server {
    child: Child,
    pg: SocketAddr,
    http: SocketAddr,
    /// The log of this process, after those of the servers before it.
    log: PathBuf,
    log_start: usize,
}

impl Server {
    async fn start(data: &Path, log: &Path) -> Self {
        let mut command = Command::new(env!("CARGO_BIN_EXE_lakeserve"));
        command.arg("start").arg("--data-dir").arg(data);
        Self::spawn(command, log).await
    }

    async fn spawn(mut command: Command, log: &Path) -> Self {
        let file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(log)
            .unwrap();
        let log_start = file.metadata().unwrap().len() as usize;
        let child = command
            .args(["--address", ANY_PORT])
            .args(["--http-address", ANY_PORT])
            .args(["--pg-address", ANY_PORT])
            .env("LAKESERVE_INSERT__INTERVAL_MS", "200")
            .env("RUST_LOG", "info")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(file)
            .spawn()
            .unwrap();
        let unknown = SocketAddr::from(([127, 0, 0, 1], 0));
        let mut server = Self {
            child,
            pg: unknown,
            http: unknown,
            log: log.to_path_buf(),
            log_start,
        };
        let started = Instant::now();
        loop {
            if let Some(status) = server.child.try_wait().unwrap() {
                panic!("the server exited at startup: {status}\n{}", server.log());
            }
            let log = server.log();
            if let (Some(pg), Some(http)) = (listening(&log, "PostgreSQL"), listening(&log, "HTTP"))
                && let Ok(client) = try_connect(pg).await
                && client.simple_query("SELECT 1").await.is_ok()
            {
                (server.pg, server.http) = (pg, http);
                return server;
            }
            assert!(
                started.elapsed() < STARTUP,
                "the server did not start\n{log}"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// What the server has logged.
    fn log(&self) -> String {
        let log = std::fs::read(&self.log).unwrap();
        String::from_utf8_lossy(&log[self.log_start..]).into_owned()
    }

    /// Kills the server as a crash would, with no chance to commit what it holds.
    fn kill(mut self) {
        self.child.kill().unwrap();
        self.child.wait().unwrap();
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        // Reap the child even if the test panics while waiting for it.
        if let Ok(None) = self.child.try_wait() {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

async fn try_connect(address: SocketAddr) -> Result<Client, tokio_postgres::Error> {
    let (client, connection) = tokio_postgres::connect(
        &format!(
            "host={} port={} user=tester dbname=default connect_timeout=5",
            address.ip(),
            address.port()
        ),
        NoTls,
    )
    .await?;
    tokio::spawn(connection);
    Ok(client)
}

/// One insert that a client sent: its statement number and rows, and whether it was answered
/// as committed.
#[derive(Debug, Clone, Copy)]
struct Sent {
    statement: i64,
    rows: i64,
    answered: bool,
}

/// The rows of statement `statement` of `client`, as SQL values.
fn rows_of(statement: i64, rows: i64, client: &str) -> Vec<(i64, i64, String)> {
    (0..rows)
        .map(|row| (statement, row, client.to_string()))
        .collect()
}

/// Inserts over PostgreSQL until the server goes away, from statement number `first` on.
async fn pg_client(address: SocketAddr, first: i64, answered: Arc<Semaphore>) -> Vec<Sent> {
    let mut sent = Vec::new();
    let Ok(client) = try_connect(address).await else {
        return sent;
    };
    for n in 0.. {
        let statement = first + n;
        let rows = 1 + n % 5;
        let values = rows_of(statement, rows, "pg")
            .iter()
            .map(|(s, r, c)| format!("({s}, {r}, '{c}')"))
            .collect::<Vec<_>>()
            .join(", ");
        let result = client
            .simple_query(&format!("INSERT INTO t VALUES {values}"))
            .await;
        sent.push(Sent {
            statement,
            rows,
            answered: result.is_ok(),
        });
        if result.is_ok() {
            answered.add_permits(1);
        }
        if let Err(e) = result
            && (e.is_closed() || e.code().is_none())
        {
            return sent;
        }
    }
    sent
}

/// Inserts over `POST /v1/ingest` until the server goes away, from statement number `first` on.
async fn http_client(address: SocketAddr, first: i64, answered: Arc<Semaphore>) -> Vec<Sent> {
    let mut sent = Vec::new();
    for n in 0.. {
        let statement = first + n;
        let rows = 1 + n % 7;
        let body = rows_of(statement, rows, "http")
            .iter()
            .map(|(s, r, c)| format!("{{\"stmt\": {s}, \"row\": {r}, \"src\": \"{c}\"}}\n"))
            .collect::<String>();
        let status = ingest(address, &body).await;
        sent.push(Sent {
            statement,
            rows,
            answered: status == Some(200),
        });
        if status == Some(200) {
            answered.add_permits(1);
        }
        if status.is_none() {
            return sent;
        }
    }
    sent
}

/// The status of `POST /v1/ingest?table=t` with `body`; `None` if no response came.
async fn ingest(address: SocketAddr, body: &str) -> Option<u16> {
    let mut stream = TcpStream::connect(address).await.ok()?;
    let request = format!(
        "POST /v1/ingest?table=t HTTP/1.1\r\nhost: {address}\r\ncontent-type: application/x-ndjson\r\n\
         content-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(request.as_bytes()).await.ok()?;
    let mut response = Vec::new();
    stream.read_to_end(&mut response).await.ok()?;
    let response = String::from_utf8_lossy(&response);
    response.split(' ').nth(1)?.parse().ok()
}

/// The rows of each statement in the table, and how many distinct rows each has.
async fn statements_in_table(client: &Client) -> BTreeMap<i64, (i64, i64)> {
    client
        .batch_execute("SET lakeserve.max_staleness_secs = 0")
        .await
        .unwrap();
    client
        .simple_query("SELECT stmt, count(*), count(DISTINCT row) FROM t GROUP BY stmt")
        .await
        .unwrap()
        .into_iter()
        .filter_map(|message| match message {
            SimpleQueryMessage::Row(row) => {
                let get = |i: usize| row.get(i).unwrap().parse::<i64>().unwrap();
                Some((get(0), (get(1), get(2))))
            }
            _ => None,
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_killed_server_loses_no_answered_insert_and_commits_none_in_part() {
    let dir = tempfile::tempdir().unwrap();
    let data: PathBuf = dir.path().join("data");
    let log = dir.path().join("server.log");

    let server = Server::start(&data, &log).await;
    try_connect(server.pg)
        .await
        .unwrap()
        .batch_execute("CREATE TABLE t (stmt BIGINT, row BIGINT, src STRING)")
        .await
        .unwrap();

    let mut sent: Vec<Sent> = Vec::new();
    let mut server = Some(server);
    for (round, kill_after) in [1500u64, 400, 2600, 900].into_iter().enumerate() {
        let running = server
            .take()
            .unwrap_or_else(|| panic!("no server for round {round}"));
        // Crash the server with both scheduling policies, including after reloading the
        // per-table settings on restart.
        if round == 2 {
            try_connect(running.pg)
                .await
                .unwrap()
                .batch_execute(
                    "ALTER TABLE t SET TBLPROPERTIES (\
                    'lakeserve.ingest.batch-wait-ms'='150', \
                    'lakeserve.ingest.batch-statements'='6')",
                )
                .await
                .unwrap();
        }
        let first = |client: i64| (round as i64 * 10 + client) * 1_000_000;
        let answered = Arc::new(Semaphore::new(0));
        let clients =
            (0..4)
                .map(|c| tokio::spawn(pg_client(running.pg, first(c), Arc::clone(&answered))))
                .chain((4..6).map(|c| {
                    tokio::spawn(http_client(running.http, first(c), Arc::clone(&answered)))
                }))
                .collect::<Vec<_>>();
        // Exercise multiple commits even on a busy test host. Keep the staggered
        // kill points so that the server can die at different stages of a write.
        tokio::time::timeout(Duration::from_secs(60), answered.acquire_many(13))
            .await
            .expect("too few successful inserts before the kill")
            .unwrap()
            .forget();
        tokio::time::sleep(Duration::from_millis(kill_after)).await;
        running.kill();
        for client in clients {
            let client = tokio::time::timeout(Duration::from_secs(60), client)
                .await
                .expect("a client did not notice the server stopped")
                .unwrap();
            sent.extend(client);
        }
        server = Some(Server::start(&data, &log).await);
    }

    let server = server.unwrap();
    let in_table = statements_in_table(&try_connect(server.pg).await.unwrap()).await;
    let answered = sent.iter().filter(|s| s.answered).count();
    assert!(answered > 50, "too few inserts were answered: {answered}");
    let by_statement: BTreeMap<i64, Sent> = sent.iter().map(|s| (s.statement, *s)).collect();
    for s in sent.iter().filter(|s| s.answered) {
        assert_eq!(
            in_table.get(&s.statement),
            Some(&(s.rows, s.rows)),
            "answered statement {} is not in the table whole",
            s.statement
        );
    }
    for (statement, (rows, distinct)) in &in_table {
        let s = by_statement
            .get(statement)
            .unwrap_or_else(|| panic!("statement {statement} was never sent"));
        assert_eq!(
            (*rows, *distinct),
            (s.rows, s.rows),
            "statement {statement} is in part"
        );
    }
    let lost: BTreeSet<i64> = sent
        .iter()
        .filter(|s| !s.answered && !in_table.contains_key(&s.statement))
        .map(|s| s.statement)
        .collect();
    let total: i64 = in_table.values().map(|(rows, _)| rows).sum();
    eprintln!(
        "{} statements sent, {answered} answered, {} in the table, {} unanswered and not committed",
        sent.len(),
        in_table.len(),
        lost.len()
    );
    server.kill();

    let output = Command::new(env!("CARGO_BIN_EXE_lakeserve"))
        .arg("local")
        .arg("--data-dir")
        .arg(&data)
        .arg("--format")
        .arg("csv")
        .arg("-q")
        .arg("SELECT count(*) AS n, count(DISTINCT stmt) AS s FROM t")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let csv = String::from_utf8(output.stdout).unwrap();
    assert_eq!(
        csv.lines().nth(1),
        Some(format!("{total},{}", in_table.len()).as_str()),
        "{csv}"
    );
}

/// Exercise the real signal handler. Closing request admission used to also reject
/// the final commit even though the server was still within its grace period.
#[cfg(unix)]
#[tokio::test]
async fn sigterm_flushes_a_waiting_group_and_answers_its_clients() {
    check_shutdown(false).await;
}

#[cfg(unix)]
#[tokio::test]
async fn sigterm_publishes_prepared_files_and_answers_their_clients() {
    check_shutdown(true).await;
}

#[cfg(unix)]
async fn check_shutdown(staged: bool) {
    use rustix::process::{Pid, Signal, kill_process};

    let dir = tempfile::tempdir().unwrap();
    let warehouse = dir.path().join("warehouse");
    std::fs::create_dir_all(warehouse.join("default")).unwrap();
    let config = dir.path().join("config.toml");
    let settings = format!(
        "[catalog]\ndefault_catalog = 'local'\n\
         list = [{{name='local', type='iceberg_local', warehouse='file://{}'}}]\n",
        warehouse.display()
    );
    std::fs::write(&config, settings).unwrap();
    let mut command = Command::new(env!("CARGO_BIN_EXE_lakeserve"));
    command
        .arg("--config")
        .arg(config)
        .arg("coordinator")
        .args(["--metrics-address", ANY_PORT]);
    let mut server = Server::spawn(command, &dir.path().join("server.log")).await;
    // Its own task listens on this one, maybe after the server answers.
    let metrics = tokio::time::timeout(STARTUP, async {
        loop {
            if let Some(address) = listening(&server.log(), "metrics") {
                break address;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("the metrics endpoint did not listen");
    let client = try_connect(server.pg).await.unwrap();
    let write = if staged {
        ", 'lakeserve.ingest.write-bytes'='1'"
    } else {
        ""
    };
    client
        .batch_execute(&format!(
            "CREATE TABLE t (stmt BIGINT, row BIGINT, src STRING) USING iceberg \
             TBLPROPERTIES ('lakeserve.ingest.batch-wait-ms'='120000'{write})",
        ))
        .await
        .unwrap();
    let http = server.http;
    let inserts = [1, 2].map(|stmt| {
        tokio::spawn(async move {
            let body = format!(r#"{{"stmt":{stmt},"row":1,"src":"http"}}"#);
            ingest(http, &body).await
        })
    });
    // Wait for the buffer to accept these rows. A fixed sleep can race startup.
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            assert!(
                inserts.iter().all(|i| !i.is_finished()),
                "the request did not wait for the flush"
            );
            let mut stream = TcpStream::connect(metrics).await.unwrap();
            stream
                .write_all(
                    format!(
                        "GET /metrics HTTP/1.1\r\nhost: {metrics}\r\nconnection: close\r\n\r\n"
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
            let mut response = String::new();
            stream.read_to_string(&mut response).await.unwrap();
            if response
                .lines()
                .any(|line| line == "lakeserve_insert_statements_total 2")
                && (!staged
                    || response.lines().any(|line| {
                        line.strip_prefix("lakeserve_insert_writer_jobs_total ")
                            .is_some_and(|value| value != "0")
                    }))
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("the insert was never buffered");
    kill_process(Pid::from_child(&server.child), Signal::TERM).unwrap();
    for insert in inserts {
        let answer = tokio::time::timeout(Duration::from_secs(30), insert)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(answer, Some(200));
    }
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            if let Some(status) = server.child.try_wait().unwrap() {
                assert!(status.success(), "{status}");
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("the server did not exit");
}

/// Send a request without consuming any of the reply. This lets the test
/// prove visibility through another connection before crashing the writer.
async fn producer_request(address: SocketAddr, query: &str, body: Option<&str>) -> TcpStream {
    let mut stream = TcpStream::connect(address).await.unwrap();
    let method = if body.is_some() { "POST" } else { "GET" };
    let body = body.unwrap_or_default();
    let request = format!(
        "{method} /v1/ingest?table=t&{query} HTTP/1.1\r\nhost: {address}\r\ncontent-type: application/x-ndjson\r\n\
         content-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(request.as_bytes()).await.unwrap();
    stream
}

async fn reply(mut stream: TcpStream, status: u16) -> serde_json::Value {
    let mut response = String::new();
    stream.read_to_string(&mut response).await.unwrap();
    assert!(
        response.starts_with(&format!("HTTP/1.1 {status} ")),
        "{response}"
    );
    serde_json::from_str(response.split_once("\r\n\r\n").unwrap().1).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_producer_can_recover_a_lost_reply_after_restart() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    let log = dir.path().join("server.log");
    let server = Server::start(&data, &log).await;
    let client = try_connect(server.pg).await.unwrap();
    let create = "CREATE TABLE t (stmt BIGINT, row BIGINT, src STRING)";
    client.batch_execute(create).await.unwrap();
    let producer = format!("producer={}", uuid::Uuid::new_v4());
    let initial = reply(producer_request(server.http, &producer, None).await, 200).await;
    assert!(initial["checkpoint"].is_null());
    let target = initial["table_uuid"].as_str().unwrap();
    let request = |n| format!("{producer}&table_uuid={target}&sequence={n}");
    let body = r#"{"stmt":1,"row":1,"src":"http"}"#;
    let pending = producer_request(server.http, &request(0), Some(body)).await;
    tokio::time::timeout(Duration::from_secs(30), async {
        while statements_in_table(&client).await.is_empty() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    server.kill();
    drop(pending);

    let server = Server::start(&data, &log).await;
    let client = try_connect(server.pg).await.unwrap();
    client
        .batch_execute("INSERT INTO t VALUES (2, 1, 'other')")
        .await
        .unwrap();
    let http = server.http;
    let status = reply(producer_request(http, &producer, None).await, 200).await;
    let ack = reply(producer_request(http, &request(0), Some(body)).await, 200).await;
    assert_eq!(status["checkpoint"]["sequence"], 0);
    assert_eq!(status["checkpoint"]["snapshot_id"], ack["snapshot_id"]);
    assert!(ack["snapshot_id"].is_i64());
    assert_eq!(ack["rows"], 1);
    reply(producer_request(http, &request(0), Some("{}")).await, 409).await;
    reply(producer_request(http, &request(2), Some(body)).await, 409).await;
    reply(producer_request(http, &request(1), Some("")).await, 400).await;
    // Identical rows with the next sequence are an intentional new insert.
    let next = reply(producer_request(http, &request(1), Some(body)).await, 200).await;
    assert_ne!(next["snapshot_id"], ack["snapshot_id"]);
    reply(producer_request(http, &request(0), Some(body)).await, 409).await;
    assert_eq!(
        statements_in_table(&client).await,
        BTreeMap::from([(1, (2, 1)), (2, (1, 1))])
    );
    client.batch_execute("DROP TABLE t").await.unwrap();
    client.batch_execute(create).await.unwrap();
    reply(producer_request(http, &request(0), Some(body)).await, 409).await;
    assert!(statements_in_table(&client).await.is_empty());
}
