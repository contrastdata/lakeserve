//! A server killed while clients insert loses no answered statement and commits none in part:
//! runs `lakeserve start` as a child process, sends inserts over PostgreSQL and HTTP, kills it
//! with SIGKILL at several points and restarts it on the same data directory.
#![expect(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::{BTreeMap, BTreeSet};
use std::net::{SocketAddr, TcpListener};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_postgres::{Client, NoTls, SimpleQueryMessage};

/// How long a server may take to start answering.
const STARTUP: Duration = Duration::from_secs(120);

/// A free address on this host.
fn free_address() -> SocketAddr {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
}

/// A running `lakeserve start` over the data directory.
struct Server {
    child: Child,
    pg: SocketAddr,
    http: SocketAddr,
}

impl Server {
    async fn start(data: &Path, log: &Path) -> Self {
        let (spark, pg, http) = (free_address(), free_address(), free_address());
        let log = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(log)
            .unwrap();
        let child = Command::new(env!("CARGO_BIN_EXE_lakeserve"))
            .arg("start")
            .arg("--data-dir")
            .arg(data)
            .arg("--address")
            .arg(spark.to_string())
            .arg("--http-address")
            .arg(http.to_string())
            .arg("--pg-address")
            .arg(pg.to_string())
            .env("LAKESERVE_INSERT__INTERVAL_MS", "200")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(log)
            .spawn()
            .unwrap();
        let mut server = Self { child, pg, http };
        let started = Instant::now();
        loop {
            if let Some(status) = server.child.try_wait().unwrap() {
                panic!("the server exited at startup: {status}");
            }
            if let Ok(client) = try_connect(pg).await
                && client.simple_query("SELECT 1").await.is_ok()
            {
                return server;
            }
            assert!(started.elapsed() < STARTUP, "the server did not start");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// Kills the server as a crash would, with no chance to commit what it holds.
    fn kill(mut self) {
        self.child.kill().unwrap();
        self.child.wait().unwrap();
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
async fn pg_client(address: SocketAddr, first: i64) -> Vec<Sent> {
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
        if let Err(e) = result
            && (e.is_closed() || e.code().is_none())
        {
            return sent;
        }
    }
    sent
}

/// Inserts over `POST /v1/ingest` until the server goes away, from statement number `first` on.
async fn http_client(address: SocketAddr, first: i64) -> Vec<Sent> {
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
        let first = |client: i64| (round as i64 * 10 + client) * 1_000_000;
        let clients = (0..4)
            .map(|c| tokio::spawn(pg_client(running.pg, first(c))))
            .chain((4..6).map(|c| tokio::spawn(http_client(running.http, first(c)))))
            .collect::<Vec<_>>();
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
