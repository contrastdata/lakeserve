//! Send the HTTP endpoint more requests than sessions may run.
#![expect(clippy::unwrap_used)]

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
use lakeserve_telemetry::telemetry::init_telemetry;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::runtime::Handle;

/// The longest a response may take to arrive.
const TIMEOUT: Duration = Duration::from_secs(60);

struct LocalJobs;

impl SessionJobRunnerFactory for LocalJobs {
    fn create(&self, session_id: String) -> SessionResult<Box<dyn JobRunner>> {
        Ok(Box::new(LocalJobRunner::new(session_id)))
    }
}

/// Sends `body` to `address` as a query, and returns the response's head and body.
async fn send(address: SocketAddr, body: &str) -> (String, String) {
    let mut stream = TcpStream::connect(address).await.unwrap();
    let request = format!(
        "POST /v1/query HTTP/1.1\r\nhost: {address}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(request.as_bytes()).await.unwrap();
    // A server that answers before it reads the body may reset the connection after its
    // response: what arrived before is the response.
    let mut response = Vec::new();
    let _ = tokio::time::timeout(TIMEOUT, stream.read_to_end(&mut response))
        .await
        .unwrap();
    let response = String::from_utf8_lossy(&response);
    let (head, body) = response.split_once("\r\n\r\n").unwrap();
    (head.to_ascii_lowercase(), body.to_string())
}

/// Runs `sql`, in `session` if there is one: the status, the session that ran it and the body.
async fn query(address: SocketAddr, sql: &str, session: Option<&str>) -> (u16, String, Value) {
    let body = json!({ "sql": sql, "session": session }).to_string();
    let (head, body) = send(address, &body).await;
    let status = head.split(' ').nth(1).unwrap().parse().unwrap();
    let body: Value = serde_json::from_str(&body).unwrap();
    let session = body["session"].as_str().unwrap_or_default().to_string();
    (status, session, body)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn requests_that_name_no_session_leave_none_behind_unless_they_change_it() {
    const SESSIONS: usize = 4;
    let mut config = AppConfig::load(None).unwrap();
    config.spark.max_sessions = SESSIONS;
    let config = Arc::new(config);
    init_telemetry(&config.telemetry, &config.catalog.system).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = http.local_addr().unwrap();
    let requests = async {
        // Many more than the sessions that may run: queries, large results that stop early,
        // and statements that fail to parse, to resolve and to run.
        for n in 0..5 * SESSIONS {
            let (status, _, body) = query(address, &format!("SELECT {n} AS n"), None).await;
            assert_eq!(status, 200, "{body}");
            assert_eq!(body["rows"][0][0], n.to_string());
            let (status, _, body) = query(address, "SELECT id FROM range(1000000)", None).await;
            assert_eq!((status, &body["truncated"]), (200, &json!(true)));
            for sql in [
                "SELEC 1",
                "SELECT * FROM missing",
                "SELECT raise_error('no')",
            ] {
                let (status, _, body) = query(address, sql, None).await;
                assert_eq!(status, 400, "{sql}: {body}");
            }
            let (status, _, body) = query(address, "EXPLAIN SELECT 1", None).await;
            assert_eq!(status, 200, "{body}");
        }
        // Clients that go away before their response leave none either.
        for _ in 0..2 * SESSIONS {
            let body = r#"{"sql": "SELECT count(*) FROM range(100000000000)"}"#;
            let mut stream = TcpStream::connect(address).await.unwrap();
            let head = format!(
                "POST /v1/query HTTP/1.1\r\nhost: {address}\r\ncontent-length: {}\r\n\r\n",
                body.len()
            );
            stream
                .write_all(format!("{head}{body}").as_bytes())
                .await
                .unwrap();
            tokio::time::sleep(Duration::from_millis(100)).await;
            drop(stream);
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        // A session sent back after a query is as good as new, and keeps what is set in it.
        let (_, session, _) = query(address, "SELECT 1", None).await;
        let set = "SET spark.sql.session.timeZone = Asia/Tokyo";
        let (status, same, body) = query(address, set, Some(&session)).await;
        assert_eq!((status, &same), (200, &session), "{body}");
        let zone = "SELECT current_timezone()";
        let (_, _, body) = query(address, zone, Some(&session)).await;
        assert_eq!(body["rows"][0][0], "Asia/Tokyo", "{body}");
        // What the first statement of a session sets stays as well, also after other requests.
        let (_, zoned, _) = query(address, set, None).await;
        let view = "CREATE TEMPORARY VIEW v AS SELECT 7 AS a";
        let (_, viewed, _) = query(address, view, None).await;
        for _ in 0..2 * SESSIONS {
            let (status, _, body) = query(address, "SELECT 1", None).await;
            assert_eq!(status, 200, "{body}");
        }
        let (_, _, body) = query(address, zone, Some(&zoned)).await;
        assert_eq!(body["rows"][0][0], "Asia/Tokyo", "{body}");
        let (_, _, body) = query(address, "SELECT a FROM v", Some(&viewed)).await;
        assert_eq!(body["rows"][0][0], "7", "{body}");
        // Sessions that hold something still count against the limit.
        let (status, _, body) = query(address, set, None).await;
        assert_eq!(status, 200, "{body}");
        let (status, _, body) = query(address, "SELECT 1", None).await;
        assert_eq!(status, 503, "{body}");
    };
    let services = ServerServices {
        runtime: RuntimeHandle::new(Handle::current(), Handle::current()),
        resources: Default::default(),
        job_runners: Box::new(LocalJobs),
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
