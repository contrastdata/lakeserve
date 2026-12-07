//! Serve the HTTP endpoint and send it requests as a browser and as other clients do.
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
use lakeserve_spark_connect::http::{
    AllowedHosts, CachesCleared, ClearCaches, HttpEndpoint, NodeCachesCleared,
};
use lakeserve_telemetry::telemetry::init_telemetry;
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

/// Sends `head`, the request line and headers but for `Host`, `Content-Length` and `Connection`,
/// with `body` to `address`, and returns the response's head and body.
async fn send(address: SocketAddr, head: &str, body: &str) -> (String, String) {
    let mut stream = TcpStream::connect(address).await.unwrap();
    let request = format!(
        "{head}\r\nhost: {address}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_post_from_another_site_is_refused_and_a_plain_one_runs() {
    let config = Arc::new(AppConfig::load(None).unwrap());
    init_telemetry(&config.telemetry, &config.catalog.system).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = http.local_addr().unwrap();
    let requests = async {
        // A form posted as text/plain from another site, carrying JSON in a field's name.
        let (head, body) = send(
            address,
            "POST /v1/query HTTP/1.1\r\norigin: https://evil.example\r\ncontent-type: text/plain",
            r#"{"sql":"SELECT 1","x":"="}"#,
        )
        .await;
        assert!(head.starts_with("http/1.1 403"), "{head}");
        assert!(body.contains("another site"), "{body}");
        // As curl sends it: form-urlencoded, with no Origin.
        let (head, body) = send(
            address,
            "POST /v1/query HTTP/1.1\r\ncontent-type: application/x-www-form-urlencoded",
            r#"{"sql": "SELECT 1 AS one"}"#,
        )
        .await;
        assert!(head.starts_with("http/1.1 200"), "{head}");
        assert!(body.contains(r#""rows":[["1"]]"#), "{body}");
        // The session the server created for it keeps what a statement sets in it.
        let session = body
            .split_once(r#""session":""#)
            .and_then(|(_, rest)| rest.split_once('"'))
            .unwrap()
            .0
            .to_string();
        let (head, _) = send(
            address,
            "POST /v1/query HTTP/1.1",
            &format!(
                r#"{{"sql": "CREATE TEMPORARY VIEW v AS SELECT 7 AS a", "session": "{session}"}}"#
            ),
        )
        .await;
        assert!(head.starts_with("http/1.1 200"), "{head}");
        let (head, body) = send(
            address,
            "POST /v1/query HTTP/1.1",
            &format!(r#"{{"sql": "SELECT a FROM v", "session": "{session}"}}"#),
        )
        .await;
        assert!(head.starts_with("http/1.1 200"), "{head}");
        assert!(body.contains(r#""rows":[["7"]]"#), "{body}");
        // A large result streams in until the response holds its first rows.
        let (head, body) = send(
            address,
            "POST /v1/query HTTP/1.1",
            r#"{"sql": "SELECT id FROM range(1000000)"}"#,
        )
        .await;
        assert!(head.starts_with("http/1.1 200"), "{head}");
        assert!(body.contains(r#""truncated":true"#), "{body}");
        assert!(body.contains(r#"["9999"]]"#), "{body}");
        // A CORS preflight gets no CORS headers.
        let (head, _) = send(
            address,
            "OPTIONS /v1/query HTTP/1.1\r\norigin: https://evil.example\r\n\
             access-control-request-method: POST",
            "",
        )
        .await;
        assert!(head.starts_with("http/1.1 404"), "{head}");
        assert!(!head.contains("access-control-"), "{head}");
        // Emptying the caches waits as long as the request says, and reports each node.
        let (head, body) = send(address, "POST /v1/caches/clear?wait_ms=250 HTTP/1.1", "").await;
        assert!(head.starts_with("http/1.1 502"), "{head}");
        assert!(
            body.contains(
                r#"{"node":"coordinator","block_cache_bytes":4096,"fetches_in_flight":0,"memory_bytes":250}"#
            ),
            "{body}"
        );
        assert!(
            body.contains(r#"{"node":"w1","error":"the worker left"}"#),
            "{body}"
        );
        let (head, body) = send(address, "POST /v1/caches/clear?wait=1 HTTP/1.1", "").await;
        assert!(head.starts_with("http/1.1 400"), "{head}");
        assert!(body.contains("unknown parameter: wait=1"), "{body}");
        let (head, _) = send(address, "GET /v1/caches/clear HTTP/1.1", "").await;
        assert!(head.starts_with("http/1.1 404"), "{head}");
    };
    // Reports the wait it was given as the coordinator's bytes in memory.
    let clear_caches: ClearCaches = Arc::new(|wait: Duration| {
        Box::pin(async move {
            vec![
                NodeCachesCleared {
                    node: "coordinator".to_string(),
                    cleared: Ok(CachesCleared {
                        block_cache_bytes: 4096,
                        fetches_in_flight: 0,
                        memory_bytes: wait.as_millis() as u64,
                    }),
                },
                NodeCachesCleared {
                    node: "w1".to_string(),
                    cleared: Err("the worker left".to_string()),
                },
            ]
        })
    });
    let services = ServerServices {
        runtime: RuntimeHandle::new(Handle::current(), Handle::current()),
        resources: Default::default(),
        job_runners: Box::new(LocalJobs),
        admission: Arc::new(|_| Box::pin(async { Ok(Box::new(()) as Box<dyn Send + Sync>) })),
        queries: Arc::default(),
        password: None,
    };
    let endpoint = HttpEndpoint {
        listener: http,
        allowed_hosts: AllowedHosts::default(),
        contrast_link: true,
        clear_caches: Some(clear_caches),
    };
    serve(listener, Some(endpoint), requests, config, services)
        .await
        .unwrap();
}
