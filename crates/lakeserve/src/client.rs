//! `lakeserve client`: SQL against a server's HTTP endpoint, from a terminal or a script.

use std::error::Error;
use std::io::{IsTerminal, Write};
use std::time::{Duration, Instant};

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::header::{AUTHORIZATION, CONTENT_TYPE, HOST};
use hyper::{Request, StatusCode};
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use tokio::net::TcpStream;

use crate::cli::ClientArgs;
use crate::os;
use crate::shell::{self, Column, Runner};
use crate::start::PASSWORD_VARIABLE;

/// The first wait before a statement that a server at capacity or throttling passwords refused
/// runs again.
const FIRST_RETRY_WAIT: Duration = Duration::from_millis(100);
/// The longest wait between two tries of a statement.
const MAX_RETRY_WAIT: Duration = Duration::from_secs(10);
/// How long a statement that a server at capacity or throttling passwords refuses keeps being
/// tried.
const RETRY_FOR: Duration = Duration::from_secs(300);
/// The longest wait that a refusal's `retry_after_ms` sets.
const MAX_SERVER_WAIT: Duration = Duration::from_secs(60);

pub(crate) fn run(args: ClientArgs) -> Result<(), Box<dyn Error>> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let mut client = Client {
        host: args.host,
        password: std::env::var(PASSWORD_VARIABLE).ok(),
        session: None,
        interactive: std::io::stdin().is_terminal(),
        terminal: std::io::stdout().is_terminal(),
    };
    runtime.block_on(async {
        match args.query {
            Some(query) => shell::run_script(&mut client, &query).await,
            None => shell::run_standard_input(&mut client).await,
        }
    })
}

struct Client {
    host: String,
    password: Option<String>,
    session: Option<String>,
    /// Whether statements come from a person at a terminal, who may be asked for the password.
    interactive: bool,
    /// Whether results go to a terminal, as tables, rather than as tab-separated rows.
    terminal: bool,
}

impl Runner for Client {
    async fn run(&mut self, statement: String) -> Result<(), Box<dyn Error>> {
        let started = Instant::now();
        let result = self.query(&statement).await?;
        if let Some(session) = result["session"].as_str() {
            self.session = Some(session.to_string());
        }
        if let Some(error) = result["error"].as_str() {
            return Err(error.into());
        }
        let columns = result["columns"].as_array().cloned().unwrap_or_default();
        let rows = result["rows"].as_array().cloned().unwrap_or_default();
        let text = |value: &Value| value.as_str().unwrap_or("NULL").to_string();
        let values = |row: &Value| -> Vec<String> {
            row.as_array()
                .map(|row| row.iter().map(text).collect())
                .unwrap_or_default()
        };
        if !self.terminal {
            let mut out = std::io::stdout().lock();
            for row in &rows {
                writeln!(out, "{}", values(row).join("\t"))?;
            }
            return Ok(());
        }
        if !columns.is_empty() {
            let columns: Vec<Column> = columns
                .iter()
                .map(|column| Column {
                    name: text(&column["name"]),
                    numeric: column["type"].as_str().is_some_and(|kind| {
                        ["Int", "UInt", "Float", "Decimal"]
                            .iter()
                            .any(|prefix| kind.starts_with(prefix))
                    }),
                })
                .collect();
            shell::print_table(&columns, rows.iter().map(values))?;
        }
        shell::report_rows(
            rows.len(),
            result["truncated"].as_bool() == Some(true),
            started.elapsed(),
        );
        Ok(())
    }
}

impl Client {
    /// The response to `sql`, asking for the password once if the server needs one. A server at
    /// capacity answers 503, and one that checks no more passwords for a while 429: the statement
    /// runs again, for up to [`RETRY_FOR`], as Spark Connect clients retry `UNAVAILABLE`. It
    /// waits as long as the refusal's `retry_after_ms` says, or else for waits that grow from
    /// [`FIRST_RETRY_WAIT`] to [`MAX_RETRY_WAIT`].
    async fn query(&mut self, sql: &str) -> Result<Value, Box<dyn Error>> {
        let started = Instant::now();
        let mut wait = FIRST_RETRY_WAIT;
        let (status, body) = loop {
            let (status, body) = self.post(sql).await?;
            if status != StatusCode::SERVICE_UNAVAILABLE && status != StatusCode::TOO_MANY_REQUESTS
            {
                break (status, body);
            }
            let delay = serde_json::from_slice::<Value>(&body)
                .ok()
                .and_then(|refusal| refusal["retry_after_ms"].as_u64())
                .map_or(wait, |ms| Duration::from_millis(ms).min(MAX_SERVER_WAIT));
            if started.elapsed() + delay > RETRY_FOR {
                break (status, body);
            }
            tokio::time::sleep(delay).await;
            wait = (wait * 2).min(MAX_RETRY_WAIT);
        };
        if status == StatusCode::UNAUTHORIZED && self.password.is_none() && self.interactive {
            self.password = Some(os::read_hidden("Password: ")?);
            return Box::pin(self.query(sql)).await;
        }
        if status == StatusCode::UNAUTHORIZED {
            return Err(format!("the server needs a password: set {PASSWORD_VARIABLE}").into());
        }
        serde_json::from_slice(&body)
            .map_err(|e| format!("the server answered {status} with an invalid body: {e}").into())
    }

    async fn post(&self, sql: &str) -> Result<(StatusCode, Bytes), Box<dyn Error>> {
        let stream = TcpStream::connect(&self.host)
            .await
            .map_err(|e| format!("cannot connect to {}: {e}", self.host))?;
        let (mut sender, connection) =
            hyper::client::conn::http1::handshake(TokioIo::new(stream)).await?;
        tokio::spawn(connection);
        let mut request = Request::post("/v1/query")
            .header(HOST, &self.host)
            .header(CONTENT_TYPE, "application/json");
        if let Some(password) = &self.password {
            request = request.header(AUTHORIZATION, format!("Bearer {password}"));
        }
        let body = json!({ "sql": sql, "session": self.session }).to_string();
        let response = sender
            .send_request(request.body(Full::new(Bytes::from(body)))?)
            .await?;
        let status = response.status();
        Ok((status, response.into_body().collect().await?.to_bytes()))
    }
}

#[cfg(test)]
#[expect(clippy::expect_used)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::*;

    /// A server that refuses the first `refusals` requests with `refusal_status` and `refusal`
    /// as the body, then answers with one row.
    async fn server(
        refusals: usize,
        refusal_status: &'static str,
        refusal: &'static str,
    ) -> (String, Arc<AtomicUsize>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let host = listener.local_addr().expect("address").to_string();
        let requests = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&requests);
        tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    return;
                };
                let mut buffer = vec![0; 4096];
                let _ = stream.read(&mut buffer).await;
                let (status, body) = if counted.fetch_add(1, Ordering::SeqCst) < refusals {
                    (refusal_status, refusal)
                } else {
                    ("200 OK", r#"{"columns":[{"name":"x"}],"rows":[["1"]]}"#)
                };
                let response = format!(
                    "HTTP/1.1 {status}\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(response.as_bytes()).await;
            }
        });
        (host, requests)
    }

    fn client(host: String) -> Client {
        Client {
            host,
            password: None,
            session: None,
            interactive: false,
            terminal: false,
        }
    }

    #[tokio::test]
    async fn statements_that_a_busy_server_refuses_run_again() {
        let (host, requests) = server(
            2,
            "503 Service Unavailable",
            r#"{"error":"busy; retry later"}"#,
        )
        .await;
        let result = client(host).query("SELECT 1").await.expect("an answer");
        assert_eq!(result["rows"][0][0], "1");
        assert_eq!(requests.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn a_refusal_sets_the_wait_before_the_next_try() {
        let (host, requests) = server(
            1,
            "503 Service Unavailable",
            r#"{"error":"busy; retry later","retry_after_ms":700}"#,
        )
        .await;
        let started = Instant::now();
        let result = client(host).query("SELECT 1").await.expect("an answer");
        assert_eq!(result["rows"][0][0], "1");
        assert_eq!(requests.load(Ordering::SeqCst), 2);
        assert!(started.elapsed() >= Duration::from_millis(700));
    }

    #[tokio::test]
    async fn statements_refused_while_passwords_are_throttled_run_again() {
        let (host, requests) = server(
            1,
            "429 Too Many Requests",
            r#"{"error":"too many password attempts: try again in 1 seconds","retry_after_ms":300}"#,
        )
        .await;
        let started = Instant::now();
        let result = client(host).query("SELECT 1").await.expect("an answer");
        assert_eq!(result["rows"][0][0], "1");
        assert_eq!(requests.load(Ordering::SeqCst), 2);
        assert!(started.elapsed() >= Duration::from_millis(300));
    }
}
