//! The endpoints rows are sent to, and the queries that read them back.

use std::time::Duration;

#[derive(Clone, Copy, PartialEq, Eq, Debug, clap::ValueEnum)]
pub enum TargetKind {
    /// Lakeserve `POST /v1/ingest` with NDJSON bodies.
    LsIngest,
    /// Lakeserve `POST /v1/query` with `INSERT INTO ... VALUES`.
    LsInsert,
    /// ClickHouse HTTP `INSERT ... FORMAT JSONEachRow` with `async_insert=1`.
    ChAsync,
    /// ClickHouse HTTP `INSERT ... FORMAT JSONEachRow` without async insert.
    ChSync,
}

impl TargetKind {
    pub fn is_clickhouse(self) -> bool {
        matches!(self, Self::ChAsync | Self::ChSync)
    }
}

pub struct Target {
    pub kind: TargetKind,
    base: String,
    table: String,
    /// `wait=published` for Lakeserve ingest, `wait_for_async_insert=1` for ClickHouse.
    wait: bool,
    timeout: Duration,
}

/// One client connection. Lakeserve requests name a session of their own, so that a client does
/// not create a session per request (a server keeps a used session for a minute and holds at
/// most 1,024).
pub struct Conn {
    pub http: reqwest::Client,
    pub session: String,
}

impl Conn {
    pub fn new() -> reqwest::Result<Self> {
        Ok(Self {
            http: Target::client()?,
            session: uuid::Uuid::new_v4().to_string(),
        })
    }
}

pub enum SendOutcome {
    /// Acknowledged: `published` is false for a `202`.
    Ack { published: bool },
    /// Refused, with nothing taken; retry after the delay.
    Retry {
        status: u16,
        after: Duration,
        message: String,
    },
    /// Refused, with nothing taken.
    Rejected { status: u16, message: String },
    /// No answer: the rows may or may not have been taken.
    Unknown { message: String },
}

impl Target {
    pub fn new(kind: TargetKind, base: &str, table: &str, wait: bool, timeout: Duration) -> Self {
        Self {
            kind,
            base: base.trim_end_matches('/').to_string(),
            table: table.to_string(),
            wait,
            timeout,
        }
    }

    pub fn client() -> reqwest::Result<reqwest::Client> {
        reqwest::Client::builder()
            .tcp_nodelay(true)
            .pool_max_idle_per_host(4)
            .build()
    }

    fn insert_url(&self) -> String {
        match self.kind {
            TargetKind::LsIngest => {
                let wait = if self.wait { "&wait=published" } else { "" };
                format!("{}/v1/ingest?table={}{wait}", self.base, self.table)
            }
            TargetKind::LsInsert => format!("{}/v1/query", self.base),
            TargetKind::ChAsync => format!(
                "{}/?query=INSERT%20INTO%20{}%20FORMAT%20JSONEachRow&async_insert=1&wait_for_async_insert={}",
                self.base,
                self.table,
                u8::from(self.wait)
            ),
            TargetKind::ChSync => format!(
                "{}/?query=INSERT%20INTO%20{}%20FORMAT%20JSONEachRow",
                self.base, self.table
            ),
        }
    }

    /// Sends a body built by `crate::ingest::Batch`.
    pub async fn send(&self, conn: &Conn, body: bytes::Bytes) -> SendOutcome {
        let client = &conn.http;
        let body = if self.kind == TargetKind::LsInsert && body.first() == Some(&b'{') {
            let mut with_session = Vec::with_capacity(body.len() + 64);
            with_session
                .extend_from_slice(format!("{{\"session\":\"{}\",", conn.session).as_bytes());
            with_session.extend_from_slice(&body[1..]);
            bytes::Bytes::from(with_session)
        } else {
            body
        };
        let request = client
            .post(self.insert_url())
            .timeout(self.timeout)
            .body(body);
        let request = match self.kind {
            TargetKind::LsInsert => request.header("content-type", "application/json"),
            _ => request,
        };
        let response = match request.send().await {
            Ok(r) => r,
            Err(e) => {
                return if e.is_connect() {
                    SendOutcome::Rejected {
                        status: 0,
                        message: format!("connect: {e}"),
                    }
                } else {
                    SendOutcome::Unknown {
                        message: e.to_string(),
                    }
                };
            }
        };
        let status = response.status().as_u16();
        let retry_header = response
            .headers()
            .get("retry-after")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.parse::<f64>().ok());
        let body = match response.bytes().await {
            Ok(b) => b,
            Err(e) => {
                return SendOutcome::Unknown {
                    message: format!("reading answer: {e}"),
                };
            }
        };
        let text = String::from_utf8_lossy(&body);
        match status {
            200 => SendOutcome::Ack { published: true },
            202 => SendOutcome::Ack { published: false },
            429 | 503 if !self.kind.is_clickhouse() => {
                let after_ms = serde_json::from_slice::<serde_json::Value>(&body)
                    .ok()
                    .and_then(|v| v.get("retry_after_ms").and_then(serde_json::Value::as_u64))
                    .or_else(|| retry_header.map(|s| (s * 1000.0) as u64));
                match after_ms {
                    Some(ms) => SendOutcome::Retry {
                        status,
                        after: Duration::from_millis(ms.max(10)),
                        message: truncate(&text),
                    },
                    None => SendOutcome::Rejected {
                        status,
                        message: truncate(&text),
                    },
                }
            }
            _ if self.kind == TargetKind::LsInsert
                && text.contains("\"commit_state_unknown\":true") =>
            {
                SendOutcome::Unknown {
                    message: truncate(&text),
                }
            }
            _ => SendOutcome::Rejected {
                status,
                message: truncate(&text),
            },
        }
    }

    /// Runs `sql` and returns the first column of the first row as text.
    pub async fn scalar(&self, conn: &Conn, sql: &str) -> Result<String, String> {
        let client = &conn.http;
        if self.kind.is_clickhouse() {
            let response = client
                .post(format!("{}/", self.base))
                .timeout(self.timeout)
                .body(format!("{sql} FORMAT TabSeparated"))
                .send()
                .await
                .map_err(|e| e.to_string())?;
            let status = response.status();
            let text = response.text().await.map_err(|e| e.to_string())?;
            if !status.is_success() {
                return Err(format!("{status}: {}", truncate(&text)));
            }
            Ok(text.lines().next().unwrap_or_default().to_string())
        } else {
            let body = serde_json::json!({ "sql": sql, "session": conn.session }).to_string();
            let response = client
                .post(format!("{}/v1/query", self.base))
                .timeout(self.timeout)
                .body(body)
                .send()
                .await
                .map_err(|e| e.to_string())?;
            let status = response.status();
            let value: serde_json::Value = response.json().await.map_err(|e| e.to_string())?;
            if !status.is_success() {
                return Err(format!("{status}: {value}"));
            }
            match value.pointer("/rows/0/0") {
                Some(serde_json::Value::String(s)) => Ok(s.clone()),
                Some(v) => Ok(v.to_string()),
                None => Err(format!("no rows: {value}")),
            }
        }
    }

    /// The query that counts one probe row.
    pub fn probe_sql(&self, span_id: &str) -> String {
        if self.kind.is_clickhouse() {
            format!(
                "SELECT count() FROM {} WHERE start_time >= toDateTime64('2100-01-01 00:00:00', 6, 'UTC') AND span_id = '{span_id}'",
                self.table
            )
        } else {
            format!(
                "SELECT count(*) FROM {} WHERE start_time >= TIMESTAMP '2100-01-01 00:00:00' AND span_id = '{span_id}'",
                self.table
            )
        }
    }
}

fn truncate(text: &str) -> String {
    let mut s: String = text.chars().take(300).collect();
    if s.len() < text.len() {
        s.push_str("...");
    }
    s.replace('\n', " ")
}
