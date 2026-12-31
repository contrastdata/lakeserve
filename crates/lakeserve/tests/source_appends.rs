//! A source outside this repository that takes appends, using only the public server API. The
//! server buffers small inserts into its tables as it does for Iceberg's.
#![expect(clippy::unwrap_used)]

use std::collections::HashMap;
use std::net::{SocketAddr, TcpListener};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use datafusion::arrow::array::{RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::catalog::Session;
use datafusion::common::{DataFusionError, Result, plan_err};
use datafusion::datasource::{MemTable, provider_as_source};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::{LogicalPlan, TableSource};
use futures::TryStreamExt;
use lakeserve::Server;
use lakeserve_catalog_memory::MemoryCatalogProvider;
use lakeserve_common_datafusion::error::UnavailableError;
use lakeserve_logical_plan::append::AppendNode;
use lakeserve_source::append::{AppendTable, ProducerBatch, ProducerCheckpoint};
use lakeserve_source::datasource::{DataSource, SinkInfo, SourceInfo, find_path_in_options};
use lakeserve_source::lakesource::{LakeSource, LakeSourceMetadata};
use lakeserve_source::otlp::proto::collector::trace::v1::ExportTraceServiceRequest;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_postgres::{Client, NoTls, SimpleQueryMessage};
use uuid::Uuid;

/// A table's commits, in memory.
#[derive(Debug)]
struct Log {
    id: Uuid,
    commits: Vec<Vec<RecordBatch>>,
    producers: HashMap<Uuid, ProducerCheckpoint>,
    refuse: bool,
}

/// The tables of the format, by location.
#[derive(Debug, Default, Clone)]
struct Logs(Arc<Mutex<HashMap<String, Log>>>);

impl Logs {
    fn with<R>(&self, location: &str, f: impl FnOnce(&mut Log) -> R) -> R {
        f(self
            .0
            .lock()
            .unwrap()
            .entry(location.to_string())
            .or_insert_with(|| Log {
                id: Uuid::new_v4(),
                commits: vec![],
                producers: HashMap::new(),
                refuse: false,
            }))
    }

    /// The rows of each commit to `table`.
    fn commits(&self, table: &str) -> Vec<usize> {
        self.with(&format!("file:///{table}"), |log| {
            log.commits
                .iter()
                .map(|batches| batches.iter().map(RecordBatch::num_rows).sum())
                .collect()
        })
    }
}

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("name", DataType::Utf8, true),
    ]))
}

#[tonic::async_trait]
impl DataSource for Logs {
    fn name(&self) -> &str {
        "log"
    }

    fn as_lake_source(self: Arc<Self>) -> Option<Arc<dyn LakeSource>> {
        Some(self)
    }

    async fn create_source(
        &self,
        _: &dyn Session,
        info: SourceInfo,
    ) -> Result<Arc<dyn TableSource>> {
        let rows = self.with(&info.paths[0], |log| log.commits.concat());
        let schema = rows.first().map_or_else(schema, RecordBatch::schema);
        Ok(provider_as_source(Arc::new(MemTable::try_new(
            schema,
            vec![rows],
        )?)))
    }

    async fn create_writer(&self, _: &dyn Session, info: SinkInfo) -> Result<LogicalPlan> {
        let location = find_path_in_options(&info.options).unwrap();
        let id = info.lakehouse_table.as_ref().unwrap().schema_version;
        let table = LogTable {
            logs: self.clone(),
            location,
            id: id.unwrap().0,
        };
        Ok(AppendNode::try_new(info, Arc::new(table))?.into_plan())
    }
}

#[tonic::async_trait]
impl LakeSource for Logs {
    fn owns_schema(&self) -> bool {
        true
    }

    async fn infer_metadata(
        &self,
        _: &dyn Session,
        info: SourceInfo,
    ) -> Result<LakeSourceMetadata> {
        Ok(LakeSourceMetadata {
            schema: schema(),
            schema_version: Some((self.with(&info.paths[0], |log| log.id), 0)),
            properties: vec![],
            partition_by: None,
        })
    }

    fn otlp_spans(
        &self,
        request: &ExportTraceServiceRequest,
        table: &Schema,
        emit: &mut dyn FnMut(RecordBatch) -> Result<()>,
    ) -> Result<()> {
        assert_eq!(table.fields().len(), 2);
        let resources = request.resource_spans.iter();
        let spans = resources.flat_map(|r| r.scope_spans.iter().flat_map(|s| &s.spans));
        let names = StringArray::from_iter_values(spans.map(|span| &span.name));
        emit(RecordBatch::try_from_iter([(
            "name",
            Arc::new(names) as _,
        )])?)
    }

    async fn producer_checkpoint(
        &self,
        _: &dyn Session,
        info: SourceInfo,
        producer: Uuid,
    ) -> Result<Option<ProducerCheckpoint>> {
        Ok(self.with(&info.paths[0], |log| log.producers.get(&producer).cloned()))
    }
}

#[derive(Debug)]
struct LogTable {
    logs: Logs,
    location: String,
    id: Uuid,
}

#[tonic::async_trait]
impl AppendTable for LogTable {
    async fn append(
        &self,
        rows: SendableRecordBatchStream,
        producers: Vec<ProducerBatch>,
        _: Arc<TaskContext>,
    ) -> Result<i64> {
        let rows = rows.try_collect::<Vec<_>>().await?;
        self.logs.with(&self.location, |log| {
            if log.id != self.id {
                return plan_err!("the table was replaced");
            }
            if std::mem::take(&mut log.refuse) {
                return Err(DataFusionError::External(Box::new(UnavailableError {
                    message: "lost to another commit".into(),
                    admission_reason: None,
                    retry_after: Some(Duration::from_secs(1)),
                })));
            }
            let snapshot_id = i64::try_from(log.commits.len()).unwrap() + 1;
            for batch in producers {
                let next = log.producers.get(&batch.producer);
                assert_eq!(batch.sequence, next.map_or(0, |last| last.sequence + 1));
                let checkpoint = ProducerCheckpoint {
                    sequence: batch.sequence,
                    digest: batch.digest,
                    rows: batch.rows,
                    snapshot_id,
                };
                log.producers.insert(batch.producer, checkpoint);
            }
            log.commits.push(rows);
            Ok(snapshot_id)
        })
    }

    fn commits_empty(&self) -> bool {
        self.location.ends_with("ledger")
    }
}

fn server(logs: &Logs) -> Server {
    let namespace = vec!["demo"].try_into().unwrap();
    let catalog = MemoryCatalogProvider::new("custom".into(), namespace, None);
    Server::new()
        .with_source(Arc::new(logs.clone()))
        .with_catalog(Arc::new(catalog))
}

/// A free address on this host. Its port is below those that hosts give to outgoing connections
/// (from 32768 on Linux, 49152 on macOS), one of which could take it before the server listens.
fn free_address() -> SocketAddr {
    static TRIED: AtomicU32 = AtomicU32::new(0);
    loop {
        let port = 20_000 + (std::process::id() + TRIED.fetch_add(1, Ordering::Relaxed)) % 10_000;
        let address = SocketAddr::from(([127, 0, 0, 1], u16::try_from(port).unwrap()));
        if TcpListener::bind(address).is_ok() {
            return address;
        }
    }
}

async fn connect(address: SocketAddr) -> Client {
    let started = Instant::now();
    loop {
        let config = format!("host=127.0.0.1 port={} user=tester", address.port());
        if let Ok((client, connection)) = tokio_postgres::connect(&config, NoTls).await {
            tokio::spawn(connection);
            return client;
        }
        assert!(
            started.elapsed() < Duration::from_secs(120),
            "the server did not start"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The status and body of the answer to `<method> /v1/ingest?<query>`.
async fn ingest(address: SocketAddr, method: &str, query: &str, body: &str) -> (u16, Value) {
    send(address, method, &format!("/v1/ingest?{query}"), body).await
}

async fn send(address: SocketAddr, method: &str, path: &str, body: &str) -> (u16, Value) {
    let mut stream = TcpStream::connect(address).await.unwrap();
    let request = format!(
        "{method} {path} HTTP/1.1\r\nhost: {address}\r\n\
         content-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).await.unwrap();
    let (head, body) = response.split_once("\r\n\r\n").unwrap();
    let status = head.split(' ').nth(1).unwrap().parse().unwrap();
    (
        status,
        serde_json::from_str(body).unwrap_or_else(|_| json!(body)),
    )
}

/// The only value that `sql` returns.
async fn value(client: &Client, sql: &str) -> String {
    let messages = client.simple_query(sql).await.unwrap();
    messages
        .iter()
        .find_map(|message| match message {
            SimpleQueryMessage::Row(row) => row.get(0).map(str::to_string),
            _ => None,
        })
        .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_server_buffers_inserts_into_a_sources_tables() {
    let logs = Logs::default();
    let (spark, pg, http) = (free_address(), free_address(), free_address());
    let running = server(&logs);
    // The server runs until the process ends.
    std::thread::spawn(move || {
        running.run_from([
            "lakeserve".to_string(),
            "coordinator".to_string(),
            format!("--address={spark}"),
            format!("--pg-address={pg}"),
            format!("--http-address={http}"),
        ])
    });
    let client = connect(pg).await;

    // Statements over both protocols share a commit, whether the server hands over their rows
    // at once or collects them in several jobs first.
    for (table, write_bytes) in [
        ("together", ""),
        ("staged", ", 'lakeserve.ingest.write-bytes'='1'"),
    ] {
        client
            .batch_execute(&format!(
                "CREATE TABLE custom.demo.{table} (id BIGINT, name STRING) USING log \
                 LOCATION 'file:///{table}' TBLPROPERTIES \
                 ('lakeserve.ingest.batch-wait-ms'='60000', \
                  'lakeserve.ingest.batch-statements'='4'{write_bytes})"
            ))
            .await
            .unwrap();
        // A connection runs one statement at a time.
        let waiting = (0..3).map(|id| {
            let sql = format!("INSERT INTO custom.demo.{table} VALUES ({id}, 'sql'), ({id}, NULL)");
            tokio::spawn(async move { connect(pg).await.batch_execute(&sql).await })
        });
        let waiting = waiting.collect::<Vec<_>>();
        let query = format!("table=custom.demo.{table}");
        let (status, answer) = ingest(http, "POST", &query, r#"{"id": 3, "name": "http"}"#).await;
        assert_eq!(
            (status, &answer["snapshot_id"]),
            (200, &json!(1)),
            "{answer}"
        );
        for insert in waiting {
            insert.await.unwrap().unwrap();
        }
        assert_eq!(logs.commits(table), [7], "{table}");
    }
    let sql = "SELECT count(*) || '/' || sum(id) || '/' || count(name) FROM custom.demo.together";
    assert_eq!(value(&client, sql).await, "7/9/4");

    // A query's rows, and those of a session that does not buffer, are a commit of their own.
    for sql in [
        "CREATE TABLE custom.demo.t (id BIGINT, name STRING) USING log LOCATION 'file:///t'",
        "INSERT INTO custom.demo.t SELECT id, name FROM custom.demo.together",
        "INSERT INTO custom.demo.t SELECT id, name FROM custom.demo.together WHERE id > 9",
        "SET lakeserve.async_insert = false",
        "INSERT INTO custom.demo.t VALUES (1, 'alone')",
        "SET lakeserve.async_insert = true",
    ] {
        client.batch_execute(sql).await.unwrap();
    }
    assert_eq!(logs.commits("t"), [7, 1]);

    // A table can commit a write without rows too.
    for sql in [
        "CREATE TABLE custom.demo.ledger (id BIGINT, name STRING) USING log \
         LOCATION 'file:///ledger'",
        "INSERT INTO custom.demo.ledger SELECT id, name FROM custom.demo.together WHERE id > 9",
        "INSERT INTO custom.demo.ledger SELECT id, name FROM custom.demo.together",
    ] {
        client.batch_execute(sql).await.unwrap();
    }
    assert_eq!(logs.commits("ledger"), [0, 7]);

    // A producer's retry gets the first answer, and a gap in its sequence is refused.
    let (producer, table) = (Uuid::new_v4(), "table=custom.demo.t");
    let id = logs.with("file:///t", |log| log.id);
    let batch =
        |sequence: u64| format!("{table}&producer={producer}&table_uuid={id}&sequence={sequence}");
    let body = r#"{"id": 5, "name": "once"}"#;
    let first = ingest(http, "POST", &batch(0), body).await;
    assert_eq!((first.0, &first.1["snapshot_id"]), (200, &json!(3)));
    assert_eq!(ingest(http, "POST", &batch(0), body).await, first);
    assert_eq!(ingest(http, "POST", &batch(2), body).await.0, 409);
    let status = format!("{table}&producer={producer}");
    let (_, last) = ingest(http, "GET", &status, "").await;
    assert_eq!(last["checkpoint"]["snapshot_id"], json!(3), "{last}");
    assert_eq!(logs.commits("t"), [7, 1, 1]);

    // The source can ask for a retry, which then succeeds.
    logs.with("file:///t", |log| log.refuse = true);
    assert_eq!(ingest(http, "POST", &batch(1), body).await.0, 503);
    assert_eq!(ingest(http, "POST", &batch(1), body).await.0, 200);
    assert_eq!(logs.commits("t"), [7, 1, 1, 1]);

    // The source has rows of its own for OpenTelemetry's spans.
    let spans = r#"{"resourceSpans": [{"scopeSpans": [{"spans": [{"name": "chat", "spanId":
        "0102030405060708", "traceId": "0102030405060708090a0b0c0d0e0f10"}]}]}]}"#;
    let path = format!("/v1/traces?{table}");
    assert_eq!(send(http, "POST", &path, spans).await, (200, json!({})));
    let sql = "SELECT count(*) FROM custom.demo.t WHERE name = 'chat' AND id IS NULL";
    assert_eq!(value(&client, sql).await, "1");

    // Only appends are supported.
    let overwrite = "INSERT OVERWRITE custom.demo.t VALUES (1, 'x')";
    let error = client.batch_execute(overwrite).await.unwrap_err();
    let message = error.as_db_error().map(|e| e.message().to_string());
    assert!(
        message
            .as_ref()
            .is_some_and(|m| m.contains("only takes appends")),
        "{message:?}"
    );
}
