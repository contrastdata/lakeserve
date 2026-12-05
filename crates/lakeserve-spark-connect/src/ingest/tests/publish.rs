//! Rows that are appended become rows of their table, once each.

use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};

use datafusion::arrow::array::{Int64Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::ipc::writer::StreamWriter;
use lakeserve_ingest::{IngestError, Pressure, PublishGate, TableId};

use super::super::message;
use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn json_lines_become_rows_that_queries_see() {
    let engine = Engine::new();
    engine
        .sql("CREATE TABLE spans (id BIGINT NOT NULL, name STRING) USING iceberg")
        .await;
    let ingest = engine.ingest().await;
    let receipt = ingest
        .json_published("spans", "{\"id\": 1, \"name\": \"a\"}\n{\"id\": 2}\n")
        .await;
    assert_eq!((receipt.sequence, receipt.rows), (1, 2));
    assert_eq!(
        engine.sql("SELECT id, name FROM spans ORDER BY id").await,
        ["1|a", "2|NULL"]
    );
    let receipt = ingest
        .json_published("local.default.spans", "{\"id\": 3, \"name\": \"c\"}")
        .await;
    assert_eq!((receipt.sequence, receipt.rows), (2, 1));
    assert_eq!(
        engine.sql("SELECT count(*), sum(id) FROM spans").await,
        ["3|6"]
    );
    assert_eq!(
        engine
            .sql("SHOW TBLPROPERTIES spans ('lakeserve.ingest.sequence')")
            .await,
        ["lakeserve.ingest.sequence|2"]
    );
    let status = ingest.status();
    assert_eq!(status.len(), 1);
    assert_eq!(status[0].published_sequence, 2);
    assert_eq!(status[0].buffered_rows, 0);
    ingest.shutdown().await;
}

/// An Arrow IPC stream of `batch`.
fn ipc(batch: &RecordBatch) -> Vec<u8> {
    let mut writer = StreamWriter::try_new(Vec::new(), &batch.schema()).unwrap();
    writer.write(batch).unwrap();
    writer.into_inner().unwrap()
}

fn spans(ids: std::ops::Range<i64>) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, true),
    ]));
    let names: Vec<String> = ids.clone().map(|id| format!("span {id}")).collect();
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(ids.collect::<Vec<_>>())),
            Arc::new(StringArray::from(names)),
        ],
    )
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_arrow_stream_becomes_rows_that_queries_see() {
    let engine = Engine::new();
    engine
        .sql("CREATE TABLE spans (id BIGINT NOT NULL, name STRING) USING iceberg")
        .await;
    let ingest = engine.ingest().await;
    let body = ipc(&spans(0..1000));
    let (table, receipt) = ingest
        .append("spans", Rows::ArrowStream(&body))
        .await
        .unwrap();
    assert_eq!((receipt.sequence, receipt.rows), (1, 1000));
    assert!(ingest.wait_published(&table, 1, WAIT).await.unwrap());
    assert_eq!(
        engine
            .sql("SELECT count(*), sum(id), min(name), max(name) FROM spans")
            .await,
        ["1000|499500|span 0|span 999"]
    );
    // The columns are matched by name, and one the stream leaves out is null.
    let ids = spans(1000..1010).project(&[0]).unwrap();
    let (_, receipt) = ingest
        .append("spans", Rows::ArrowStream(&ipc(&ids)))
        .await
        .unwrap();
    assert!(
        ingest
            .wait_published(&table, receipt.sequence, WAIT)
            .await
            .unwrap()
    );
    assert_eq!(
        engine.sql("SELECT count(*), count(name) FROM spans").await,
        ["1010|1000"]
    );
    ingest.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn json_values_of_every_type_arrive_as_sql_wrote_them() {
    let engine = Engine::new();
    let columns = "b BOOLEAN, i INT, l BIGINT, f FLOAT, d DOUBLE, dec DECIMAL(18, 4), \
                   dt DATE, ts TIMESTAMP, ntz TIMESTAMP_NTZ, s STRING, bin BINARY, \
                   st STRUCT<a: INT, b: STRING>, arr ARRAY<BIGINT>, m MAP<STRING, INT>";
    for table in ["by_json", "by_sql"] {
        engine
            .sql(&format!("CREATE TABLE {table} ({columns}) USING iceberg"))
            .await;
    }
    engine
        .sql(
            "INSERT INTO by_sql VALUES (true, -7, 9007199254740993, CAST(1.5 AS FLOAT), 2.25, \
             12345.6789, DATE '2026-12-05', TIMESTAMP '2026-12-05 01:02:03.456789Z', \
             TIMESTAMP_NTZ '2026-12-05 01:02:03.456789', 'text \u{e9}', X'00FF10', \
             named_struct('a', 1, 'b', 'x'), array(1, NULL, 3), map('k', 1, 'n', NULL)), \
             (NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)",
        )
        .await;
    let ingest = engine.ingest().await;
    ingest
        .json_published(
            "by_json",
            concat!(
                r#"{"b": true, "i": -7, "l": 9007199254740993, "f": 1.5, "d": 2.25, "#,
                r#""dec": "12345.6789", "dt": "2026-12-05", "#,
                r#""ts": "2026-12-05T01:02:03.456789Z", "ntz": "2026-12-05T01:02:03.456789", "#,
                r#""s": "text \u00e9", "bin": "00ff10", "st": {"a": 1, "b": "x"}, "#,
                r#""arr": [1, null, 3], "m": {"k": 1, "n": null}}"#,
                "\n{}\n"
            ),
        )
        .await;
    let query = |table: &str| {
        format!(
            "SELECT b, i, l, f, d, dec, dt, CAST(ts AS STRING), CAST(ntz AS STRING), s, \
             hex(bin), st.a, st.b, arr[0], arr[1], arr[2], size(arr), m['k'], m['n'], size(m) \
             FROM {table} ORDER BY i NULLS LAST"
        )
    };
    let by_sql = engine.sql(&query("by_sql")).await;
    assert_eq!(engine.sql(&query("by_json")).await, by_sql);
    assert_eq!(by_sql.len(), 2);
    assert!(by_sql[0].starts_with("true|-7|9007199254740993|1.5|2.25|12345.6789|2026-12-05|"));
    ingest.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rows_that_do_not_fit_the_table_are_refused_and_nothing_is_journaled() {
    let engine = Engine::new();
    engine
        .sql("CREATE TABLE spans (id BIGINT NOT NULL, name STRING) USING iceberg")
        .await;
    let ingest = engine.ingest().await;
    for (lines, why) in [
        (r#"{"id": 1, "nam": "a"}"#, "nam"),
        (r#"{"id": "one"}"#, "id"),
        (r#"{"name": "no id"}"#, "id"),
        (r#"{"id": 1"#, "JSON"),
        (r#"[{"id": 1}]"#, "JSON"),
    ] {
        let error = ingest
            .append("spans", Rows::Ndjson(lines.as_bytes()))
            .await
            .unwrap_err();
        assert!(
            matches!(
                error,
                IngestError::Schema { .. } | IngestError::InvalidInput(_)
            ),
            "{lines}: {error:?}"
        );
        assert!(message(&error).contains(why), "{lines}: {error}");
    }
    let wrong_type = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("id", DataType::Utf8, false)])),
        vec![Arc::new(StringArray::from(vec!["one"]))],
    )
    .unwrap();
    let error = ingest
        .append("spans", Rows::ArrowStream(&ipc(&wrong_type)))
        .await
        .unwrap_err();
    assert!(matches!(error, IngestError::Schema { .. }), "{error:?}");
    let text = message(&error);
    assert!(
        text.contains("local.default.spans") && text.contains("id"),
        "{text}"
    );
    let error = ingest
        .append("spans", Rows::ArrowStream(b"not arrow"))
        .await
        .unwrap_err();
    assert!(matches!(error, IngestError::InvalidInput(_)), "{error:?}");
    for (name, found) in [("missing", false), ("nowhere.spans", false), ("a b", true)] {
        let error = ingest.append(name, Rows::Ndjson(b"{}")).await.unwrap_err();
        match found {
            false => assert!(
                matches!(error, IngestError::TableNotFound(_)),
                "{name}: {error:?}"
            ),
            true => assert!(
                matches!(error, IngestError::InvalidInput(_)),
                "{name}: {error:?}"
            ),
        }
    }
    // Nothing of all that was journaled, and a good append is the table's first.
    assert!(ingest.metrics().appends == 0);
    let receipt = ingest.json_published("spans", r#"{"id": 1}"#).await;
    assert_eq!(receipt.sequence, 1);
    assert_eq!(engine.sql("SELECT count(*) FROM spans").await, ["1"]);
    ingest.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn partitioned_and_sorted_tables_are_written_as_an_insert_writes_them() {
    let engine = Engine::new();
    engine
        .sql(
            "CREATE TABLE events (day DATE NOT NULL, id BIGINT, body STRING) USING iceberg \
             PARTITIONED BY (day) TBLPROPERTIES ('write.parquet.bloom-filter-enabled.column.id' = 'true')",
        )
        .await;
    engine.sql("ALTER TABLE events WRITE ORDERED BY id").await;
    let ingest = engine.ingest().await;
    let mut lines = String::new();
    for id in (0..300).rev() {
        let day = 1 + id % 3;
        lines.push_str(&format!(
            "{{\"day\": \"2026-12-0{day}\", \"id\": {id}, \"body\": \"b{id}\"}}\n"
        ));
    }
    ingest.json_published("events", &lines).await;
    assert_eq!(
        engine
            .sql("SELECT day, count(*), sum(id) FROM events GROUP BY day ORDER BY day")
            .await,
        [
            "2026-12-01|100|14850",
            "2026-12-02|100|14950",
            "2026-12-03|100|15050"
        ]
    );
    // One file per partition, each under its partition's directory and in the table's order.
    let files = engine
        .sql("SELECT file_path, record_count, sort_order_id FROM events.files ORDER BY file_path")
        .await;
    assert_eq!(files.len(), 3, "{files:?}");
    for (file, day) in files.iter().zip(["01", "02", "03"]) {
        assert!(file.contains(&format!("day=2026-12-{day}/")), "{file}");
        assert!(file.ends_with("|100|1"), "{file}");
    }
    assert_eq!(
        engine
            .sql("SELECT id FROM events WHERE day = DATE '2026-12-01' LIMIT 3")
            .await,
        ["0", "3", "6"]
    );
    assert_eq!(
        engine.sql("SELECT operation FROM events.snapshots").await,
        ["append"]
    );
    ingest.shutdown().await;
}

/// A gate that holds publication back while it is set.
#[derive(Default)]
struct Held {
    hard: AtomicBool,
    asked: Mutex<Vec<String>>,
}

impl PublishGate for Held {
    fn pressure(&self, table: &TableId) -> Pressure {
        self.asked.lock().unwrap().push(table.to_string());
        match self.hard.load(Ordering::Acquire) {
            true => Pressure::Hard,
            false => Pressure::None,
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_wait_for_publication_ends_when_queries_see_the_rows_or_at_its_bound() {
    let engine = Engine::new();
    engine
        .sql("CREATE TABLE spans (id BIGINT NOT NULL, name STRING) USING iceberg")
        .await;
    let gate = Arc::new(Held::default());
    gate.hard.store(true, Ordering::Release);
    let commits = Arc::new(Mutex::new(Vec::new()));
    let observed = Arc::clone(&commits);
    let hooks = IngestHooks {
        gate: Arc::clone(&gate) as _,
        observer: Some(Arc::new(move |table: &TableId, files, bytes| {
            observed
                .lock()
                .unwrap()
                .push((table.to_string(), files, bytes));
        })),
        ..Default::default()
    };
    let ingest = engine.ingest_with(engine.config(), &hooks).await;
    let (table, receipt) = ingest
        .append("spans", Rows::Ndjson(br#"{"id": 1}"#))
        .await
        .unwrap();
    // Held back: the rows are acknowledged and no query sees them.
    let published = ingest
        .wait_published(&table, receipt.sequence, Duration::from_millis(500))
        .await
        .unwrap();
    assert!(!published);
    assert_eq!(engine.sql("SELECT count(*) FROM spans").await, ["0"]);
    let status = ingest.table_status(&table).unwrap();
    assert!(status.paused && !status.stalled, "{status:?}");
    assert_eq!((status.buffered_rows, status.published_sequence), (1, 0));
    assert!(commits.lock().unwrap().is_empty());
    gate.hard.store(false, Ordering::Release);
    assert!(
        ingest
            .wait_published(&table, receipt.sequence, WAIT)
            .await
            .unwrap()
    );
    // Once the wait ends, a query that starts sees the rows.
    assert_eq!(engine.sql("SELECT count(*) FROM spans").await, ["1"]);
    // The gate and the observer know the table by its name.
    assert!(
        gate.asked
            .lock()
            .unwrap()
            .iter()
            .all(|name| name == "local.default.spans")
    );
    let commits = commits.lock().unwrap().clone();
    assert_eq!(commits.len(), 1);
    let (name, files, bytes) = &commits[0];
    assert_eq!((name.as_str(), *files), ("local.default.spans", 1));
    assert!(*bytes > 0);
    ingest.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn appends_past_the_journal_limit_are_refused_until_publication_catches_up() {
    let engine = Engine::new();
    engine
        .sql("CREATE TABLE spans (id BIGINT NOT NULL, name STRING) USING iceberg")
        .await;
    let gate = Arc::new(Held::default());
    gate.hard.store(true, Ordering::Release);
    let hooks = IngestHooks {
        gate: Arc::clone(&gate) as _,
        ..Default::default()
    };
    let mut config = engine.config();
    config.max_append_bytes = 2048;
    config.max_journal_bytes = 4096;
    let ingest = engine.ingest_with(config, &hooks).await;
    let line = format!("{{\"id\": 1, \"name\": \"{}\"}}", "x".repeat(1000));
    let mut accepted = 0;
    let refusal = loop {
        match ingest.append("spans", Rows::Ndjson(line.as_bytes())).await {
            Ok(_) => accepted += 1,
            Err(error) => break error,
        }
        assert!(accepted < 100);
    };
    assert!(accepted >= 1);
    assert!(
        matches!(refusal, IngestError::Busy { .. }) && refusal.retry_after().is_some(),
        "{refusal:?}"
    );
    assert!(
        message(&refusal).contains("local.default.spans is busy"),
        "{refusal}"
    );
    assert_eq!(ingest.metrics().appends_busy, 1);
    // Publication frees the journal, and the table holds what was acknowledged, no more.
    gate.hard.store(false, Ordering::Release);
    ingest.drained().await;
    ingest.json_published("spans", &line).await;
    assert_eq!(
        engine.sql("SELECT count(*) FROM spans").await,
        [(accepted + 1).to_string()]
    );
    ingest.shutdown().await;
}
