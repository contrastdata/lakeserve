//! What else happens to a table that ingest publishes to: SQL statements, another writer of its
//! sequence, a rollback, and `DROP TABLE`.

use std::sync::atomic::{AtomicBool, Ordering};

use datafusion::arrow::array::{Int64Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use lakeserve_ingest::{IngestError, IngestSink, Pressure, PublishGate, TableId, TableStatus};

use super::super::message;
use super::*;

const CREATE: &str = "CREATE TABLE spans (id BIGINT NOT NULL, name STRING) USING iceberg";

fn line(id: i64) -> String {
    format!("{{\"id\": {id}, \"name\": \"n{id}\"}}\n")
}

fn batch(ids: std::ops::Range<i64>) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, true),
    ]));
    let names: Vec<String> = ids.clone().map(|id| format!("n{id}")).collect();
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(ids.collect::<Vec<_>>())),
            Arc::new(StringArray::from(names)),
        ],
    )
    .unwrap()
}

/// The sequence that the table records, as `SHOW TBLPROPERTIES` answers it.
async fn sequence(engine: &Engine, table: &str) -> Vec<String> {
    engine
        .sql(&format!(
            "SHOW TBLPROPERTIES {table} ('lakeserve.ingest.sequence')"
        ))
        .await
}

fn recorded(sequence: u64) -> [String; 1] {
    [format!("lakeserve.ingest.sequence|{sequence}")]
}

async fn ids(engine: &Engine, table: &str) -> String {
    engine
        .sql(&format!("SELECT id FROM {table} ORDER BY id"))
        .await
        .join(",")
}

/// Waits until `done` says so of the tables' states.
async fn until(ingest: &IngestService, done: impl Fn(&[TableStatus]) -> bool) {
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        let status = ingest.status();
        if done(&status) {
            return;
        }
        assert!(tokio::time::Instant::now() < deadline, "{status:?}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

struct Closed(AtomicBool);

impl PublishGate for Closed {
    fn pressure(&self, _table: &TableId) -> Pressure {
        match self.0.load(Ordering::Acquire) {
            true => Pressure::Hard,
            false => Pressure::None,
        }
    }
}

/// Ingest whose publication waits until the returned gate is opened.
async fn held(engine: &Engine) -> (Arc<IngestService>, Arc<Closed>) {
    let gate = Arc::new(Closed(AtomicBool::new(true)));
    let hooks = IngestHooks {
        gate: Arc::clone(&gate) as _,
        ..Default::default()
    };
    (engine.ingest_with(engine.config(), &hooks).await, gate)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sql_statements_between_publications_keep_the_sequence_and_the_rows() {
    let engine = Engine::new();
    engine.sql(CREATE).await;
    assert!(
        sequence(&engine, "spans")
            .await
            .iter()
            .all(|row| !row.ends_with("|0"))
    );
    let ingest = engine.ingest().await;
    let lines: String = (1..=3).map(line).collect();
    assert_eq!(ingest.json_published("spans", &lines).await.sequence, 1);
    assert_eq!(sequence(&engine, "spans").await, recorded(1));
    for statement in [
        "INSERT INTO spans VALUES (100, 'sql')",
        "UPDATE spans SET name = 'updated' WHERE id = 1",
        "DELETE FROM spans WHERE id = 2",
        "MERGE INTO spans t USING (SELECT 3 AS id, 'merged' AS name UNION ALL SELECT 200, 'new') s \
         ON t.id = s.id WHEN MATCHED THEN UPDATE SET name = s.name \
         WHEN NOT MATCHED THEN INSERT (id, name) VALUES (s.id, s.name)",
        "ALTER TABLE spans SET TBLPROPERTIES ('owner' = 'someone')",
    ] {
        engine.sql(statement).await;
        assert_eq!(sequence(&engine, "spans").await, recorded(1), "{statement}");
    }
    assert_eq!(ingest.json_published("spans", &line(4)).await.sequence, 2);
    assert_eq!(sequence(&engine, "spans").await, recorded(2));
    assert_eq!(
        engine.sql("SELECT id, name FROM spans ORDER BY id").await,
        ["1|updated", "3|merged", "4|n4", "100|sql", "200|new"]
    );
    ingest.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inserts_that_race_publications_lose_and_repeat_nothing() {
    let engine = Engine::new();
    engine.sql(CREATE).await;
    let ingest = engine.ingest().await;
    let appends = async {
        for id in 1..=40 {
            ingest.json("spans", &line(id)).await;
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    };
    let inserts = async {
        let mut done = 0;
        for id in 1001..=1012 {
            // An INSERT that loses its race too often fails, and says so.
            if engine
                .try_sql(&format!("INSERT INTO spans VALUES ({id}, 'sql')"))
                .await
                .is_ok()
            {
                done += id;
            }
        }
        done
    };
    let ((), inserted) = tokio::join!(appends, inserts);
    ingest.drained().await;
    let ingested: i64 = (1..=40).sum();
    assert_eq!(
        engine
            .sql("SELECT sum(id), count(*) - count(DISTINCT id) FROM spans")
            .await,
        [format!("{}|0", ingested + inserted)]
    );
    assert!(inserted > 0);
    assert_eq!(sequence(&engine, "spans").await, recorded(40));
    assert_eq!(ingest.status()[0].last_error, None);
    ingest.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_commit_onto_a_sequence_that_moved_is_refused_and_adds_nothing() {
    let engine = Engine::new();
    engine.sql(CREATE).await;
    // A stop waits this long for a table that cannot publish.
    let mut config = engine.config();
    config.shutdown_timeout = Duration::from_secs(1);
    let ingest = engine.ingest_with(config, &IngestHooks::default()).await;
    let (table, _) = ingest
        .append("spans", Rows::Batches(vec![batch(1..3)]))
        .await
        .unwrap();
    assert!(ingest.wait_published(&table, 1, WAIT).await.unwrap());
    let snapshots = engine.sql("SELECT count(*) FROM spans.snapshots").await;
    // A commit that takes the table to be elsewhere than it is: before its first publication,
    // behind it, and ahead of it.
    let sink = ingest.sink();
    for after in [None, Some(0), Some(2)] {
        let error = sink
            .append(&table, vec![batch(10..12)], after, 3)
            .await
            .unwrap_err();
        assert!(
            matches!(
                &error,
                IngestError::SequenceConflict { expected, committed, .. }
                    if *expected == after && *committed == Some(1)
            ),
            "{after:?}: {error:?}"
        );
    }
    assert_eq!(ids(&engine, "spans").await, "1,2");
    assert_eq!(sequence(&engine, "spans").await, recorded(1));
    assert_eq!(
        engine.sql("SELECT count(*) FROM spans.snapshots").await,
        snapshots
    );
    // A second writer commits from where the table is. The journal's next publication finds
    // the table ahead of it, adds nothing, and stops.
    sink.append(&table, vec![batch(10..12)], Some(1), 9)
        .await
        .unwrap();
    assert_eq!(sequence(&engine, "spans").await, recorded(9));
    ingest.json("spans", &line(3)).await;
    until(&ingest, |status| status[0].stalled).await;
    let status = ingest.table_status(&table).unwrap();
    assert_eq!((status.published_sequence, status.buffered_rows), (1, 1));
    assert_eq!(ids(&engine, "spans").await, "1,2,10,11");
    // While it is stopped the endpoint refuses rows for the table rather than journal them.
    let error = ingest
        .append("spans", Rows::Ndjson(line(4).as_bytes()))
        .await
        .unwrap_err();
    assert!(
        matches!(error, IngestError::Unavailable { .. }),
        "{error:?}"
    );
    assert!(message(&error).contains("local.default.spans"), "{error}");
    ingest.shutdown().await;
    drop(ingest);
    // A start takes the table's sequence for what is published: the journal's rows at or below
    // it are not published, and the sequences go on above it.
    let ingest = engine.ingest().await;
    ingest.drained().await;
    assert_eq!(ingest.json_published("spans", &line(5)).await.sequence, 10);
    assert_eq!(ids(&engine, "spans").await, "1,2,5,10,11");
    ingest.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rollback_takes_published_rows_away_and_ingest_goes_on() {
    let engine = Engine::new();
    engine.sql(CREATE).await;
    let ingest = engine.ingest().await;
    ingest.json_published("spans", &line(1)).await;
    let first = engine.sql("SELECT snapshot_id FROM spans.snapshots").await;
    ingest.json_published("spans", &line(2)).await;
    engine
        .sql(&format!(
            "CALL system.rollback_to_snapshot(table => 'spans', snapshot_id => {})",
            first[0]
        ))
        .await;
    // The rollback moves the table's snapshot and leaves its properties: the rows of the
    // second publication are gone, as the rollback asked, and are not published again.
    assert_eq!(ids(&engine, "spans").await, "1");
    assert_eq!(sequence(&engine, "spans").await, recorded(2));
    assert_eq!(ingest.json_published("spans", &line(3)).await.sequence, 3);
    assert_eq!(ids(&engine, "spans").await, "1,3");
    assert_eq!(ingest.status()[0].last_error, None);
    ingest.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_column_added_to_the_table_is_ingested_from_then_on() {
    let engine = Engine::new();
    engine.sql(CREATE).await;
    let (ingest, gate) = held(&engine).await;
    ingest.json("spans", &line(1)).await;
    engine.sql("ALTER TABLE spans ADD COLUMN extra INT").await;
    let with_extra = r#"{"id": 2, "name": "n2", "extra": 7}"#;
    // The table's schema is read again when rows do not fit the one that ingest holds.
    let deadline = tokio::time::Instant::now() + WAIT;
    while let Err(error) = ingest
        .append("spans", Rows::Ndjson(with_extra.as_bytes()))
        .await
    {
        assert!(matches!(error, IngestError::InvalidInput(_)), "{error:?}");
        assert!(tokio::time::Instant::now() < deadline, "{error}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    gate.0.store(false, Ordering::Release);
    ingest.drained().await;
    assert_eq!(
        engine.sql("SELECT id, extra FROM spans ORDER BY id").await,
        ["1|NULL", "2|7"]
    );
    ingest.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dropped_table_loses_its_journal_and_ingest_goes_on() {
    let engine = Engine::new();
    engine.sql(CREATE).await;
    engine
        .sql("CREATE TABLE other (id BIGINT NOT NULL, name STRING) USING iceberg")
        .await;
    let (ingest, gate) = held(&engine).await;
    let (dropped, _) = ingest
        .append("spans", Rows::Ndjson(line(1).as_bytes()))
        .await
        .unwrap();
    ingest.json("spans", &line(2)).await;
    ingest.json("other", &line(7)).await;
    engine.sql("DROP TABLE spans").await;
    gate.0.store(false, Ordering::Release);
    // The journal goes, with the two rows it held; the other table's rows are published.
    until(&ingest, |status| {
        status.len() == 1 && status[0].published_sequence == 1
    })
    .await;
    assert_eq!(ingest.table_status(&dropped), None);
    assert_eq!(ids(&engine, "other").await, "7");
    let journals: Vec<_> = std::fs::read_dir(engine.journals())
        .unwrap()
        .map(|entry| entry.unwrap())
        .filter(|entry| entry.path().is_dir())
        .map(|entry| entry.file_name())
        .collect();
    assert_eq!(journals.len(), 1, "{journals:?}");
    let error = ingest
        .append("spans", Rows::Ndjson(line(3).as_bytes()))
        .await
        .unwrap_err();
    assert!(matches!(error, IngestError::TableNotFound(_)), "{error:?}");
    assert_eq!(message(&error), "table spans does not exist");
    // A table created under the name is a new table: its journal starts at the beginning, and
    // it holds none of the rows that were sent to the one before it.
    engine.sql(CREATE).await;
    assert_eq!(ingest.json_published("spans", &line(4)).await.sequence, 1);
    assert_eq!(ids(&engine, "spans").await, "4");
    assert_eq!(sequence(&engine, "spans").await, recorded(1));
    ingest.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_table_replaced_under_its_name_gets_none_of_the_rows_of_the_one_before() {
    let engine = Engine::new();
    engine.sql(CREATE).await;
    let (ingest, gate) = held(&engine).await;
    let (old, _) = ingest
        .append("spans", Rows::Ndjson(line(1).as_bytes()))
        .await
        .unwrap();
    engine.sql("DROP TABLE spans").await;
    engine.sql(CREATE).await;
    // The drop went through this server: the name is the new table's at once.
    let (new, _) = ingest
        .append("spans", Rows::Ndjson(line(2).as_bytes()))
        .await
        .unwrap();
    assert_ne!(new, old);
    gate.0.store(false, Ordering::Release);
    until(&ingest, |status| {
        status.len() == 1 && status[0].table == new && status[0].buffered_rows == 0
    })
    .await;
    assert_eq!(ids(&engine, "spans").await, "2");
    assert_eq!(sequence(&engine, "spans").await, recorded(1));
    ingest.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_journal_whose_table_is_gone_at_the_start_does_not_stop_the_start() {
    let engine = Engine::new();
    engine.sql(CREATE).await;
    engine
        .sql("CREATE TABLE other (id BIGINT NOT NULL, name STRING) USING iceberg")
        .await;
    let (ingest, _gate) = held(&engine).await;
    ingest.json("spans", &line(1)).await;
    ingest.json("other", &line(7)).await;
    ingest.crash().await;
    drop(ingest);
    engine.sql("DROP TABLE spans").await;
    let ingest = engine.ingest().await;
    until(&ingest, |status| {
        status.len() == 1 && status[0].published_sequence == 1
    })
    .await;
    assert_eq!(ids(&engine, "other").await, "7");
    ingest.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_request_right_after_a_drop_is_not_acknowledged_into_the_dropped_table() {
    let engine = Engine::new();
    engine.sql(CREATE).await;
    let (ingest, gate) = held(&engine).await;
    let (old, _) = ingest
        .append("spans", Rows::Ndjson(line(1).as_bytes()))
        .await
        .unwrap();
    engine.sql("DROP TABLE spans").await;
    // Ingest looked the name up a moment ago, and still does not take rows for it.
    let error = ingest
        .append("spans", Rows::Ndjson(line(2).as_bytes()))
        .await
        .unwrap_err();
    assert!(matches!(error, IngestError::TableNotFound(_)), "{error:?}");
    engine.sql(CREATE).await;
    let (new, _) = ingest
        .append("spans", Rows::Ndjson(line(3).as_bytes()))
        .await
        .unwrap();
    assert_ne!(new, old);
    gate.0.store(false, Ordering::Release);
    until(&ingest, |status| {
        status.len() == 1 && status[0].table == new && status[0].buffered_rows == 0
    })
    .await;
    assert_eq!(ids(&engine, "spans").await, "3");
    ingest.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn requests_during_drops_are_never_acknowledged_into_a_table_dropped_before() {
    let engine = Engine::new();
    engine.sql(CREATE).await;
    let ingest = engine.ingest().await;
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    // Requests go on all the time; each records when it was answered.
    let senders: Vec<_> = (0..4i64)
        .map(|client| {
            let ingest = Arc::clone(&ingest);
            let stop = Arc::clone(&stop);
            tokio::spawn(async move {
                let mut answered = vec![];
                let mut id = client * 1_000_000;
                while !stop.load(Ordering::Acquire) {
                    id += 1;
                    let sent = tokio::time::Instant::now();
                    let result = ingest
                        .append("spans", Rows::Ndjson(line(id).as_bytes()))
                        .await;
                    if let Ok((table, _)) = result {
                        answered.push((id, table, sent));
                    }
                }
                answered
            })
        })
        .collect();
    let mut drops = vec![];
    for _ in 0..5 {
        tokio::time::sleep(Duration::from_millis(150)).await;
        engine.sql("DROP TABLE spans").await;
        let dropped = tokio::time::Instant::now();
        engine.sql(CREATE).await;
        drops.push(dropped);
    }
    tokio::time::sleep(Duration::from_millis(150)).await;
    stop.store(true, Ordering::Release);
    let mut answered = vec![];
    for sender in senders {
        answered.extend(sender.await.unwrap());
    }
    let last = answered
        .iter()
        .filter(|(_, _, sent)| *sent > drops[drops.len() - 1])
        .map(|(_, table, _)| table.clone())
        .next()
        .unwrap();
    until(&ingest, |status| {
        status.len() == 1 && status[0].table == last && status[0].buffered_rows == 0
    })
    .await;
    // Every request sent after the last drop returned was acknowledged into the table that is
    // there now, and its row is in it.
    let present: std::collections::HashSet<i64> = ids(&engine, "spans")
        .await
        .split(',')
        .filter(|id| !id.is_empty())
        .map(|id| id.parse().unwrap())
        .collect();
    let after: Vec<_> = answered
        .iter()
        .filter(|(_, _, sent)| *sent > drops[drops.len() - 1])
        .collect();
    assert!(!after.is_empty());
    for (id, table, _) in after {
        assert_eq!(*table, last);
        assert!(
            present.contains(id),
            "row {id} was acknowledged and is not in the table"
        );
    }
    ingest.shutdown().await;
}
