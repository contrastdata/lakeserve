//! What a stop or a crash leaves is published once after the next start.

use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};

use lakeserve_ingest::{Pressure, PublishGate, TableId};
use tokio::sync::Notify;

use super::super::sink::Pause;
use super::*;

const CREATE: &str = "CREATE TABLE spans (id BIGINT NOT NULL, name STRING) USING iceberg";

fn line(id: i64) -> String {
    format!("{{\"id\": {id}, \"name\": \"n{id}\"}}\n")
}

/// The table's rows as their count and the sum of their ids, and the sequence it records.
async fn table(engine: &Engine) -> (String, String) {
    let rows = engine
        .sql("SELECT count(*), coalesce(sum(id), 0), count(DISTINCT id) FROM spans")
        .await;
    let sequence = engine
        .sql("SHOW TBLPROPERTIES spans ('lakeserve.ingest.sequence')")
        .await;
    (rows[0].clone(), sequence[0].clone())
}

/// A pause that tells when an append reaches it, and never lets the append go on.
fn hold() -> (Pause, Arc<Notify>) {
    let reached = Arc::new(Notify::new());
    let notify = Arc::clone(&reached);
    let pause: Pause = Arc::new(move || {
        let notify = Arc::clone(&notify);
        Box::pin(async move {
            notify.notify_one();
            std::future::pending::<()>().await;
        })
    });
    (pause, reached)
}

/// A configuration that publishes only when a test's rows or its shutdown say so.
fn patient(engine: &Engine) -> IngestConfig {
    let mut config = engine.config();
    config.publish_age = Duration::from_secs(3600);
    config
}

struct Closed(AtomicBool);

impl PublishGate for Closed {
    fn pressure(&self, _table: &TableId) -> Pressure {
        match self.0.load(Ordering::Acquire) {
            true => Pressure::Stop,
            false => Pressure::None,
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_publishes_what_is_buffered_and_a_start_adds_nothing() {
    let engine = Engine::new();
    engine.sql(CREATE).await;
    let ingest = engine
        .ingest_with(patient(&engine), &IngestHooks::default())
        .await;
    for id in 1..=5 {
        assert_eq!(ingest.json("spans", &line(id)).await.sequence, id as u64);
    }
    assert_eq!(table(&engine).await.0, "0|0|0");
    ingest.shutdown().await;
    drop(ingest);
    assert_eq!(
        table(&engine).await,
        (
            "5|15|5".to_string(),
            "lakeserve.ingest.sequence|5".to_string()
        )
    );
    let ingest = engine.ingest().await;
    assert_eq!(ingest.json_published("spans", &line(6)).await.sequence, 6);
    assert_eq!(
        table(&engine).await,
        (
            "6|21|6".to_string(),
            "lakeserve.ingest.sequence|6".to_string()
        )
    );
    ingest.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_that_cannot_publish_leaves_the_rows_for_the_next_start() {
    let engine = Engine::new();
    engine.sql(CREATE).await;
    let gate = Arc::new(Closed(AtomicBool::new(true)));
    let hooks = IngestHooks {
        gate: Arc::clone(&gate) as _,
        ..Default::default()
    };
    let ingest = engine.ingest_with(engine.config(), &hooks).await;
    for id in 1..=3 {
        ingest.json("spans", &line(id)).await;
    }
    ingest.shutdown().await;
    drop((ingest, hooks));
    assert_eq!(table(&engine).await.0, "0|0|0");
    let ingest = engine.ingest().await;
    ingest.drained().await;
    assert_eq!(
        table(&engine).await,
        (
            "3|6|3".to_string(),
            "lakeserve.ingest.sequence|3".to_string()
        )
    );
    assert_eq!(ingest.metrics().frames_replayed, 3);
    ingest.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_crash_after_the_acknowledgement_loses_and_repeats_nothing() {
    let engine = Engine::new();
    engine.sql(CREATE).await;
    let ingest = engine
        .ingest_with(patient(&engine), &IngestHooks::default())
        .await;
    for id in 1..=4 {
        ingest.json("spans", &line(id)).await;
    }
    ingest.crash().await;
    drop(ingest);
    assert_eq!(table(&engine).await.0, "0|0|0");
    let ingest = engine.ingest().await;
    ingest.drained().await;
    assert_eq!(
        table(&engine).await,
        (
            "4|10|4".to_string(),
            "lakeserve.ingest.sequence|4".to_string()
        )
    );
    // The sequences go on from the journal's.
    assert_eq!(ingest.json_published("spans", &line(5)).await.sequence, 5);
    assert_eq!(table(&engine).await.0, "5|15|5");
    ingest.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_crash_while_the_rows_are_written_publishes_them_once_after_it() {
    let engine = Engine::new();
    engine.sql(CREATE).await;
    let ingest = engine.ingest().await;
    ingest.json_published("spans", &line(1)).await;
    let (pause, reached) = hold();
    *ingest.sink().pauses.before_write.lock().unwrap() = Some(pause);
    ingest.json("spans", &line(2)).await;
    ingest.json("spans", &line(3)).await;
    reached.notified().await;
    ingest.crash().await;
    drop(ingest);
    assert_eq!(
        table(&engine).await,
        (
            "1|1|1".to_string(),
            "lakeserve.ingest.sequence|1".to_string()
        )
    );
    let ingest = engine.ingest().await;
    ingest.drained().await;
    assert_eq!(
        table(&engine).await,
        (
            "3|6|3".to_string(),
            "lakeserve.ingest.sequence|3".to_string()
        )
    );
    ingest.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_crash_between_the_commit_and_the_journal_trim_repeats_nothing() {
    let engine = Engine::new();
    engine.sql(CREATE).await;
    let ingest = engine.ingest().await;
    ingest.json_published("spans", &line(1)).await;
    let (pause, reached) = hold();
    *ingest.sink().pauses.after_commit.lock().unwrap() = Some(pause);
    ingest.json("spans", &line(2)).await;
    reached.notified().await;
    // The table has the rows and their sequence, and the journal still has the frame: the
    // publisher was never told. More rows are acknowledged behind it.
    assert_eq!(
        table(&engine).await,
        (
            "2|3|2".to_string(),
            "lakeserve.ingest.sequence|2".to_string()
        )
    );
    let status = ingest.status();
    assert_eq!(
        (status[0].published_sequence, status[0].buffered_rows),
        (1, 1)
    );
    ingest.json("spans", &line(3)).await;
    ingest.json("spans", &line(4)).await;
    ingest.crash().await;
    drop(ingest);
    let ingest = engine.ingest().await;
    ingest.drained().await;
    assert_eq!(
        table(&engine).await,
        (
            "4|10|4".to_string(),
            "lakeserve.ingest.sequence|4".to_string()
        )
    );
    // Only the two frames above the committed sequence were read back.
    assert_eq!(ingest.metrics().frames_replayed, 2);
    assert_eq!(ingest.json_published("spans", &line(5)).await.sequence, 5);
    assert_eq!(table(&engine).await.0, "5|15|5");
    ingest.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn crashes_at_every_point_of_a_stream_of_appends_keep_each_row_once() {
    let engine = Engine::new();
    engine.sql(CREATE).await;
    let acknowledged = Mutex::new(Vec::new());
    let mut next = 1;
    for round in 0..6 {
        let ingest = engine.ingest().await;
        let (pause, reached) = hold();
        match round % 3 {
            0 => {}
            1 => *ingest.sink().pauses.before_write.lock().unwrap() = Some(pause),
            _ => *ingest.sink().pauses.after_commit.lock().unwrap() = Some(pause),
        }
        for _ in 0..5 {
            ingest.json("spans", &line(next)).await;
            acknowledged.lock().unwrap().push(next);
            next += 1;
        }
        match round % 3 {
            // Somewhere between the acknowledgements and the publications.
            0 => tokio::time::sleep(Duration::from_millis(60 * round)).await,
            _ => reached.notified().await,
        }
        ingest.crash().await;
    }
    let ingest = engine.ingest().await;
    ingest.drained().await;
    let acknowledged = acknowledged.into_inner().unwrap();
    let (rows, sequence) = table(&engine).await;
    let count = acknowledged.len();
    let sum: i64 = acknowledged.iter().sum();
    assert_eq!(rows, format!("{count}|{sum}|{count}"));
    assert_eq!(sequence, format!("lakeserve.ingest.sequence|{count}"));
    ingest.shutdown().await;
}
