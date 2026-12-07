#![expect(clippy::unwrap_used)]

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow::array::{AsArray, Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Int64Type, Schema, SchemaRef};
use async_trait::async_trait;

use crate::{
    BusyReason, Ingest, IngestConfig, IngestError, IngestSink, OpenGate, Pressure, PublishGate,
    Result, TableId,
};

#[derive(Default)]
struct SinkState {
    tables: HashMap<TableId, TableData>,
    fail_after_commit: bool,
}

struct TableData {
    schema: SchemaRef,
    committed: Option<u64>,
    rows: Vec<i64>,
}

#[derive(Default)]
struct MemorySink {
    state: Mutex<SinkState>,
}

impl MemorySink {
    fn add_table(&self, id: &TableId, schema: SchemaRef) {
        self.state.lock().unwrap().tables.insert(
            id.clone(),
            TableData {
                schema,
                committed: None,
                rows: vec![],
            },
        );
    }

    fn set_schema(&self, id: &TableId, schema: SchemaRef) {
        self.state
            .lock()
            .unwrap()
            .tables
            .get_mut(id)
            .unwrap()
            .schema = schema;
    }

    fn set_committed(&self, id: &TableId, seq: Option<u64>) {
        self.state
            .lock()
            .unwrap()
            .tables
            .get_mut(id)
            .unwrap()
            .committed = seq;
    }

    fn fail_next_after_commit(&self) {
        self.state.lock().unwrap().fail_after_commit = true;
    }

    fn rows(&self, id: &TableId) -> Vec<i64> {
        self.state.lock().unwrap().tables[id].rows.clone()
    }
}

#[async_trait]
impl IngestSink for MemorySink {
    async fn schema(&self, table: &TableId) -> Result<SchemaRef> {
        self.state
            .lock()
            .unwrap()
            .tables
            .get(table)
            .map(|t| Arc::clone(&t.schema))
            .ok_or_else(|| IngestError::TableNotFound(table.clone()))
    }

    async fn committed_sequence(&self, table: &TableId) -> Result<Option<u64>> {
        self.state
            .lock()
            .unwrap()
            .tables
            .get(table)
            .map(|t| t.committed)
            .ok_or_else(|| IngestError::TableNotFound(table.clone()))
    }

    async fn append(
        &self,
        table: &TableId,
        batches: Vec<RecordBatch>,
        after: Option<u64>,
        through: u64,
    ) -> Result<()> {
        let mut state = self.state.lock().unwrap();
        let fail_after = std::mem::take(&mut state.fail_after_commit);
        let data = state
            .tables
            .get_mut(table)
            .ok_or_else(|| IngestError::TableNotFound(table.clone()))?;
        if data.committed != after {
            return Err(IngestError::SequenceConflict {
                table: table.clone(),
                expected: after,
                committed: data.committed,
            });
        }
        for batch in batches {
            let col = batch.column(0).as_primitive::<Int64Type>();
            data.rows.extend(col.values().iter().copied());
        }
        data.committed = Some(through);
        if fail_after {
            return Err(IngestError::sink(std::io::Error::other(
                "commit succeeded then network dropped",
            )));
        }
        Ok(())
    }
}

#[derive(Default)]
struct TestGate {
    pressure: Mutex<Pressure>,
}

impl TestGate {
    fn set(&self, p: Pressure) {
        *self.pressure.lock().unwrap() = p;
    }
}

impl PublishGate for TestGate {
    fn pressure(&self, _table: &TableId) -> Pressure {
        *self.pressure.lock().unwrap()
    }
}

fn base_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, true),
    ]))
}

fn batch_of(ids: &[i64]) -> RecordBatch {
    let names: Vec<Option<String>> = ids.iter().map(|i| Some(format!("n{i}"))).collect();
    RecordBatch::try_new(
        base_schema(),
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(StringArray::from(names)),
        ],
    )
    .unwrap()
}

fn fast_config(dir: &std::path::Path) -> IngestConfig {
    let mut cfg = IngestConfig::new(dir);
    cfg.publish_age = Duration::from_millis(50);
    cfg.throttled_publish_age = Duration::from_millis(150);
    cfg.min_commit_interval = Duration::from_millis(10);
    cfg.retry_backoff_min = Duration::from_millis(20);
    cfg.retry_backoff_max = Duration::from_millis(100);
    cfg.gate_poll_interval = Duration::from_millis(20);
    cfg.schema_max_age = Duration::from_millis(20);
    cfg.shutdown_timeout = Duration::from_secs(2);
    cfg
}

#[tokio::test]
async fn group_commit_crash_recovery_and_exactly_once_on_unknown_commit() {
    let dir = tempfile::tempdir().unwrap();
    let table = TableId::new(["local", "default", "events"]).unwrap();
    let sink = Arc::new(MemorySink::default());
    sink.add_table(&table, base_schema());
    let gate = Arc::new(TestGate::default());
    // Pause publishing during initial appends so crash leaves unpublished journal frames.
    gate.set(Pressure::Stop);

    let ingest = Ingest::start(fast_config(dir.path()), sink.clone(), gate.clone())
        .await
        .unwrap();
    let (r1, r2) = tokio::join!(
        ingest.append(&table, vec![batch_of(&[1, 2])]),
        ingest.append(&table, vec![batch_of(&[3, 4])]),
    );
    let (r1, r2) = (r1.unwrap(), r2.unwrap());
    assert_eq!(r1.rows + r2.rows, 4);
    assert!(sink.rows(&table).is_empty());

    // Simulate process crash and restart over the same journal directory.
    ingest.crash().await;
    gate.set(Pressure::None);
    // Inject an after-commit error on the first recovery publish: publisher must confirm the
    // committed sequence and never duplicate rows.
    sink.fail_next_after_commit();

    let restarted = Ingest::start(fast_config(dir.path()), sink.clone(), gate.clone())
        .await
        .unwrap();
    let last_seq = r1.sequence.max(r2.sequence);
    tokio::time::timeout(
        Duration::from_secs(5),
        restarted.wait_published(&table, last_seq),
    )
    .await
    .unwrap()
    .unwrap();
    let mut rows = sink.rows(&table);
    rows.sort_unstable();
    assert_eq!(rows, vec![1, 2, 3, 4]);
    assert!(restarted.metrics().publish_recovered >= 1);

    restarted.shutdown().await;
}

#[tokio::test]
async fn empty_batch_still_validates_schema_and_stalled_table_refuses_appends() {
    let dir = tempfile::tempdir().unwrap();
    let table = TableId::new(["local", "default", "strict"]).unwrap();
    let sink = Arc::new(MemorySink::default());
    sink.add_table(&table, base_schema());

    let ingest = Ingest::start(fast_config(dir.path()), sink.clone(), Arc::new(OpenGate))
        .await
        .unwrap();

    // Empty batch with an unknown column must be rejected rather than returning Ok(rows: 0).
    let bad_schema = Arc::new(Schema::new(vec![Field::new(
        "bogus",
        DataType::Int64,
        true,
    )]));
    let empty_bad = RecordBatch::new_empty(bad_schema);
    assert!(matches!(
        ingest.append(&table, vec![empty_bad]).await,
        Err(IngestError::Schema { .. })
    ));

    // Empty batch matching schema succeeds without advancing sequence.
    let empty_ok = RecordBatch::new_empty(base_schema());
    let receipt = ingest.append(&table, vec![empty_ok]).await.unwrap();
    assert_eq!(receipt.rows, 0);
    assert_eq!(receipt.sequence, 0);

    // Cause a stall via incompatible schema change (table narrows/changes `id` to Utf8 while a
    // buffered frame has Int64, or another writer advances committed sequence).
    let r = ingest.append(&table, vec![batch_of(&[10])]).await.unwrap();
    ingest.wait_published(&table, r.sequence).await.unwrap();

    // Advance committed sequence externally and fail an append so publisher stalls on conflict.
    sink.set_committed(&table, Some(99));
    let _ = ingest.append(&table, vec![batch_of(&[11])]).await.unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while tokio::time::Instant::now() < deadline {
        if ingest.table_status(&table).is_some_and(|s| s.stalled) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(ingest.table_status(&table).unwrap().stalled);

    // Once stalled, new appends MUST be rejected with Unavailable instead of accumulating forever.
    assert!(matches!(
        ingest.append(&table, vec![batch_of(&[12])]).await,
        Err(IngestError::Unavailable { .. })
    ));

    ingest.shutdown().await;
}

#[tokio::test]
async fn schema_evolution_drops_removed_column_and_backpressure_refuses_when_journal_full() {
    let dir = tempfile::tempdir().unwrap();
    let table = TableId::new(["local", "default", "evolve"]).unwrap();
    let sink = Arc::new(MemorySink::default());
    sink.add_table(&table, base_schema());
    let gate = Arc::new(TestGate::default());
    gate.set(Pressure::Stop);

    let mut cfg = fast_config(dir.path());
    cfg.max_append_bytes = 2048;
    cfg.max_journal_bytes = 4096;
    cfg.max_buffered_bytes = 4096;

    let ingest = Ingest::start(cfg, sink.clone(), gate.clone())
        .await
        .unwrap();
    let r1 = ingest
        .append(&table, vec![batch_of(&[1, 2])])
        .await
        .unwrap();

    // Fill journal until Busy::JournalFull triggers.
    let mut saw_busy = false;
    for i in 0..40 {
        match ingest.append(&table, vec![batch_of(&[i; 20])]).await {
            Ok(_) => {}
            Err(IngestError::Busy {
                reason: BusyReason::JournalFull,
                ..
            }) => {
                saw_busy = true;
                break;
            }
            Err(other) => unreachable!("unexpected error: {other}"),
        }
    }
    assert!(saw_busy, "expected JournalFull backpressure");

    // Drop the `name` column on the table while rows are buffered, then release pressure:
    // publisher drops the removed column and commits cleanly.
    let evolved = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    sink.set_schema(&table, evolved);
    gate.set(Pressure::None);
    tokio::time::timeout(
        Duration::from_secs(5),
        ingest.wait_published(&table, r1.sequence),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(ingest.metrics().columns_dropped >= 1);

    // Shutdown flushes without sleeping for long min_commit_interval.
    let final_status = ingest.shutdown().await;
    assert_eq!(final_status[0].buffered_rows, 0);
}
