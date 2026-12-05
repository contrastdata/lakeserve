use std::sync::Arc;
use std::time::Duration;

use arrow::array::{Array, ArrayRef, AsArray, Int32Array, Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Int64Type, Schema, SchemaRef};

use super::{Env, settle, status_of};
use crate::testing::{rows, table_id, test_schema};
use crate::{IngestError, Pressure};

fn schema(fields: &[(&str, DataType, bool)]) -> SchemaRef {
    Arc::new(Schema::new(
        fields
            .iter()
            .map(|(name, data_type, nullable)| Field::new(*name, data_type.clone(), *nullable))
            .collect::<Vec<_>>(),
    ))
}

fn batch(schema: &SchemaRef, columns: Vec<ArrayRef>) -> RecordBatch {
    RecordBatch::try_new(Arc::clone(schema), columns).unwrap()
}

fn with_extra(nullable: bool) -> SchemaRef {
    schema(&[
        ("id", DataType::Int64, false),
        ("payload", DataType::Utf8, true),
        ("extra", DataType::Int64, nullable),
    ])
}

fn extra_rows(ids: &[i64], nullable: bool) -> RecordBatch {
    batch(
        &with_extra(nullable),
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(StringArray::from(vec!["x"; ids.len()])),
            Arc::new(Int64Array::from(
                ids.iter().map(|id| id * 10).collect::<Vec<_>>(),
            )),
        ],
    )
}

#[tokio::test(start_paused = true)]
async fn rows_that_do_not_fit_the_table_are_refused_and_not_journaled() {
    let env = Env::new(61);
    let table = env.table("t");
    let ingest = env.start().await;
    ingest.append(&table, vec![rows(0..1, 8)]).await.unwrap();
    let before = status_of(&ingest, &table);

    let wrong_type = schema(&[("id", DataType::Utf8, false)]);
    let unknown = with_extra(true);
    let missing = schema(&[("payload", DataType::Utf8, true)]);
    let cases = [
        (
            batch(&wrong_type, vec![Arc::new(StringArray::from(vec!["1"]))]),
            "column `id` has type Utf8, and the table's column has type Int64",
        ),
        (
            extra_rows(&[1], true),
            "the table has no column `extra`; its columns are id, payload",
        ),
        (
            batch(&missing, vec![Arc::new(StringArray::from(vec!["a"]))]),
            "column `id` is required and missing",
        ),
    ];
    drop(unknown);
    for (rows, reason) in cases {
        let error = ingest.append(&table, vec![rows]).await.unwrap_err();
        match &error {
            IngestError::Schema {
                table: named,
                message,
            } => {
                assert_eq!((named, message.as_str()), (&table, reason));
            }
            other => unreachable!("{other}"),
        }
        assert!(!error.is_retryable());
    }
    // A batch that fits does not carry one that does not.
    let mixed = vec![rows(1..2, 8), extra_rows(&[2], true)];
    assert!(ingest.append(&table, mixed).await.is_err());

    assert_eq!(status_of(&ingest, &table), before);
    assert_eq!(ingest.metrics().appends_rejected, 4);
    ingest.wait_published(&table, 1).await.unwrap();
    assert_eq!(env.sink.ids(&table), [0]);
}

#[tokio::test(start_paused = true)]
async fn columns_reach_the_table_by_name_and_widened() {
    let env = Env::new(62);
    let table = env.table("t");
    let ingest = env.start().await;
    let reordered = schema(&[
        ("payload", DataType::LargeUtf8, true),
        ("id", DataType::Int32, false),
    ]);
    let rows = batch(
        &reordered,
        vec![
            Arc::new(arrow::array::LargeStringArray::from(vec!["a", "b"])),
            Arc::new(Int32Array::from(vec![7, 8])),
        ],
    );
    ingest.append(&table, vec![rows]).await.unwrap();
    let only_id = schema(&[("id", DataType::Int64, false)]);
    ingest
        .append(
            &table,
            vec![batch(&only_id, vec![Arc::new(Int64Array::from(vec![9]))])],
        )
        .await
        .unwrap();
    ingest.wait_published(&table, 2).await.unwrap();
    let commits = env.sink.commits(&table);
    let published = &commits[0].batches[0];
    assert_eq!(published.schema(), test_schema());
    assert_eq!(env.sink.ids(&table), [7, 8, 9]);
    let payloads = published.column(1).as_string::<i32>();
    assert_eq!(
        (payloads.value(0), payloads.value(1), payloads.is_null(2)),
        ("a", "b", true)
    );
}

#[tokio::test(start_paused = true)]
async fn rows_journaled_before_a_column_was_added_are_published_with_nulls() {
    let env = Env::new(63);
    let table = env.table("t");
    env.gate.set(&table, Pressure::Hard);
    let ingest = env.start().await;
    ingest.append(&table, vec![rows(0..2, 8)]).await.unwrap();
    env.sink.set_schema(&table, with_extra(true));
    tokio::time::sleep(Duration::from_secs(2)).await;
    // A client that knows the new column is let in once the schema is read again.
    ingest
        .append(&table, vec![extra_rows(&[2, 3], true)])
        .await
        .unwrap();
    env.gate.set(&table, Pressure::None);
    ingest.wait_published(&table, 2).await.unwrap();

    let commits = env.sink.commits(&table);
    assert_eq!(commits.len(), 1);
    let published = &commits[0].batches[0];
    assert_eq!(published.schema(), with_extra(true));
    assert_eq!(env.sink.ids(&table), [0, 1, 2, 3]);
    let extra = published.column(2).as_primitive::<Int64Type>();
    assert!(extra.is_null(0) && extra.is_null(1));
    assert_eq!((extra.value(2), extra.value(3)), (20, 30));
    assert_eq!(ingest.schema(&table).await.unwrap(), with_extra(true));
    assert!(env.sink.violations().is_empty());
}

#[tokio::test(start_paused = true)]
async fn json_lines_with_a_column_the_table_gained_are_read_with_the_new_schema() {
    let env = Env::new(69);
    let table = env.table("t");
    // Nothing is published, so only the append reads the schema again.
    env.gate.set(&table, Pressure::Hard);
    let ingest = env.start().await;
    ingest.append(&table, vec![rows(0..1, 8)]).await.unwrap();
    env.sink.set_schema(&table, with_extra(true));
    tokio::time::sleep(Duration::from_secs(2)).await;
    let receipt = ingest
        .append_ndjson(&table, b"{\"id\": 1, \"extra\": 10}\n")
        .await
        .unwrap();
    assert_eq!((receipt.sequence, receipt.rows), (2, 1));
    // A column that the table does not have is refused as before.
    let error = ingest
        .append_ndjson(&table, b"{\"id\": 2, \"other\": 1}\n")
        .await
        .unwrap_err();
    assert!(matches!(error, IngestError::InvalidInput(_)), "{error}");
    assert_eq!(ingest.metrics().appends_rejected, 1);
    env.gate.set(&table, Pressure::None);
    ingest.wait_published(&table, 2).await.unwrap();
    assert_eq!(env.sink.ids(&table), [0, 1]);
}

#[tokio::test(start_paused = true)]
async fn a_publication_that_the_changed_table_refuses_is_fitted_again() {
    let mut env = Env::new(64);
    env.config.schema_max_age = Duration::from_secs(3600);
    let table = env.table("t");
    let ingest = env.start().await;
    ingest.append(&table, vec![rows(0..2, 8)]).await.unwrap();
    // The publisher still holds the old schema: the engine refuses its batches once.
    env.sink.set_schema(&table, with_extra(true));
    ingest.wait_published(&table, 1).await.unwrap();
    assert_eq!(env.sink.appends(), 2);
    assert_eq!(
        env.sink.commits(&table)[0].batches[0].schema(),
        with_extra(true)
    );
    assert_eq!(ingest.metrics().publish_failures, 1);
}

#[tokio::test(start_paused = true)]
async fn rows_journaled_before_a_type_was_widened_are_published_widened() {
    let env = Env::new(65);
    let table = table_id("narrow");
    let narrow = schema(&[("id", DataType::Int64, false), ("n", DataType::Int32, true)]);
    let wide = schema(&[("id", DataType::Int64, false), ("n", DataType::Int64, true)]);
    env.sink.create_table(&table, Arc::clone(&narrow));
    env.gate.set(&table, Pressure::Hard);
    let ingest = env.start().await;
    let rows = batch(
        &narrow,
        vec![
            Arc::new(Int64Array::from(vec![1, 2])),
            Arc::new(Int32Array::from(vec![Some(i32::MAX), None])),
        ],
    );
    ingest.append(&table, vec![rows]).await.unwrap();
    env.sink.set_schema(&table, Arc::clone(&wide));
    env.gate.set(&table, Pressure::None);
    ingest.wait_published(&table, 1).await.unwrap();
    let published = &env.sink.commits(&table)[0].batches[0];
    assert_eq!(published.schema(), wide);
    let n = published.column(1).as_primitive::<Int64Type>();
    assert_eq!((n.value(0), n.is_null(1)), (i64::from(i32::MAX), true));
}

#[tokio::test(start_paused = true)]
async fn rows_journaled_before_a_column_was_dropped_are_published_without_it() {
    let env = Env::new(66);
    let table = table_id("wide");
    env.sink.create_table(&table, with_extra(true));
    env.gate.set(&table, Pressure::Hard);
    let ingest = env.start().await;
    ingest
        .append(&table, vec![extra_rows(&[1, 2], true)])
        .await
        .unwrap();
    env.sink.set_schema(&table, test_schema());
    env.gate.set(&table, Pressure::None);
    ingest.wait_published(&table, 1).await.unwrap();
    let published = &env.sink.commits(&table)[0].batches[0];
    assert_eq!(published.schema(), test_schema());
    assert_eq!(env.sink.ids(&table), [1, 2]);
    assert_eq!(ingest.metrics().columns_dropped, 1);

    // The dropped column is refused once the table's schema was read again.
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(matches!(
        ingest.append(&table, vec![extra_rows(&[3], true)]).await,
        Err(IngestError::Schema { .. })
    ));
}

#[tokio::test(start_paused = true)]
async fn rows_that_no_longer_fit_stop_publication_visibly_and_are_kept() {
    let env = Env::new(67);
    let table = env.table("t");
    let ingest = env.start().await;
    ingest.append(&table, vec![rows(0..2, 8)]).await.unwrap();
    // The table gets a required column that the journaled rows lack.
    env.sink.set_schema(&table, with_extra(false));
    tokio::time::sleep(Duration::from_secs(20)).await;
    let status = status_of(&ingest, &table);
    assert!(status.stalled);
    assert_eq!(
        status.last_error.as_deref(),
        Some(
            "the rows of sequence 1 no longer fit the table: column `extra` is required and \
             missing"
        )
    );
    assert_eq!((status.published_sequence, status.buffered_rows), (0, 2));
    assert!(env.sink.ids(&table).is_empty());

    // Appends that fit the table as it is now are journaled behind the stuck rows.
    let receipt = ingest
        .append(&table, vec![extra_rows(&[2], false)])
        .await
        .unwrap();
    assert_eq!(receipt.sequence, 2);
    tokio::time::sleep(Duration::from_secs(20)).await;
    assert_eq!(status_of(&ingest, &table).buffered_rows, 3);
    assert!(env.sink.ids(&table).is_empty());

    // A restart does not drop them either.
    let ingest = env.crash_and_restart(ingest, true).await;
    tokio::time::sleep(Duration::from_secs(5)).await;
    let status = status_of(&ingest, &table);
    assert!(status.stalled);
    assert_eq!(status.buffered_rows, 3);

    // Once the column allows nulls, everything is published in order.
    env.sink.set_schema(&table, with_extra(true));
    ingest.wait_published(&table, 2).await.unwrap();
    assert_eq!(env.sink.ids(&table), [0, 1, 2]);
    let status = status_of(&ingest, &table);
    assert_eq!((status.stalled, status.last_error), (false, None));
    assert!(env.sink.violations().is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_schema_is_read_again_for_a_failed_append_at_most_once_a_second() {
    let env = Env::new(68);
    let table = env.table("t");
    let ingest = env.start().await;
    ingest.append(&table, vec![rows(0..1, 8)]).await.unwrap();
    settle().await;
    let reads = env.sink.schema_reads();
    for _ in 0..20 {
        assert!(
            ingest
                .append(&table, vec![extra_rows(&[1], true)])
                .await
                .is_err()
        );
    }
    assert_eq!(env.sink.schema_reads(), reads);
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let reads = env.sink.schema_reads();
    for _ in 0..20 {
        assert!(
            ingest
                .append(&table, vec![extra_rows(&[1], true)])
                .await
                .is_err()
        );
    }
    assert_eq!(env.sink.schema_reads(), reads + 1);
}
