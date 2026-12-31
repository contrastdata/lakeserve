#![expect(clippy::unwrap_used, clippy::panic)]

use std::sync::Arc;

use datafusion::arrow::array::{Int32Array, RecordBatch};
use datafusion::common::DataFusionError;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use futures::stream;
use lakeserve_common_datafusion::error::{CommitStateUnknownError, CommitValidationError};
use lakeserve_maintenance::compaction::Run;
use lakeserve_maintenance::{Action, PartitionId, Policy};
use lakeserve_sql_analyzer::parser::parse_one_statement;
use lakeserve_sql_analyzer::statement::from_ast_statement;

use super::{count_rows, statement};

#[test]
fn an_ambiguous_commit_is_not_a_conflict_even_after_a_validation_error() {
    let conflict = || DataFusionError::External(Box::new(CommitValidationError("conflict".into())));
    assert!(super::is_conflict(&conflict()));
    let unknown = DataFusionError::External(Box::new(CommitStateUnknownError("timeout".into())));
    assert!(super::is_conflict(&DataFusionError::Collection(vec![
        conflict(),
        conflict()
    ])));
    let mixed = DataFusionError::Collection(vec![conflict(), unknown]);
    assert!(!super::is_conflict(&mixed));
    assert!(!super::is_conflict(&mixed.context("maintenance")));
}

#[tokio::test]
async fn counts_result_rows_across_batches_only_if_the_stream_finishes() {
    let batch = RecordBatch::try_from_iter([("x", Arc::new(Int32Array::from(vec![1, 2, 3])) as _)])
        .unwrap();
    let stream = |batches| {
        Box::pin(RecordBatchStreamAdapter::new(
            batch.schema(),
            stream::iter(batches),
        )) as _
    };
    let batches = vec![
        Ok(batch.slice(0, 1)),
        Ok(batch.slice(0, 0)),
        Ok(batch.clone()),
    ];
    assert_eq!(count_rows(stream(batches)).await.unwrap(), 4);
    assert_eq!(count_rows(stream(vec![])).await.unwrap(), 0);
    let failed = vec![
        Ok(batch.clone()),
        Err(DataFusionError::Execution("late failure".into())),
    ];
    assert!(count_rows(stream(failed)).await.is_err());
}

fn table() -> Vec<String> {
    ["my cat", "db", "t`x"].map(String::from).to_vec()
}

/// `sql` parses and converts to a plan, as `run` needs.
fn plans(sql: &str) {
    let parsed = parse_one_statement(sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
    from_ast_statement(parsed).unwrap_or_else(|error| panic!("{sql}: {error}"));
}

#[test]
fn a_compaction_names_exactly_its_files_and_the_strategy_of_the_sort_order() {
    let run = |paths: &[&str]| Run {
        partition: PartitionId {
            spec_id: 0,
            key: vec![],
        },
        partition_name: String::new(),
        paths: paths.iter().map(|path| path.to_string()).collect(),
        bytes: 10,
        outputs: 1,
        score: 1.0,
    };
    let action = Action::Compact {
        runs: vec![
            run(&["s3://b/a.parquet", "s3://b/it's.parquet"]),
            run(&["s3://b/c.parquet"]),
        ],
    };
    let sql = statement(&table(), &action, &Policy::default(), false).unwrap();
    assert_eq!(
        sql,
        "CALL `my cat`.system.rewrite_data_files(table => '`my cat`.`db`.`t``x`', strategy => 'binpack', \
         files => array('s3://b/a.parquet', 's3://b/it\\'s.parquet', 's3://b/c.parquet'))"
    );
    plans(&sql);
    let sorted = statement(&table(), &action, &Policy::default(), true).unwrap();
    assert!(sorted.contains("strategy => 'sort'"), "{sorted}");
    plans(&sorted);
    let action = Action::Recluster {
        paths: vec!["s3://b/it's.parquet".into(), "s3://b/y".into()],
        bytes: 10,
    };
    let sql = statement(&table(), &action, &Policy::default(), true).unwrap();
    assert!(sql.contains("strategy => 'sort'"));
    assert!(sql.contains("'max-concurrent-file-group-rewrites', '1'"));
    plans(&sql);
}

#[test]
fn the_other_actions_are_their_procedures() {
    let policy = Policy::default();
    let expire = Action::ExpireSnapshots {
        older_than_ms: Some(1_765_000_000_000),
    };
    let sql = statement(&table(), &expire, &policy, false).unwrap();
    assert!(
        sql.ends_with("expire_snapshots(table => '`my cat`.`db`.`t``x`', older_than => timestamp_millis(1765000000000))"),
        "{sql}"
    );
    plans(&sql);
    for action in [
        Action::ExpireSnapshots {
            older_than_ms: None,
        },
        Action::ComputeStats,
        Action::RemoveDeletes {
            partitions: vec!["day=1".to_string()],
        },
    ] {
        let sql = statement(&table(), &action, &policy, false).unwrap();
        plans(&sql);
    }
    let deletes = statement(
        &table(),
        &Action::RemoveDeletes { partitions: vec![] },
        &policy,
        false,
    )
    .unwrap();
    assert!(
        deletes.contains("'delete-file-threshold', '16'"),
        "{deletes}"
    );
    assert!(
        deletes.contains("'remove-dangling-deletes', 'true'"),
        "{deletes}"
    );
    assert!(statement(&[], &Action::ComputeStats, &policy, false).is_err());
}
