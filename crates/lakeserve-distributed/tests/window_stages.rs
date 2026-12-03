//! A window partitioned by keys runs on the workers, over an exchange that hashes its input by
//! those keys, not on the coordinator over everything the workers scanned.

#![expect(clippy::unwrap_used)]

mod common;

use std::sync::Arc;

use common::{start_cluster, write_table};
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::functions_window::expr_fn::{rank, row_number};
use datafusion::logical_expr::{ExprFunctionExt, col, lit};
use datafusion::physical_plan::collect;
use datafusion::prelude::{ParquetReadOptions, SessionConfig, SessionContext};
use lakeserve_distributed::Unplaced;
use lakeserve_execution::options::default_session_options;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn windows_partitioned_by_keys_run_on_the_workers() {
    let (runner, cluster) = start_cluster(2).await;
    let dir = tempfile::tempdir().unwrap();
    write_table(dir.path(), 4);
    let mut options = default_session_options();
    // Fan out however little the scans read.
    options
        .set("lakeserve.distributed.single_worker_threshold", "0")
        .unwrap();
    let ctx = SessionContext::new_with_config(SessionConfig::from(options));
    // SELECT k, id FROM (SELECT k, id, row_number() OVER (PARTITION BY k ORDER BY id DESC) AS rn
    // FROM t) WHERE rn = 1 ORDER BY k
    let rn = row_number()
        .partition_by(vec![col("k")])
        .order_by(vec![col("id").sort(false, true)])
        .build()
        .unwrap()
        .alias("rn");
    let plan = ctx
        .read_parquet(dir.path().to_str().unwrap(), ParquetReadOptions::default())
        .await
        .unwrap()
        .window(vec![rn])
        .unwrap()
        .filter(col("rn").eq(lit(1u64)))
        .unwrap()
        .select(vec![col("k"), col("id")])
        .unwrap()
        .sort(vec![col("k").sort(true, false)])
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();

    let explained = runner.explain(&ctx, Arc::clone(&plan)).unwrap().unwrap();
    assert!(explained.starts_with("Placement: fan_out("), "{explained}");
    let (coordinator, stages) = explained.split_once("\nStage of ").unwrap();
    assert!(!coordinator.contains("WindowAggExec"), "{explained}");
    assert!(stages.contains("BoundedWindowAggExec"), "{explained}");

    let expected = collect(Arc::clone(&plan), ctx.task_ctx()).await.unwrap();
    let placed = runner.execute(&ctx, plan).await.unwrap();
    let batches = datafusion::physical_plan::common::collect(placed)
        .await
        .unwrap();
    assert_eq!(
        pretty_format_batches(&batches).unwrap().to_string(),
        pretty_format_batches(&expected).unwrap().to_string()
    );
    assert_eq!(
        batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
        100
    );

    // The query ran on the workers; one that reads no files runs whole on the coordinator.
    let values = ctx
        .read_empty()
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    datafusion::physical_plan::common::collect(runner.execute(&ctx, values).await.unwrap())
        .await
        .unwrap();
    let counts = cluster.placements().counts();
    // The window runs in the workers' stages: only the gather is left here.
    assert_eq!(
        (counts.workers_full, counts.workers_partial),
        (1, 0),
        "{counts:?}"
    );
    assert!(
        counts.unplaced.contains(&(Unplaced::NoFiles, 1)),
        "{counts:?}"
    );
}

/// A window partitioned by a column that a filter fixes reads its rows sorted only by its order,
/// as the column is constant: the workers' stages above the exchange that hashes the rows by the
/// column know so too, and plan the window as the coordinator did.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn windows_partitioned_by_a_constant_run_on_the_workers() {
    let (runner, _cluster) = start_cluster(2).await;
    let dir = tempfile::tempdir().unwrap();
    write_table(dir.path(), 4);
    let mut options = default_session_options();
    options
        .set("lakeserve.distributed.single_worker_threshold", "0")
        .unwrap();
    let ctx = SessionContext::new_with_config(SessionConfig::from(options));
    // SELECT k, id, rank() OVER (PARTITION BY k ORDER BY id DESC) FROM t WHERE k = 7
    // ORDER BY id LIMIT 10
    let rank = rank()
        .partition_by(vec![col("k")])
        .order_by(vec![col("id").sort(false, true)])
        .build()
        .unwrap()
        .alias("r");
    let query = ctx
        .read_parquet(dir.path().to_str().unwrap(), ParquetReadOptions::default())
        .await
        .unwrap()
        .filter(col("k").eq(lit(7i64)))
        .unwrap()
        .window(vec![rank])
        .unwrap()
        .sort(vec![col("id").sort(true, false)])
        .unwrap()
        .limit(0, Some(10))
        .unwrap();
    // A plan for each run: one that ran holds the bound its top-N's dynamic filter reached.
    let plan = query.clone().create_physical_plan().await.unwrap();

    let explained = runner.explain(&ctx, Arc::clone(&plan)).unwrap().unwrap();
    assert!(explained.starts_with("Placement: fan_out("), "{explained}");
    let (_, stages) = explained.split_once("\nStage of ").unwrap();
    assert!(stages.contains("BoundedWindowAggExec"), "{explained}");

    let expected = collect(query.create_physical_plan().await.unwrap(), ctx.task_ctx())
        .await
        .unwrap();
    let placed = runner.execute(&ctx, plan).await.unwrap();
    let batches = datafusion::physical_plan::common::collect(placed)
        .await
        .unwrap();
    assert_eq!(
        pretty_format_batches(&batches).unwrap().to_string(),
        pretty_format_batches(&expected).unwrap().to_string()
    );
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 10);
}
