//! A query that joins a table whose filter prunes every file of it reads no table on a cluster:
//! the joins over the empty scan return no rows, so the plan reads no files and the coordinator
//! answers it whole, where it would otherwise fan the scans of the other tables out over the
//! workers to join them with nothing.

#![expect(clippy::unwrap_used)]

mod common;

use std::fs::File;
use std::path::Path;
use std::sync::Arc;

use common::{start_cluster, write_table};
use datafusion::arrow::array::{Int64Array, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::common::JoinType;
use datafusion::execution::SessionStateBuilder;
use datafusion::functions_aggregate::expr_fn::{count, sum};
use datafusion::logical_expr::{col, lit};
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::physical_plan::collect;
use datafusion::prelude::{DataFrame, ParquetReadOptions, SessionConfig, SessionContext};
use lakeserve_common_datafusion::session::job::JobRunner;
use lakeserve_distributed::{Cluster, CostedJoinDistribution};
use lakeserve_execution::options::default_session_options;
use lakeserve_physical_optimizer::{PhysicalOptimizerOptions, get_physical_optimizers};

/// Writes a dimension of 100 rows, `dk` from 0 and `x` (`dk` modulo 5), as the one partition
/// `p=1` of a table partitioned by `p`.
fn write_dimension(dir: &Path) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("dk", DataType::Int64, false),
        Field::new("x", DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from_iter_values(0..100)),
            Arc::new(Int64Array::from_iter_values((0..100).map(|k| k % 5))),
        ],
    )
    .unwrap();
    let partition = dir.join("p=1");
    std::fs::create_dir(&partition).unwrap();
    let file = File::create(partition.join("0.parquet")).unwrap();
    let mut writer = ArrowWriter::try_new(file, schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

/// A session of the coordinator with the server's physical rules, the costed distribution of
/// joins among them, that fans out however little the scans read.
fn session(cluster: &Cluster) -> SessionContext {
    let mut options = default_session_options();
    options
        .set("lakeserve.distributed.single_worker_threshold", "0")
        .unwrap();
    let rules = get_physical_optimizers(PhysicalOptimizerOptions {
        enable_join_reorder: true,
        before_requirements: vec![Arc::new(CostedJoinDistribution::new(cluster.clone()))],
        ..Default::default()
    });
    let state = SessionStateBuilder::new()
        .with_config(SessionConfig::from(options).with_target_partitions(4))
        .with_default_features()
        .with_physical_optimizer_rules(rules)
        .build();
    SessionContext::new_with_state(state)
}

/// Runs `frame` on the cluster of `runner`, which returns the rows of one process, and returns
/// where it ran.
async fn placed_with_same_rows(
    runner: &dyn JobRunner,
    ctx: &SessionContext,
    frame: DataFrame,
) -> String {
    let plan = frame.clone().create_physical_plan().await.unwrap();
    let explained = runner.explain(ctx, Arc::clone(&plan)).unwrap().unwrap();
    let expected = collect(plan, ctx.task_ctx()).await.unwrap();
    let plan = frame.create_physical_plan().await.unwrap();
    let placed = runner.execute(ctx, plan).await.unwrap();
    let batches = datafusion::physical_plan::common::collect(placed)
        .await
        .unwrap();
    assert_eq!(
        pretty_format_batches(&batches).unwrap().to_string(),
        pretty_format_batches(&expected).unwrap().to_string()
    );
    explained
}

/// SELECT count(*), sum(id) FROM t JOIN d ON k = dk WHERE p = ?, and the same grouped by x.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_join_with_a_table_whose_filter_prunes_every_file_is_not_fanned_out() {
    let (runner, cluster) = start_cluster(2).await;
    let (t, d) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    write_table(t.path(), 8);
    write_dimension(d.path());
    let ctx = session(&cluster);
    let joined = |partition: i64| {
        let ctx = ctx.clone();
        let (t, d) = (t.path().to_owned(), d.path().to_owned());
        async move {
            let dimension = ctx
                .read_parquet(
                    d.to_str().unwrap(),
                    ParquetReadOptions::default()
                        .table_partition_cols(vec![("p".to_string(), DataType::Int64)]),
                )
                .await
                .unwrap()
                .filter(col("p").eq(lit(partition)))
                .unwrap();
            ctx.read_parquet(t.to_str().unwrap(), ParquetReadOptions::default())
                .await
                .unwrap()
                .join(dimension, JoinType::Inner, &["k"], &["dk"], None)
                .unwrap()
        }
    };
    let global = |frame: DataFrame| {
        frame
            .aggregate(vec![], vec![count(lit(1)).alias("n"), sum(col("id"))])
            .unwrap()
    };
    let grouped = |frame: DataFrame| {
        frame
            .aggregate(vec![col("x")], vec![count(lit(1)).alias("n")])
            .unwrap()
            .sort(vec![col("x").sort(true, false)])
            .unwrap()
    };
    // The partition that holds the dimension's rows: the joins run on the workers.
    let explained = placed_with_same_rows(runner.as_ref(), &ctx, global(joined(1).await)).await;
    assert!(explained.starts_with("Placement: fan_out("), "{explained}");
    // A partition without files: nothing is read anywhere.
    for frame in [global(joined(7).await), grouped(joined(7).await)] {
        let explained = placed_with_same_rows(runner.as_ref(), &ctx, frame).await;
        assert_eq!(explained, "Placement: coordinator (no_files)");
    }
}
