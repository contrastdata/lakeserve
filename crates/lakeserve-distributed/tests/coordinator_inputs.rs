//! The inputs of what the coordinator keeps run on the workers: both sides of a join it collects
//! as their own stages, and the subqueries of a scalar subquery as queries of their own before the
//! input that uses their values.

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
use datafusion::functions_aggregate::expr_fn::{avg, count, count_distinct, max, min, sum};
use datafusion::logical_expr::expr_fn::scalar_subquery;
use datafusion::logical_expr::{col, lit};
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::physical_plan::collect;
use datafusion::prelude::{DataFrame, ParquetReadOptions, SessionConfig, SessionContext};
use lakeserve_common_datafusion::session::job::JobRunner;
use lakeserve_execution::options::default_session_options;

/// Writes one file of a dimension of 100 rows: `dk` from 0 and `x` (`dk` modulo 5).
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
    let file = File::create(dir.join("0.parquet")).unwrap();
    let mut writer = ArrowWriter::try_new(file, schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

/// A session that fans out however little the scans read.
fn session() -> SessionContext {
    let mut options = default_session_options();
    options
        .set("lakeserve.distributed.single_worker_threshold", "0")
        .unwrap();
    SessionContext::new_with_config(SessionConfig::from(options))
}

/// The table of the Parquet files under `dir`.
async fn table(ctx: &SessionContext, dir: &Path) -> DataFrame {
    ctx.read_parquet(dir.to_str().unwrap(), ParquetReadOptions::default())
        .await
        .unwrap()
}

/// Runs `frame` on the cluster of `runner`, which returns the rows of one process.
async fn assert_same_rows(runner: &dyn JobRunner, ctx: &SessionContext, frame: DataFrame) {
    let plan = frame.clone().create_physical_plan().await.unwrap();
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
}

/// SELECT * FROM (SELECT count(*), sum(id) FROM t WHERE k < 10) b1,
///     (SELECT count(*), count(DISTINCT id) FROM t WHERE k BETWEEN 10 AND 20) b2,
///     (SELECT avg(id) FROM t WHERE k > 90) b3; and
/// SELECT * FROM (SELECT count(*) FROM t JOIN d ON k = dk WHERE x = 1) j1,
///     (SELECT count(*) FROM t JOIN d ON k = dk WHERE x = 2) j2.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_side_of_a_cross_join_of_aggregations_runs_on_the_workers() {
    let (runner, _cluster) = start_cluster(2).await;
    let (t, d) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    write_table(t.path(), 8);
    write_dimension(d.path());
    let ctx = session();
    let table = |name: &'static str| {
        let dir = if name == "t" { t.path() } else { d.path() };
        table(&ctx, dir)
    };
    let cross = |a: DataFrame, b: DataFrame| a.join(b, JoinType::Inner, &[], &[], None).unwrap();
    let b1 = table("t")
        .await
        .filter(col("k").lt(lit(10i64)))
        .unwrap()
        .aggregate(
            vec![],
            vec![count(lit(1)).alias("c1"), sum(col("id")).alias("s1")],
        )
        .unwrap();
    let b2 = table("t")
        .await
        .filter(col("k").between(lit(10i64), lit(20i64)))
        .unwrap()
        .aggregate(
            vec![],
            vec![
                count(lit(1)).alias("c2"),
                count_distinct(col("id")).alias("d2"),
            ],
        )
        .unwrap();
    let b3 = table("t")
        .await
        .filter(col("k").gt(lit(90i64)))
        .unwrap()
        .aggregate(vec![], vec![avg(col("id")).alias("a3")])
        .unwrap();
    let joined = |x: i64, name: &'static str| async move {
        let dimension = table("d").await.filter(col("x").eq(lit(x))).unwrap();
        table("t")
            .await
            .join(dimension, JoinType::Inner, &["k"], &["dk"], None)
            .unwrap()
            .aggregate(vec![], vec![count(lit(1)).alias(name)])
            .unwrap()
    };
    let join_counts = cross(joined(1, "j1").await, joined(2, "j2").await);
    for (frame, joins) in [(cross(cross(b1, b2), b3), 2), (join_counts, 1)] {
        let plan = frame.clone().create_physical_plan().await.unwrap();
        let explained = runner.explain(&ctx, plan).unwrap().unwrap();
        let placement = explained.lines().next().unwrap();
        let residue = vec!["CrossJoinExec"; joins].join(", ");
        assert_eq!(
            placement,
            format!("Placement: fan_out(2), partial ({residue})"),
            "{explained}"
        );
        assert_same_rows(runner.as_ref(), &ctx, frame).await;
    }
}

/// SELECT k, avg(id) FROM t GROUP BY k HAVING avg(id) > (SELECT avg(id) FROM t WHERE k = 4); and
/// SELECT x, count(*) FROM t JOIN d ON k = dk WHERE id BETWEEN
/// (SELECT min(id) FROM t WHERE k = 3) AND (SELECT max(id) FROM t WHERE k = 3) GROUP BY x.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn scalar_subqueries_and_the_query_that_uses_them_run_on_the_workers() {
    let (runner, cluster) = start_cluster(2).await;
    let (t, d) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    write_table(t.path(), 8);
    write_dimension(d.path());
    let ctx = session();
    let (d, t) = (d.path(), || table(&ctx, t.path()));
    let value = |frame: DataFrame| scalar_subquery(Arc::new(frame.into_unoptimized_plan()));
    let of_key = |key: i64| async move { t().await.filter(col("k").eq(lit(key))).unwrap() };
    let mean = of_key(4)
        .await
        .aggregate(vec![], vec![avg(col("id"))])
        .unwrap();
    let above_mean = t()
        .await
        .aggregate(vec![col("k")], vec![avg(col("id")).alias("m")])
        .unwrap()
        .filter(col("m").gt(value(mean)))
        .unwrap()
        .sort(vec![col("k").sort(true, false)])
        .unwrap();
    let low = of_key(3)
        .await
        .aggregate(vec![], vec![min(col("id"))])
        .unwrap();
    let high = of_key(3)
        .await
        .aggregate(vec![], vec![max(col("id"))])
        .unwrap();
    let in_range = t()
        .await
        .filter(col("id").between(value(low), value(high)))
        .unwrap()
        .join(table(&ctx, d).await, JoinType::Inner, &["k"], &["dk"], None)
        .unwrap()
        .aggregate(vec![col("x")], vec![count(lit(1))])
        .unwrap()
        .sort(vec![col("x").sort(true, false)])
        .unwrap();
    for (frame, subqueries) in [(above_mean, 1), (in_range, 2)] {
        let before = cluster.placements().counts();
        assert_same_rows(runner.as_ref(), &ctx, frame).await;
        let after = cluster.placements().counts();
        // Each subquery, then the query with their values, with nothing but the gathering and
        // finishing of rows left on the coordinator.
        assert_eq!(
            (
                after.workers_full - before.workers_full,
                after.workers_partial - before.workers_partial
            ),
            (subqueries + 1, 0),
            "{after:?}"
        );
    }
}
