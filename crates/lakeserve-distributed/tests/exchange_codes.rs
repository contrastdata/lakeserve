//! A stage that reads both sides of a join from exchanges and groups its rows by the text of the
//! smaller side groups by short codes in place of the text, as a stage that scans its tables does:
//! below the join that steals and the build that fills a runtime filter, by the rows that the
//! coordinator estimated of the exchanges.

#![expect(clippy::unwrap_used)]

mod common;

use std::fs::File;
use std::path::Path;
use std::sync::Arc;

use common::{background, start_cluster, write_table};
use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::common::JoinType;
use datafusion::functions_aggregate::expr_fn::{count, sum};
use datafusion::logical_expr::{col, lit, rollup};
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::common::collect;
use datafusion::prelude::{DataFrame, ParquetReadOptions, SessionConfig, SessionContext};
use lakeserve_common_datafusion::session::job::JobRunner;
use lakeserve_distributed::DistributedJobRunnerFactory;
use lakeserve_execution::options::default_session_options;
use lakeserve_session::session_factory::SessionJobRunnerFactory;

/// The labels of the 100 keys of the fact table: one of seven, or none.
fn write_labels(dir: &Path) {
    let label = |key: i64| (key % 10 != 9).then(|| format!("a label of some length {}", key % 7));
    let batch = RecordBatch::try_from_iter([
        (
            "dk",
            Arc::new(Int64Array::from_iter_values(0..100)) as ArrayRef,
        ),
        (
            "label",
            Arc::new(StringArray::from_iter((0..100).map(label))) as ArrayRef,
        ),
    ])
    .unwrap();
    let file = File::create(dir.join("labels.parquet")).unwrap();
    let mut writer = ArrowWriter::try_new(file, batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

/// A session whose queries fan out over the workers and whose joins are all partitioned.
fn session(codes: bool) -> SessionContext {
    let mut options = default_session_options();
    for (option, value) in [
        ("lakeserve.distributed.single_worker_threshold", "0"),
        (
            "datafusion.optimizer.hash_join_single_partition_threshold",
            "0",
        ),
        (
            "datafusion.optimizer.hash_join_single_partition_threshold_rows",
            "0",
        ),
        ("lakeserve.distributed.costed_join_distribution", "false"),
        ("lakeserve.distributed.adaptive_join_distribution", "false"),
        (
            "lakeserve.optimizer.dictionary_encoding",
            if codes { "true" } else { "false" },
        ),
    ] {
        options.set(option, value).unwrap();
    }
    options.execution.target_partitions = 4;
    SessionContext::new_with_config(SessionConfig::from(options))
}

async fn read(ctx: &SessionContext, dir: &Path) -> DataFrame {
    let dir = dir.to_str().unwrap();
    let read = ctx.read_parquet(dir, ParquetReadOptions::default());
    read.await.unwrap()
}

/// The groups of the fact table, in the first of `tables`, by the labels in the second.
async fn plan(ctx: &SessionContext, tables: [&Path; 2]) -> Arc<dyn ExecutionPlan> {
    // SELECT label, id % 3, sum(id), count(*) FROM f JOIN d ON k = dk GROUP BY ROLLUP (label, id % 3)
    let labels = read(ctx, tables[1]).await;
    let joined = read(ctx, tables[0]).await;
    let joined = joined.join(labels, JoinType::Inner, &["k"], &["dk"], None);
    let keys = rollup(vec![col("label"), col("id") % lit(3_i64)]);
    let grouped = joined
        .unwrap()
        .aggregate(vec![keys], vec![sum(col("id")), count(lit(1_i64))]);
    grouped.unwrap().create_physical_plan().await.unwrap()
}

async fn rows(runner: &dyn JobRunner, ctx: &SessionContext, tables: [&Path; 2]) -> Vec<String> {
    let batches = collect(runner.execute(ctx, plan(ctx, tables).await).await.unwrap())
        .await
        .unwrap();
    let text = pretty_format_batches(&batches).unwrap().to_string();
    let mut rows: Vec<String> = text.lines().map(str::to_string).collect();
    rows.sort();
    rows
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stage_that_reads_exchanges_groups_by_codes() {
    let (fact, labels) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    write_table(fact.path(), 20);
    write_labels(labels.path());
    let tables = [fact.path(), labels.path()];

    let local = DistributedJobRunnerFactory::new(None, background())
        .create("session".to_string())
        .unwrap();
    let ctx = session(false);
    let expected = rows(local.as_ref(), &ctx, tables).await;
    // Seven labels and none, each with three parts and their total, and the total of all, in a
    // table of four other lines.
    assert_eq!(expected.len(), 8 * 4 + 1 + 4, "{expected:#?}");

    let (clustered, _cluster) = start_cluster(2).await;
    for codes in [false, true] {
        let ctx = session(codes);
        assert_eq!(rows(clustered.as_ref(), &ctx, tables).await, expected);
        let analyzed = clustered
            .analyze(&ctx, plan(&ctx, tables).await)
            .await
            .unwrap();
        let stages = analyzed.elsewhere.unwrap();
        for node in ["StealJoinExec", "RuntimeFilterBuildExec"] {
            assert!(stages.contains(node), "{stages}");
        }
        let coded = stages.contains("DictionaryEncodeExec: [label]");
        assert_eq!(coded, codes, "{stages}");
    }
}
