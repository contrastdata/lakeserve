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
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::common::collect;
use datafusion::prelude::{ParquetReadOptions, SessionConfig, SessionContext};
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
async fn session(fact: &Path, labels: &Path, codes: bool) -> SessionContext {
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
    let ctx = SessionContext::new_with_config(SessionConfig::from(options));
    for (table, dir) in [("f", fact), ("d", labels)] {
        let dir = dir.to_str().unwrap();
        ctx.register_parquet(table, dir, ParquetReadOptions::default())
            .await
            .unwrap();
    }
    ctx
}

async fn plan(ctx: &SessionContext) -> Arc<dyn ExecutionPlan> {
    let query = "SELECT label, id % 3 AS part, sum(id) AS s, count(*) AS n \
                 FROM f JOIN d ON k = dk GROUP BY ROLLUP (label, id % 3)";
    let query = ctx.sql(query).await.unwrap();
    query.create_physical_plan().await.unwrap()
}

async fn rows(runner: &dyn JobRunner, ctx: &SessionContext) -> Vec<String> {
    let batches = collect(runner.execute(ctx, plan(ctx).await).await.unwrap())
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

    let local = DistributedJobRunnerFactory::new(None, background())
        .create("session".to_string())
        .unwrap();
    let ctx = session(fact.path(), labels.path(), false).await;
    let expected = rows(local.as_ref(), &ctx).await;
    // Seven labels and none, each with three parts and their total, and the total of all, in a
    // table of four other lines.
    assert_eq!(expected.len(), 8 * 4 + 1 + 4, "{expected:#?}");

    let (clustered, _cluster) = start_cluster(2).await;
    for codes in [false, true] {
        let ctx = session(fact.path(), labels.path(), codes).await;
        assert_eq!(rows(clustered.as_ref(), &ctx).await, expected);
        let analyzed = clustered.analyze(&ctx, plan(&ctx).await).await.unwrap();
        let stages = analyzed.elsewhere.unwrap();
        for node in ["StealJoinExec", "RuntimeFilterBuildExec"] {
            assert!(stages.contains(node), "{stages}");
        }
        let coded = stages.contains("DictionaryEncodeExec: [label]");
        assert_eq!(coded, codes, "{stages}");
    }
}
