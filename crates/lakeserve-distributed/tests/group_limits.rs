//! A grouped aggregation under a limit without an ordering, on a cluster, returns groups each
//! with its aggregates over all of its rows, though every worker reads rows of every group: a
//! plan that fans out admits the groups of a query of their keys run first, and one that runs
//! whole on one worker the groups its partitions see there.

#![expect(clippy::unwrap_used)]

use std::collections::HashMap;
use std::fs::File;
use std::sync::Arc;

use datafusion::arrow::array::{Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::execution::SessionStateBuilder;
use datafusion::functions::string::expr_fn::upper;
use datafusion::functions_aggregate::expr_fn::{count, max, min, sum};
use datafusion::logical_expr::{Expr, cast, col, lit};
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::physical_plan::collect;
use datafusion::physical_plan::display::DisplayableExecutionPlan;
use datafusion::prelude::{DataFrame, ParquetReadOptions, SessionConfig, SessionContext};
use lakeserve_common_datafusion::session::job::JobRunner;
use lakeserve_distributed::{
    BackgroundOptions, Cluster, DistributedJobRunnerFactory, WorkerOptions, run_worker,
};
use lakeserve_execution::optimizer::group_limit::GroupLimit;
use lakeserve_execution::options::default_session_options;
use lakeserve_mesh::{Coordinator, MeshCompression, Secret};
use lakeserve_physical_optimizer::{PhysicalOptimizerOptions, get_physical_optimizers};
use lakeserve_session::session_factory::SessionJobRunnerFactory;
use tokio::runtime::Handle;

const FILES: i64 = 8;
const ROWS: i64 = 20_000;

/// Writes, as table `t` of `dir`, `FILES` files of `ROWS` rows of `id`, `k` (`id` modulo 4,999),
/// `s` (a string of `id` modulo 7, null for 0) and `v` (`id`): every file holds rows of every group
/// by `k` and by `(k, s)`, so every worker reads rows of each.
fn write_table(dir: &std::path::Path) {
    let dir = dir.join("t");
    std::fs::create_dir_all(&dir).unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("k", DataType::Int64, false),
        Field::new("s", DataType::Utf8, true),
        Field::new("v", DataType::Int64, false),
    ]));
    for file in 0..FILES {
        // Interleaved across files, so each file has rows of every group.
        let ids = (0..ROWS).map(|row| row * FILES + file);
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from_iter_values(ids.clone())),
                Arc::new(Int64Array::from_iter_values(
                    ids.clone().map(|id| id % 4_999),
                )),
                Arc::new(StringArray::from_iter(
                    ids.clone()
                        .map(|id| (id % 7 != 0).then(|| format!("s{}", id % 7))),
                )),
                Arc::new(Int64Array::from_iter_values(ids)),
            ],
        )
        .unwrap();
        let path = dir.join(format!("{file}.parquet"));
        let mut writer =
            ArrowWriter::try_new(File::create(path).unwrap(), Arc::clone(&schema), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
    }
}

/// A coordinator with two workers that reach each other on this runtime, and the job runner of
/// a session on it.
async fn start_cluster() -> Box<dyn JobRunner> {
    let secret = Secret::new(b"a secret of the group limit cluster");
    let runtime = Handle::current();
    let (coordinator, address) = Coordinator::bind("127.0.0.1:0", secret.clone(), runtime.clone())
        .await
        .unwrap();
    let mut membership = coordinator.membership();
    for id in ["a", "b"] {
        let worker = SessionStateBuilder::new().with_default_features().build();
        tokio::spawn(run_worker(
            worker,
            WorkerOptions {
                id: id.to_string(),
                coordinators: vec![address.to_string()],
                secret: secret.clone(),
                mesh_address: "127.0.0.1:0".parse().unwrap(),
                compression: MeshCompression::None,
                connections_per_peer: 1,
                mesh: runtime.clone(),
                background: runtime.clone(),
            },
        ));
    }
    membership
        .wait_for(|membership| {
            membership.workers.len() == 2
                && membership.workers.iter().all(|w| !w.address.is_empty())
        })
        .await
        .unwrap();
    DistributedJobRunnerFactory::new(
        Some(Cluster::new(coordinator)),
        BackgroundOptions {
            runtime,
            scan_bytes_threshold: u64::MAX,
            max_waiting: 1,
        },
    )
    .create("session".to_string())
    .unwrap()
}

/// A session of the coordinator and its reads of the tables `t` and `d`.
#[derive(Clone)]
struct Session {
    ctx: SessionContext,
    t: DataFrame,
    d: DataFrame,
}

impl std::ops::Deref for Session {
    type Target = SessionContext;

    fn deref(&self) -> &SessionContext {
        &self.ctx
    }
}

/// A session of the coordinator, with the group limit among its rules, the tables `t` and `d`
/// of `dir`, and `settings`.
async fn session(dir: &std::path::Path, settings: &[(&str, &str)]) -> Session {
    let mut options = default_session_options();
    for (key, value) in settings {
        options.set(key, value).unwrap();
    }
    let config = SessionConfig::from(options).with_target_partitions(4);
    let rules = get_physical_optimizers(PhysicalOptimizerOptions {
        before_filter_pushdown: vec![Arc::new(GroupLimit)],
        ..Default::default()
    });
    let state = SessionStateBuilder::new()
        .with_config(config)
        .with_default_features()
        .with_physical_optimizer_rules(rules)
        .build();
    let ctx = SessionContext::new_with_state(state);
    let names = dir.join("d");
    if !names.exists() {
        write_names(&names);
    }
    let read = |table: std::path::PathBuf| {
        let ctx = ctx.clone();
        async move {
            ctx.read_parquet(table.to_str().unwrap(), ParquetReadOptions::default())
                .await
                .unwrap()
        }
    };
    Session {
        t: read(dir.join("t")).await,
        d: read(names).await,
        ctx,
    }
}

/// Writes a table of `d_id` 0 to 99 and `d_name`, its tens as a string.
fn write_names(dir: &std::path::Path) {
    std::fs::create_dir(dir).unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("d_id", DataType::Int64, false),
        Field::new("d_name", DataType::Utf8, false),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from_iter_values(0..100)),
            Arc::new(StringArray::from_iter_values(
                (0..100).map(|id| format!("n{}", id / 10)),
            )),
        ],
    )
    .unwrap();
    let mut writer = ArrowWriter::try_new(
        File::create(dir.join("names.parquet")).unwrap(),
        Arc::clone(&schema),
        None,
    )
    .unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

/// The rows of `batches` by the values of their first `keys` columns, each with the others.
fn by_group(batches: &[RecordBatch], keys: usize) -> HashMap<Vec<String>, Vec<String>> {
    let mut groups = HashMap::new();
    for batch in batches {
        for row in 0..batch.num_rows() {
            let values = batch
                .columns()
                .iter()
                .map(|column| array_value_to_string(column, row).unwrap())
                .collect::<Vec<_>>();
            let (key, rest) = values.split_at(keys);
            assert!(
                groups.insert(key.to_vec(), rest.to_vec()).is_none(),
                "a group twice: {key:?}"
            );
        }
    }
    groups
}

/// Runs the grouping of `grouped` under `LIMIT fetch OFFSET skip` on the cluster and checks
/// that it returns `expected` groups by its first `keys` columns, each with the aggregates that
/// all of its rows have; returns what EXPLAIN ANALYZE shows of its run.
async fn check(
    runner: &dyn JobRunner,
    ctx: &SessionContext,
    grouped: &DataFrame,
    (skip, fetch): (usize, usize),
    keys: usize,
    expected: usize,
) -> String {
    let truth = grouped.clone().collect().await.unwrap();
    let truth = by_group(&truth, keys);
    let limited = grouped.clone().limit(skip, Some(fetch)).unwrap();
    let plan = limited.clone().create_physical_plan().await.unwrap();
    let placed = runner.execute(ctx, Arc::clone(&plan)).await.unwrap();
    let batches = datafusion::physical_plan::common::collect(placed)
        .await
        .unwrap();
    let groups = by_group(&batches, keys);
    assert_eq!(groups.len(), expected, "{plan:?}");
    for (key, aggregates) in &groups {
        assert_eq!(
            truth.get(key),
            Some(aggregates),
            "group {key:?} of\n{}\n{}",
            DisplayableExecutionPlan::new(plan.as_ref()).indent(true),
            runner
                .explain(ctx, Arc::clone(&plan))
                .unwrap()
                .unwrap_or_default()
        );
    }
    // The plan runs again, the same way, for its measurements.
    let plan = limited.create_physical_plan().await.unwrap();
    let analyzed = runner.analyze(ctx, plan).await.unwrap();
    let mut shown = DisplayableExecutionPlan::with_metrics(analyzed.plan.as_ref())
        .indent(true)
        .to_string();
    if let Some(elsewhere) = analyzed.elsewhere {
        shown.push_str(&elsewhere);
    }
    shown
}

async fn table(ctx: &Session) -> DataFrame {
    ctx.t.clone()
}

/// The grouping of `t` by `groups` with `aggregates`.
async fn grouped(ctx: &Session, groups: Vec<Expr>, aggregates: Vec<Expr>) -> DataFrame {
    table(ctx).await.aggregate(groups, aggregates).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn group_limits_return_whole_groups_on_a_cluster() {
    let runner = start_cluster().await;
    let runner = runner.as_ref();
    let dir = tempfile::tempdir().unwrap();
    write_table(dir.path());
    let fan_out = [("lakeserve.distributed.single_worker_threshold", "0")];
    let ctx = session(dir.path(), &fan_out).await;
    let one = || count(lit(1));

    // A fanned-out plan admits the groups of a query of their keys, run first, on every worker.
    let by_k = grouped(
        &ctx,
        vec![col("k")],
        vec![one(), sum(col("v")), min(col("v")), max(col("id"))],
    )
    .await;
    let plan = by_k
        .clone()
        .limit(0, Some(10))
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    let local = collect(Arc::clone(&plan), ctx.task_ctx()).await.unwrap();
    assert_eq!(local.iter().map(RecordBatch::num_rows).sum::<usize>(), 10);
    let explained = runner.explain(&ctx, plan).unwrap().unwrap();
    assert!(
        explained.contains("admitted=[the keys of a query run first, if it finds enough]"),
        "{explained}"
    );
    let shown = check(runner, &ctx, &by_k, (0, 10), 1, 10).await;
    assert!(shown.contains("Job 1 of 2"), "{shown}");
    assert!(
        shown.contains("admitted=[the keys of a query run first]"),
        "{shown}"
    );
    // On the workers together, only the rows of the admitted groups (32 or 33 each) reached
    // the partial aggregations.
    let admitted_rows = shown
        .lines()
        .filter(|line| line.trim_start().starts_with("GroupLimitExec: limit=10"))
        .map(|line| {
            let rows = line.split("output_rows=").nth(1).unwrap();
            let end = rows.find(|c: char| !c.is_ascii_digit()).unwrap();
            rows[..end].parse::<usize>().unwrap()
        })
        .collect::<Vec<_>>();
    assert_eq!(admitted_rows.len(), 2, "{shown}");
    let admitted_rows = admitted_rows.iter().sum::<usize>();
    assert!((320..=330).contains(&admitted_rows), "{shown}");

    // Several keys, one of them null in some groups; one key with a null group; an offset.
    let by_k_s = grouped(&ctx, vec![col("k"), col("s")], vec![one(), sum(col("v"))]).await;
    check(runner, &ctx, &by_k_s, (0, 7), 2, 7).await;
    let by_s = grouped(&ctx, vec![col("s")], vec![one(), sum(col("v"))]).await;
    check(runner, &ctx, &by_s, (0, 3), 1, 3).await;
    let counts = grouped(&ctx, vec![col("k")], vec![one()]).await;
    check(runner, &ctx, &counts, (3, 5), 1, 5).await;
    // A filter below the grouping, and a grouping by an expression.
    let filtered = table(&ctx)
        .await
        .filter((col("v") % lit(3_i64)).eq(lit(1_i64)))
        .unwrap()
        .aggregate(vec![col("k") % lit(1000_i64)], vec![one(), sum(col("v"))])
        .unwrap();
    check(runner, &ctx, &filtered, (0, 20), 1, 20).await;

    // Through a join that builds its small side on every worker.
    let joined = |ctx: &Session| {
        let ctx = ctx.clone();
        async move {
            table(&ctx)
                .await
                .join_on(
                    ctx.d.clone(),
                    datafusion::common::JoinType::Inner,
                    [(col("k") % lit(100_i64)).eq(col("d_id"))],
                )
                .unwrap()
                .aggregate(vec![col("d_name"), col("k")], vec![one(), sum(col("v"))])
                .unwrap()
        }
    };
    let shown = check(runner, &ctx, &joined(&ctx).await, (0, 6), 2, 6).await;
    assert!(shown.contains("mode=CollectLeft"), "{shown}");
    assert!(shown.contains("Job 1 of 2"), "{shown}");

    // A join that exchanges both sides reads all of its input before its first row: the
    // aggregation builds every group.
    let partitioned = session(
        dir.path(),
        &[
            fan_out[0],
            (
                "datafusion.optimizer.hash_join_single_partition_threshold",
                "0",
            ),
            (
                "datafusion.optimizer.hash_join_single_partition_threshold_rows",
                "0",
            ),
        ],
    )
    .await;
    let shown = check(
        runner,
        &partitioned,
        &joined(&partitioned).await,
        (0, 6),
        2,
        6,
    )
    .await;
    assert!(shown.contains("mode=Partitioned"), "{shown}");
    assert!(!shown.contains("GroupLimitExec"), "{shown}");
    assert!(!shown.contains("Job 1 of 2"), "{shown}");

    // Fewer groups than the limit: the query of the keys finds fewer, and every group is
    // aggregated.
    let shown = check(runner, &ctx, &by_s, (0, 100), 1, 7).await;
    assert!(!shown.contains("GroupLimitExec"), "{shown}");
    // The coordinator remembers it: a grouping of the same rows takes its limit out without a
    // query of keys, whatever its limit, unless the session remembers nothing.
    let shown = check(runner, &ctx, &by_s, (0, 50), 1, 7).await;
    assert!(!shown.contains("Job 1 of 2"), "{shown}");
    let forgetful = session(
        dir.path(),
        &[
            fan_out[0],
            ("lakeserve.distributed.group_limit_key_memory_secs", "0"),
        ],
    )
    .await;
    let by_s_again = grouped(&forgetful, vec![col("s")], vec![one(), sum(col("v"))]).await;
    let shown = check(runner, &forgetful, &by_s_again, (0, 50), 1, 7).await;
    assert!(shown.contains("Job 1 of 2"), "{shown}");

    // Without the query of the keys, a fanned-out plan builds every group.
    let ctx = session(
        dir.path(),
        &[
            fan_out[0],
            ("lakeserve.distributed.group_limit_key_query", "false"),
        ],
    )
    .await;
    let by_k = grouped(&ctx, vec![col("k")], vec![one(), sum(col("v"))]).await;
    let shown = check(runner, &ctx, &by_k, (0, 10), 1, 10).await;
    assert!(!shown.contains("GroupLimitExec"), "{shown}");

    // A plan that runs whole on one worker admits the groups its partitions see there. The
    // fanned-out runs above left its ranges with their owners, which would spread it over them.
    let ctx = session(
        dir.path(),
        &[("lakeserve.distributed.spread_by_cost", "false")],
    )
    .await;
    let by_k = grouped(&ctx, vec![col("k")], vec![one(), sum(col("v"))]).await;
    let plan = by_k
        .clone()
        .limit(0, Some(10))
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    let explained = runner.explain(&ctx, plan).unwrap().unwrap();
    assert!(
        explained.contains("GroupLimitExec: limit=10"),
        "{explained}"
    );
    assert!(!explained.contains("admitted="), "{explained}");
    let shown = check(runner, &ctx, &by_k, (0, 10), 1, 10).await;
    assert!(!shown.contains("Job 1 of 2"), "{shown}");
    assert!(shown.contains("GroupLimitExec: limit=10"), "{shown}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_keys_of_admitted_groups_are_typed_as_their_groups() {
    let runner = start_cluster().await;
    let dir = tempfile::tempdir().unwrap();
    write_table(dir.path());
    let ctx = session(
        dir.path(),
        &[("lakeserve.distributed.single_worker_threshold", "0")],
    )
    .await;
    // Groups by a cast and by a string function, whose keys travel to the workers.
    let groups = vec![
        cast(col("k"), DataType::Int32).alias("ki"),
        upper(col("s")).alias("u"),
    ];
    let frame = grouped(&ctx, groups, vec![count(lit(1)).alias("c")]).await;
    let shown = check(runner.as_ref(), &ctx, &frame, (0, 4), 2, 4).await;
    assert!(
        shown.contains("admitted=[the keys of a query run first]"),
        "{shown}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn explain_analyze_leaves_out_a_query_of_keys_that_ran_out_of_time() {
    let runner = start_cluster().await;
    let dir = tempfile::tempdir().unwrap();
    write_table(dir.path());
    let ctx = session(
        dir.path(),
        &[
            ("lakeserve.distributed.single_worker_threshold", "0"),
            ("lakeserve.distributed.group_limit_key_query_ms", "1"),
            // Each query of keys runs, rather than the outcome of the first.
            ("lakeserve.distributed.group_limit_key_memory_secs", "0"),
        ],
    )
    .await;
    let by_k = grouped(&ctx, vec![col("k")], vec![count(lit(1)), sum(col("v"))]).await;
    // The query of keys stops after a millisecond: every group is aggregated, and the analysis
    // shows the plan that ran, without waiting for the metrics of the stages it stopped. A
    // runtime too busy to fire the timer can let the query finish first, and its keys are then
    // used, as they should be: such a run says nothing of a stopped query, so try again.
    let mut stopped = None;
    for _ in 0..5 {
        let started = std::time::Instant::now();
        let shown = check(runner.as_ref(), &ctx, &by_k, (0, 10), 1, 10).await;
        if !shown.contains("Job 1 of 2") {
            stopped = Some((shown, started.elapsed()));
            break;
        }
    }
    assert!(
        stopped.is_some(),
        "the query of keys finished within its millisecond in every one of five runs"
    );
    let (shown, elapsed) = stopped.unwrap();
    assert!(!shown.contains("GroupLimitExec"), "{shown}");
    assert!(elapsed < std::time::Duration::from_secs(4), "{elapsed:?}");
}
