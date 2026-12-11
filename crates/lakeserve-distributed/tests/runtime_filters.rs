//! Runtime filters that producers apply in their scans: a join above an exchange whose build side
//! is small and reads no exchange fills the join's dynamic filter in the scans of the exchange's
//! producers, which then read only the rows that can match; so does a partitioned join whose
//! build side is small, each scan row tested in the part of the filter of the worker that owns its
//! exchange partition. The query returns what it returns in one process.

#![expect(clippy::unwrap_used)]

mod common;

use std::collections::HashMap;
use std::fs::File;
use std::path::Path;
use std::sync::Arc;

use common::{background, start_cluster, write_table};
use datafusion::arrow::array::{ArrayRef, Int32Array, Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::common::JoinType;
use datafusion::functions_aggregate::expr_fn::sum;
use datafusion::logical_expr::col;
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::common::collect;
use datafusion::prelude::{ParquetReadOptions, SessionConfig, SessionContext};
use lakeserve_common_datafusion::session::job::JobRunner;
use lakeserve_distributed::DistributedJobRunnerFactory;
use lakeserve_execution::options::default_session_options;
use lakeserve_session::session_factory::SessionJobRunnerFactory;

/// The rows of the fact table: 40 files of 10,000, `id` 0 to 399,999.
const FACT_ROWS: usize = 400_000;

/// A session whose queries fan out over the workers and whose producers wait `scan_wait_ms` for
/// runtime filters before they scan.
fn session(scan_wait_ms: u64) -> SessionContext {
    session_with(scan_wait_ms, &[])
}

/// [`session`], with the session options `more`.
fn session_with(scan_wait_ms: u64, more: &[(&str, &str)]) -> SessionContext {
    let mut options = default_session_options();
    // Runtime filters summarize their keys, as the server's configuration has them do.
    options.optimizer.hash_join_key_summary_pushdown = true;
    for (option, value) in more {
        options.set(option, value).unwrap();
    }
    options
        .set("lakeserve.distributed.single_worker_threshold", "0")
        .unwrap();
    options
        .set(
            "lakeserve.distributed.runtime_filter_scan_wait_ms",
            &scan_wait_ms.to_string(),
        )
        .unwrap();
    // The scans test each row while they decode, as the server's adaptive row filters do for a
    // filter that rules out most rows.
    options.execution.parquet.pushdown_filters = true;
    SessionContext::new_with_config(SessionConfig::from(options))
}

/// SELECT a.id, a.s FROM (SELECT id, sum(k) AS s FROM f GROUP BY id) a JOIN d ON a.id = d.dk, of
/// the fact table `f`, the Parquet files under `fact`, and `d`, ids 1, 2 and 3 of it in memory:
/// the producers that scan `f` hash its rows by `id` to the workers that aggregate them and join
/// the sums with `d`, a build side that reads no exchange.
async fn plan(ctx: &SessionContext, fact: &str) -> Arc<dyn ExecutionPlan> {
    let schema = Arc::new(Schema::new(vec![Field::new("dk", DataType::Int64, false)]));
    let keys = RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1, 2, 3]))]);
    ctx.read_parquet(fact, ParquetReadOptions::default())
        .await
        .unwrap()
        .aggregate(vec![col("id")], vec![sum(col("k")).alias("s")])
        .unwrap()
        .join(
            ctx.read_batch(keys.unwrap()).unwrap(),
            JoinType::Inner,
            &["id"],
            &["dk"],
            None,
        )
        .unwrap()
        .select(vec![col("id"), col("s")])
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap()
}

/// The sorted rows that `runner` returns for the query.
async fn rows(runner: &dyn JobRunner, ctx: &SessionContext, fact: &str) -> Vec<String> {
    let batches = collect(runner.execute(ctx, plan(ctx, fact).await).await.unwrap())
        .await
        .unwrap();
    let mut rows: Vec<String> = pretty_format_batches(&batches)
        .unwrap()
        .to_string()
        .lines()
        .filter(|line| line.starts_with("| "))
        .map(str::to_string)
        .collect();
    rows.sort();
    rows
}

/// The rows that the producers' scans of `f` returned, by what EXPLAIN ANALYZE shows of the
/// stages, and the stages.
async fn rows_scanned(runner: &dyn JobRunner, ctx: &SessionContext, fact: &str) -> (usize, String) {
    let analyzed = runner.analyze(ctx, plan(ctx, fact).await).await.unwrap();
    let stages = analyzed.elsewhere.unwrap();
    let scanned = stages
        .lines()
        .filter(|line| line.contains("DataSourceExec") && line.contains(".parquet"))
        .filter_map(|line| {
            let rows = line.split("output_rows=").nth(1)?;
            let rows: String = rows
                .chars()
                .take_while(|c| *c != ',' && *c != ']')
                .collect();
            parse_rows(rows.trim())
        })
        .sum();
    (scanned, stages)
}

/// `1.2 K` and the like, as a number of rows.
fn parse_rows(text: &str) -> Option<usize> {
    let (number, scale) = match text.split_once(' ') {
        Some((number, "K")) => (number, 1e3),
        Some((number, "M")) => (number, 1e6),
        Some(_) => return None,
        None => (text, 1.0),
    };
    Some((number.parse::<f64>().ok()? * scale).round() as usize)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn producers_scan_only_the_rows_a_small_build_side_can_match() {
    let fact = tempfile::tempdir().unwrap();
    write_table(fact.path(), 40);
    let fact = fact.path().to_str().unwrap();

    let local = DistributedJobRunnerFactory::new(None, background())
        .create("session".to_string())
        .unwrap();
    let expected = rows(local.as_ref(), &session(0), fact).await;
    // The header and the rows of ids 1 to 3.
    assert_eq!(expected.len(), 4, "{expected:#?}");

    let (clustered, _cluster) = start_cluster(2).await;
    for wait_ms in [0, 10_000] {
        let ctx = session(wait_ms);
        assert_eq!(
            rows(clustered.as_ref(), &ctx, fact).await,
            expected,
            "wait {wait_ms} ms"
        );
        let (scanned, stages) = rows_scanned(clustered.as_ref(), &ctx, fact).await;
        assert!(stages.contains("Exchange 1 written by"), "{stages}");
        match wait_ms {
            // Without the wait, the scans read every row, and the writers drop those that
            // cannot match.
            0 => assert_eq!(scanned, FACT_ROWS, "{stages}"),
            // With it, the scans return only the rows of ids 1 to 3.
            _ => assert_eq!(scanned, 3, "{stages}"),
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_coordinator_places_a_filter_in_scans_that_no_dynamic_filter_reached() {
    let fact = tempfile::tempdir().unwrap();
    write_table(fact.path(), 40);
    let fact = fact.path().to_str().unwrap();
    // The join hands no dynamic filter to the scans under its probe side.
    let no_pushdown = (
        "datafusion.optimizer.enable_join_dynamic_filter_pushdown",
        "false",
    );
    let local = DistributedJobRunnerFactory::new(None, background())
        .create("session".to_string())
        .unwrap();
    let expected = rows(local.as_ref(), &session_with(0, &[no_pushdown]), fact).await;
    assert_eq!(expected.len(), 4, "{expected:#?}");

    let (clustered, _cluster) = start_cluster(2).await;
    for inject in ["false", "true"] {
        let ctx = session_with(
            10_000,
            &[
                no_pushdown,
                ("lakeserve.distributed.runtime_filter_scan_inject", inject),
            ],
        );
        assert_eq!(
            rows(clustered.as_ref(), &ctx, fact).await,
            expected,
            "inject {inject}"
        );
        let (scanned, stages) = rows_scanned(clustered.as_ref(), &ctx, fact).await;
        match inject {
            // Only the writers drop the rows that cannot match.
            "false" => assert_eq!(scanned, FACT_ROWS, "{stages}"),
            // The scans read the filter the coordinator placed in them.
            _ => assert_eq!(scanned, 3, "{stages}"),
        }
    }
}

/// The probe table of the partitioned joins: 20 files of 10,000 rows, `id` 0 to 199,999.
const PROBE_FILES: i64 = 20;
const PROBE_ROWS: usize = 200_000;
/// The rows of the build table: 2,000 keys and 20 rows without one.
const BUILD_ROWS: i64 = 2_020;

/// The probe table's `k1` of row `id`: each of 0 to 49,999 four times, NULL in one row of 1,000
/// (rows that would match a build key).
fn probe_k1(id: i64) -> Option<i64> {
    (id % 1_000 != 0).then_some(id % 50_000)
}

/// The probe table's `k2` of row `id`: one of three strings, NULL in one row of 1,013.
fn probe_k2(id: i64) -> Option<String> {
    (id % 1_013 != 7).then(|| format!("s{}", id % 3))
}

/// The build table's `dk1` of row `i`, a 32-bit integer joined to the 64-bit `k1`: every 25th
/// key of the probe table, 2,000 keys spread over every exchange partition, then NULLs.
fn build_k1(i: i64) -> Option<i32> {
    (i < 2_000).then(|| (i * 25) as i32)
}

/// The build table's `dk2` of row `i`, NULL in one row of 97.
fn build_k2(i: i64) -> Option<String> {
    (i % 97 != 5).then(|| format!("s{}", i % 3))
}

fn write_parquet(path: &Path, batch: &RecordBatch) {
    let mut writer =
        ArrowWriter::try_new(File::create(path).unwrap(), batch.schema(), None).unwrap();
    writer.write(batch).unwrap();
    writer.close().unwrap();
}

/// Writes the probe table, `k1`, `k2` and `id`, into `dir`, as `fact-<n>.parquet`.
fn write_probe_table(dir: &Path) {
    for file in 0..PROBE_FILES {
        let ids = (file * 10_000)..((file + 1) * 10_000);
        let k1: Vec<Option<i64>> = ids.clone().map(probe_k1).collect();
        let k2: Vec<Option<String>> = ids.clone().map(probe_k2).collect();
        let batch = RecordBatch::try_from_iter([
            ("k1", Arc::new(Int64Array::from(k1)) as ArrayRef),
            ("k2", Arc::new(StringArray::from(k2)) as ArrayRef),
            (
                "id",
                Arc::new(Int64Array::from_iter_values(ids)) as ArrayRef,
            ),
        ])
        .unwrap();
        write_parquet(&dir.join(format!("fact-{file}.parquet")), &batch);
    }
}

/// Writes the build table, `dk1`, `dk2` and `di`, into `dir`, as `dim.parquet`.
fn write_build_table(dir: &Path) {
    let rows = 0..BUILD_ROWS;
    let dk1: Vec<Option<i32>> = rows.clone().map(build_k1).collect();
    let dk2: Vec<Option<String>> = rows.clone().map(build_k2).collect();
    let batch = RecordBatch::try_from_iter([
        ("dk1", Arc::new(Int32Array::from(dk1)) as ArrayRef),
        ("dk2", Arc::new(StringArray::from(dk2)) as ArrayRef),
        (
            "di",
            Arc::new(Int64Array::from_iter_values(rows)) as ArrayRef,
        ),
    ])
    .unwrap();
    write_parquet(&dir.join("dim.parquet"), &batch);
}

/// The partitioned joins of the build table `d` with the probe table `f`.
#[derive(Debug, Clone, Copy)]
enum Join {
    /// `d JOIN f ON d.dk1 = f.k1`
    OneKey,
    /// `d JOIN f ON d.dk1 = f.k1 AND d.dk2 = f.k2`
    TwoKeys,
    /// `d LEFT JOIN f ON d.dk1 = f.k1 AND d.dk2 = f.k2`: every build row, matched or not.
    TwoKeysLeft,
    /// `d RIGHT JOIN f ON d.dk1 = f.k1`: every probe row, matched or not, so that no filter may
    /// drop one.
    OneKeyRight,
}

impl Join {
    /// The rows the join returns, and the probe rows that match a build row, computed from the
    /// tables' columns: NULL keys match nothing.
    fn expected(self) -> (usize, usize) {
        let mut by_k1: HashMap<i64, Vec<i64>> = HashMap::new();
        for i in 0..BUILD_ROWS {
            if let Some(k1) = build_k1(i) {
                by_k1.entry(i64::from(k1)).or_default().push(i);
            }
        }
        let mut matches_of_build = vec![0usize; BUILD_ROWS as usize];
        let (mut pairs, mut matched) = (0, 0);
        for id in 0..PROBE_ROWS as i64 {
            let Some(k1) = probe_k1(id) else {
                continue;
            };
            let k2 = probe_k2(id);
            let mut any = false;
            for &i in by_k1.get(&k1).into_iter().flatten() {
                let equal = match self {
                    Self::OneKey | Self::OneKeyRight => true,
                    Self::TwoKeys | Self::TwoKeysLeft => {
                        k2.is_some() && build_k2(i).is_some() && build_k2(i) == k2
                    }
                };
                if equal {
                    matches_of_build[i as usize] += 1;
                    pairs += 1;
                    any = true;
                }
            }
            matched += usize::from(any);
        }
        let unmatched_build = matches_of_build.iter().filter(|&&m| m == 0).count();
        match self {
            Self::OneKey | Self::TwoKeys => (pairs, matched),
            Self::TwoKeysLeft => (pairs + unmatched_build, matched),
            Self::OneKeyRight => (pairs + PROBE_ROWS - matched, matched),
        }
    }
}

/// A session whose queries fan out over the workers, whose hash joins are all partitioned, and
/// whose producers wait `wait_ms` for a partitioned join's filter of at most `max_rows` build
/// rows (the default if `None`), with summaries or not.
fn partitioned_session(wait_ms: u64, max_rows: Option<usize>) -> SessionContext {
    partitioned_session_with(wait_ms, max_rows, &[])
}

/// [`partitioned_session`], with the session options `more`.
fn partitioned_session_with(
    wait_ms: u64,
    max_rows: Option<usize>,
    more: &[(&str, &str)],
) -> SessionContext {
    let mut options = default_session_options();
    for (option, value) in more {
        options.set(option, value).unwrap();
    }
    let mut set = |option: &str, value: &str| options.set(option, value).unwrap();
    set("lakeserve.distributed.single_worker_threshold", "0");
    // No build side is collected, by DataFusion's thresholds or by the cluster's pricing.
    set(
        "datafusion.optimizer.hash_join_single_partition_threshold",
        "0",
    );
    set(
        "datafusion.optimizer.hash_join_single_partition_threshold_rows",
        "0",
    );
    set("lakeserve.distributed.costed_join_distribution", "false");
    set("lakeserve.distributed.adaptive_join_distribution", "false");
    set(
        "lakeserve.distributed.runtime_filter_scan_partitioned_wait_ms",
        &wait_ms.to_string(),
    );
    // However the join's filter is summarized: a wait of 1 ms stays one that the filter most
    // likely misses.
    set(
        "lakeserve.distributed.runtime_filter_scan_summary_wait_ms",
        &wait_ms.to_string(),
    );
    if let Some(max_rows) = max_rows {
        set(
            "lakeserve.distributed.runtime_filter_scan_partitioned_max_rows",
            &max_rows.to_string(),
        );
    }
    // The join is planned over exchanges whatever the host's cores.
    options.execution.target_partitions = 4;
    // The scans test each row while they decode.
    options.execution.parquet.pushdown_filters = true;
    SessionContext::new_with_config(SessionConfig::from(options))
}

/// The plan of `join` of the build table under `build` with the probe table under `probe`.
async fn join_plan(
    ctx: &SessionContext,
    join: Join,
    build: &str,
    probe: &str,
) -> Arc<dyn ExecutionPlan> {
    let d = ctx
        .read_parquet(build, ParquetReadOptions::default())
        .await
        .unwrap();
    let f = ctx
        .read_parquet(probe, ParquetReadOptions::default())
        .await
        .unwrap();
    let joined = match join {
        Join::OneKey => d.join(f, JoinType::Inner, &["dk1"], &["k1"], None),
        Join::TwoKeys => d.join(f, JoinType::Inner, &["dk1", "dk2"], &["k1", "k2"], None),
        Join::TwoKeysLeft => d.join(f, JoinType::Left, &["dk1", "dk2"], &["k1", "k2"], None),
        Join::OneKeyRight => d.join(f, JoinType::Right, &["dk1"], &["k1"], None),
    };
    joined
        .unwrap()
        .select(vec![
            col("dk1"),
            col("dk2"),
            col("di"),
            col("k1"),
            col("k2"),
            col("id"),
        ])
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap()
}

/// The sorted rows, without the header, that `runner` returns for `join`.
async fn joined_rows(
    runner: &dyn JobRunner,
    ctx: &SessionContext,
    join: Join,
    (build, probe): (&str, &str),
) -> Vec<String> {
    let plan = join_plan(ctx, join, build, probe).await;
    let batches = collect(runner.execute(ctx, plan).await.unwrap())
        .await
        .unwrap();
    let mut rows: Vec<String> = pretty_format_batches(&batches)
        .unwrap()
        .to_string()
        .lines()
        .filter(|line| line.starts_with("| "))
        .skip(1)
        .map(str::to_string)
        .collect();
    rows.sort();
    rows
}

/// The number of rows that `runner` returns for `join`.
async fn joined_row_count(
    runner: &dyn JobRunner,
    ctx: &SessionContext,
    join: Join,
    (build, probe): (&str, &str),
) -> usize {
    let plan = join_plan(ctx, join, build, probe).await;
    let batches = collect(runner.execute(ctx, plan).await.unwrap())
        .await
        .unwrap();
    batches.iter().map(RecordBatch::num_rows).sum()
}

/// The rows that the producers' scans of the probe table returned for `join`, by what EXPLAIN
/// ANALYZE shows of the stages, and the stages.
async fn probe_rows_scanned(
    runner: &dyn JobRunner,
    ctx: &SessionContext,
    join: Join,
    (build, probe): (&str, &str),
) -> (usize, String) {
    let plan = join_plan(ctx, join, build, probe).await;
    let stages = runner.analyze(ctx, plan).await.unwrap().elsewhere.unwrap();
    let scanned = stages
        .lines()
        .filter(|line| line.contains("DataSourceExec") && line.contains("fact-"))
        .filter_map(|line| {
            let rows = line.split("output_rows=").nth(1)?;
            let rows: String = rows
                .chars()
                .take_while(|c| *c != ',' && *c != ']')
                .collect();
            parse_rows(rows.trim())
        })
        .sum();
    (scanned, stages)
}

/// Whether `stages` ran the join partitioned over exchanges, not collected.
fn ran_partitioned(stages: &str) -> bool {
    stages.contains("HashJoinExec: mode=Partitioned")
        && !stages.contains("mode=CollectLeft")
        && stages.contains("written by worker")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn producers_of_a_partitioned_join_drop_in_their_scans_only_rows_without_a_match() {
    let (build, probe) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    write_build_table(build.path());
    write_probe_table(probe.path());
    let tables = (
        build.path().to_str().unwrap(),
        probe.path().to_str().unwrap(),
    );
    let local = DistributedJobRunnerFactory::new(None, background())
        .create("session".to_string())
        .unwrap();
    let (clustered, _cluster) = start_cluster(2).await;
    for join in [Join::OneKey, Join::TwoKeys, Join::TwoKeysLeft] {
        // In one process, the join returns the rows the tables' columns give.
        let (rows, matched) = join.expected();
        let expected =
            joined_rows(local.as_ref(), &partitioned_session(0, None), join, tables).await;
        assert_eq!(expected.len(), rows, "{join:?} in one process");
        // On two workers, without the scans' filter, with one that is most likely late, and
        // with one the producers wait for: the same rows.
        for wait_ms in [0, 1, 10_000] {
            let ctx = partitioned_session(wait_ms, None);
            let clustered_rows = joined_rows(clustered.as_ref(), &ctx, join, tables).await;
            assert!(
                clustered_rows == expected,
                "{join:?}, wait {wait_ms} ms: {} rows on two workers, {} in one process",
                clustered_rows.len(),
                expected.len()
            );
        }
        for wait_ms in [0, 10_000] {
            let ctx = partitioned_session(wait_ms, None);
            let (scanned, stages) =
                probe_rows_scanned(clustered.as_ref(), &ctx, join, tables).await;
            assert!(ran_partitioned(&stages), "{join:?}:\n{stages}");
            match wait_ms {
                // The scans read every row, and the writers drop those that cannot match.
                0 => assert_eq!(scanned, PROBE_ROWS, "{join:?}:\n{stages}"),
                // The scans keep every row that matches, and of the others only the Bloom
                // filters' false positives.
                _ => assert!(
                    matched <= scanned && scanned < PROBE_ROWS / 4,
                    "{join:?}: scanned {scanned} rows, {matched} match:\n{stages}"
                ),
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn producers_of_a_partitioned_join_with_a_large_build_side_scan_every_row() {
    let (build, probe) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    write_build_table(build.path());
    write_probe_table(probe.path());
    let tables = (
        build.path().to_str().unwrap(),
        probe.path().to_str().unwrap(),
    );
    let (rows, _) = Join::OneKey.expected();
    let (clustered, _cluster) = start_cluster(2).await;
    // The build side's 2,020 rows are past the bound: however long the producers would wait,
    // they do not, and the writers alone apply the filter.
    let ctx = partitioned_session(10_000, Some(100));
    let joined = joined_rows(clustered.as_ref(), &ctx, Join::OneKey, tables).await;
    assert_eq!(joined.len(), rows);
    let (scanned, stages) =
        probe_rows_scanned(clustered.as_ref(), &ctx, Join::OneKey, tables).await;
    assert!(ran_partitioned(&stages), "{stages}");
    assert_eq!(scanned, PROBE_ROWS, "{stages}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn producers_of_a_partitioned_join_that_keeps_every_probe_row_scan_every_row() {
    let (build, probe) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    write_build_table(build.path());
    write_probe_table(probe.path());
    let tables = (
        build.path().to_str().unwrap(),
        probe.path().to_str().unwrap(),
    );
    let (rows, _) = Join::OneKeyRight.expected();
    let local = DistributedJobRunnerFactory::new(None, background())
        .create("session".to_string())
        .unwrap();
    let ctx = partitioned_session(10_000, None);
    assert_eq!(
        joined_row_count(local.as_ref(), &ctx, Join::OneKeyRight, tables).await,
        rows
    );
    // The join returns the probe rows without a match: neither the scans nor the writers may
    // drop one, however long the producers would wait.
    let (clustered, _cluster) = start_cluster(2).await;
    assert_eq!(
        joined_row_count(clustered.as_ref(), &ctx, Join::OneKeyRight, tables).await,
        rows
    );
    let (scanned, stages) =
        probe_rows_scanned(clustered.as_ref(), &ctx, Join::OneKeyRight, tables).await;
    assert!(ran_partitioned(&stages), "{stages}");
    assert_eq!(scanned, PROBE_ROWS, "{stages}");
}

/// A partitioned join whose outputs help each other with the probe rows of a large partition.
const STEAL_JOINS: [(&str, &str); 2] = [
    ("lakeserve.distributed.steal_partitioned_joins", "true"),
    ("lakeserve.reuse.enabled", "false"),
];

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn joins_whose_outputs_steal_probe_rows_return_the_partitioned_rows() {
    let (build, probe) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    write_build_table(build.path());
    write_probe_table(probe.path());
    let tables = (
        build.path().to_str().unwrap(),
        probe.path().to_str().unwrap(),
    );
    let local = DistributedJobRunnerFactory::new(None, background())
        .create("session".to_string())
        .unwrap();
    let (clustered, _cluster) = start_cluster(2).await;
    for join in [
        Join::OneKey,
        Join::TwoKeys,
        Join::TwoKeysLeft,
        Join::OneKeyRight,
    ] {
        let (rows, matched) = join.expected();
        let expected =
            joined_rows(local.as_ref(), &partitioned_session(0, None), join, tables).await;
        assert_eq!(expected.len(), rows, "{join:?} in one process");
        for wait_ms in [0, 1, 10_000] {
            let ctx = partitioned_session_with(wait_ms, None, &STEAL_JOINS);
            let clustered_rows = joined_rows(clustered.as_ref(), &ctx, join, tables).await;
            assert!(
                clustered_rows == expected,
                "{join:?}, wait {wait_ms} ms: {} rows on two workers, {} in one process",
                clustered_rows.len(),
                expected.len()
            );
        }
        let ctx = partitioned_session_with(10_000, None, &STEAL_JOINS);
        let (scanned, stages) = probe_rows_scanned(clustered.as_ref(), &ctx, join, tables).await;
        // A join that keeps its build rows emits them once its probe ends: it keeps its
        // partitions. The others run the partitioned join under outputs that help each other.
        match join {
            Join::TwoKeysLeft => {
                assert!(ran_partitioned(&stages), "{join:?}:\n{stages}");
                assert!(!stages.contains("StealJoinExec"), "{join:?}:\n{stages}");
            }
            _ => {
                assert!(
                    stages.contains("StealJoinExec: partitions=")
                        && stages.contains("HashJoinExec: mode=Partitioned")
                        && stages.contains("written by worker"),
                    "{join:?}:\n{stages}"
                );
            }
        }
        // The producers still apply the join's filter, by the parts of the workers that own
        // the partitions, except to a join that keeps every probe row.
        match join {
            Join::OneKeyRight => assert_eq!(scanned, PROBE_ROWS, "{join:?}:\n{stages}"),
            _ => assert!(
                matched <= scanned && scanned < PROBE_ROWS / 4,
                "{join:?}: scanned {scanned} rows, {matched} match:\n{stages}"
            ),
        }
    }
}
