//! Selective and broad aggregate builds against a range-clustered Parquet probe.
//! Keep the counter checks in one test, as the coordinator counters are process-wide.
#![expect(clippy::unwrap_used)]

mod common;

use std::sync::atomic::Ordering;
use std::time::Instant;

use common::{start_cluster, write_table};
use datafusion::common::JoinType;
use datafusion::physical_plan::common::collect;
use datafusion::prelude::{ParquetReadOptions, SessionConfig, SessionContext, col, lit};
use lakeserve_distributed::JOIN_PRUNING;
use lakeserve_execution::options::default_session_options;

const FILES: u64 = 192;

fn counters() -> [u64; 8] {
    [
        &JOIN_PRUNING.build_once_selected,
        &JOIN_PRUNING.joins_evaluated,
        &JOIN_PRUNING.joins_abandoned,
        &JOIN_PRUNING.joins_summary_only,
        &JOIN_PRUNING.units_pruned_bounds,
        &JOIN_PRUNING.plans_rejected,
        &JOIN_PRUNING.scans_considered,
        &JOIN_PRUNING.scans_cost_limited,
    ]
    .map(|value| value.load(Ordering::Relaxed))
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Build {
    Once,
    Adapt,
    Capped,
}

fn session(enabled: bool, build: Build) -> SessionContext {
    let mut options = default_session_options();
    options.optimizer.hash_join_key_summary_pushdown = true;
    options.execution.target_partitions = 4;
    options.execution.parquet.pushdown_filters = true;
    // Exercise cluster placement and build sharing with a small local fixture.
    let mut set = |key, value| options.set(key, value).unwrap();
    set("lakeserve.distributed.single_worker_threshold", "0");
    set("lakeserve.distributed.build_once_min_bytes", "0");
    set("lakeserve.reuse.enabled", "false");
    if !enabled {
        set("lakeserve.distributed.prune_evaluated_builds", "false");
    }
    if build == Build::Adapt {
        set("lakeserve.distributed.adaptive_join_min_probe_bytes", "0");
        set("lakeserve.distributed.costed_join_distribution", "false");
    }
    if build == Build::Capped {
        set(
            "lakeserve.distributed.join_pruning_share_up_to_collected",
            "false",
        );
        set("lakeserve.distributed.join_pruning_max_build_rows", "1");
    }
    SessionContext::new_with_config(SessionConfig::from(options))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn prune_only_from_kept_builds() {
    // The same 200 keys fit in one file or span nearly every file. A capped
    // build must be abandoned, without collecting a summary.
    compare(
        &[
            (1, Build::Once),
            (1, Build::Adapt),
            (9500, Build::Once),
            (1, Build::Capped),
        ],
        1,
    )
    .await;
}

/// One warmup pair followed by ten alternating pairs, on both sides of the cost cutoff.
/// Run with --ignored --nocapture and compare execution times within each pair.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "timing comparison on two workers"]
async fn measure_pruning_evaluated_builds() {
    let layouts = [1, 1200, 2400, 4650, 5100, 9500].map(|stride| (stride, Build::Once));
    compare(&layouts, 11).await;
}

async fn compare(layouts: &[(i64, Build)], rounds: usize) {
    let build = tempfile::tempdir().unwrap();
    let probe = tempfile::tempdir().unwrap();
    write_table(build.path(), 1);
    write_table(probe.path(), FILES as i64);
    let (runner, _cluster) = start_cluster(2).await;

    for &(stride, mode) in layouts {
        for round in 0..rounds {
            for enabled in [round % 2 == 1, round % 2 == 0] {
                let ctx = session(enabled, mode);
                // For the adaptive case, plan exchanges on both sides, then execute
                // with the normal collection budget, as for an overestimated build.
                let planning = if mode == Build::Adapt {
                    let mut config = ctx.state().config().clone();
                    let opt = &mut config.options_mut().optimizer;
                    opt.hash_join_single_partition_threshold = 0;
                    opt.hash_join_single_partition_threshold_rows = 0;
                    SessionContext::new_with_config(config)
                } else {
                    ctx.clone()
                };
                let read = |path| planning.read_parquet(path, ParquetReadOptions::default());
                let data = read(build.path().to_str().unwrap()).await.unwrap();
                let dimension = if mode == Build::Adapt {
                    data.filter(col("id").lt(lit(200_i64)))
                        .unwrap()
                        .select(vec![col("id").alias("dk")])
                        .unwrap()
                } else {
                    data.select(vec![(col("id") % lit(200_i64)).alias("g")])
                        .unwrap()
                        .aggregate(vec![col("g")], vec![])
                        .unwrap()
                        .select(vec![(col("g") * lit(stride)).alias("dk")])
                        .unwrap()
                };
                let fact = read(probe.path().to_str().unwrap()).await.unwrap();
                let plan = dimension
                    .join(fact, JoinType::Inner, &["dk"], &["id"], None)
                    .unwrap()
                    .select(vec![col("id")])
                    .unwrap()
                    .create_physical_plan()
                    .await
                    .unwrap();
                let before = counters();
                let start = Instant::now();
                let batches = collect(runner.execute(&ctx, plan).await.unwrap())
                    .await
                    .unwrap();
                let elapsed = start.elapsed();
                let mut delta = counters();
                for (value, old) in delta.iter_mut().zip(before) {
                    *value -= old;
                }
                let capped = mode == Build::Capped;
                // Each file holds 10,000 consecutive ids and every stride is below 10,000.
                let hit = (199 * stride / 10_000 + 1) as u64;
                let dropped = if enabled && !capped && hit <= FILES / 2 {
                    FILES - hit
                } else {
                    0
                };
                eprintln!(
                    "stride={stride} mode={mode:?} round={round} enabled={enabled} us={} dropped={}",
                    elapsed.as_micros(),
                    delta[4]
                );
                assert_eq!(
                    delta,
                    [
                        u64::from(mode != Build::Adapt),
                        u64::from(!capped),
                        u64::from(capped),
                        0,
                        dropped,
                        0,
                        u64::from(enabled && !capped),
                        u64::from(enabled && !capped && dropped == 0),
                    ]
                );
                let mut got = vec![];
                for batch in batches {
                    let ids = batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<datafusion::arrow::array::Int64Array>()
                        .unwrap();
                    got.extend_from_slice(ids.values());
                }
                got.sort_unstable();
                assert_eq!(got, (0..200).map(|i| i * stride).collect::<Vec<_>>());
            }
        }
    }
}
