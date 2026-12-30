//! One suite of queries in every topology a query runs in: whole in one process, whole on one
//! worker, and split over two. Each query returns the same rows in all of them, and where it runs
//! has the property its case states, unless the ledger of known gaps says otherwise.
//!
//! The ledger is a list of expected failures: the test fails for a property that breaks and is not
//! in it, and for one in it that holds, so that closing a gap means removing its entry.

#![expect(clippy::unwrap_used, clippy::panic)]

mod common;
#[path = "topology_parity/extensions.rs"]
mod extensions;
#[path = "topology_parity/scan_filters.rs"]
mod scan_filters;

use std::sync::Arc;

use common::{background, start_cluster, write_table};
use datafusion::arrow::array::{Int64Array, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::common::JoinType;
use datafusion::functions_aggregate::expr_fn::{count, sum};
use datafusion::functions_window::expr_fn::row_number;
use datafusion::logical_expr::{
    ExprFunctionExt, LogicalPlan, LogicalPlanBuilder, MaterializedCte, MaterializedCteId,
    MaterializedCtePlan, MaterializedCteScan, col, lit,
};
use datafusion::physical_plan::common::collect;
use datafusion::prelude::{DataFrame, ParquetReadOptions, SessionConfig, SessionContext};
use lakeserve_common_datafusion::session::job::JobRunner;
use lakeserve_distributed::DistributedJobRunnerFactory;
use lakeserve_execution::options::default_session_options;
use lakeserve_session::session_factory::SessionJobRunnerFactory;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Topology {
    /// A coordinator without workers runs the query whole.
    Local,
    /// A coordinator with two workers, the query small enough for one.
    SingleWorker,
    /// The same coordinator, every query that can run on workers split over both.
    FanOut,
}

/// Where a query of a cluster topology runs, by the `Placement:` line of its explanation.
#[derive(Debug, Clone, Copy)]
enum Property {
    /// On a single worker, whatever the topology.
    SingleWorker,
    /// On the workers, with only the gathering and finishing of rows left on the coordinator.
    WorkersFull,
    /// Whole on the coordinator, by design: the query reads no table files.
    CoordinatorNoFiles,
    /// Where its materialized CTEs leave it, once they are computed first.
    AfterCtes,
}

impl Property {
    fn holds(self, placement: &str) -> bool {
        match self {
            Self::SingleWorker => placement.starts_with("Placement: single_worker"),
            Self::WorkersFull => placement.contains(", full"),
            Self::CoordinatorNoFiles => placement == "Placement: coordinator (no_files)",
            Self::AfterCtes => {
                placement == "Placement: decided once its common table expressions are evaluated"
            }
        }
    }
}

struct Case {
    /// The query, as [`frame`] builds it.
    name: &'static str,
    /// What holds in the single-worker and the fan-out topologies.
    single_worker: Property,
    fan_out: Property,
    /// Whether the query returns any rows of a set, which differ between runs.
    any_rows: bool,
}

const CASES: &[Case] = &[
    Case {
        name: "scan_aggregate",
        single_worker: Property::SingleWorker,
        fan_out: Property::WorkersFull,
        any_rows: false,
    },
    Case {
        name: "window_by_keys",
        single_worker: Property::SingleWorker,
        fan_out: Property::WorkersFull,
        any_rows: false,
    },
    Case {
        name: "self_join_aggregate",
        single_worker: Property::SingleWorker,
        fan_out: Property::WorkersFull,
        any_rows: false,
    },
    Case {
        name: "values_join",
        single_worker: Property::SingleWorker,
        fan_out: Property::WorkersFull,
        any_rows: false,
    },
    Case {
        name: "union_all_aggregate",
        single_worker: Property::SingleWorker,
        fan_out: Property::WorkersFull,
        any_rows: false,
    },
    Case {
        name: "filtered_limit",
        single_worker: Property::SingleWorker,
        fan_out: Property::WorkersFull,
        any_rows: true,
    },
    Case {
        name: "materialized_cte",
        single_worker: Property::AfterCtes,
        fan_out: Property::AfterCtes,
        any_rows: false,
    },
    Case {
        name: "no_files",
        single_worker: Property::CoordinatorNoFiles,
        fan_out: Property::CoordinatorNoFiles,
        any_rows: false,
    },
];

/// The properties known not to hold yet, by case and topology, with why each does not. Remove an
/// entry once its property holds.
const KNOWN_GAPS: &[(&str, Topology, &str)] = &[];

/// The job runner of a session of a coordinator without workers, which runs queries whole.
fn local_runner() -> Box<dyn JobRunner> {
    DistributedJobRunnerFactory::new(None, background())
        .create("session".to_string())
        .unwrap()
}

/// What a query returned and where it ran.
struct Ran {
    placement: String,
    rows: Vec<String>,
}

/// The query of the case `name` over the table `t`, the Parquet files under `table`.
async fn frame(name: &str, ctx: &SessionContext, table: &str) -> DataFrame {
    let t = || async {
        ctx.read_parquet(table, ParquetReadOptions::default())
            .await
            .unwrap()
    };
    match name {
        // SELECT k, count(*), sum(id) FROM t GROUP BY k
        "scan_aggregate" => t()
            .await
            .aggregate(vec![col("k")], vec![count(lit(1)), sum(col("id"))])
            .unwrap(),
        // SELECT k, id FROM (SELECT k, id, row_number() OVER (PARTITION BY k ORDER BY id DESC)
        // AS rn FROM t) WHERE rn = 1
        "window_by_keys" => {
            let rn = row_number()
                .partition_by(vec![col("k")])
                .order_by(vec![col("id").sort(false, true)])
                .build()
                .unwrap()
                .alias("rn");
            t().await
                .window(vec![rn])
                .unwrap()
                .filter(col("rn").eq(lit(1u64)))
                .unwrap()
                .select(vec![col("k"), col("id")])
                .unwrap()
        }
        // SELECT a.k, count(*) FROM t a JOIN t b ON a.id = b.id WHERE b.id % 3 = 0 GROUP BY a.k
        "self_join_aggregate" => {
            let b = t()
                .await
                .filter((col("id") % lit(3i64)).eq(lit(0i64)))
                .unwrap()
                .select(vec![col("id").alias("b_id")])
                .unwrap();
            t().await
                .join(b, JoinType::Inner, &["id"], &["b_id"], None)
                .unwrap()
                .aggregate(vec![col("k")], vec![count(lit(1))])
                .unwrap()
        }
        // SELECT t.k, count(*) FROM t JOIN (VALUES (1), (2), (3)) AS v(v_k) ON t.k = v.v_k
        // GROUP BY t.k
        "values_join" => {
            let schema = Arc::new(Schema::new(vec![Field::new("v_k", DataType::Int64, false)]));
            let values =
                RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1, 2, 3]))])
                    .unwrap();
            t().await
                .join(
                    ctx.read_batch(values).unwrap(),
                    JoinType::Inner,
                    &["k"],
                    &["v_k"],
                    None,
                )
                .unwrap()
                .aggregate(vec![col("k")], vec![count(lit(1))])
                .unwrap()
        }
        // SELECT k, count(*) FROM (SELECT k FROM t UNION ALL SELECT k FROM t WHERE id > 5)
        // GROUP BY k
        "union_all_aggregate" => {
            let filtered = t()
                .await
                .filter(col("id").gt(lit(5i64)))
                .unwrap()
                .select(vec![col("k")])
                .unwrap();
            t().await
                .select(vec![col("k")])
                .unwrap()
                .union(filtered)
                .unwrap()
                .aggregate(vec![col("k")], vec![count(lit(1))])
                .unwrap()
        }
        // SELECT id FROM t WHERE id % 7 = 3 LIMIT 5
        "filtered_limit" => t()
            .await
            .filter((col("id") % lit(7i64)).eq(lit(3i64)))
            .unwrap()
            .select(vec![col("id")])
            .unwrap()
            .limit(0, Some(5))
            .unwrap(),
        // WITH totals AS MATERIALIZED (SELECT k, sum(id) AS total FROM t GROUP BY k)
        // SELECT a.k, a.total, b.k FROM totals a JOIN totals b ON a.total < b.total
        // WHERE a.k = 1
        "materialized_cte" => {
            let body = t()
                .await
                .aggregate(vec![col("k")], vec![sum(col("id")).alias("total")])
                .unwrap()
                .into_unoptimized_plan();
            let id = MaterializedCteId::next();
            let scan = |alias: &str| {
                LogicalPlanBuilder::from(LogicalPlan::MaterializedCte(MaterializedCtePlan::Scan(
                    MaterializedCteScan::new(id, "totals", Arc::clone(body.schema())),
                )))
                .alias(alias)
                .unwrap()
            };
            let continuation = scan("a")
                .filter(col("a.k").eq(lit(1i64)))
                .unwrap()
                .join_on(
                    scan("b").build().unwrap(),
                    JoinType::Inner,
                    vec![col("a.total").lt(col("b.total"))],
                )
                .unwrap()
                .project(vec![col("a.k"), col("a.total"), col("b.k")])
                .unwrap()
                .build()
                .unwrap();
            let plan = LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(
                MaterializedCte::try_new(id, "totals", Arc::new(body), Arc::new(continuation))
                    .unwrap(),
            ));
            DataFrame::new(ctx.state(), plan)
        }
        // SELECT 1 + 1 AS two
        "no_files" => ctx
            .read_empty()
            .unwrap()
            .select(vec![(lit(1i64) + lit(1i64)).alias("two")])
            .unwrap(),
        _ => panic!("no query for {name}"),
    }
}

async fn run(runner: &dyn JobRunner, ctx: &SessionContext, table: &str, name: &str) -> Ran {
    let plan = frame(name, ctx, table)
        .await
        .create_physical_plan()
        .await
        .unwrap();
    let placement = runner
        .explain(ctx, Arc::clone(&plan))
        .unwrap()
        .and_then(|text| text.lines().next().map(str::to_string))
        .unwrap_or_else(|| "Placement: here".to_string());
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
    Ran { placement, rows }
}

fn session(single_worker_threshold: Option<&str>) -> SessionContext {
    let mut options = default_session_options();
    if let Some(threshold) = single_worker_threshold {
        options
            .set("lakeserve.distributed.single_worker_threshold", threshold)
            .unwrap();
    }
    SessionContext::new_with_config(SessionConfig::from(options))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_topology_returns_the_same_rows_and_runs_where_it_should() {
    let dir = tempfile::tempdir().unwrap();
    write_table(dir.path(), 4);
    let table = dir.path().to_str().unwrap();
    let local = local_runner();
    let (clustered, _cluster) = start_cluster(2).await;
    let topologies = [
        (Topology::Local, local.as_ref(), session(None)),
        (Topology::SingleWorker, clustered.as_ref(), session(None)),
        (Topology::FanOut, clustered.as_ref(), session(Some("0"))),
    ];
    let mut failures = vec![];
    for case in CASES {
        let mut first: Option<Ran> = None;
        for (topology, runner, ctx) in &topologies {
            let ran = run(*runner, ctx, table, case.name).await;
            if let Some(first) = &first {
                let same = match case.any_rows {
                    true => first.rows.len() == ran.rows.len(),
                    false => first.rows == ran.rows,
                };
                if !same {
                    failures.push(format!(
                        "{} returns other rows in {topology:?} than in one process",
                        case.name
                    ));
                }
            }
            let property = match topology {
                Topology::Local => None,
                Topology::SingleWorker => Some(case.single_worker),
                Topology::FanOut => Some(case.fan_out),
            };
            if let Some(property) = property {
                let holds = property.holds(&ran.placement);
                let known = KNOWN_GAPS
                    .iter()
                    .find(|(name, gap_topology, _)| *name == case.name && gap_topology == topology);
                match (holds, known) {
                    (false, None) => failures.push(format!(
                        "{} in {topology:?}: {property:?} does not hold ({})",
                        case.name, ran.placement
                    )),
                    (true, Some((_, _, gap))) => failures.push(format!(
                        "{} in {topology:?}: {property:?} holds now, remove the known gap \"{gap}\"",
                        case.name
                    )),
                    _ => {}
                }
            }
            first.get_or_insert(ran);
        }
    }
    if !failures.is_empty() {
        panic!("{}", failures.join("\n"));
    }
}

/// A fetch pushed into Parquet can stop after any matching rows. Check the
/// predicate, OFFSET, cardinality and uniqueness through both job runners.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn filtered_fetch_with_offset_on_one_node_and_a_worker() {
    let dir = tempfile::tempdir().unwrap();
    write_table(dir.path(), 16);
    let local = local_runner();
    let (cluster, _workers) = start_cluster(2).await;
    let mut options = default_session_options();
    options.execution.parquet.adaptive_row_filters = true;
    let ctx =
        SessionContext::new_with_config(SessionConfig::from(options).with_target_partitions(16));
    let table = ctx
        .read_parquet(dir.path().to_str().unwrap(), ParquetReadOptions::default())
        .await
        .unwrap();
    for runner in [local.as_ref(), cluster.as_ref()] {
        for (lo, hi) in [(1i64, 159_999i64), (125_001, 125_015), (159_999, 160_000)] {
            let plan = table
                .clone()
                .filter(col("id").gt_eq(lit(lo)).and(col("id").lt(lit(hi))))
                .unwrap()
                .select(vec![col("id")])
                .unwrap()
                .limit(5, Some(20))
                .unwrap()
                .create_physical_plan()
                .await
                .unwrap();
            let batches = collect(runner.execute(&ctx, plan).await.unwrap())
                .await
                .unwrap();
            let mut ids = batches
                .iter()
                .flat_map(|batch| {
                    batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap()
                        .values()
                        .iter()
                        .copied()
                })
                .collect::<Vec<_>>();
            assert!(ids.iter().all(|id| (lo..hi).contains(id)));
            let wanted = (hi - lo - 5).clamp(0, 20) as usize;
            assert_eq!(ids.len(), wanted);
            ids.sort_unstable();
            ids.dedup();
            assert_eq!(ids.len(), wanted);
        }
    }
}
