//! An external scan and sequence operator, with the same execution plans locally and on the mesh.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use datafusion::arrow::array::{Int64Array, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{JoinType, NullEquality, Result, plan_err};
use datafusion::execution::TaskContext;
use datafusion::physical_expr::expressions::{Column, is_null};
use datafusion::physical_expr::{
    EquivalenceProperties, KeyGroupedPartitioning, Partitioning, PhysicalExpr, PhysicalSortExpr,
};
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::memory::MemoryStream;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, SendableRecordBatchStream, common,
};
use datafusion::prelude::{SessionConfig, SessionContext};
use lakeserve_distributed::{
    DistributedScan, ExecutionCodec, ExecutionCodecs, ExecutionPlacement, RowCost, ScanUnit,
};
use lakeserve_execution::options::default_session_options;

use super::common::start_cluster_with_codecs;

const SCAN: &str = "HistoryScan";
const MATCH: &str = "AdjacentSteps";

/// A partition holds a key's complete history. Its four times are encoded as 10 * key + time.
#[derive(Debug)]
enum History {
    Scan {
        keys: Vec<u8>,
        units: Vec<ScanUnit>,
        properties: Arc<PlanProperties>,
    },
    Map {
        cost: Option<RowCost>,
        worker: Option<&'static str>,
        input: Arc<dyn ExecutionPlan>,
        executions: Arc<AtomicUsize>,
    },
    Match {
        input: Arc<dyn ExecutionPlan>,
        executions: Arc<AtomicUsize>,
    },
}

impl History {
    fn scan(keys: Vec<u8>) -> Arc<dyn ExecutionPlan> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "event",
            DataType::Int64,
            false,
        )]));
        let event = Arc::new(Column::new("event", 0)) as Arc<dyn PhysicalExpr>;
        let order = PhysicalSortExpr::new_default(Arc::clone(&event));
        // Two scans hold the same rows in each partition only if their keys are the same.
        let scheme = format!("history{keys:?}").into();
        let grouped = KeyGroupedPartitioning::try_new(vec![event], vec![scheme], keys.len());
        let properties = PlanProperties::new(
            EquivalenceProperties::new_with_orderings(schema, [[order]]),
            Partitioning::KeyGrouped(grouped.unwrap()),
            EmissionType::Incremental,
            Boundedness::Bounded,
        );
        let units = keys
            .iter()
            .map(|key| ScanUnit {
                locality: format!("key-{key}"),
                bytes: 32,
                rows: Some(4),
            })
            .collect();
        Arc::new(Self::Scan {
            keys,
            units,
            properties: Arc::new(properties),
        })
    }
}

impl DistributedScan for History {
    fn units(&self) -> &[ScanUnit] {
        match self {
            Self::Scan { units, .. } => units,
            _ => &[],
        }
    }

    fn with_units(&self, indices: &[usize]) -> Result<Arc<dyn ExecutionPlan>> {
        let Self::Scan { keys, .. } = self else {
            return plan_err!("expected scan");
        };
        Ok(Self::scan(indices.iter().map(|&i| keys[i]).collect()))
    }
}

impl DisplayAs for History {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str(self.name())
    }
}

impl ExecutionPlan for History {
    fn name(&self) -> &'static str {
        match self {
            Self::Scan { .. } => SCAN,
            Self::Match { .. } => MATCH,
            Self::Map { .. } => "MapRows",
        }
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        match self {
            Self::Scan { properties, .. } => properties,
            Self::Match { input, .. } | Self::Map { input, .. } => input.properties(),
        }
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        match self {
            Self::Scan { .. } => vec![],
            Self::Match { input, .. } | Self::Map { input, .. } => vec![input],
        }
    }

    fn apply_expressions(
        &self,
        _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        match (self.as_ref(), children.as_slice()) {
            (Self::Scan { .. }, []) => Ok(self),
            (
                Self::Map {
                    cost,
                    worker,
                    executions,
                    ..
                },
                [input],
            ) => Ok(Arc::new(Self::Map {
                cost: *cost,
                worker: *worker,
                input: Arc::clone(input),
                executions: Arc::clone(executions),
            })),
            (Self::Match { executions, .. }, [input]) => Ok(Arc::new(Self::Match {
                input: Arc::clone(input),
                executions: Arc::clone(executions),
            })),
            _ => plan_err!("invalid children"),
        }
    }

    fn execute(
        &self,
        partition: usize,
        ctx: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        match self {
            Self::Scan { keys, .. } => {
                let start = i64::from(keys[partition]) * 10;
                // Two segments on opposite sides of the match.
                let batches = [start, start + 2].map(|n| {
                    RecordBatch::try_new(
                        self.schema(),
                        vec![Arc::new(Int64Array::from(vec![n, n + 1]))],
                    )
                    .unwrap()
                });
                Ok(Box::pin(MemoryStream::try_new(
                    batches.into(),
                    self.schema(),
                    None,
                )?))
            }
            Self::Map {
                input, executions, ..
            } => {
                executions.fetch_add(1, Ordering::SeqCst);
                input.execute(partition, ctx)
            }
            Self::Match { input, executions } => {
                executions.fetch_add(1, Ordering::SeqCst);
                let stream = input.execute(partition, ctx)?;
                let matched = futures::stream::once(async move {
                    let rows = common::collect(stream).await?;
                    let [left, right] = rows.as_slice() else {
                        return plan_err!("history split or duplicated");
                    };
                    if values(left)[1] + 1 != values(right)[0] {
                        return plan_err!("out of order");
                    }
                    Ok(right.slice(0, 1))
                });
                Ok(Box::pin(RecordBatchStreamAdapter::new(
                    self.schema(),
                    matched,
                )))
            }
        }
    }
}

fn values(batch: &RecordBatch) -> &[i64] {
    batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .values()
}

#[derive(Debug)]
struct Codec(&'static str, u32, Arc<AtomicUsize>);

impl ExecutionCodec for Codec {
    fn name(&self) -> &'static str {
        self.0
    }
    fn version(&self) -> u32 {
        self.1
    }

    fn placement<'a>(&self, plan: &'a dyn ExecutionPlan) -> Option<ExecutionPlacement<'a>> {
        let history = plan.downcast_ref::<History>()?;
        Some(match history {
            History::Scan { .. } => ExecutionPlacement::Scan(history),
            History::Match { .. } | History::Map { .. } => ExecutionPlacement::PerPartition,
        })
    }

    fn supports_worker(
        &self,
        plan: &dyn ExecutionPlan,
        worker: &lakeserve_mesh::WorkerInfo,
    ) -> bool {
        match plan.downcast_ref::<History>() {
            Some(History::Map {
                worker: Some(id), ..
            }) => worker.id == *id,
            _ => true,
        }
    }

    fn row_cost(
        &self,
        plan: &dyn ExecutionPlan,
        _: Option<&Arc<dyn PhysicalExpr>>,
    ) -> Option<RowCost> {
        match plan.downcast_ref::<History>()? {
            History::Map { cost, .. } => *cost,
            _ => None,
        }
    }

    fn encode(&self, plan: &dyn ExecutionPlan) -> Result<Vec<u8>> {
        match plan.downcast_ref::<History>().unwrap() {
            History::Scan { keys, .. } => Ok(keys.clone()),
            History::Match { .. } | History::Map { .. } => Ok(vec![]),
        }
    }

    fn decode(
        &self,
        bytes: &[u8],
        inputs: &[Arc<dyn ExecutionPlan>],
        _: &TaskContext,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        match (self.0, inputs) {
            (SCAN, []) => Ok(History::scan(bytes.to_vec())),
            ("MapRows", [input]) => Ok(Arc::new(History::Map {
                cost: None,
                worker: None,
                input: Arc::clone(input),
                executions: Arc::clone(&self.2),
            })),
            (MATCH, [input]) => Ok(Arc::new(History::Match {
                input: Arc::clone(input),
                executions: Arc::clone(&self.2),
            })),
            _ => plan_err!("invalid history node"),
        }
    }
}

fn codecs(version: u32, executions: &Arc<AtomicUsize>) -> Arc<ExecutionCodecs> {
    let scan = Arc::new(Codec(SCAN, version, Arc::clone(executions))) as Arc<dyn ExecutionCodec>;
    let op = Arc::new(Codec(MATCH, 1, Arc::clone(executions))) as Arc<dyn ExecutionCodec>;
    Arc::new(ExecutionCodecs::try_new([scan, op]).unwrap())
}

#[test]
fn codec_names_are_unique_and_registration_order_is_irrelevant() {
    let codec = |name| Arc::new(Codec(name, 1, Arc::default())) as Arc<dyn ExecutionCodec>;
    assert!(ExecutionCodecs::try_new([codec("DataSourceExec")]).is_err());
    assert!(ExecutionCodecs::try_new([codec(SCAN), codec(SCAN)]).is_err());
    let first = ExecutionCodecs::try_new([codec(SCAN), codec(MATCH)]).unwrap();
    let second = ExecutionCodecs::try_new([codec(MATCH), codec(SCAN)]).unwrap();
    assert_eq!(first.fingerprint(), second.fingerprint());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ordered_units_run_once_on_compatible_workers() -> Result<()> {
    let local = Arc::new(AtomicUsize::new(0));
    let counts = [0; 3].map(|_| Arc::new(AtomicUsize::new(0)));
    let registry = codecs(1, &local);
    let workers = vec![
        codecs(1, &counts[0]),
        codecs(1, &counts[1]),
        codecs(2, &counts[2]),
    ];
    let (runner, _) = start_cluster_with_codecs(Arc::clone(&registry), workers).await;
    let matches = Arc::new(History::Match {
        input: History::scan((0..12).rev().collect()),
        executions: Arc::clone(&local),
    }) as Arc<dyn ExecutionPlan>;
    let order = matches.properties().output_ordering().unwrap().clone();
    let ordered: Arc<dyn ExecutionPlan> =
        Arc::new(SortPreservingMergeExec::new(order, Arc::clone(&matches)));
    let hash = Partitioning::Hash(vec![Arc::new(Column::new("event", 0))], 4);
    let shuffled: Arc<dyn ExecutionPlan> = Arc::new(RepartitionExec::try_new(matches, hash)?);
    let rows =
        |batches: &[RecordBatch]| batches.iter().flat_map(values).copied().collect::<Vec<_>>();
    let mut options = default_session_options();
    let ctx = SessionContext::new_with_config(SessionConfig::from(options.clone()));
    let expected =
        rows(&datafusion::physical_plan::collect(Arc::clone(&ordered), ctx.task_ctx()).await?);
    assert_eq!(expected, (0..12).map(|k| 10 * k + 2).collect::<Vec<_>>());
    for (plan, threshold, placement) in [
        (Arc::clone(&ordered), "0", "fan_out(2)"),
        (ordered, "100000", "single_worker"),
        (shuffled, "0", "fan_out(2)"),
    ] {
        options.set("lakeserve.distributed.single_worker_threshold", threshold)?;
        let ctx = SessionContext::new_with_config(SessionConfig::from(options.clone()));
        let explain = runner.explain(&ctx, Arc::clone(&plan))?.unwrap();
        assert!(explain.contains(placement), "{explain}");
        let shuffle = plan.is::<RepartitionExec>();
        let result = common::collect(runner.execute(&ctx, plan).await?).await?;
        let mut actual = rows(&result);
        if shuffle {
            let (_, stage) = explain.split_once("\nStage of ").unwrap();
            assert!(
                stage.contains("RepartitionExec: partitioning=Hash"),
                "{explain}"
            );
            actual.sort_unstable();
        }
        assert_eq!(actual, expected);
        let [first, second, stale] = counts.each_ref().map(|n| n.swap(0, Ordering::SeqCst));
        assert_eq!(first + second, 12);
        assert_eq!(stale, 0);
        assert_eq!(first > 0 && second > 0, threshold == "0");
        assert_eq!(local.load(Ordering::SeqCst), 12);
    }
    // Even when a whole query would fit on one worker, a worker with another codec version cannot run it.
    let (runner, _) = start_cluster_with_codecs(registry, vec![codecs(2, &counts[2])]).await;
    let scan = History::scan(vec![1]);
    let explain = runner.explain(&ctx, Arc::clone(&scan))?.unwrap();
    assert!(
        explain.starts_with("Placement: coordinator (no_workers)"),
        "{explain}"
    );
    let result = common::collect(runner.execute(&ctx, scan).await?).await?;
    assert_eq!(rows(&result), [10, 11, 12, 13]);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn row_costs_choose_between_whole_spread_and_gather_before_map() -> Result<()> {
    // The same tiny input fits on one worker. Change only cost and eligibility.
    let counts = [0; 3].map(|_| Arc::new(AtomicUsize::new(0)));
    let registry = |i: usize| {
        let scan = Arc::new(Codec(SCAN, 1, Arc::default())) as Arc<dyn ExecutionCodec>;
        let map = Arc::new(Codec("MapRows", 1, Arc::clone(&counts[i]))) as Arc<dyn ExecutionCodec>;
        Arc::new(ExecutionCodecs::try_new([scan, map]).unwrap())
    };
    let (runner, _) = start_cluster_with_codecs(registry(0), vec![registry(1), registry(2)]).await;
    let remote = RowCost {
        coordinator: Duration::from_millis(20),
        worker: Duration::from_millis(10),
        rows_per_input: 1.,
        bytes_per_output: None,
        filter_selectivity: None,
    };
    let local = RowCost {
        coordinator: Duration::from_millis(1),
        ..remote
    };
    let wide = RowCost {
        coordinator: Duration::ZERO,
        worker: Duration::ZERO,
        bytes_per_output: Some(512_000),
        ..remote
    };
    let invalid = RowCost {
        rows_per_input: f64::NAN,
        ..remote
    };
    let second = Some("worker-1");
    for (costs, worker, enabled, used) in [
        (vec![local], None, true, Some([true, false, false])),
        (vec![remote], None, true, Some([false, true, true])),
        (vec![remote, local], None, true, Some([true, true, true])),
        (vec![remote], second, true, Some([false, false, true])),
        (vec![remote], second, false, Some([false, false, true])),
        (vec![invalid], None, true, None),
        (vec![local], None, false, None),
        (vec![wide], None, true, Some([true, false, false])),
    ] {
        let mut options = default_session_options();
        options.set("lakeserve.distributed.single_worker_threshold", "100000")?;
        options.set(
            "lakeserve.distributed.spread_by_cost",
            if enabled { "true" } else { "false" },
        )?;
        let ctx = SessionContext::new_with_config(SessionConfig::from(options));
        let scan = History::scan((0..12).collect());
        // DataFusion can add parallelism between a scan and the first map.
        let parallel = Arc::new(RepartitionExec::try_new(
            Arc::clone(&scan),
            Partitioning::RoundRobinBatch(16),
        )?);
        for mut plan in [scan, parallel] {
            for &cost in &costs {
                plan = Arc::new(History::Map {
                    cost: Some(cost),
                    worker,
                    input: plan,
                    executions: Arc::clone(&counts[0]),
                });
            }
            let explain = runner.explain(&ctx, Arc::clone(&plan))?.unwrap();
            let result = common::collect(runner.execute(&ctx, plan).await?).await?;
            let mut actual = result.iter().flat_map(values).copied().collect::<Vec<_>>();
            actual.sort_unstable();
            assert_eq!(
                actual,
                (0..12)
                    .flat_map(|k| (10 * k)..(10 * k + 4))
                    .collect::<Vec<_>>()
            );
            let runs = counts.each_ref().map(|n| n.swap(0, Ordering::SeqCst) > 0);
            if let Some(used) = used {
                assert_eq!(runs, used, "{explain}");
                if used[0] {
                    assert!(explain.contains("fan_out(2)"), "{explain}");
                }
            } else {
                assert!(!runs[0] && runs[1] != runs[2], "{explain}");
            }
        }
    }
    Ok(())
}

/// Workers read the same units of every scan whose groups match, so a join needs no exchange.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn scans_with_the_same_groups_share_a_stage() -> Result<()> {
    let count = Arc::new(AtomicUsize::new(0));
    let registry = codecs(1, &count);
    let workers = vec![Arc::clone(&registry), Arc::clone(&registry)];
    let (runner, _) = start_cluster_with_codecs(registry, workers).await;
    let mut options = default_session_options();
    options.set("lakeserve.distributed.single_worker_threshold", "0")?;
    let ctx = SessionContext::new_with_config(SessionConfig::from(options));
    let keys: Vec<u8> = (0..12).rev().collect();
    let event = Arc::new(Column::new("event", 0)) as Arc<dyn PhysicalExpr>;
    let joined = |left, mode| -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(HashJoinExec::try_new(
            left,
            History::scan(keys.clone()),
            vec![(Arc::clone(&event), Arc::clone(&event))],
            None,
            &JoinType::Inner,
            Some(vec![0]),
            mode,
            NullEquality::NullEqualsNothing,
            false,
        )?))
    };
    let partitioned = joined(History::scan(keys.clone()), PartitionMode::Partitioned)?;
    // Whoever planned this one did not know that its sides are on the same workers.
    let collected = Arc::new(CoalescePartitionsExec::new(History::scan(keys.clone())));
    let collected = joined(collected, PartitionMode::CollectLeft)?;
    // Rows that are together by one of these are together by both.
    let by = vec![
        (Arc::clone(&event), "event".into()),
        (is_null(Arc::clone(&event))?, "missing".into()),
    ];
    let schema = collected.schema();
    let collected = Arc::new(AggregateExec::try_new(
        AggregateMode::SinglePartitioned,
        PhysicalGroupBy::new_single(by),
        vec![],
        vec![],
        collected,
        schema,
    )?);
    let same = UnionExec::try_new(vec![
        History::scan(keys.clone()),
        History::scan(keys.clone()),
    ])?;
    // Unit 0 of one scan holds other keys than that of the other.
    let other = UnionExec::try_new(vec![
        History::scan(keys.clone()),
        History::scan((0..12).collect()),
    ])?;
    let events: Vec<i64> = (0..12).flat_map(|k| 10 * k..10 * k + 4).collect();
    let twice: Vec<i64> = events.iter().flat_map(|&e| [e, e]).collect();
    for (plan, stages, expected) in [
        (partitioned, 1, &events),
        (collected, 1, &events),
        (same, 1, &twice),
        (other, 2, &twice),
    ] {
        let explain = runner.explain(&ctx, Arc::clone(&plan))?.unwrap();
        assert!(explain.contains("fan_out(2)"), "{explain}");
        assert_eq!(explain.matches("\nStage of ").count(), stages, "{explain}");
        assert!(!explain.contains("RepartitionExec"), "{explain}");
        let result = common::collect(runner.execute(&ctx, plan).await?).await?;
        let mut actual: Vec<_> = result.iter().flat_map(values).copied().collect();
        actual.sort_unstable();
        assert_eq!(&actual, expected);
    }
    Ok(())
}
