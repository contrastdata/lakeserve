//! A query placed on a worker runs with the options of its session.

#![expect(clippy::unwrap_used)]

use std::fs::File;
use std::sync::Arc;

use datafusion::arrow::array::{Int64Array, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use datafusion::common::JoinType;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::execution::{FunctionRegistry, SessionState, SessionStateBuilder};
use datafusion::functions_aggregate::count::count;
#[expect(clippy::disallowed_types)]
use datafusion::logical_expr::{LogicalPlan, SetVariable, Statement, col};
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::physical_expr::Partitioning;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::common::collect;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::prelude::{ParquetReadOptions, SessionConfig, SessionContext};
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
use lakeserve_common_datafusion::session::job::{JobRunner, JobService};
use lakeserve_common_datafusion::session::parallelism::{Parallelism, planning_state};
use lakeserve_common_datafusion::session::policy::QueryPolicy;
use lakeserve_common_datafusion::session::topology::PlacementClass;
use lakeserve_distributed::{
    BackgroundOptions, Cluster, DistributedJobRunnerFactory, WorkerOptions, run_worker,
};
use lakeserve_execution::options::default_session_options;
use lakeserve_mesh::{Coordinator, MeshCompression, Secret};
use lakeserve_physical_optimizer::parallelism::{local_parallelism, local_scan_cores};
use lakeserve_physical_optimizer::{PhysicalOptimizerOptions, get_physical_optimizers};
use lakeserve_session::session_factory::SessionJobRunnerFactory;
use tokio::runtime::Handle;

/// Writes a table of `k` and `s` (`k` hours in seconds) for `k` in `0..rows`.
fn write_table(path: &std::path::Path, rows: i64) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("s", DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from_iter_values(0..rows)),
            Arc::new(Int64Array::from_iter_values((0..rows).map(|k| k * 3600))),
        ],
    )
    .unwrap();
    let mut writer = ArrowWriter::try_new(File::create(path).unwrap(), schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

/// A coordinator with one worker on this runtime, and the job runner of a session on it.
async fn start_cluster() -> Box<dyn JobRunner> {
    let secret = Secret::new(b"a secret of the test cluster");
    let runtime = Handle::current();
    let (coordinator, address) = Coordinator::bind("127.0.0.1:0", secret.clone(), runtime.clone())
        .await
        .unwrap();
    let mut membership = coordinator.membership();
    let worker = SessionStateBuilder::new().with_default_features().build();
    tokio::spawn(run_worker(
        worker,
        WorkerOptions {
            id: "worker".to_string(),
            coordinators: vec![address.to_string()],
            secret,
            mesh_address: "127.0.0.1:0".parse().unwrap(),
            compression: MeshCompression::None,
            connections_per_peer: 1,
            mesh: runtime.clone(),
            background: runtime.clone(),
        },
    ));
    membership
        .wait_for(|membership| membership.workers.len() == 1)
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

#[tokio::test]
async fn a_worker_runs_a_query_with_its_sessions_options() {
    let runner = start_cluster().await;
    let dir = tempfile::tempdir().unwrap();
    let ctx = SessionContext::new_with_config(SessionConfig::from(default_session_options()));
    for (variable, value) in [
        ("datafusion.execution.time_zone", "+05:00"),
        ("datafusion.execution.batch_size", "3"),
    ] {
        let set = SetVariable {
            variable: variable.to_string(),
            value: value.to_string(),
        };
        ctx.execute_logical_plan(LogicalPlan::Statement(Statement::SetVariable(set)))
            .await
            .unwrap();
    }
    let mut tables = vec![];
    for (name, rows) in [("a", 10), ("b", 20)] {
        let path = dir.path().join(format!("{name}.parquet"));
        write_table(&path, rows);
        let table = ctx
            .read_parquet(path.to_str().unwrap(), ParquetReadOptions::default())
            .await
            .unwrap();
        tables.push(table.alias(name).unwrap());
    }
    let [a, b] = <[_; 2]>::try_from(tables).unwrap();
    let to_timestamp = ctx.udf("to_timestamp").unwrap();
    let plan = a
        .join_on(b, JoinType::Inner, [col("a.k").eq(col("b.k"))])
        .unwrap()
        .select([to_timestamp.call(vec![col("a.s")]).alias("t")])
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    let batches = collect(runner.execute(&ctx, plan).await.unwrap())
        .await
        .unwrap();

    // The worker's `to_timestamp` returns timestamps in the session's time zone.
    let timestamp = DataType::Timestamp(TimeUnit::Nanosecond, Some("+05:00".into()));
    assert!(
        batches
            .iter()
            .all(|batch| batch.column(0).data_type() == &timestamp)
    );
    // The worker's hash join emits batches of the session's batch size.
    assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 10);
    assert!(batches.iter().all(|batch| batch.num_rows() <= 3));
}

/// The hash repartitions of `plan`, by their partitions.
fn hash_repartitions(plan: &Arc<dyn ExecutionPlan>) -> Vec<usize> {
    let mut counts = vec![];
    plan.apply(|node| {
        if let Some(repartition) = node.downcast_ref::<RepartitionExec>()
            && let Partitioning::Hash(_, count) = repartition.partitioning()
        {
            counts.push(*count);
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .unwrap();
    counts
}

/// Exercise automatic planning and the scan splitting decision on a host
/// of any size. The executor can have fewer cores available than the plan.
#[tokio::test]
async fn local_scan_splitting_respects_the_planned_width_and_load() {
    let runner = DistributedJobRunnerFactory::new(
        None,
        BackgroundOptions {
            runtime: Handle::current(),
            scan_bytes_threshold: u64::MAX,
            max_waiting: 1,
        },
    )
    .create("session".to_string())
    .unwrap();
    let parallelism = Arc::new(Parallelism::new(false));
    let mut options = default_session_options();
    options.optimizer.repartition_file_min_size = 1;
    let config = SessionConfig::from(options)
        .with_target_partitions(192)
        // 40,000 rows at three rows per batch give 67 partitions when idle.
        .with_batch_size(3)
        .with_extension(Arc::new(JobService::new(runner)))
        .with_extension(Arc::clone(&parallelism));
    let rules = get_physical_optimizers(PhysicalOptimizerOptions {
        local_parallelism: local_parallelism(&config),
        ..Default::default()
    });
    let state = SessionStateBuilder::new()
        .with_default_features()
        .with_config(config.clone())
        .with_physical_optimizer_rules(rules)
        .build();
    let ctx = SessionContext::new_with_state(state);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("keys.parquet");
    write_table(&path, 40_000);
    let query = ctx
        .read_parquet(path.to_str().unwrap(), ParquetReadOptions::default())
        .await
        .unwrap()
        .aggregate(vec![col("k")], vec![count(col("s"))])
        .unwrap();
    let plan = query.clone().create_physical_plan().await.unwrap();
    assert_eq!(hash_repartitions(&plan), [67]);
    assert_eq!(local_scan_cores(&plan, &config, 192), 67);
    assert_eq!(local_scan_cores(&plan, &config, 12), 12);

    // The same session and optimizer see the load of the local runner.
    // Keep three query streams open until the fourth query has its plan.
    let service = ctx.extension::<JobService>().unwrap();
    let mut held = vec![];
    for _ in 0..3 {
        let read = ctx
            .read_empty()
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        held.push(service.runner().execute(&ctx, read).await.unwrap());
    }
    assert_eq!(service.runner().topology().running_here, 3);
    let busy = query.clone().create_physical_plan().await.unwrap();
    assert_eq!(hash_repartitions(&busy), [48]);
    drop(held);
    assert_eq!(service.runner().topology().running_here, 0);
    assert_eq!(local_scan_cores(&busy, &config, 192), 48);
    let idle = query.clone().create_physical_plan().await.unwrap();
    assert_eq!(hash_repartitions(&idle), [67]);

    // The server's own work gives way to the queries of users, which plan as if it did not run.
    let mut state = ctx.state();
    QueryPolicy {
        background: true,
        ..QueryPolicy::of(state.config())
    }
    .install(state.config_mut());
    let maintenance = SessionContext::new_with_state(state);
    let read = (maintenance.read_empty().unwrap().create_physical_plan())
        .await
        .unwrap();
    let held = service.runner().execute(&maintenance, read).await.unwrap();
    assert_eq!(service.runner().topology().running_here, 0);
    let beside = query.clone().create_physical_plan().await.unwrap();
    assert_eq!(hash_repartitions(&beside), [67]);
    drop(held);

    parallelism.record_set(true);
    assert_eq!(local_scan_cores(&plan, &config, 192), 192);
    let pinned = query.create_physical_plan().await.unwrap();
    assert_eq!(hash_repartitions(&pinned), [192]);
}

#[tokio::test]
#[expect(
    clippy::disallowed_methods,
    reason = "the test compares with the cores of the machine it runs on"
)]
async fn a_coordinator_with_workers_plans_queries_in_a_workers_cores() {
    let cores = std::thread::available_parallelism().unwrap().get();
    let runner = start_cluster().await;
    let topology = runner.topology();
    assert_eq!(topology.default_class(), PlacementClass::SingleWorker);
    assert_eq!(topology.plan_partitions(topology.default_class()), cores);
    assert_eq!(topology.spread_partitions(topology.default_class()), cores);
    // A coordinator of one core, whose hash joins are partitioned.
    let mut options = default_session_options();
    options.execution.target_partitions = 1;
    options.optimizer.hash_join_single_partition_threshold = 0;
    options.optimizer.hash_join_single_partition_threshold_rows = 0;
    let parallelism = Arc::new(Parallelism::new(false));
    let config = SessionConfig::from(options)
        .with_extension(Arc::new(JobService::new(runner)))
        .with_extension(Arc::clone(&parallelism));
    assert!(local_parallelism(&config).is_none());
    let ctx = SessionContext::new_with_config(config);
    let dir = tempfile::tempdir().unwrap();
    let mut tables = vec![];
    for (name, rows) in [("a", 1000), ("b", 2000)] {
        let path = dir.path().join(format!("{name}.parquet"));
        write_table(&path, rows);
        let table = ctx
            .read_parquet(path.to_str().unwrap(), ParquetReadOptions::default())
            .await
            .unwrap();
        tables.push(table.alias(name).unwrap());
    }
    let [a, b] = <[_; 2]>::try_from(tables).unwrap();
    let query = a
        .join_on(b, JoinType::Inner, [col("a.k").eq(col("b.k"))])
        .unwrap()
        .aggregate(vec![col("a.k")], vec![count(col("b.s")).alias("n")])
        .unwrap()
        .into_unoptimized_plan();
    let plan = |state: SessionState| {
        let query = query.clone();
        async move {
            let optimized = state.optimize(&query).unwrap();
            state.create_physical_plan(&optimized).await.unwrap()
        }
    };

    let planned = plan(planning_state(ctx.state())).await;
    assert!(!hash_repartitions(&planned).is_empty());
    assert!(hash_repartitions(&planned).iter().all(|n| *n == cores));
    let service = ctx.extension::<JobService>().unwrap();
    let batches = collect(service.runner().execute(&ctx, planned).await.unwrap())
        .await
        .unwrap();
    assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 1000);

    // A session that set its partitions has its queries planned in those, even in as many as
    // the coordinator's cores.
    parallelism.record_set(true);
    let planned = plan(planning_state(ctx.state())).await;
    assert!(hash_repartitions(&planned).iter().all(|n| *n == 1));
}
