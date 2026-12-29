//! A plan as join pruning rewrites it, placed on real workers in this process: the collected join
//! runs in the workers' stage with the evaluated build rows shipped inside the stage plan.
#![expect(clippy::unwrap_used)]

use std::sync::Arc;
use std::time::Duration;

use datafusion::arrow::array::{Int64Array, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::JoinType;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::datasource::physical_plan::{FileScanConfigBuilder, ParquetSource};
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::object_store::memory::InMemory;
use datafusion::object_store::path::Path;
use datafusion::object_store::{ObjectStore, ObjectStoreExt};
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties, collect};
use datafusion::prelude::{SessionConfig, SessionContext};
use lakeserve_execution::options::default_session_options;
use lakeserve_mesh::{Coordinator, MeshCompression, Secret};
use tokio::runtime::Handle;
use tokio::task::JoinSet;

use super::*;
use crate::test::hash_join;
use crate::worker::{WorkerOptions, run_worker};

/// Sixteen Parquet files of eight `a` values each, 0..128, in `store`, read in four groups.
async fn probe_scan(store: &InMemory) -> Arc<dyn ExecutionPlan> {
    let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, true)]));
    let mut files = Vec::new();
    for file in 0..16 {
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from_iter_values(
                file * 8..(file + 1) * 8,
            ))],
        )
        .unwrap();
        let mut writer = ArrowWriter::try_new(Vec::new(), Arc::clone(&schema), None).unwrap();
        writer.write(&batch).unwrap();
        let bytes = writer.into_inner().unwrap();
        let path = format!("input/{file}.parquet");
        files.push(PartitionedFile::new(&path, bytes.len() as u64));
        store.put(&Path::from(path), bytes.into()).await.unwrap();
    }
    let config = FileScanConfigBuilder::new(
        ObjectStoreUrl::parse("memory://source").unwrap(),
        Arc::new(ParquetSource::new(schema)),
    )
    // Four file groups, as a scan of many files is planned: the join's output has four partitions,
    // which the client's one stream gathers.
    .with_file_groups(
        files
            .chunks(4)
            .map(|group| group.iter().cloned().collect())
            .collect(),
    )
    .build();
    DataSourceExec::from_data_source(config)
}

fn session(store: Option<Arc<InMemory>>) -> SessionContext {
    let mut options = default_session_options();
    // No single-worker shortcut: the plan is cut into stages.
    options
        .set("lakeserve.distributed.single_worker_threshold", "0")
        .unwrap();
    let session = SessionContext::new_with_config(SessionConfig::from(options));
    let store: Arc<dyn ObjectStore> = match store {
        Some(store) => store,
        None => Arc::new(InMemory::new()),
    };
    session.runtime_env().register_object_store(
        ObjectStoreUrl::parse("memory://source").unwrap().as_ref(),
        store,
    );
    session
}

/// The build side as join pruning leaves it: the evaluated rows in one in-memory partition,
/// marked as an evaluated build if `marked`.
fn build_rows(keys: Vec<i64>, marked: bool) -> Arc<dyn ExecutionPlan> {
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, true)]));
    let batch =
        RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(Int64Array::from(keys))]).unwrap();
    let source = MemorySourceConfig::try_new(&[vec![batch]], schema, None).unwrap();
    if marked {
        mark_evaluated_build(&source);
    }
    DataSourceExec::from_data_source(source)
}

fn is_memory(plan: &Arc<dyn ExecutionPlan>) -> bool {
    plan.downcast_ref::<DataSourceExec>()
        .is_some_and(|source| source.data_source().is::<MemorySourceConfig>())
}

/// The hash joins of `plan` that run on the coordinator, outside every gathered stage.
fn joins_outside_stages(plan: &Arc<dyn ExecutionPlan>) -> usize {
    let mut joins = 0;
    plan.apply(|node| {
        if node.is::<GatherExec>() {
            return Ok(TreeNodeRecursion::Jump);
        }
        joins += usize::from(node.is::<HashJoinExec>());
        Ok(TreeNodeRecursion::Continue)
    })
    .unwrap();
    joins
}

/// Whether every hash join of `plan` that runs on the coordinator spills what does not fit.
fn spilling_outside_stages(plan: &Arc<dyn ExecutionPlan>) -> bool {
    let mut spilling = true;
    plan.apply(|node| {
        if node.is::<GatherExec>() {
            return Ok(TreeNodeRecursion::Jump);
        }
        if let Some(join) = node.downcast_ref::<HashJoinExec>() {
            spilling &= join.spill_level().is_some();
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .unwrap();
    spilling
}

/// The gathers of `plan`, in the order of a walk down it.
fn gathers(plan: &Arc<dyn ExecutionPlan>) -> Vec<Arc<dyn ExecutionPlan>> {
    let mut gathers = vec![];
    plan.apply(|node| {
        if node.is::<GatherExec>() {
            gathers.push(Arc::clone(node));
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .unwrap();
    gathers
}

/// `placed` with what the coordinator keeps of it prepared to run there.
async fn prepare_remainder(
    context: &SessionContext,
    placed: Arc<dyn ExecutionPlan>,
) -> Arc<dyn ExecutionPlan> {
    use lakeserve_common_datafusion::session::topology::{ProcessResources, Role, Site};

    use crate::prepare::{PrepareEnv, prepare};

    let config = context.state().config().clone();
    let runtime = context.runtime_env();
    let env = PrepareEnv {
        site: Site {
            role: Role::CoordinatorRemainder,
            process: ProcessResources::with_cores(4),
            processes: 1,
            concurrent: 1,
        },
        running: 1,
        config: &config,
        runtime: &runtime,
        stage: None,
    };
    prepare(placed, &env).await.unwrap()
}

/// The hash joins in the stages that `plan` gathers from workers.
fn staged_joins(plan: &Arc<dyn ExecutionPlan>) -> Vec<Arc<dyn ExecutionPlan>> {
    let mut joins = vec![];
    plan.apply(|node| {
        if let Some(gather) = node.downcast_ref::<GatherExec>() {
            gather.stage().apply(|staged| {
                if staged.is::<HashJoinExec>() {
                    joins.push(Arc::clone(staged));
                }
                Ok(TreeNodeRecursion::Continue)
            })?;
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .unwrap();
    joins
}

#[tokio::test]
async fn a_collected_join_over_an_evaluated_build_runs_on_the_workers() {
    let store = Arc::new(InMemory::new());
    let probe = probe_scan(&store).await;
    let secret = Secret::new(b"join-pruning");
    let (coordinator, address) =
        Coordinator::bind("127.0.0.1:0", secret.clone(), Handle::current())
            .await
            .unwrap();
    let mut membership = coordinator.membership();
    let mut workers = JoinSet::new();
    for id in ["prune-a", "prune-b"] {
        let options = WorkerOptions {
            id: id.into(),
            coordinators: vec![address.to_string()],
            secret: secret.clone(),
            mesh_address: "127.0.0.1:0".parse().unwrap(),
            compression: MeshCompression::None,
            connections_per_peer: 1,
            mesh: Handle::current(),
            background: Handle::current(),
        };
        workers.spawn(run_worker(
            session(Some(Arc::clone(&store))).state(),
            options,
        ));
    }
    tokio::time::timeout(
        Duration::from_secs(10),
        membership.wait_for(|membership| membership.workers.len() == 2),
    )
    .await
    .unwrap()
    .unwrap();
    let cluster = Cluster::new(coordinator);
    // The coordinator cannot read the files: every row comes from the workers.
    let keys = vec![5, 77, 200, 127];
    // An evaluated build, the same rows as a `VALUES` list within the bytes a stage's plan
    // carries, and the list past them.
    for (marked, carried) in [(true, true), (false, true), (false, false)] {
        let context = session(None);
        if !carried {
            let mut state = context.state();
            state
                .config_mut()
                .options_mut()
                .set("lakeserve.distributed.replicated_rows_inline_max_size", "1")
                .unwrap();
            *context.state_ref().write() = state;
        }
        let plan = hash_join(
            build_rows(keys.clone(), marked),
            Arc::clone(&probe),
            JoinType::Inner,
            PartitionMode::CollectLeft,
        )
        .build_exec()
        .unwrap();
        assert_eq!(plan.output_partitioning().partition_count(), 4);
        let placed = distribute(&cluster, plan, context.state().config())
            .map(Distributed::into_plan)
            .unwrap()
            .unwrap();
        // The coordinator prepares what it keeps above the gathers as any piece of a plan; the
        // gathers, whose stages the workers prepare, are left as they are.
        let gathered = gathers(&placed);
        let placed = prepare_remainder(&context, placed).await;
        let kept = gathers(&placed);
        assert_eq!(kept.len(), gathered.len());
        assert!(gathered.iter().zip(&kept).all(|(a, b)| Arc::ptr_eq(a, b)));
        let joins = staged_joins(&placed);
        let coordinator_joins = joins_outside_stages(&placed);
        // A join left here may spill what does not fit, as it would anywhere else.
        assert!(spilling_outside_stages(&placed));
        if carried {
            // The join is in the workers' stage, with the rows as its build side, which every
            // worker holds whole: evaluated first, or held in memory as a `VALUES` list is.
            assert_eq!(joins.len(), 1, "marked {marked}");
            assert!(is_memory(joins[0].children()[0]));
            assert_eq!(coordinator_joins, 0);
        } else {
            // Rows past what a stage's plan carries stay here with their join, and only the
            // probe's scan is staged.
            assert!(joins.is_empty());
            assert_eq!(coordinator_joins, 1);
        }
        let ended = crate::query::QueryEnd::of(&cluster, &placed).unwrap();
        let batches =
            tokio::time::timeout(Duration::from_secs(30), collect(placed, context.task_ctx()))
                .await
                .unwrap()
                .unwrap();
        drop(ended);
        let mut rows: Vec<(i64, i64)> = batches
            .iter()
            .flat_map(|batch| {
                let k = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                let a = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                (0..batch.num_rows())
                    .map(|row| (k.value(row), a.value(row)))
                    .collect::<Vec<_>>()
            })
            .collect();
        rows.sort_unstable();
        // Each key once: the build rows reached every worker, which joined its share of the
        // probe's files, and none twice.
        assert_eq!(rows, vec![(5, 5), (77, 77), (127, 127)]);
    }
    workers.abort_all();
}

/// The build side of a shared evaluated build: `keys` in one in-memory partition, marked and
/// shared, and the rows as they are sent.
fn shared_build_rows(
    keys: Vec<i64>,
) -> (Arc<dyn ExecutionPlan>, Arc<crate::shared_build::SharedRows>) {
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, true)]));
    let batch =
        RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(Int64Array::from(keys))]).unwrap();
    let source = MemorySourceConfig::try_new(&[vec![batch]], schema, None).unwrap();
    mark_evaluated_build(&source);
    let rows = crate::shared_build::share_build(&source).unwrap();
    (DataSourceExec::from_data_source(source), rows)
}

/// The query whose gathers a placed plan holds.
fn placed_query(placed: &Arc<dyn ExecutionPlan>) -> Arc<crate::query::Query> {
    let mut query = None;
    placed
        .apply(|node| {
            if let Some(gather) = node.downcast_ref::<GatherExec>() {
                query = Some(Arc::clone(gather.shared_query()));
                return Ok(TreeNodeRecursion::Stop);
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
    query.unwrap()
}

/// The keys of each joined row, sorted.
fn joined(batches: &[RecordBatch]) -> Vec<i64> {
    let mut keys: Vec<i64> = batches
        .iter()
        .flat_map(|batch| {
            let k = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            (0..batch.num_rows())
                .map(|row| k.value(row))
                .collect::<Vec<_>>()
        })
        .collect();
    keys.sort_unstable();
    keys
}

/// A shared build reaches each worker of its query once, outside the task plans, which reference
/// it; both joins that read it build from those rows; the workers let the rows go when the query
/// ends. With the single-worker shortcut, its one task carries the rows.
#[tokio::test]
async fn a_shared_build_reaches_each_worker_once_and_the_joins_build_from_it() {
    use datafusion::physical_plan::union::UnionExec;

    let store = Arc::new(InMemory::new());
    let probe = probe_scan(&store).await;
    let secret = Secret::new(b"join-pruning-shared");
    let (coordinator, address) =
        Coordinator::bind("127.0.0.1:0", secret.clone(), Handle::current())
            .await
            .unwrap();
    let mut membership = coordinator.membership();
    let mut workers = JoinSet::new();
    let mut pools = vec![];
    for id in ["shared-a", "shared-b"] {
        let options = WorkerOptions {
            id: id.into(),
            coordinators: vec![address.to_string()],
            secret: secret.clone(),
            mesh_address: "127.0.0.1:0".parse().unwrap(),
            compression: MeshCompression::None,
            connections_per_peer: 1,
            mesh: Handle::current(),
            background: Handle::current(),
        };
        let state = session(Some(Arc::clone(&store))).state();
        pools.push(Arc::clone(&state.runtime_env().memory_pool));
        workers.spawn(run_worker(state, options));
    }
    tokio::time::timeout(
        Duration::from_secs(10),
        membership.wait_for(|membership| membership.workers.len() == 2),
    )
    .await
    .unwrap()
    .unwrap();
    let cluster = Cluster::new(coordinator);
    // Many keys, few of which the probe holds: rows much larger than a plan.
    let keys: Vec<i64> = (0..50_000)
        .map(|k| k * 3 + 200)
        .chain([5, 77, 127])
        .collect();
    let (build, rows) = shared_build_rows(keys);
    let join = || {
        hash_join(
            Arc::clone(&build),
            Arc::clone(&probe),
            JoinType::Inner,
            PartitionMode::CollectLeft,
        )
        .build_exec()
        .unwrap()
    };
    for single in [false, true] {
        let mut context = session(None);
        if single {
            context = {
                let mut options = default_session_options();
                options
                    .set(
                        "lakeserve.distributed.single_worker_threshold",
                        "1000000000",
                    )
                    .unwrap();
                // The fanned-out run left the probe's ranges with their owners, which would
                // spread this one over them: it is to run whole on one worker.
                options
                    .set("lakeserve.distributed.spread_by_cost", "false")
                    .unwrap();
                SessionContext::new_with_config(SessionConfig::from(options))
            };
        }
        let plan = UnionExec::try_new(vec![join(), join()]).unwrap();
        let placed = distribute(&cluster, plan, context.state().config())
            .map(Distributed::into_plan)
            .unwrap()
            .unwrap();
        // Tasks reference the build; their plans do not carry its rows.
        let mut tasks = 0;
        placed
            .apply(|node| {
                if let Some(gather) = node.downcast_ref::<GatherExec>() {
                    for task in gather.tasks() {
                        tasks += 1;
                        assert_eq!(task.shared_builds.len(), 1);
                        assert!(task.plan.len() * 4 < rows.ipc.len(), "{}", task.plan.len());
                    }
                }
                Ok(TreeNodeRecursion::Continue)
            })
            .unwrap();
        assert!(tasks >= if single { 1 } else { 2 });
        let query = placed_query(&placed);
        let ended = crate::query::QueryEnd::of(&cluster, &placed).unwrap();
        let batches =
            tokio::time::timeout(Duration::from_secs(30), collect(placed, context.task_ctx()))
                .await
                .unwrap()
                .unwrap();
        // Each key once per join: every worker joined its share of the probe from the rows.
        assert_eq!(joined(&batches), vec![5, 5, 77, 77, 127, 127]);
        // Once per worker with a task of the query, whatever its tasks.
        let sent = query.shared_sent.sends();
        assert_eq!(sent, if single { 1 } else { 2 }, "single {single}");
        assert_eq!(pools.iter().filter(|p| p.reserved() > 0).count(), sent);
        // The query's end lets the rows go on the workers.
        drop(ended);
        tokio::time::timeout(Duration::from_secs(10), async {
            while pools.iter().any(|p| p.reserved() > 0) {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
    }
    workers.abort_all();
}

/// A task may be sent as its query is dropped, and reach its worker after the query's end. The
/// worker does not start it: no second end would come to let go of the rows it carries.
#[tokio::test]
async fn a_task_that_comes_after_its_query_ended_leaves_nothing_on_its_worker() {
    use lakeserve_mesh::proto::{EndQuery, SharedBuild, StartTask};
    use lakeserve_mesh::{Frame, FrameKind};
    use prost::Message;

    let store = Arc::new(InMemory::new());
    let secret = Secret::new(b"join-pruning-late");
    let (coordinator, address) =
        Coordinator::bind("127.0.0.1:0", secret.clone(), Handle::current())
            .await
            .unwrap();
    let mut membership = coordinator.membership();
    let state = session(Some(store)).state();
    let pool = Arc::clone(&state.runtime_env().memory_pool);
    let options = WorkerOptions {
        id: "late-a".into(),
        coordinators: vec![address.to_string()],
        secret,
        mesh_address: "127.0.0.1:0".parse().unwrap(),
        compression: MeshCompression::None,
        connections_per_peer: 1,
        mesh: Handle::current(),
        background: Handle::current(),
    };
    let worker = tokio::spawn(run_worker(state, options));
    tokio::time::timeout(
        Duration::from_secs(10),
        membership.wait_for(|membership| membership.workers.len() == 1),
    )
    .await
    .unwrap()
    .unwrap();
    let mux = Cluster::new(coordinator).worker("late-a").unwrap();
    let (_, rows) = shared_build_rows((0..50_000).collect());
    let end = |query: &str| {
        let query_id = query.to_string();
        Frame::control(FrameKind::EndQuery, &EndQuery { query_id })
    };
    let start = async |query: &str| {
        let mut reply = mux.open();
        let request = StartTask {
            query_id: query.to_string(),
            shared_builds: vec![SharedBuild {
                id: 1,
                rows: rows.ipc.to_vec(),
            }],
            ..Default::default()
        };
        let request = Frame::new(FrameKind::StartTask, reply.id(), request.encode_to_vec());
        mux.send(request).await.unwrap();
        // The request has no plan: the task fails either way.
        reply.next().await.unwrap().unwrap_err().to_string()
    };

    let error = start("running").await;
    assert!(!error.contains("ended before"), "{error}");
    assert!(pool.reserved() > 0);
    mux.send(end("running")).await.unwrap();
    mux.send(end("late")).await.unwrap();
    for query in ["late", "running"] {
        let error = start(query).await;
        assert!(error.contains("ended before its task started"), "{error}");
        assert_eq!(pool.reserved(), 0, "{query}");
    }
    worker.abort();
}

/// A task whose worker is lost before it starts reruns on another worker, which receives the
/// shared build's rows and builds from them; a worker that registers again under its name is a
/// new connection, which a build goes to again, as the lost one let it go.
#[tokio::test]
async fn a_task_rerun_on_another_worker_receives_the_rows() {
    use datafusion::physical_plan::union::UnionExec;

    use crate::gather::Placement;
    use crate::query::SharedSent;

    let store = Arc::new(InMemory::new());
    let probe = probe_scan(&store).await;
    let secret = Secret::new(b"join-pruning-rerun");
    let (coordinator, address) =
        Coordinator::bind("127.0.0.1:0", secret.clone(), Handle::current())
            .await
            .unwrap();
    let mut membership = coordinator.membership();
    let start = |id: &str| {
        let options = WorkerOptions {
            id: id.into(),
            coordinators: vec![address.to_string()],
            secret: secret.clone(),
            mesh_address: "127.0.0.1:0".parse().unwrap(),
            compression: MeshCompression::None,
            connections_per_peer: 1,
            mesh: Handle::current(),
            background: Handle::current(),
        };
        tokio::spawn(run_worker(
            session(Some(Arc::clone(&store))).state(),
            options,
        ))
    };
    let lost = start("rerun-a");
    let kept = start("rerun-b");
    tokio::time::timeout(
        Duration::from_secs(10),
        membership.wait_for(|membership| membership.workers.len() == 2),
    )
    .await
    .unwrap()
    .unwrap();
    let cluster = Cluster::new(coordinator);
    let keys: Vec<i64> = (0..50_000)
        .map(|k| k * 3 + 200)
        .chain([5, 77, 127])
        .collect();
    let (build, _rows) = shared_build_rows(keys);
    let join = || {
        hash_join(
            Arc::clone(&build),
            Arc::clone(&probe),
            JoinType::Inner,
            PartitionMode::CollectLeft,
        )
        .build_exec()
        .unwrap()
    };
    let context = session(None);
    let plan = UnionExec::try_new(vec![join(), join()]).unwrap();
    let placed = distribute(&cluster, plan, context.state().config())
        .map(Distributed::into_plan)
        .unwrap()
        .unwrap();
    // A task placed on the worker about to be lost, which may rerun on the other.
    let mut on_lost = 0;
    placed
        .apply(|node| {
            if let Some(gather) = node.downcast_ref::<GatherExec>() {
                for task in gather.tasks() {
                    if let Placement::Fixed { worker, fallbacks } = &task.placement
                        && worker == "rerun-a"
                    {
                        assert!(fallbacks.iter().any(|w| w == "rerun-b"));
                        on_lost += 1;
                    }
                }
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
    assert!(on_lost > 0);
    // The worker stops, and the coordinator loses its connection.
    lost.abort();
    cluster.worker("rerun-a").unwrap().close();
    tokio::time::timeout(
        Duration::from_secs(10),
        membership.wait_for(|membership| membership.workers.len() == 1),
    )
    .await
    .unwrap()
    .unwrap();
    let query = placed_query(&placed);
    let batches =
        tokio::time::timeout(Duration::from_secs(30), collect(placed, context.task_ctx()))
            .await
            .unwrap()
            .unwrap();
    // Every probe row once per join: the lost worker's share ran on the other, from the rows.
    assert_eq!(joined(&batches), vec![5, 5, 77, 77, 127, 127]);
    // Only to the worker that ran the tasks, once.
    assert_eq!(query.shared_sent.sends(), 1);
    assert_eq!(
        query.shared_sent.end(),
        std::collections::BTreeSet::from(["rerun-b".to_string()])
    );

    // A worker whose connection is lost registers again: the same name over a new connection.
    let first = cluster.worker("rerun-b").unwrap();
    let sent = SharedSent::default();
    assert!(sent.first("rerun-b", 1, Some(&first)).unwrap());
    assert!(!sent.first("rerun-b", 1, Some(&first)).unwrap());
    first.close();
    tokio::time::timeout(
        Duration::from_secs(10),
        membership.wait_for(|membership| membership.workers.is_empty()),
    )
    .await
    .unwrap()
    .unwrap();
    tokio::time::timeout(
        Duration::from_secs(10),
        membership.wait_for(|membership| membership.workers.len() == 1),
    )
    .await
    .unwrap()
    .unwrap();
    let second = cluster.worker("rerun-b").unwrap();
    assert!(!second.same_connection(&first));
    assert!(sent.first("rerun-b", 1, Some(&second)).unwrap());
    assert!(!sent.first("rerun-b", 1, Some(&second)).unwrap());
    kept.abort();
}

/// A build side that join pruning cut below `replicated_scan_max_size` is weighed by what it read
/// before, as without pruning: its join is cut into stages that spread the build's reads over the
/// workers, rather than one worker reading the whole build for the one task of a small probe.
#[tokio::test]
async fn a_pruned_build_is_not_read_whole_by_one_worker() {
    use std::collections::BTreeMap;

    use datafusion::datasource::physical_plan::FileGroup;
    use lakeserve_common_datafusion::scan::parquet_scan;

    use crate::planner::JoinPruned;

    let store = Arc::new(InMemory::new());
    let scan = probe_scan(&store).await;
    let (config, _) = parquet_scan(&scan).unwrap();
    // Every unit kept by pruning, of a scan that read 3 GiB before it.
    let marked: Vec<FileGroup> = config
        .file_groups
        .iter()
        .map(|group| {
            group
                .iter()
                .map(|unit| {
                    let mut unit = unit.clone();
                    unit.extensions.insert(JoinPruned {
                        bytes_before: 3 << 30,
                        replicate_by_before: true,
                    });
                    unit
                })
                .collect()
        })
        .collect();
    let build = DataSourceExec::from_data_source(
        FileScanConfigBuilder::from(config.clone())
            .with_file_groups(marked)
            .build(),
    );
    // The probe: one file.
    let probe = DataSourceExec::from_data_source(
        FileScanConfigBuilder::from(config.clone())
            .with_file_groups(vec![FileGroup::new(vec![config.file_groups[0][0].clone()])])
            .build(),
    );
    let secret = Secret::new(b"join-pruning-spread");
    let (coordinator, address) =
        Coordinator::bind("127.0.0.1:0", secret.clone(), Handle::current())
            .await
            .unwrap();
    let mut membership = coordinator.membership();
    let mut workers = JoinSet::new();
    for id in ["spread-a", "spread-b"] {
        let options = WorkerOptions {
            id: id.into(),
            coordinators: vec![address.to_string()],
            secret: secret.clone(),
            mesh_address: "127.0.0.1:0".parse().unwrap(),
            compression: MeshCompression::None,
            connections_per_peer: 1,
            mesh: Handle::current(),
            background: Handle::current(),
        };
        workers.spawn(run_worker(
            session(Some(Arc::clone(&store))).state(),
            options,
        ));
    }
    tokio::time::timeout(
        Duration::from_secs(10),
        membership.wait_for(|membership| membership.workers.len() == 2),
    )
    .await
    .unwrap()
    .unwrap();
    let cluster = Cluster::new(coordinator);
    let context = session(None);
    let join = hash_join(build, probe, JoinType::Inner, PartitionMode::CollectLeft)
        .build_exec()
        .unwrap();
    let placed = distribute(&cluster, join, context.state().config())
        .map(Distributed::into_plan)
        .unwrap()
        .unwrap();
    // The bytes each worker reads, by gather: the build's files spread over both workers.
    let mut bytes: Vec<BTreeMap<String, u64>> = vec![];
    placed
        .apply(|node| {
            if let Some(gather) = node.downcast_ref::<GatherExec>() {
                let mut by_worker = BTreeMap::new();
                for task in gather.tasks() {
                    if let crate::gather::Placement::Fixed { worker, .. } = &task.placement {
                        *by_worker.entry(worker.clone()).or_default() += task.bytes;
                    }
                }
                bytes.push(by_worker);
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
    assert!(
        bytes
            .iter()
            .any(|by_worker| by_worker.len() == 2 && by_worker.values().all(|&b| b > 0)),
        "{bytes:?} {}",
        datafusion::physical_plan::displayable(placed.as_ref()).indent(true)
    );
    let batches =
        tokio::time::timeout(Duration::from_secs(30), collect(placed, context.task_ctx()))
            .await
            .unwrap()
            .unwrap();
    assert_eq!(joined(&batches), (0..8).collect::<Vec<i64>>());
    workers.abort_all();
}

/// The worker that runs a task is recorded as the reader of the ranges the task reads: every
/// worker of a fanned-out stage of its own, and the one worker of a query run whole all of them.
#[tokio::test]
async fn the_worker_that_runs_a_task_is_recorded_as_the_reader_of_its_ranges() {
    use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;

    use crate::locality::worker_bit;

    let store = Arc::new(InMemory::new());
    let probe = probe_scan(&store).await;
    let secret = Secret::new(b"read-locality");
    let (coordinator, address) =
        Coordinator::bind("127.0.0.1:0", secret.clone(), Handle::current())
            .await
            .unwrap();
    let mut membership = coordinator.membership();
    let mut workers = JoinSet::new();
    for id in ["reader-a", "reader-b"] {
        let options = WorkerOptions {
            id: id.into(),
            coordinators: vec![address.to_string()],
            secret: secret.clone(),
            mesh_address: "127.0.0.1:0".parse().unwrap(),
            compression: MeshCompression::None,
            connections_per_peer: 1,
            mesh: Handle::current(),
            background: Handle::current(),
        };
        workers.spawn(run_worker(
            session(Some(Arc::clone(&store))).state(),
            options,
        ));
    }
    tokio::time::timeout(
        Duration::from_secs(10),
        membership.wait_for(|membership| membership.workers.len() == 2),
    )
    .await
    .unwrap()
    .unwrap();
    let cluster = Cluster::new(coordinator);
    let ranges: Vec<String> = (0..16)
        .map(|file| format!("input/{file}.parquet"))
        .collect();
    // The probe scan reads its one column, `a`.
    let columns: Arc<[Arc<str>]> = Arc::new([Arc::from("a")]);
    let holders = || {
        cluster
            .locality()
            .holders(ranges.iter().map(|path| (path.as_str(), 0, &columns[..])))
    };
    assert!(holders().iter().all(|&held| held == 0));
    let run = |context: SessionContext| {
        let plan: Arc<dyn ExecutionPlan> =
            Arc::new(CoalescePartitionsExec::new(Arc::clone(&probe)));
        let placed = distribute(&cluster, plan, context.state().config())
            .map(Distributed::into_plan)
            .unwrap()
            .unwrap();
        async move { collect(placed, context.task_ctx()).await.unwrap() }
    };
    // Fanned out, each worker reads its share, also where its scan feeds an exchange.
    let grouped = || -> Arc<dyn ExecutionPlan> {
        use datafusion::physical_expr::Partitioning;
        use datafusion::physical_expr::expressions::Column;
        use datafusion::physical_plan::aggregates::{
            AggregateExec, AggregateMode, PhysicalGroupBy,
        };
        use datafusion::physical_plan::repartition::RepartitionExec;

        let key = || -> Arc<dyn datafusion::physical_expr::PhysicalExpr> {
            Arc::new(Column::new("a", 0))
        };
        let group = || PhysicalGroupBy::new_single(vec![(key(), "a".to_string())]);
        let partial: Arc<dyn ExecutionPlan> = Arc::new(
            AggregateExec::try_new(
                AggregateMode::Partial,
                group(),
                vec![],
                vec![],
                Arc::clone(&probe),
                probe.schema(),
            )
            .unwrap(),
        );
        let hashed = Arc::new(
            RepartitionExec::try_new(Arc::clone(&partial), Partitioning::Hash(vec![key()], 4))
                .unwrap(),
        );
        Arc::new(
            AggregateExec::try_new(
                AggregateMode::FinalPartitioned,
                group(),
                vec![],
                vec![],
                hashed,
                partial.schema(),
            )
            .unwrap(),
        )
    };
    let context = session(Some(Arc::clone(&store)));
    let placed = distribute(
        &cluster,
        Arc::new(CoalescePartitionsExec::new(grouped())),
        context.state().config(),
    )
    .map(Distributed::into_plan)
    .unwrap()
    .unwrap();
    collect(placed, context.task_ctx()).await.unwrap();
    let bits = [worker_bit("reader-a"), worker_bit("reader-b")];
    let either = bits[0] | bits[1];
    let produced = holders();
    assert!(
        produced
            .iter()
            .all(|&held| held != 0 && held & !either == 0),
        "{produced:?}"
    );
    run(session(Some(Arc::clone(&store)))).await;
    let fanned = holders();
    assert!(fanned.iter().all(|&held| held != 0 && held & !either == 0));
    assert!(
        bits.iter()
            .all(|&bit| fanned.iter().any(|&held| held & bit != 0)),
        "{fanned:?}"
    );
    // Whole on one worker, that worker reads them all.
    let mut options = default_session_options();
    options
        .set("lakeserve.distributed.spread_by_cost", "false")
        .unwrap();
    let whole = SessionContext::new_with_config(SessionConfig::from(options));
    whole.runtime_env().register_object_store(
        ObjectStoreUrl::parse("memory://source").unwrap().as_ref(),
        Arc::clone(&store) as Arc<dyn ObjectStore>,
    );
    run(whole).await;
    let single = holders();
    let common = single.iter().fold(either, |all, &held| all & held);
    assert!(bits.iter().any(|&bit| common & bit != 0), "{single:?}");
    workers.abort_all();
}
