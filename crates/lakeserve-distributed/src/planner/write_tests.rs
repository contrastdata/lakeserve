#![expect(clippy::unwrap_used, clippy::panic)]

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::ScalarValue;
use datafusion::execution::TaskContext;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{
    LexOrdering, Partitioning, PhysicalSortExpr, RangePartitioning, SplitPoint,
};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::union::UnionExec;
use lakeserve_iceberg::SnapshotUpdateKind;
use lakeserve_iceberg::physical_plan::write_requirements::{WriteDistribution, WriteKey};
use lakeserve_iceberg::physical_plan::{
    IcebergCommitExec, IcebergWriterExec, IcebergWriterExecOptions, prepare_iceberg_write_context,
};
use lakeserve_iceberg::spec::Transform;
use lakeserve_mesh::{Coordinator, Secret};
use lakeserve_physical_plan::barrier::BarrierExec;
use lakeserve_source::datasource::PhysicalSinkMode;
use tokio::runtime::Handle;

use super::*;
use crate::codec::StageCodec;
use crate::options::OptionChanges;
use crate::proto::decode_remote_physical_plan;
use crate::test::{files, parquet_scan_of, worker};

pub(super) fn writer(
    input: Arc<dyn ExecutionPlan>,
    partitioning: Partitioning,
) -> Arc<dyn ExecutionPlan> {
    writer_with_options(input, partitioning, IcebergWriterExecOptions::default())
}

pub(super) fn writer_with_options(
    input: Arc<dyn ExecutionPlan>,
    partitioning: Partitioning,
    mut options: IcebergWriterExecOptions,
) -> Arc<dyn ExecutionPlan> {
    let table = "file:///distributed-write/".parse().unwrap();
    if matches!(partitioning, Partitioning::Hash(..)) {
        options.requirements.distribution = WriteDistribution::Clustered(vec![WriteKey::Field {
            source_id: 1,
            transform: Transform::Identity,
        }]);
    }
    let context = prepare_iceberg_write_context(
        &table,
        None,
        &options,
        &[],
        &PhysicalSinkMode::Append,
        input.schema().as_ref(),
    )
    .unwrap();
    let input = Arc::new(RepartitionExec::try_new(input, partitioning).unwrap());
    Arc::new(
        IcebergWriterExec::new(
            input,
            table,
            vec![],
            PhysicalSinkMode::Append,
            false,
            options,
            context,
        )
        .unwrap(),
    )
}

pub(super) fn commit(writer: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
    Arc::new(IcebergCommitExec::new(
        Arc::new(CoalescePartitionsExec::new(writer)),
        "file:///distributed-write/".parse().unwrap(),
        None,
        SnapshotUpdateKind::FastAppend,
    ))
}

pub(super) async fn planner<'a>(
    workers: &'a [WorkerInfo],
    options: &'a DistributedOptions,
) -> StagePlanner<'a> {
    let (coordinator, _) =
        Coordinator::bind("127.0.0.1:0", Secret::new(b"writer"), Handle::current())
            .await
            .unwrap();
    StagePlanner::new(
        Arc::new(Query {
            id: "writer".into(),
            cluster: Cluster::new(coordinator),
            policy: Default::default(),
            options: OptionChanges::default(),
            shared_sent: Default::default(),
        }),
        workers,
        options,
    )
}

fn scan() -> Arc<dyn ExecutionPlan> {
    let paths = (0..16)
        .map(|index| format!("file-{index}.parquet"))
        .collect::<Vec<_>>();
    parquet_scan_of(
        files(&paths.iter().map(String::as_str).collect::<Vec<_>>()),
        None,
    )
}

fn writer_gather(plan: &Arc<dyn ExecutionPlan>) -> &GatherExec {
    let input = plan.children()[0];
    let input = qualify::without_coalesce(input);
    input.downcast_ref::<GatherExec>().unwrap()
}

/// The partitions of each scan of `plan`.
fn scan_partitions(plan: &Arc<dyn ExecutionPlan>) -> Vec<usize> {
    let mut partitions = vec![];
    plan.apply(|node| {
        if let Some((config, _)) = parquet_scan(node) {
            partitions.push(config.file_groups.len());
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .unwrap();
    partitions
}

#[tokio::test]
async fn writing_stages_scan_in_a_partition_per_core() {
    let workers = [worker("a", 2), worker("b", 4)];
    let options = DistributedOptions {
        single_worker_threshold: 0,
        ..Default::default()
    };
    let mut planner = planner(&workers, &options).await;
    let paths = (0..64)
        .map(|index| format!("file-{index}.parquet"))
        .collect::<Vec<_>>();
    let scan = || {
        parquet_scan_of(
            files(&paths.iter().map(String::as_str).collect::<Vec<_>>()),
            None,
        )
    };
    let write = writer(scan(), Partitioning::RoundRobinBatch(6));
    let read = scan();
    for (stage, per_core) in [(&write, 1), (&read, options.scan_partitions_per_core)] {
        let Some(StagePlan::Leaf { plan, partitioned }) = planner.stage_plan(stage).unwrap() else {
            panic!("a scan of files is a leaf stage");
        };
        let assignments = planner.place_leaf(&partitioned, false);
        assert_eq!(assignments.len(), 2);
        for assignment in assignments {
            let cores = workers[assignment.worker].cores as usize;
            let splits = assignment.split_count();
            let task = planner.with_splits(plan, &partitioned, assignment).unwrap();
            // Each worker has more files than partitions, so it fills them all.
            assert!(splits > cores * per_core, "{splits} splits");
            assert_eq!(scan_partitions(&task), vec![cores * per_core]);
        }
    }
}

#[tokio::test]
async fn writer_effects_do_not_move_commits_or_barriers() {
    let write = writer(scan(), Partitioning::RoundRobinBatch(3));
    assert_eq!(effects(&write).unwrap(), Effects::Staged);
    assert_eq!(effects(&scan()).unwrap(), Effects::None);
    let committed = commit(Arc::clone(&write));
    assert_eq!(effects(&committed).unwrap(), Effects::Immediate);
    let barrier: Arc<dyn ExecutionPlan> = Arc::new(BarrierExec::new(
        vec![Arc::new(EmptyExec::new(Arc::new(Schema::empty())))],
        committed,
    ));
    assert_eq!(effects(&barrier).unwrap(), Effects::Immediate);
    let workers = [worker("a", 2), worker("b", 8)];
    let options = DistributedOptions {
        single_worker_threshold: 0,
        ..Default::default()
    };
    let mut planner = planner(&workers, &options).await;
    assert!(planner.single_worker_plan(&barrier).unwrap().is_none());
    let placed = planner
        .cut_checked(barrier, &ConfigOptions::default())
        .unwrap()
        .unwrap();
    assert!(placed.is::<BarrierExec>());
    let committed = placed.downcast_ref::<BarrierExec>().unwrap().plan();
    assert!(committed.is::<IcebergCommitExec>());
    let gather = writer_gather(committed);
    let mut counts = Vec::new();
    for task in gather.tasks() {
        let decoded =
            decode_remote_physical_plan(&TaskContext::default(), &StageCodec, &task.plan).unwrap();
        assert_eq!(effects(&decoded).unwrap(), Effects::Staged);
        counts.push(writer_partitions(&decoded).unwrap().unwrap());
    }
    assert_eq!(counts.iter().sum::<usize>(), 3);
    assert_eq!(counts.len(), 2);
    assert!(!placed.exists(|node| Ok(qualify::is_writer(node))).unwrap());
}

#[tokio::test]
async fn a_rewrite_of_data_files_stages_its_writers_as_an_insert_does() {
    let table: url::Url = "file:///distributed-write/".parse().unwrap();
    // The scan of the file groups: a partition for each writer.
    let input = UnionExec::try_new(vec![scan(), scan()]).unwrap();
    let options = IcebergWriterExecOptions {
        rewrite_lineage: true,
        ..Default::default()
    };
    let context = prepare_iceberg_write_context(
        &table,
        None,
        &options,
        &[],
        &PhysicalSinkMode::Append,
        input.schema().as_ref(),
    )
    .unwrap();
    let writer: Arc<dyn ExecutionPlan> = Arc::new(
        IcebergWriterExec::new(
            input,
            table.clone(),
            vec![],
            PhysicalSinkMode::Append,
            false,
            options,
            context,
        )
        .unwrap(),
    );
    assert_eq!(effects(&writer).unwrap(), Effects::Staged);
    let rewrite: Arc<dyn ExecutionPlan> = Arc::new(
        IcebergCommitExec::new(
            Arc::new(CoalescePartitionsExec::new(writer)),
            table,
            None,
            SnapshotUpdateKind::RewriteDataFiles,
        )
        .with_removed_data_file_paths(vec!["file-0.parquet".to_string()])
        .with_remove_dangling_deletes(true),
    );
    assert_eq!(effects(&rewrite).unwrap(), Effects::Immediate);
    let workers = [worker("a", 2), worker("b", 8)];
    let options = DistributedOptions {
        single_worker_threshold: 0,
        ..Default::default()
    };
    let mut planner = planner(&workers, &options).await;
    let placed = planner
        .cut_checked(rewrite, &ConfigOptions::default())
        .unwrap()
        .unwrap();
    // The commit stays on the coordinator, with what it replaces.
    let commit = placed.downcast_ref::<IcebergCommitExec>().unwrap();
    assert_eq!(
        commit.snapshot_update_kind(),
        SnapshotUpdateKind::RewriteDataFiles
    );
    assert!(commit.remove_dangling_deletes());
    assert_eq!(commit.removed_data_file_paths(), &["file-0.parquet"]);
    assert!(!placed.exists(|node| Ok(qualify::is_writer(node))).unwrap());
    let gather = writer_gather(&placed);
    assert_eq!(gather.tasks().len(), 2);
    for task in gather.tasks() {
        let decoded =
            decode_remote_physical_plan(&TaskContext::default(), &StageCodec, &task.plan).unwrap();
        assert_eq!(effects(&decoded).unwrap(), Effects::Staged);
        let mut lineage = false;
        decoded
            .apply(|node| {
                if let Some(writer) = node.downcast_ref::<IcebergWriterExec>() {
                    lineage = writer.options().rewrite_lineage;
                }
                Ok(TreeNodeRecursion::Continue)
            })
            .unwrap();
        assert!(
            lineage,
            "the writers keep the lineage of the rows they rewrite"
        );
    }
}

#[tokio::test]
async fn hash_writers_keep_the_planned_partition_count() {
    let mut workers = [worker("a", 8), worker("b", 8)];
    for worker in &mut workers {
        worker.address = "127.0.0.1:1234".into();
    }
    let options = DistributedOptions {
        single_worker_threshold: 0,
        ..Default::default()
    };
    let mut planner = planner(&workers, &options).await;
    let write = writer(
        scan(),
        Partitioning::Hash(vec![Arc::new(Column::new("a", 0))], 3),
    );
    let placed = planner
        .cut_checked(commit(write), &ConfigOptions::default())
        .unwrap()
        .unwrap();
    let gather = writer_gather(&placed);
    let mut counts = Vec::new();
    for task in gather.tasks() {
        assert!(!task.producers.is_empty());
        assert!(
            task.producers
                .iter()
                .all(|producer| producer.partition_count == 3)
        );
        let decoded =
            decode_remote_physical_plan(&TaskContext::default(), &StageCodec, &task.plan).unwrap();
        counts.push(writer_partitions(&decoded).unwrap().unwrap());
    }
    assert_eq!(counts, vec![2, 1]);
    let read: Arc<dyn ExecutionPlan> = Arc::new(
        RepartitionExec::try_new(
            scan(),
            Partitioning::Hash(vec![Arc::new(Column::new("a", 0))], 3),
        )
        .unwrap(),
    );
    let Some(StagePlan::Intermediate { partitions, .. }) = planner.stage_plan(&read).unwrap()
    else {
        panic!("read hash stage");
    };
    assert_eq!(partitions, 16);
    let nested = commit(writer(
        read,
        Partitioning::Hash(vec![Arc::new(Column::new("a", 0))], 3),
    ));
    let placed = planner
        .cut_checked(nested, &ConfigOptions::default())
        .unwrap()
        .unwrap();
    for task in writer_gather(&placed).tasks() {
        let counts = task
            .producers
            .iter()
            .map(|stage| stage.partition_count)
            .collect::<std::collections::BTreeSet<_>>();
        assert_eq!(counts, std::collections::BTreeSet::from([3, 16]));
        for input in &task.inputs {
            assert_eq!(
                input.partitions.len(),
                if input.partition_count == 16 {
                    8
                } else if input.partitions.contains(&0) {
                    2
                } else {
                    1
                }
            );
        }
    }
}

#[tokio::test]
async fn small_and_unsupported_write_shapes_keep_their_contracts() {
    let mut workers = [worker("a", 4), worker("b", 4)];
    for worker in &mut workers {
        worker.address = "127.0.0.1:1234".into();
    }
    let options = DistributedOptions::default();
    let write = writer(scan(), Partitioning::RoundRobinBatch(3));
    assert!(small_write(&commit(write), options.single_worker_threshold).unwrap());
    assert!(!small_write(&scan(), options.single_worker_threshold).unwrap());
    let ordering =
        LexOrdering::new([PhysicalSortExpr::new_default(Arc::new(Column::new("a", 0)))]).unwrap();
    let range = Partitioning::Range(
        RangePartitioning::try_new(
            ordering,
            vec![SplitPoint::new(vec![ScalarValue::Int64(Some(10))])],
        )
        .unwrap(),
    );
    let write = writer(scan(), range);
    let mut planner = planner(&workers, &options).await;
    assert!(planner.stage_plan(&write).unwrap().is_none());
    let fewer_writers = writer(
        scan(),
        Partitioning::Hash(vec![Arc::new(Column::new("a", 0))], 1),
    );
    assert!(planner.stage_plan(&fewer_writers).unwrap().is_none());
    let empty = writer(
        Arc::new(EmptyExec::new(Arc::new(Schema::new(vec![Field::new(
            "a",
            DataType::Int64,
            true,
        )])))),
        Partitioning::RoundRobinBatch(3),
    );
    assert!(planner.stage_plan(&empty).unwrap().is_none());
}

#[test]
fn resizing_leaf_writers_retains_local_sort_order() {
    let ordering =
        LexOrdering::new([PhysicalSortExpr::new_default(Arc::new(Column::new("a", 0)))]).unwrap();
    let write = writer(scan(), Partitioning::RoundRobinBatch(4));
    let input = Arc::new(
        SortExec::new(ordering.clone(), Arc::clone(write.children()[0]))
            .with_preserve_partitioning(true),
    );
    let write = replace_children(write, vec![input]).unwrap();
    let resized = write::resize_leaf_writer(write, 2).unwrap();
    assert_eq!(writer_partitions(&resized).unwrap(), Some(2));
    assert_eq!(
        resized.children()[0].properties().output_ordering(),
        Some(&ordering)
    );
}
