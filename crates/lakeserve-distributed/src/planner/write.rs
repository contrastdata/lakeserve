use std::cmp::Reverse;
use std::sync::Arc;

use datafusion::common::Result;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::datasource::source::DataSourceExec;
use datafusion::physical_expr::Partitioning;
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
use lakeserve_common::storage_credentials::is_scoped_scheme;
use lakeserve_common_datafusion::session::topology::Role;
use lakeserve_execution::options::DistributedOptions;
use lakeserve_iceberg::physical_plan::{IcebergCommitExec, IcebergWriterExec};
use lakeserve_mesh::WorkerInfo;
use lakeserve_physical_plan::repartition::ExplicitRepartitionExec;

use super::placement::Assignment;
use super::qualify::is_writer;
use super::{SingleWorkerScans, StagePlanner, qualify, replace_children};
use crate::cluster::Cluster;
use crate::gather::{GatherExec, GatherMode, Placement, StageTask};
use crate::query::Query;
use crate::stage_input::StageInputExec;

/// A lone writer pays for an extra transfer without gaining parallelism. Keep
/// writing here while the coordinator has spare capacity, leaving one core for
/// input and publication. Under load share the jobs in proportion to capacity.
pub(crate) fn keep_writer_here(
    cluster: &Cluster,
    plan: &Arc<dyn ExecutionPlan>,
    options: &DistributedOptions,
    running: usize,
    cores: usize,
) -> bool {
    if Buffered::of(plan, options).is_none() {
        return false;
    }
    let local = cores.saturating_sub(1).max(1);
    if running < local {
        return true;
    }
    let workers = super::compatible_workers(cluster);
    let capacity = workers
        .iter()
        .map(|w| w.cores.max(1) as usize)
        .sum::<usize>();
    let busy = occupied(cluster, &workers).iter().sum::<usize>();
    busy * local >= running * capacity
}

fn occupied(cluster: &Cluster, workers: &[WorkerInfo]) -> Vec<usize> {
    let reports = if workers.iter().any(|w| w.coordinators > 1) {
        cluster.routing()
    } else {
        Default::default()
    };
    cluster.load().running_on(workers, &reports)
}

/// A buffered job is a single replayable source and its entire physical writer.
/// Move it as a unit: splitting at IPC boundaries would multiply small files,
/// break clustering and change the partition completions expected at publication.
pub(crate) struct Buffered<'a> {
    commit: Option<&'a Arc<dyn ExecutionPlan>>,
    writer: &'a Arc<dyn ExecutionPlan>,
    input: crate::write_input::Source,
    id: uuid::Uuid,
    bytes: u64,
}

impl<'a> Buffered<'a> {
    pub(crate) fn of(
        plan: &'a Arc<dyn ExecutionPlan>,
        options: &DistributedOptions,
    ) -> Option<Self> {
        let minimum = options.buffered_write_min_size?;
        let commit = plan.downcast_ref::<IcebergCommitExec>();
        let writer = qualify::without_coalesce(commit.map_or(plan, IcebergCommitExec::input));
        let write = writer.downcast_ref::<IcebergWriterExec>()?;
        let id = write.options().buffered_writer_id?;
        let location = write.write_context().data_location().ok()?;
        if is_scoped_scheme(write.table_url().scheme()) || is_scoped_scheme(location.scheme()) {
            return None;
        }
        let mut scan = write.input();
        while !scan.is::<DataSourceExec>() {
            let children = scan.children();
            let [child] = children.as_slice() else {
                return None;
            };
            scan = child;
        }
        let source = scan.downcast_ref::<DataSourceExec>()?;
        let memory = source.data_source().downcast_ref::<MemorySourceConfig>()?;
        if memory.partitions().len() != 1
            || source.fetch().is_some()
            || scan.output_ordering().is_some()
        {
            return None;
        }
        let bytes = memory.partitions()[0]
            .iter()
            .map(crate::write_input::batch_bytes)
            .sum::<u64>();
        (bytes > 0 && bytes >= minimum).then_some(Self {
            commit: commit.map(|_| plan),
            writer,
            id,
            input: crate::write_input::Source {
                scan: Arc::clone(scan),
                rows: memory.partitions()[0]
                    .iter()
                    .map(|b| b.num_rows() as u64)
                    .sum(),
            },
            bytes,
        })
    }

    pub(super) fn place(
        self,
        query: Arc<Query>,
        workers: &[WorkerInfo],
        options: &DistributedOptions,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        // Input zero is the coordinator stream. Exchanges are numbered from one.
        let stage = Arc::clone(self.writer)
            .transform_up(|node| {
                if !node.is::<DataSourceExec>() {
                    return Ok(Transformed::no(node));
                }
                let input = StageInputExec::new(0_usize, Arc::clone(node.properties()));
                Ok(Transformed::yes(Arc::new(input) as Arc<dyn ExecutionPlan>))
            })?
            .data;
        let mode = GatherMode::Union { fetch: None };
        let planner = StagePlanner::new(Arc::clone(&query), workers, options);
        let Some(encoded) = planner.encode_stage(mode.on_worker(stage), &Default::default())?
        else {
            return Ok(None);
        };
        // No file affinity. Prefer the least loaded worker per core, breaking
        // ties by job so concurrent planners do not all pick the first worker.
        let busy = occupied(&query.cluster, workers);
        let mut order = (0..workers.len()).collect::<Vec<_>>();
        order.rotate_left((self.id.as_u128() % workers.len() as u128) as usize);
        let load = |i: usize| busy[i] as f64 / f64::from(workers[i].cores.max(1));
        order.sort_by(|&a, &b| load(a).total_cmp(&load(b)));
        let placement = Placement::Balanced {
            ranking: order
                .into_iter()
                .map(|i| (workers[i].id.clone(), 0))
                .collect(),
            load_aware: options.single_load_aware,
        };
        let task = StageTask {
            write_input: Some(self.input),
            bytes: self.bytes,
            ..StageTask::new(Role::WorkerWhole, placement, encoded.plan)
        };
        let gather = Arc::new(GatherExec::try_new(
            query,
            Arc::clone(self.writer),
            mode,
            vec![task],
        )?);
        Ok(Some(match self.commit {
            Some(commit) => replace_children(Arc::clone(commit), vec![gather])?,
            None => gather,
        }))
    }
}

pub(super) fn writer_partitions(plan: &Arc<dyn ExecutionPlan>) -> Result<Option<usize>> {
    let mut writers = Vec::new();
    plan.apply(|node| {
        if is_writer(node) {
            writers.push(node.output_partitioning().partition_count());
            return Ok(TreeNodeRecursion::Jump);
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(match writers.as_slice() {
        [count] if *count > 0 => Some(*count),
        _ => None,
    })
}

pub(crate) fn small_write(plan: &Arc<dyn ExecutionPlan>, threshold: u64) -> Result<bool> {
    let mut found = false;
    let mut small = true;
    plan.apply(|node| {
        if is_writer(node) {
            found = true;
            // A write's rows held in memory keep it here, as a write that reads no files.
            small &= SingleWorkerScans::of(node, 0)?.is_some_and(|scans| scans.bytes <= threshold);
            return Ok(TreeNodeRecursion::Jump);
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(found && small)
}

pub(super) fn size_writer_assignments(
    mut assignments: Vec<Assignment>,
    writers: usize,
) -> Vec<(Assignment, usize)> {
    if assignments.is_empty() {
        return vec![];
    }
    let writers = writers.max(1);
    assignments.sort_by_key(|assignment| (Reverse(assignment.bytes()), assignment.worker));
    while assignments.len() > writers {
        let Some(extra) = assignments.pop() else {
            break;
        };
        let least = assignments
            .iter()
            .enumerate()
            .min_by_key(|(_, assignment)| assignment.bytes())
            .map(|(index, _)| index)
            .unwrap_or(0);
        let target = &mut assignments[least];
        for (scan, splits) in extra.splits {
            target.splits.entry(scan).or_default().extend(splits);
        }
        // A worker reads only its own bucket groups of grouped scans, so they move too.
        if let Some(groups) = extra.groups {
            target.groups.get_or_insert_default().extend(groups);
        }
    }
    let remaining = writers - assignments.len();
    let total = assignments
        .iter()
        .map(|assignment| u128::from(assignment.bytes()))
        .sum::<u128>()
        .max(1);
    let mut counts = vec![1; assignments.len()];
    let mut remainders = Vec::with_capacity(assignments.len());
    for (index, assignment) in assignments.iter().enumerate() {
        let share = remaining as u128 * u128::from(assignment.bytes());
        counts[index] += (share / total) as usize;
        remainders.push((share % total, index));
    }
    remainders.sort_by_key(|&(remainder, index)| (Reverse(remainder), index));
    let left = writers - counts.iter().sum::<usize>();
    for index in 0..left {
        counts[remainders[index % remainders.len()].1] += 1;
    }
    assignments.into_iter().zip(counts).collect::<Vec<_>>()
}

pub(super) fn resize_leaf_writer(
    plan: Arc<dyn ExecutionPlan>,
    writers: usize,
) -> Result<Arc<dyn ExecutionPlan>> {
    plan.transform_up(|node| {
        if !is_writer(&node) {
            return Ok(Transformed::no(node));
        }
        let input = resize_writer_input(Arc::clone(node.children()[0]), writers)?;
        Ok(Transformed::yes(replace_children(node, vec![input])?))
    })
    .map(|changed| changed.data)
}

fn resize_writer_input(
    input: Arc<dyn ExecutionPlan>,
    writers: usize,
) -> Result<Arc<dyn ExecutionPlan>> {
    if input.is::<ProjectionExec>()
        || input.is::<FilterExec>()
        || input.is::<CooperativeExec>()
        || input
            .downcast_ref::<SortExec>()
            .is_some_and(|sort| sort.preserve_partitioning())
    {
        let child = resize_writer_input(Arc::clone(input.children()[0]), writers)?;
        return replace_children(input, vec![child]);
    }
    if let Some(repartition) = input.downcast_ref::<ExplicitRepartitionExec>() {
        return Ok(Arc::new(ExplicitRepartitionExec::new(
            Arc::clone(repartition.input()),
            Partitioning::RoundRobinBatch(writers),
        )));
    }
    let child = input
        .downcast_ref::<RepartitionExec>()
        .map(|repartition| Arc::clone(repartition.input()))
        .unwrap_or(input);
    Ok(Arc::new(RepartitionExec::try_new(
        child,
        Partitioning::RoundRobinBatch(writers),
    )?))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use datafusion::datasource::listing::PartitionedFile;

    use super::*;
    use crate::planner::split::Split;

    fn assignment(worker: usize, bytes: u64) -> Assignment {
        Assignment {
            worker,
            fallbacks: vec![],
            expected: None,
            groups: None,
            splits: BTreeMap::from([(
                0,
                vec![Split {
                    file: PartitionedFile::new(format!("{worker}.parquet"), bytes),
                    range: 0,
                    bytes,
                    columns: std::sync::Arc::new([]),
                }],
            )]),
        }
    }

    #[test]
    fn writer_budget_and_splits_survive_task_sizing() {
        for budget in 1..10 {
            let tasks = size_writer_assignments(
                vec![assignment(0, 100), assignment(1, 200), assignment(2, 300)],
                budget,
            );
            assert_eq!(
                tasks.iter().map(|(_, writers)| writers).sum::<usize>(),
                budget
            );
            assert_eq!(
                tasks
                    .iter()
                    .map(|(assignment, _)| assignment.bytes())
                    .sum::<u64>(),
                600
            );
            assert_eq!(
                tasks
                    .iter()
                    .map(|(assignment, _)| assignment.split_count())
                    .sum::<usize>(),
                3
            );
            assert!(tasks.iter().all(|(_, writers)| *writers > 0));
            assert_eq!(tasks.len(), budget.min(3));
        }
        let tasks = size_writer_assignments(vec![assignment(0, 100), assignment(1, 300)], 6);
        let counts = tasks
            .iter()
            .map(|(assignment, writers)| (assignment.worker, *writers))
            .collect::<BTreeMap<_, _>>();
        assert_eq!(counts, BTreeMap::from([(0, 2), (1, 4)]));
    }

    #[test]
    #[expect(clippy::unwrap_used)]
    fn folded_assignments_keep_their_bucket_groups() {
        let grouped = |worker: usize, bytes: u64| Assignment {
            groups: Some(vec![worker]),
            ..assignment(worker, bytes)
        };
        let tasks =
            size_writer_assignments(vec![grouped(0, 100), grouped(1, 200), grouped(2, 300)], 2);
        // Each task reads the groups of the workers whose files it took over, and only those.
        for (assignment, _) in &tasks {
            let mut from: Vec<usize> = assignment
                .splits
                .values()
                .flatten()
                .map(|split| {
                    split.file.object_meta.location.as_ref()[..1]
                        .parse()
                        .unwrap()
                })
                .collect();
            from.sort_unstable();
            let mut groups = assignment.groups.clone().unwrap();
            groups.sort_unstable();
            assert_eq!(groups, from);
        }
        assert_eq!(tasks.len(), 2);
    }
}
