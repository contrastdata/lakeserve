use std::cmp::Reverse;
use std::sync::Arc;

use datafusion::common::Result;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::physical_expr::Partitioning;
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
use lakeserve_physical_plan::repartition::ExplicitRepartitionExec;

use super::placement::Assignment;
use super::qualify::is_writer;
use super::{SingleWorkerScans, replace_children};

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
