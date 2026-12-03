//! Hash joins that spill what does not fit: DataFusion's hash join with a spill level splits its
//! build side by hash when memory is short, keeps what fits, and joins the rest from disk.

use std::sync::Arc;

use datafusion::common::Result;
use datafusion::execution::memory_pool::MemoryLimit;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::physical_expr::Distribution;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::execution_plan::replace_children_if_necessary;
use datafusion::physical_plan::joins::{HashJoinExec, HashJoinExecBuilder, PartitionMode};
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};

#[derive(Clone, Copy)]
pub(crate) struct OrderedJoinBudget {
    pub(crate) pool: usize,
    pub(crate) merge_per_partition: usize,
}

#[expect(
    clippy::disallowed_methods,
    reason = "a join spills within the pool of the process that runs it"
)]
pub(crate) fn ordered_join_budget(
    runtime: &RuntimeEnv,
    merge_per_partition: usize,
) -> Option<OrderedJoinBudget> {
    match runtime.memory_pool.memory_limit() {
        MemoryLimit::Finite(pool) if runtime.disk_manager.tmp_files_enabled() => {
            Some(OrderedJoinBudget {
                pool,
                merge_per_partition,
            })
        }
        _ => None,
    }
}

/// Let ordered joins keep their probe order while their estimated build fits. Broadcast joins
/// whose consumers require their partitioning must keep it even when their build is too large.
pub(crate) fn spilling_joins(
    plan: Arc<dyn ExecutionPlan>,
    budget: Option<OrderedJoinBudget>,
) -> Result<Arc<dyn ExecutionPlan>> {
    with_spilling_joins(plan, Relied::default(), budget)
}

/// What nodes above rely on in a node's output.
#[derive(Debug, Clone, Copy, Default)]
struct Relied {
    /// Its order: a node above requires an ordering of its input, or keeps the order of an input
    /// whose order a node above relies on.
    order: bool,
    /// Its partitioning: a node above requires its input partitioned by key, or passes the
    /// partitioning of an input whose partitioning a node above relies on.
    partitioning: bool,
}

/// `plan` with its hash joins spilling, given what nodes above rely on in its output.
fn with_spilling_joins(
    plan: Arc<dyn ExecutionPlan>,
    relied: Relied,
    budget: Option<OrderedJoinBudget>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let required = plan.required_input_ordering();
    let maintains = plan.maintains_input_order();
    let distribution = plan.input_distribution_requirements().into_per_child();
    let redistributes = plan.is::<RepartitionExec>()
        || plan.is::<CoalescePartitionsExec>()
        || plan.is::<SortPreservingMergeExec>();
    let children = plan
        .children()
        .into_iter()
        .enumerate()
        .map(|(i, child)| {
            let child_relied = Relied {
                order: required.get(i).is_some_and(Option::is_some)
                    || (relied.order && maintains.get(i).copied().unwrap_or(false)),
                partitioning: matches!(distribution.get(i), Some(Distribution::KeyPartitioned(_)))
                    || (relied.partitioning && !redistributes),
            };
            with_spilling_joins(Arc::clone(child), child_relied, budget)
        })
        .collect::<Result<Vec<_>>>()?;
    // Unchanged children keep the node as it is.
    let plan = replace_children_if_necessary(plan, children)?;
    let Some(join) = plan.downcast_ref::<HashJoinExec>() else {
        return Ok(plan);
    };
    let broadcast = *join.partition_mode() == PartitionMode::CollectLeft;
    if (broadcast && relied.partitioning)
        || join.spill_level().is_some()
        || join.null_aware
        || join.fetch().is_some()
    {
        return Ok(plan);
    }
    let mut builder = HashJoinExecBuilder::from(join);
    if relied.order {
        // If the build alone exceeds the pool, keeping probe order cannot make it fit.
        // restore_orderings will sort the spilling join's output where its consumer needs it.
        let Some(budget) = budget else {
            return Ok(plan);
        };
        // The restoring sort reserves a merge buffer in each output partition before sorting.
        if budget
            .merge_per_partition
            .saturating_mul(plan.output_partitioning().partition_count())
            >= budget.pool
        {
            return Ok(plan);
        }
        let bytes = StatisticsContext::new()
            .compute(join.left().as_ref(), &StatisticsArgs::new())
            .ok()
            .map(|stats| {
                // DataFusion's join selection prices the hash table at 32 bytes per build row.
                let entries = stats
                    .num_rows
                    .get_value()
                    .copied()
                    .unwrap_or(0)
                    .saturating_mul(32);
                stats
                    .total_byte_size
                    .get_value()
                    .copied()
                    .unwrap_or(0)
                    .saturating_add(entries)
            });
        if bytes.is_none_or(|bytes| bytes <= budget.pool) {
            return Ok(plan);
        }
        // This join no longer propagates probe order. A partition-local full sort of its
        // probe only sorted rows that its consumer now has to sort again.
        if let Some(sort) = join.right().downcast_ref::<SortExec>()
            && sort.preserve_partitioning()
            && sort.fetch().is_none()
            && join
                .required_input_ordering()
                .get(1)
                .is_some_and(Option::is_none)
        {
            builder = builder
                .with_new_children(vec![Arc::clone(join.left()), Arc::clone(sort.input())])?;
        }
    }
    let spilling = builder.with_spill_level(Some(0)).build()?;
    Ok(Arc::new(spilling))
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::common::JoinType;
    use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::datasource::source::DataSourceExec;
    use datafusion::physical_expr::expressions::Column;
    use datafusion::physical_expr::{LexOrdering, PhysicalExprRef, PhysicalSortExpr};
    use datafusion::physical_plan::Partitioning;
    use datafusion::physical_plan::sorts::sort::SortExec;

    use super::*;

    fn ordering() -> LexOrdering {
        [PhysicalSortExpr::new_default(Arc::new(Column::new("k", 0)))].into()
    }

    /// An empty source of column `k`, sorted on it.
    fn source() -> Arc<dyn ExecutionPlan> {
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        let config = MemorySourceConfig::try_new(&[vec![]], schema, None)
            .unwrap()
            .try_with_sort_information(vec![ordering()])
            .unwrap();
        DataSourceExec::from_data_source(config)
    }

    fn on() -> Vec<(PhysicalExprRef, PhysicalExprRef)> {
        vec![(
            Arc::new(Column::new("k", 0)) as _,
            Arc::new(Column::new("k", 0)) as _,
        )]
    }

    /// A broadcast join of `probe`, whose output keeps its order and partitioning.
    fn join_of(probe: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
        Arc::new(
            HashJoinExecBuilder::new(source(), probe, on(), JoinType::Inner)
                .with_partition_mode(PartitionMode::CollectLeft)
                .build()
                .unwrap(),
        )
    }

    fn join() -> Arc<dyn ExecutionPlan> {
        join_of(source())
    }

    /// `input` partitioned by hash of `k` into 4.
    fn hashed(input: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
        let k = Arc::new(Column::new("k", 0)) as PhysicalExprRef;
        Arc::new(RepartitionExec::try_new(input, Partitioning::Hash(vec![k], 4)).unwrap())
    }

    /// A join partitioned by hash of `k` of `build` with `probe`.
    fn partitioned(
        build: Arc<dyn ExecutionPlan>,
        probe: Arc<dyn ExecutionPlan>,
    ) -> Arc<dyn ExecutionPlan> {
        Arc::new(
            HashJoinExecBuilder::new(build, probe, on(), JoinType::Inner)
                .with_partition_mode(PartitionMode::Partitioned)
                .build()
                .unwrap(),
        )
    }

    fn spill_levels(plan: &Arc<dyn ExecutionPlan>) -> Vec<Option<usize>> {
        let mut levels = vec![];
        plan.apply(|node| {
            if let Some(join) = node.downcast_ref::<HashJoinExec>() {
                levels.push(join.spill_level());
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
        levels
    }

    #[test]
    fn a_join_whose_order_a_merge_relies_on_keeps_it() {
        let merged = Arc::new(SortPreservingMergeExec::new(ordering(), join()));
        assert_eq!(spill_levels(&spilling_joins(merged, None).unwrap()), [None]);
    }

    #[test]
    fn a_broadcast_join_whose_partitioning_a_join_above_relies_on_keeps_it() {
        // The partitioned join takes the broadcast join's output as partitioned by `k`.
        let above = partitioned(hashed(source()), join_of(hashed(source())));
        assert_eq!(
            spill_levels(&spilling_joins(above, None).unwrap()),
            [Some(0), None]
        );
        // Partitioned again, it may spill.
        let above = partitioned(hashed(source()), hashed(join_of(hashed(source()))));
        assert_eq!(
            spill_levels(&spilling_joins(above, None).unwrap()),
            [Some(0), Some(0)]
        );
    }

    #[test]
    fn a_join_whose_output_is_sorted_again_spills() {
        let sorted = Arc::new(SortExec::new(ordering(), join()));
        assert_eq!(
            spill_levels(&spilling_joins(sorted, None).unwrap()),
            [Some(0)]
        );
        assert_eq!(
            spill_levels(&spilling_joins(join(), None).unwrap()),
            [Some(0)]
        );
    }
}
