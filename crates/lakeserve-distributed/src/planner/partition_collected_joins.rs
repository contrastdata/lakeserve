//! Rewriting collected hash joins that cannot be cut into partitioned joins.

use std::sync::Arc;

use datafusion::common::Result;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::config::ConfigOptions;
use datafusion::physical_expr::{Distribution, Partitioning};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};

use super::qualify::{StageInputs, build_side_not_preserved, replicated, without_coalesce};

/// Rewrites the collected hash joins that preserve their build side, or whose build side is too
/// large for every worker to read whole, into partitioned joins.
///
/// A partitioned join runs on the workers as a stage above two exchanges, where a collected join
/// that cannot be cut runs on the coordinator with everything under its build side. Sides whose
/// partitions already hold the same keys, such as scans with the same key groups, need no exchange.
///
/// A collected join's output is partitioned as its probe side is; the partitioned join's, by its
/// keys. A parent that relied on the probe side's partitioning, such as a partitioned join on
/// other keys above it, has its input hashed again by the keys it requires.
#[derive(Debug)]
pub(super) struct PartitionCollectedJoins {
    replicated_scan_max_size: u64,
    /// The most bytes of rows held in memory a stage's plan carries to every worker.
    rows_inline_max: usize,
}

impl PartitionCollectedJoins {
    pub(super) fn new(replicated_scan_max_size: u64, rows_inline_max: usize) -> Self {
        Self {
            replicated_scan_max_size,
            rows_inline_max,
        }
    }

    fn partition(
        &self,
        node: Arc<dyn ExecutionPlan>,
        partitions: usize,
    ) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
        let Some(join) = node.downcast_ref::<HashJoinExec>() else {
            return Ok(Transformed::no(node));
        };
        // A null-aware anti join must see every NULL of its build side.
        if *join.partition_mode() != PartitionMode::CollectLeft || join.null_aware {
            return Ok(Transformed::no(node));
        }
        let mut inputs = StageInputs::carrying(self.rows_inline_max);
        if build_side_not_preserved(join.join_type())
            && replicated(join.left(), &mut inputs)
            && inputs.replicated_bytes <= self.replicated_scan_max_size
        {
            return Ok(Transformed::no(node));
        }
        // A coalesce that applies a limit stays, below the repartition.
        let build = Arc::clone(without_coalesce(join.left()));
        let (left_keys, right_keys): (Vec<_>, Vec<_>) = join
            .on()
            .iter()
            .map(|(left, right)| (Arc::clone(left), Arc::clone(right)))
            .unzip();
        // A probe side hashed by the join keys already, such as an aggregate grouped by them,
        // keeps its partitions, and the build side is hashed to match them.
        let probe = join.right();
        if probe.output_partitioning().partition_count() > 1 {
            let in_place = partitioned(join, Arc::clone(&build), Arc::clone(probe))?;
            let requirements = in_place.input_distribution_requirements();
            let sides = [build.as_ref(), probe.as_ref()];
            if requirements
                .unsatisfied_co_partitioned_children(in_place.name(), &sides)?
                .is_empty()
            {
                return Ok(Transformed::yes(in_place));
            }
        }
        let keyed = Distribution::KeyPartitioned(right_keys.clone());
        let (right, partitions): (Arc<dyn ExecutionPlan>, _) = match probe.output_partitioning() {
            Partitioning::Hash(_, count)
                if *count > 1
                    && probe
                        .output_partitioning()
                        .satisfaction(&keyed, probe.equivalence_properties(), false)
                        .is_satisfied() =>
            {
                (Arc::clone(probe), *count)
            }
            _ => {
                let right = RepartitionExec::try_new(
                    Arc::clone(probe),
                    Partitioning::Hash(right_keys, partitions),
                )?;
                (Arc::new(right), partitions)
            }
        };
        let left = RepartitionExec::try_new(build, Partitioning::Hash(left_keys, partitions))?;
        Ok(Transformed::yes(partitioned(join, Arc::new(left), right)?))
    }

    /// Partitions the collected joins of `node` bottom up. A node above a rewritten join has each
    /// input whose partitioning no longer satisfies what it requires hashed by the keys it
    /// requires, or gathered into one partition: a rewritten join is partitioned by its own keys,
    /// no longer as its probe side, which may have been a single partition, as a collected join
    /// above requires of its build side.
    fn rewrite(
        &self,
        node: Arc<dyn ExecutionPlan>,
        partitions: usize,
    ) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
        let mut below = false;
        let mut children = Vec::with_capacity(node.children().len());
        for child in node.children() {
            let child = self.rewrite(Arc::clone(child), partitions)?;
            below |= child.transformed;
            children.push(child.data);
        }
        let node = if below {
            let required = node.input_distribution_requirements().into_per_child();
            // Rows that are together by some of the keys are together by all of them. That is
            // not enough for a join, whose sides must also agree on where they are.
            let some_keys = required.len() == 1;
            let children = children
                .into_iter()
                .zip(required)
                .map(|(child, required)| satisfying(child, required, some_keys))
                .collect::<Result<Vec<_>>>()?;
            super::replace_children(node, children)?
        } else {
            node
        };
        let partitioned = self.partition(node, partitions)?;
        Ok(Transformed::new(
            partitioned.data,
            below || partitioned.transformed,
            TreeNodeRecursion::Continue,
        ))
    }
}

fn partitioned(
    join: &HashJoinExec,
    left: Arc<dyn ExecutionPlan>,
    right: Arc<dyn ExecutionPlan>,
) -> Result<Arc<dyn ExecutionPlan>> {
    join.builder()
        .with_partition_mode(PartitionMode::Partitioned)
        .with_new_children(vec![left, right])?
        .reset_state()
        .build_exec()
}

/// `child`, satisfying `required` if its partitioning does not: hashed again by the keys it
/// requires, into as many partitions as it has, or gathered into one partition. With `some_keys`,
/// a partitioning by some of the keys satisfies it.
#[expect(
    deprecated,
    reason = "HashPartitioned is accepted during the KeyPartitioned migration"
)]
fn satisfying(
    child: Arc<dyn ExecutionPlan>,
    required: Distribution,
    some_keys: bool,
) -> Result<Arc<dyn ExecutionPlan>> {
    let keys = match &required {
        Distribution::KeyPartitioned(keys) | Distribution::HashPartitioned(keys) => keys,
        Distribution::SinglePartition if child.output_partitioning().partition_count() > 1 => {
            return Ok(Arc::new(CoalescePartitionsExec::new(child)));
        }
        _ => return Ok(child),
    };
    let partitioning = child.output_partitioning();
    if partitioning
        .satisfaction(&required, child.equivalence_properties(), some_keys)
        .is_satisfied()
    {
        return Ok(child);
    }
    let count = partitioning.partition_count();
    Ok(Arc::new(RepartitionExec::try_new(
        child,
        Partitioning::Hash(keys.clone(), count),
    )?))
}

impl PhysicalOptimizerRule for PartitionCollectedJoins {
    /// Returns `plan` unchanged if a partitioned join's sides end up with different partition
    /// counts, which a parent planned on a rewritten join's output partitioning can cause and the
    /// sanity check does not compare.
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        // The repartitions use the plan's partition count; the exchanges that replace them
        // choose their own.
        let partitions = config.execution.target_partitions;
        let rewritten = self.rewrite(Arc::clone(&plan), partitions)?;
        if rewritten.transformed && sides_differ(&rewritten.data)? {
            return Ok(plan);
        }
        Ok(rewritten.data)
    }

    fn name(&self) -> &str {
        "PartitionCollectedJoins"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

fn sides_differ(plan: &Arc<dyn ExecutionPlan>) -> Result<bool> {
    plan.exists(|node| {
        Ok(node.downcast_ref::<HashJoinExec>().is_some_and(|join| {
            *join.partition_mode() == PartitionMode::Partitioned
                && join.left().properties().partitioning.partition_count()
                    != join.right().properties().partitioning.partition_count()
        }))
    })
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::common::JoinType;
    use datafusion::physical_expr::PhysicalExpr;
    use datafusion::physical_expr::expressions::Column;
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::physical_plan::joins::HashJoinExecBuilder;

    use super::*;
    use crate::test::hash_join;

    fn input(name: &str, partitions: usize) -> Arc<dyn ExecutionPlan> {
        let schema = Arc::new(Schema::new(vec![Field::new(name, DataType::Int64, true)]));
        Arc::new(EmptyExec::new(schema).with_partitions(partitions))
    }

    fn collected_join(
        build: Arc<dyn ExecutionPlan>,
        join_type: JoinType,
        null_aware: bool,
    ) -> Arc<dyn ExecutionPlan> {
        hash_join(build, input("b", 4), join_type, PartitionMode::CollectLeft)
            .with_null_aware(null_aware)
            .build_exec()
            .unwrap()
    }

    fn coalesced(fetch: Option<usize>) -> Arc<dyn ExecutionPlan> {
        Arc::new(CoalescePartitionsExec::new(input("a", 4)).with_fetch(fetch))
    }

    fn optimize(
        plan: &Arc<dyn ExecutionPlan>,
        replicated_scan_max_size: u64,
        partitions: usize,
    ) -> Arc<dyn ExecutionPlan> {
        let mut config = ConfigOptions::new();
        config.execution.target_partitions = partitions;
        PartitionCollectedJoins::new(replicated_scan_max_size, 256 << 10)
            .optimize(Arc::clone(plan), &config)
            .unwrap()
    }

    #[test]
    fn build_preserving_joins_are_partitioned() {
        let inner = collected_join(coalesced(None), JoinType::Inner, false);
        assert!(Arc::ptr_eq(&optimize(&inner, 1 << 30, 32), &inner));

        let left = collected_join(coalesced(None), JoinType::Left, false);
        let join = optimize(&left, 1 << 30, 32);
        assert_eq!(
            *join
                .downcast_ref::<HashJoinExec>()
                .unwrap()
                .partition_mode(),
            PartitionMode::Partitioned
        );
        for child in join.children() {
            let repartition = child.downcast_ref::<RepartitionExec>().unwrap();
            assert_eq!(repartition.partitioning().partition_count(), 32);
        }
        // The gathering of the build side goes.
        assert!(!join.children()[0].children()[0].is::<CoalescePartitionsExec>());
        assert_eq!(join.properties().partitioning.partition_count(), 32);
    }

    // DataFusion deprecates `with_dynamic_filter_expr` without a replacement: it sets a join's filter
    // only when it decodes a plan. The test gives the join the filter the optimizer would have.
    #[test]
    #[expect(deprecated)]
    fn a_rewritten_join_fills_the_dynamic_filter_the_scans_read() {
        use datafusion::physical_expr::expressions::{DynamicFilterPhysicalExpr, lit};
        // A join that keeps its build rows, with the filter the optimizer gave its probe side.
        let filter = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![Arc::new(Column::new("b", 0)) as Arc<dyn PhysicalExpr>],
            lit(true),
        ));
        let left = hash_join(
            coalesced(None),
            input("b", 4),
            JoinType::Left,
            PartitionMode::CollectLeft,
        )
        .build()
        .unwrap()
        .with_dynamic_filter_expr(Arc::clone(&filter))
        .unwrap();
        let join = optimize(&(Arc::new(left) as Arc<dyn ExecutionPlan>), 1 << 30, 32);
        let produced = join.dynamic_expressions_produced();
        assert_eq!(
            produced
                .iter()
                .filter_map(|expr| expr.expression_id())
                .collect::<Vec<_>>(),
            [filter.expression_id().unwrap()]
        );
    }

    #[test]
    fn probe_sides_hashed_by_the_join_keys_keep_their_partitions() {
        let schema = Arc::new(Schema::new(vec![Field::new("b", DataType::Int64, true)]));
        let key: Arc<dyn PhysicalExpr> = Arc::new(Column::new("b", 0));
        let probe: Arc<dyn ExecutionPlan> = Arc::new(
            RepartitionExec::try_new(
                Arc::new(EmptyExec::new(schema)),
                Partitioning::Hash(vec![key], 16),
            )
            .unwrap(),
        );
        let semi = hash_join(
            coalesced(None),
            probe,
            JoinType::LeftSemi,
            PartitionMode::CollectLeft,
        )
        .build_exec()
        .unwrap();
        let join = optimize(&semi, 1 << 30, 32);
        let children = join.children();
        let build = children[0].downcast_ref::<RepartitionExec>().unwrap();
        assert_eq!(build.partitioning().partition_count(), 16);
        let probe = children[1].downcast_ref::<RepartitionExec>().unwrap();
        assert!(probe.input().is::<EmptyExec>());
    }

    /// A partitioned join on `c` above a collected semi join on `k` whose probe side is hashed by
    /// `c`, as a query plans that keeps the customers who bought any of a few frequent items.
    fn semi_join_under_a_partitioned_join() -> Arc<dyn ExecutionPlan> {
        let column = |name: &str, index: usize| -> Arc<dyn PhysicalExpr> {
            Arc::new(Column::new(name, index))
        };
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, true),
            Field::new("c", DataType::Int64, true),
        ]));
        let probe: Arc<dyn ExecutionPlan> = Arc::new(
            RepartitionExec::try_new(
                Arc::new(EmptyExec::new(schema).with_partitions(4)),
                Partitioning::Hash(vec![column("c", 1)], 16),
            )
            .unwrap(),
        );
        // A build side under a limit is not read whole by every worker: the join is partitioned.
        let semi = hash_join(
            coalesced(Some(10)),
            probe,
            JoinType::RightSemi,
            PartitionMode::CollectLeft,
        )
        .build_exec()
        .unwrap();
        // The collected join's output is hashed by `c`, which the join above relies on.
        assert!(matches!(
            semi.output_partitioning(),
            Partitioning::Hash(keys, 16) if keys[0].eq(&column("c", 1))
        ));
        let customers: Arc<dyn ExecutionPlan> = Arc::new(
            RepartitionExec::try_new(input("b", 4), Partitioning::Hash(vec![column("b", 0)], 16))
                .unwrap(),
        );
        HashJoinExecBuilder::new(
            semi,
            customers,
            vec![(column("c", 1), column("b", 0))],
            JoinType::LeftSemi,
        )
        .with_partition_mode(PartitionMode::Partitioned)
        .build_exec()
        .unwrap()
    }

    #[test]
    fn a_partitioned_join_above_a_partitioned_one_keeps_its_keys() {
        let plan = semi_join_under_a_partitioned_join();
        let join = optimize(&plan, 1 << 30, 16);
        let top = join.downcast_ref::<HashJoinExec>().unwrap();
        assert_eq!(*top.partition_mode(), PartitionMode::Partitioned);
        // The semi join is partitioned by `k` now, and hashed again by `c` for the join above.
        let left = top.left();
        let rehashed = left.downcast_ref::<RepartitionExec>().unwrap();
        let semi = rehashed.input().downcast_ref::<HashJoinExec>().unwrap();
        assert_eq!(*semi.partition_mode(), PartitionMode::Partitioned);
        let required = join.input_distribution_requirements().into_per_child();
        for (child, required) in join.children().iter().zip(required) {
            assert!(
                child
                    .output_partitioning()
                    .satisfaction(&required, child.equivalence_properties(), false)
                    .is_satisfied(),
                "{required} is not satisfied by {:?}",
                child.output_partitioning()
            );
            assert_eq!(child.output_partitioning().partition_count(), 16);
        }
    }

    /// A collected join whose build side is a collected left join of two one-partition inputs:
    /// the left join, partitioned, returns as many partitions as it hashes into.
    #[test]
    fn a_collected_join_above_a_rewritten_one_reads_one_partition() {
        let left = hash_join(
            input("a", 1),
            input("c", 1),
            JoinType::Left,
            PartitionMode::CollectLeft,
        )
        .build_exec()
        .unwrap();
        let plan = collected_join(left, JoinType::Inner, false);
        for replicated_scan_max_size in [0, 1 << 30] {
            let plan = optimize(&plan, replicated_scan_max_size, 4);
            let mut joins = 0;
            plan.apply(|node| {
                let Some(join) = node.downcast_ref::<HashJoinExec>() else {
                    return Ok(TreeNodeRecursion::Continue);
                };
                joins += 1;
                let (left, right) = (
                    join.left().output_partitioning().partition_count(),
                    join.right().output_partitioning().partition_count(),
                );
                match join.partition_mode() {
                    PartitionMode::CollectLeft => assert_eq!(left, 1, "{join:?}"),
                    _ => assert_eq!(left, right, "{join:?}"),
                }
                Ok(TreeNodeRecursion::Continue)
            })
            .unwrap();
            assert_eq!(joins, 2);
        }
    }

    #[test]
    fn a_limiting_coalesce_stays_below_the_repartition() {
        let limited = collected_join(coalesced(Some(10)), JoinType::Left, false);
        let join = optimize(&limited, 1 << 30, 8);
        assert!(join.children()[0].children()[0].is::<CoalescePartitionsExec>());
    }

    #[test]
    fn null_aware_joins_are_not_partitioned() {
        let anti = collected_join(input("a", 1), JoinType::LeftAnti, true);
        assert!(Arc::ptr_eq(&optimize(&anti, 0, 8), &anti));
    }
}
