use std::sync::Arc;

use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::config::ConfigOptions;
use datafusion::error::Result;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::{ExecutionPlan, Partitioning, replace_children_if_necessary};

/// Partitions the input of a final aggregate on the grouping keys that a partitioned hash join
/// above it partitions the groups by again. Each group still lies in one partition, so the exchange
/// between the aggregate and the join goes away, and the runtime filters of the join reach the
/// rows before they are grouped. The rows then spread over the partitions only as far as the join
/// keys tell them apart; a join is partitioned because its build side is large, so its keys
/// usually tell many apart. A window or an aggregate above partitions by keys that may have few
/// values, such as a team, and is left alone.
#[derive(Debug, Default)]
pub struct NarrowAggregatePartitioning;

impl PhysicalOptimizerRule for NarrowAggregatePartitioning {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(plan
            .transform_up(|plan| {
                let Some(join) = plan.downcast_ref::<HashJoinExec>() else {
                    return Ok(Transformed::no(plan));
                };
                if *join.partition_mode() != PartitionMode::Partitioned {
                    return Ok(Transformed::no(plan));
                }
                let (left, right) = (narrowed(join.left())?, narrowed(join.right())?);
                if left.is_none() && right.is_none() {
                    return Ok(Transformed::no(plan));
                }
                let children = vec![
                    left.unwrap_or_else(|| Arc::clone(join.left())),
                    right.unwrap_or_else(|| Arc::clone(join.right())),
                ];
                Ok(Transformed::yes(replace_children_if_necessary(
                    plan, children,
                )?))
            })?
            .data)
    }

    fn name(&self) -> &str {
        "NarrowAggregatePartitioning"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// `plan` without its exchange, when it is a hash exchange of the groups of a final aggregate
/// by some of their keys, passed on by projections of columns.
fn narrowed(plan: &Arc<dyn ExecutionPlan>) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let Some(outer) = plan.downcast_ref::<RepartitionExec>() else {
        return Ok(None);
    };
    let Partitioning::Hash(keys, partitions) = outer.partitioning() else {
        return Ok(None);
    };
    if outer.preserve_order() {
        return Ok(None);
    }
    let Some(mut columns) = keys
        .iter()
        .map(|key| key.downcast_ref::<Column>().map(Column::index))
        .collect::<Option<Vec<_>>>()
    else {
        return Ok(None);
    };
    let mut projections = vec![];
    let mut input = outer.input();
    while let Some(projection) = input.downcast_ref::<ProjectionExec>() {
        let Some(traced) = columns
            .iter()
            .map(|&c| {
                projection
                    .expr()
                    .get(c)?
                    .expr
                    .downcast_ref::<Column>()
                    .map(Column::index)
            })
            .collect::<Option<Vec<_>>>()
        else {
            return Ok(None);
        };
        columns = traced;
        projections.push(input);
        input = projection.input();
    }
    let Some(aggregate) = input.downcast_ref::<AggregateExec>() else {
        return Ok(None);
    };
    if *aggregate.mode() != AggregateMode::FinalPartitioned || !aggregate.group_expr().is_single() {
        return Ok(None);
    }
    let Some(inner) = aggregate.input().downcast_ref::<RepartitionExec>() else {
        return Ok(None);
    };
    if inner.preserve_order()
        || !matches!(inner.partitioning(), Partitioning::Hash(_, n) if n == partitions)
    {
        return Ok(None);
    }
    let groups = aggregate.group_expr().expr();
    let Some(narrow) = columns
        .iter()
        .map(|&c| groups.get(c).map(|(expr, _)| Arc::clone(expr)))
        .collect::<Option<Vec<_>>>()
    else {
        return Ok(None);
    };
    let repartitioned: Arc<dyn ExecutionPlan> = Arc::new(RepartitionExec::try_new(
        Arc::clone(inner.input()),
        Partitioning::Hash(narrow, *partitions),
    )?);
    let mut narrowed = replace_children_if_necessary(Arc::clone(input), vec![repartitioned])?;
    for projection in projections.into_iter().rev() {
        narrowed = replace_children_if_necessary(Arc::clone(projection), vec![narrowed])?;
    }
    Ok(Some(narrowed))
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::physical_plan::aggregates::PhysicalGroupBy;
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::physical_plan::{ExecutionPlanProperties, displayable};

    use super::*;

    fn column(
        plan: &Arc<dyn ExecutionPlan>,
        index: usize,
    ) -> Arc<dyn datafusion::physical_expr::PhysicalExpr> {
        Arc::new(Column::new(plan.schema().field(index).name(), index))
    }

    /// Groups by (`a`, `b`) in 4 partitions, then a projection to (`b`, `a`) hashed on `key` of it
    /// into `partitions`.
    fn grouped(key: usize, partitions: usize) -> Result<Arc<dyn ExecutionPlan>> {
        let scan: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, true),
            Field::new("b", DataType::Int64, true),
        ]))));
        let by = |plan: &Arc<dyn ExecutionPlan>| {
            PhysicalGroupBy::new_single(
                (0..2)
                    .map(|i| (column(plan, i), plan.schema().field(i).name().clone()))
                    .collect(),
            )
        };
        let partial: Arc<dyn ExecutionPlan> = Arc::new(AggregateExec::try_new(
            AggregateMode::Partial,
            by(&scan),
            vec![],
            vec![],
            Arc::clone(&scan),
            scan.schema(),
        )?);
        let exchange: Arc<dyn ExecutionPlan> = Arc::new(RepartitionExec::try_new(
            Arc::clone(&partial),
            Partitioning::Hash(vec![column(&partial, 0), column(&partial, 1)], 4),
        )?);
        let last: Arc<dyn ExecutionPlan> = Arc::new(AggregateExec::try_new(
            AggregateMode::FinalPartitioned,
            by(&exchange),
            vec![],
            vec![],
            exchange,
            scan.schema(),
        )?);
        let swapped: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(
            [1, 0].map(|i| datafusion::physical_plan::projection::ProjectionExpr {
                expr: column(&last, i),
                alias: last.schema().field(i).name().clone(),
            }),
            last,
        )?);
        Ok(Arc::new(RepartitionExec::try_new(
            Arc::clone(&swapped),
            Partitioning::Hash(vec![column(&swapped, key)], partitions),
        )?))
    }

    /// A partitioned join of `probe` with a scan of `a` hashed into 4 partitions.
    fn joined(probe: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
        let scan: Arc<dyn ExecutionPlan> =
            Arc::new(EmptyExec::new(Arc::new(Schema::new(vec![Field::new(
                "a",
                DataType::Int64,
                true,
            )]))));
        let build: Arc<dyn ExecutionPlan> = Arc::new(RepartitionExec::try_new(
            Arc::clone(&scan),
            Partitioning::Hash(vec![column(&scan, 0)], 4),
        )?);
        let on = vec![(column(&build, 0), column(&probe, 1))];
        Ok(Arc::new(HashJoinExec::try_new(
            build,
            probe,
            on,
            None,
            &datafusion::common::JoinType::Inner,
            None,
            PartitionMode::Partitioned,
            datafusion::common::NullEquality::NullEqualsNothing,
            false,
        )?))
    }

    #[test]
    fn groups_a_partitioned_join_partitions_again_by_one_of_their_keys_are_partitioned_by_it_once()
    -> Result<()> {
        let plan =
            NarrowAggregatePartitioning.optimize(joined(grouped(1, 4)?)?, &ConfigOptions::new())?;
        let probe = plan.children()[1];
        assert!(probe.is::<ProjectionExec>());
        assert_eq!(
            probe.output_partitioning().to_string(),
            "Hash([a@1], 4)",
            "{}",
            displayable(plan.as_ref()).indent(true)
        );
        let mut exchanges = 0;
        probe.apply(|node| {
            exchanges += usize::from(node.is::<RepartitionExec>());
            Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
        })?;
        assert_eq!(exchanges, 1);

        for unchanged in [joined(grouped(1, 8)?)?, grouped(1, 4)?] {
            let optimized = NarrowAggregatePartitioning
                .optimize(Arc::clone(&unchanged), &ConfigOptions::new())?;
            assert!(Arc::ptr_eq(&optimized, &unchanged));
        }
        Ok(())
    }
}
