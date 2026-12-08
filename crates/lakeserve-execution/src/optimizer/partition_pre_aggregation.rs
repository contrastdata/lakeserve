//! Aggregations that eager aggregation pushed below a many-to-many join to run in each partition
//! of their input only (see [`double_eager`](super::eager_aggregation)): planned as their partial
//! aggregation, whose states are their results, renamed as the final aggregation names them.
//!
//! The partial aggregation of a group's rows in a partition is a group of the same key whose
//! count, sums and extrema the join multiplies and the aggregate above it adds up as it does
//! those of a complete group, so no final aggregation, nor the shuffle under it, is needed. It
//! keeps aggregating however few of its rows it merges (see
//! [`AggregateExec::with_keeps_aggregating`]): each row it merges is a row the join no longer
//! copies for each row of the other side with its key, and the keys that hold the most rows,
//! which make most of the join's rows, merge most. Its table emits its groups each time it
//! outgrows the cache while rows keep starting groups, which bounds its work per row.
//!
//! Runs after join selection and before distribution enforcement, which then places the
//! shuffles the joins need over the partial aggregations.

use std::sync::Arc;

use datafusion::common::Result;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::config::ConfigOptions;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};

use super::eager_aggregation::PARTITION_COUNT_PREFIX;

/// The rewrite described in the module documentation.
#[derive(Debug, Default)]
pub struct PartitionPreAggregation;

impl PhysicalOptimizerRule for PartitionPreAggregation {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|node| {
            Ok(match partial_only(&node)? {
                Some(plan) => Transformed::yes(plan),
                None => Transformed::no(node),
            })
        })
        .data()
    }

    fn name(&self) -> &str {
        "PartitionPreAggregation"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// The partial aggregation under `node`, with its states named as `node` names its results, if
/// `node` is the final aggregation of a side that eager aggregation pre-aggregates in each
/// partition, and each of its aggregates has one state of the type of its result.
fn partial_only(node: &Arc<dyn ExecutionPlan>) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let Some(last) = node.downcast_ref::<AggregateExec>() else {
        return Ok(None);
    };
    if !matches!(
        last.mode(),
        AggregateMode::Final | AggregateMode::FinalPartitioned
    ) || !last
        .aggr_expr()
        .iter()
        .any(|aggregate| aggregate.name().starts_with(PARTITION_COUNT_PREFIX))
    {
        return Ok(None);
    }
    let Some(partial) = last.input().downcast_ref::<AggregateExec>() else {
        return Ok(None);
    };
    if *partial.mode() != AggregateMode::Partial
        || !partial.group_expr().is_single()
        || partial.group_expr() != last.group_expr()
        || partial.aggr_expr().len() != last.aggr_expr().len()
    {
        return Ok(None);
    }
    let output = last.schema();
    let states = partial.schema();
    let groups = partial.group_expr().expr().len();
    for (index, aggregate) in partial.aggr_expr().iter().enumerate() {
        let fields = aggregate.state_fields()?;
        let [state] = fields.as_slice() else {
            return Ok(None);
        };
        if state.data_type() != output.field(groups + index).data_type() {
            return Ok(None);
        }
    }
    if states.fields().len() != output.fields().len() {
        return Ok(None);
    }
    let renamed = output
        .fields()
        .iter()
        .enumerate()
        .map(|(index, field)| {
            ProjectionExpr::new(
                Arc::new(Column::new(states.field(index).name(), index)),
                field.name().clone(),
            )
        })
        .collect::<Vec<_>>();
    let partial = Arc::new(partial.clone().with_keeps_aggregating(true));
    Ok(Some(Arc::new(ProjectionExec::try_new(renamed, partial)?)))
}
