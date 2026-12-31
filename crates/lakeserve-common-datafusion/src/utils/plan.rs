use std::sync::Arc;

use datafusion::common::tree_node::TreeNode;
use datafusion::physical_expr::expressions::UnKnownColumn;
use datafusion::physical_expr::{Partitioning, PhysicalExpr};
use datafusion::physical_plan::ExecutionPlan;

/// The identity of a plan node while the plan is held: the address of its allocation.
pub fn node_id(plan: &Arc<dyn ExecutionPlan>) -> usize {
    Arc::as_ptr(plan).cast::<()>() as usize
}

/// The keys whose hash tells the partition of a row that `plan` returns, if it is hashed by
/// columns that it returns.
///
/// A node that drops a column that its input is hashed by still names a hash as its partitioning,
/// with an [`UnKnownColumn`] for the key, which equals no expression and cannot be evaluated: no
/// node above it can count on where its rows are, as if they were laid out anyhow.
pub fn output_hash_keys(plan: &dyn ExecutionPlan) -> Option<&[Arc<dyn PhysicalExpr>]> {
    let Partitioning::Hash(keys, _) = plan.properties().output_partitioning() else {
        return None;
    };
    let dropped = keys.iter().any(|key| {
        key.exists(|expr| Ok(expr.is::<UnKnownColumn>()))
            .unwrap_or(true)
    });
    (!dropped).then_some(keys)
}
