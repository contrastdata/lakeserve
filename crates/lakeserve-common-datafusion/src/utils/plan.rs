use std::sync::Arc;

use datafusion::physical_plan::ExecutionPlan;

/// The identity of a plan node while the plan is held: the address of its allocation.
pub fn node_id(plan: &Arc<dyn ExecutionPlan>) -> usize {
    Arc::as_ptr(plan).cast::<()>() as usize
}
