//! The scans of materialized common table expressions, given the bodies whose rows they return
//! (see [`with_cte_bodies`]), last: the rules before rewrite the bodies.

use std::sync::Arc;

use datafusion::common::Result;
use datafusion::config::ConfigOptions;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use lakeserve_physical_plan::materialized_cte::with_cte_bodies;

#[derive(Debug, Default)]
pub struct CteScanBodies;

impl PhysicalOptimizerRule for CteScanBodies {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        with_cte_bodies(plan)
    }

    fn name(&self) -> &str {
        "CteScanBodies"
    }

    fn schema_check(&self) -> bool {
        true
    }
}
