//! Registering UDFs and UDTFs belongs to Python UDF support, which is a work in progress and not
//! reachable from any public API: see `lakeserve_common::unsupported`.
use datafusion_expr::LogicalPlan;
use lakeserve_common::spec;

use crate::error::PlanResult;
use crate::resolver::PlanResolver;
use crate::resolver::function::{unsupported_udf, unsupported_udtf};
use crate::resolver::state::PlanResolverState;

impl PlanResolver<'_> {
    pub(super) fn resolve_catalog_register_function(
        &self,
        function: spec::CommonInlineUserDefinedFunction,
        _state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        Err(unsupported_udf(&function.function))
    }

    pub(super) fn resolve_catalog_register_table_function(
        &self,
        function: spec::CommonInlineUserDefinedTableFunction,
        _state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        Err(unsupported_udtf(&function.function))
    }
}
