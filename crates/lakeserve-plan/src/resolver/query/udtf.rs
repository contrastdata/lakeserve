//! Python UDTF support is a work in progress and not reachable from any public API: see
//! `lakeserve_common::unsupported`.
use datafusion_expr::LogicalPlan;
use lakeserve_common::spec;

use crate::error::PlanResult;
use crate::resolver::PlanResolver;
use crate::resolver::function::unsupported_udtf;
use crate::resolver::state::PlanResolverState;

impl PlanResolver<'_> {
    pub(super) async fn resolve_query_common_inline_udtf(
        &self,
        udtf: spec::CommonInlineUserDefinedTableFunction,
        _state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        Err(unsupported_udtf(&udtf.function))
    }
}
