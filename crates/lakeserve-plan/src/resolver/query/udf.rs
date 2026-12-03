//! Python UDF support for map, group-map and co-group-map relations is a work in progress and
//! not reachable from any public API: see `lakeserve_common::unsupported`.
use datafusion_expr::LogicalPlan;
use lakeserve_common::spec;

use crate::error::PlanResult;
use crate::resolver::PlanResolver;
use crate::resolver::function::unsupported_map_function;
use crate::resolver::state::PlanResolverState;

impl PlanResolver<'_> {
    pub(super) async fn resolve_query_map_partitions(
        &self,
        _input: spec::QueryPlan,
        function: spec::CommonInlineUserDefinedFunction,
        _is_barrier: bool,
        _state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        Err(unsupported_map_function(&function.function))
    }

    pub(super) async fn resolve_query_group_map(
        &self,
        map: spec::GroupMap,
        _state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        Err(unsupported_map_function(&map.function.function))
    }

    pub(super) async fn resolve_query_co_group_map(
        &self,
        map: spec::CoGroupMap,
        _state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        Err(unsupported_map_function(&map.function.function))
    }

    pub(super) async fn resolve_query_apply_in_pandas_with_state(
        &self,
        apply: spec::ApplyInPandasWithState,
        _state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        Err(unsupported_map_function(&apply.function.function))
    }
}
