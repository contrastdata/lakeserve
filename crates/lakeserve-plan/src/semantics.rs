//! Whether two queries return the same rows, as far as their plans tell.

use std::sync::Arc;

use chrono::{DateTime, Utc};
use datafusion::physical_expr_common::fingerprint::Fingerprint;
use datafusion::prelude::SessionContext;
use datafusion_expr::{Expr, LogicalPlan, LogicalPlanBuilder};
use lakeserve_common::spec;
use lakeserve_common_datafusion::fingerprint::plan_fingerprints;
use lakeserve_common_datafusion::history::{HistoryScope, PlanMode};
use lakeserve_common_datafusion::nesting::room_to_plan;
use lakeserve_common_datafusion::session::parallelism::planning_state;

use crate::config::PlanConfig;
use crate::create_plan;
use crate::error::PlanResult;
use crate::resolver::PlanResolver;
use crate::resolver::plan::NamedPlan;

/// The fingerprint of the rows of `query`, whatever it names its columns, or `None` if its plan
/// has none: queries with equal fingerprints return equal rows while no table changes.
///
/// The query is planned and not run. `now()` and the like are of one fixed time, so that they do
/// not tell apart two calls for the same query.
pub async fn rows_fingerprint(
    ctx: &SessionContext,
    config: Arc<PlanConfig>,
    query: spec::QueryPlan,
) -> PlanResult<Option<Fingerprint>> {
    let resolver = PlanResolver::new(ctx, config);
    let NamedPlan { plan, fields: _ } = resolver
        .resolve_named_plan(spec::Plan::Query(query))
        .await?;
    let room = room_to_plan(&plan)?;
    room.future(async move {
        let mut state = planning_state(ctx.state());
        state.execution_props_mut().query_execution_start_time = Some(DateTime::<Utc>::UNIX_EPOCH);
        let plan = state.optimize(&with_places_as_names(plan)?)?;
        // What earlier runs taught changes the plan of a query, and no row that it returns.
        let mode = PlanMode::WithoutHistory;
        let plan = HistoryScope::of(mode)
            .run(create_plan(&state, &plan, mode))
            .await?;
        let fingerprint = plan_fingerprints(plan.as_ref(), state.config_options());
        Ok(fingerprint.fingerprint.ok())
    })
    .await
}

/// `plan` with its columns named by their places: the names that the resolver makes tell
/// `SELECT * FROM t` from `TABLE t`.
fn with_places_as_names(plan: LogicalPlan) -> PlanResult<LogicalPlan> {
    let columns = plan.schema().columns();
    if columns.is_empty() {
        return Ok(plan);
    }
    let columns = columns.into_iter().enumerate();
    let columns = columns.map(|(place, column)| Expr::Column(column).alias(place.to_string()));
    let columns = columns.collect::<Vec<_>>();
    Ok(LogicalPlanBuilder::from(plan).project(columns)?.build()?)
}
