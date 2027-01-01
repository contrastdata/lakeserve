//! Resolution of [`lakeserve_common::spec`] plans into DataFusion plans:
//! [`resolver::PlanResolver`] resolves names, functions and types against a session's catalogs, and
//! [`resolve_and_execute_plan`] resolves a plan and returns its physical plan.

use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::Arc;

use datafusion::arrow::array::RecordBatch;
use datafusion::dataframe::DataFrame;
use datafusion::execution::{SendableRecordBatchStream, SessionState};
use datafusion::physical_plan::{ExecutionPlan, displayable};
use datafusion::prelude::SessionContext;
use datafusion_common::Result;
use datafusion_common::display::{PlanType, StringifiedPlan, ToStringifiedPlan};
use datafusion_expr::LogicalPlan;
use futures::TryStreamExt;
use lakeserve_common::spec;
use lakeserve_common::stack::Room;
use lakeserve_common_datafusion::history::{
    CardinalityHistory, HistoryScope, PlanMode, TimedRun, Validation, without_history,
    without_observed_joins,
};
use lakeserve_common_datafusion::nesting::room_to_plan;
use lakeserve_common_datafusion::rename::physical_plan::rename_physical_plan;
use lakeserve_common_datafusion::session::job::Replan;
use lakeserve_common_datafusion::session::parallelism::planning_state;
use lakeserve_execution::memory_pool::execute_query;
use lakeserve_execution::options::LakeserveOptions;

use crate::config::PlanConfig;
use crate::error::PlanResult;
pub use crate::kept::{KeptPlans, StatementPlan};
use crate::kept::{KeptQuery, Optimized};
use crate::resolver::PlanResolver;
pub use crate::resolver::plan::NamedPlan;

pub mod catalog;
pub mod config;
#[cfg(test)]
mod deep_statement_tests;
mod distinct_counts;
pub mod error;
pub mod explain;
pub mod formatter;
pub mod function;
mod kept;
pub mod procedure;
pub mod resolver;
pub mod semantics;
pub mod session_variable;
pub mod statement_text;
#[cfg(test)]
mod testing;
mod window_join;

/// Executes a logical plan.
/// Catalog commands and barrier nodes are handled by the physical planner.
pub async fn execute_logical_plan(ctx: &SessionContext, plan: LogicalPlan) -> Result<DataFrame> {
    let df = ctx.execute_logical_plan(plan).await?;
    Ok(df)
}

/// The rows of `plan`, which this process runs, as to resolve the statement that it is a part of.
pub(crate) async fn collect_logical_plan(
    ctx: &SessionContext,
    plan: LogicalPlan,
) -> Result<Vec<RecordBatch>> {
    let room = room_to_plan(&plan)?;
    room.future(async move { run_logical_plan(ctx, plan).await?.try_collect().await })
        .await
}

/// As [`collect_logical_plan`], for rows that are more than memory may hold.
pub(crate) async fn stream_logical_plan(
    ctx: &SessionContext,
    plan: LogicalPlan,
) -> Result<SendableRecordBatchStream> {
    let room = room_to_plan(&plan)?;
    room.future(run_logical_plan(ctx, plan)).await
}

async fn run_logical_plan(
    ctx: &SessionContext,
    plan: LogicalPlan,
) -> Result<SendableRecordBatchStream> {
    let plan = execute_logical_plan(ctx, plan).await?;
    execute_query(plan.create_physical_plan().await?, ctx.task_ctx())
}

/// The physical plan of `plan`.
pub async fn resolve_and_execute_plan(
    ctx: &SessionContext,
    config: Arc<PlanConfig>,
    plan: spec::Plan,
) -> PlanResult<Arc<dyn ExecutionPlan>> {
    Ok(resolve_plan(ctx, config, plan, None).await?.0)
}

/// The physical plan of `plan`, and what plans it again from its final logical plan: a job
/// runner that runs the job again, as once it ran out of memory, plans it with what the session
/// learned from the failed run.
///
/// With it come how much of the history the query was planned with, which the run is to see too
/// (see [`HistoryScope`]), and how to time the run, if its time tells how the next one is planned.
pub async fn resolve_and_execute_plan_replannable(
    ctx: &SessionContext,
    config: Arc<PlanConfig>,
    plan: spec::Plan,
) -> PlanResult<Replannable> {
    let plan = statement_plan(ctx, config, plan).await?;
    plan_statement(ctx, plan).await
}

/// A physical plan, what plans it again, how much of the history it was planned with and how to
/// time its run: see [`resolve_and_execute_plan_replannable`].
pub type Replannable = (
    Arc<dyn ExecutionPlan>,
    Replan,
    HistoryScope,
    Option<TimedRun>,
);

/// The logical plan that `plan` resolves to, before it is optimized, with the names of its output
/// fields: what [`plan_replannable`] plans, unless the caller runs it otherwise.
pub async fn resolve_logical_plan(
    ctx: &SessionContext,
    config: Arc<PlanConfig>,
    plan: spec::Plan,
) -> PlanResult<NamedPlan> {
    PlanResolver::new(ctx, config)
        .resolve_named_plan(plan)
        .await
}

/// The logical plan of the statement `plan`, for [`plan_statement`]: as [`resolve_logical_plan`]
/// resolves it, or the optimized one that the server kept of the same query (see [`KeptPlans`]).
pub async fn statement_plan(
    ctx: &SessionContext,
    config: Arc<PlanConfig>,
    plan: spec::Plan,
) -> PlanResult<StatementPlan> {
    kept::statement_plan(ctx, config, plan).await
}

/// The physical plan of the resolved plan `named`, as [`resolve_and_execute_plan_replannable`]
/// plans it.
pub async fn plan_replannable(ctx: &SessionContext, named: NamedPlan) -> PlanResult<Replannable> {
    plan_statement(ctx, StatementPlan::from(named)).await
}

/// The physical plan of `plan`, as [`resolve_and_execute_plan_replannable`] plans it. A query's
/// plan is optimized here unless it was kept, and kept if it may be.
pub async fn plan_statement(ctx: &SessionContext, plan: StatementPlan) -> PlanResult<Replannable> {
    let room = room_to_plan(plan.logical())?;
    room.future(plan_statement_in_room(ctx, plan, room)).await
}

async fn plan_statement_in_room(
    ctx: &SessionContext,
    plan: StatementPlan,
    room: Room,
) -> PlanResult<Replannable> {
    let Optimized {
        state,
        plan: logical,
        fields,
        kept,
    } = plan.optimize(ctx).await?;
    let (mode, validation) = planning(&state, || match &kept {
        Some(kept) => kept.fingerprint(),
        None => query_fingerprint(&logical),
    });
    let physical = sized_plan(&state, &logical, mode, kept.as_ref(), || Ok(())).await?;
    let timing = match kept.as_ref().and_then(|kept| kept.width_run(&physical)) {
        Some(run) => Some(TimedRun::Width(run)),
        None => validation.map(|(history, query)| {
            TimedRun::History(Validation {
                history,
                query,
                mode,
                plan: match &kept {
                    Some(kept) => kept.plan_fingerprint(&physical),
                    None => plan_fingerprint(&physical),
                },
            })
        }),
    };
    let physical = renamed(physical, fields.as_deref())?;
    // A run that failed taught the history, so its plan is made anew.
    let replan: Replan =
        Arc::new(move || {
            let (state, logical, fields) = (state.clone(), logical.clone(), fields.clone());
            Box::pin(room.future(async move {
                physical_plan(&state, &logical, fields.as_deref(), mode).await
            }))
        });
    Ok((physical, replan, HistoryScope::of(mode), timing))
}

/// How the query of the fingerprint `query` plans with the history: as the session pins it
/// (`lakeserve.optimizer.history_plan`), or else as the history that validates plans says the
/// query's next run does, with that history and the query's fingerprint, by which the run is
/// timed. With neither, with the history.
fn planning(
    state: &SessionState,
    query: impl FnOnce() -> u64,
) -> (PlanMode, Option<(Arc<CardinalityHistory>, u64)>) {
    if let Some(mode) = LakeserveOptions::of(state.config().options())
        .ok()
        .and_then(|options| options.optimizer.history_plan.pinned())
    {
        return (mode, None);
    }
    let Some(history) = state.config().get_extension::<CardinalityHistory>() else {
        return (PlanMode::WithHistory, None);
    };
    if !history.validates_plans() {
        return (PlanMode::WithHistory, None);
    }
    let query = query();
    let mode = history.verdicts().mode(query);
    (mode, Some((history, query)))
}

/// How the next run of the final logical plan `plan` plans with the history; see [`planning`].
pub(crate) fn plan_mode(state: &SessionState, plan: &LogicalPlan) -> PlanMode {
    planning(state, || query_fingerprint(plan)).0
}

/// The fingerprint of the query whose final logical plan is `plan`.
fn query_fingerprint(plan: &LogicalPlan) -> u64 {
    fingerprint(&plan.display_indent().to_string())
}

/// The fingerprint by which the history tells apart the plans that a query ran with. The names of
/// its output fields are no part of it.
fn plan_fingerprint(plan: &Arc<dyn ExecutionPlan>) -> u64 {
    fingerprint(&displayable(plan.as_ref()).indent(false).to_string())
}

fn fingerprint(text: &str) -> u64 {
    let mut hasher = DefaultHasher::new();
    text.hash(&mut hasher);
    hasher.finish()
}

/// The physical plan of the final logical plan `plan`, with its output fields renamed to
/// `fields` if given, planned with as much of the history as `mode` says.
async fn physical_plan(
    state: &SessionState,
    plan: &LogicalPlan,
    fields: Option<&[String]>,
    mode: PlanMode,
) -> Result<Arc<dyn ExecutionPlan>> {
    renamed(
        sized_plan(state, plan, mode, None, || Ok(())).await?,
        fields,
    )
}

/// `plan` with its output fields renamed to `fields` if given.
fn renamed(
    plan: Arc<dyn ExecutionPlan>,
    fields: Option<&[String]>,
) -> Result<Arc<dyn ExecutionPlan>> {
    match fields {
        Some(fields) => rename_physical_plan(plan, fields),
        None => Ok(plan),
    }
}

/// Plan with the automatic parallelism unless one dense build can serve the ordered
/// probe in the available memory, and with distinct counts that may not fit in memory together
/// counted one at a time. A run of a kept query takes a copy of its kept plan, if it can.
/// EXPLAIN discards its first optimizer trace on a replan.
async fn sized_plan(
    state: &SessionState,
    plan: &LogicalPlan,
    mode: PlanMode,
    kept: Option<&KeptQuery>,
    before_replan: impl FnOnce() -> Result<()>,
) -> Result<Arc<dyn ExecutionPlan>> {
    // What sizes the plan sees as much of the history as its planning.
    HistoryScope::of(mode)
        .run(sized_plan_in_scope(state, plan, mode, kept, before_replan))
        .await
}

async fn sized_plan_in_scope(
    state: &SessionState,
    plan: &LogicalPlan,
    mode: PlanMode,
    kept: Option<&KeptQuery>,
    before_replan: impl FnOnce() -> Result<()>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let physical = match kept {
        Some(kept) => kept.create_plan(state, mode).await?,
        None => create_plan(state, plan, mode).await?,
    };
    if let Some(split) = distinct_counts::serial_counts(state, plan, &physical)? {
        let logical = state.optimize(&split.plan)?;
        before_replan()?;
        let planned = create_plan(state, &logical, mode).await?;
        return Ok(distinct_counts::serial_plan(state, &split, planned).unwrap_or(physical));
    }
    if !window_join::use_one_partition(state, plan, &physical)? {
        return Ok(physical);
    }
    before_replan()?;
    let mut state = state.clone();
    state.config_mut().options_mut().execution.target_partitions = 1;
    create_plan(&state, plan, mode).await
}

async fn create_plan(
    state: &SessionState,
    plan: &LogicalPlan,
    mode: PlanMode,
) -> Result<Arc<dyn ExecutionPlan>> {
    let planning = state.query_planner().create_physical_plan(plan, state);
    match mode {
        PlanMode::WithHistory => planning.await,
        PlanMode::WithoutObservedJoins => without_observed_joins(planning).await,
        PlanMode::WithoutHistory => without_history(planning).await,
    }
}

/// The physical plan of `plan`, with its initial and final logical plans and its physical plan
/// as text.
pub async fn resolve_and_describe_plan(
    ctx: &SessionContext,
    config: Arc<PlanConfig>,
    plan: spec::Plan,
) -> PlanResult<(Arc<dyn ExecutionPlan>, Vec<StringifiedPlan>)> {
    let mut info = vec![];
    let (plan, _) = resolve_plan(ctx, config, plan, Some(&mut info)).await?;
    Ok((plan, info))
}

/// What a physical plan is planned from: the session state, the final logical plan and the
/// names of its output fields.
type PlannedFrom = (SessionState, LogicalPlan, Option<Vec<String>>);

/// The physical plan of `plan`, and what it was planned from; the plans along the way are
/// described in `info` if given.
async fn resolve_plan(
    ctx: &SessionContext,
    config: Arc<PlanConfig>,
    plan: spec::Plan,
    info: Option<&mut Vec<StringifiedPlan>>,
) -> PlanResult<(Arc<dyn ExecutionPlan>, PlannedFrom)> {
    let named = PlanResolver::new(ctx, config)
        .resolve_named_plan(plan)
        .await?;
    plan_named(ctx, named, info).await
}

/// The physical plan of the resolved plan `named`, and what it was planned from; the plans along
/// the way are described in `info` if given.
async fn plan_named(
    ctx: &SessionContext,
    named: NamedPlan,
    info: Option<&mut Vec<StringifiedPlan>>,
) -> PlanResult<(Arc<dyn ExecutionPlan>, PlannedFrom)> {
    let room = room_to_plan(&named.plan)?;
    room.future(plan_named_in_room(ctx, named, info)).await
}

async fn plan_named_in_room(
    ctx: &SessionContext,
    named: NamedPlan,
    mut info: Option<&mut Vec<StringifiedPlan>>,
) -> PlanResult<(Arc<dyn ExecutionPlan>, PlannedFrom)> {
    let NamedPlan { plan, fields } = named;
    if let Some(info) = info.as_deref_mut() {
        info.push(plan.to_stringified(PlanType::InitialLogicalPlan));
    }
    let df = execute_logical_plan(ctx, plan).await?;
    let (session_state, plan) = df.into_parts();
    // A query that runs in other processes is planned in their partitions.
    let session_state = planning_state(session_state);
    let plan = session_state.optimize(&plan)?;
    if let Some(info) = info.as_deref_mut() {
        info.push(plan.to_stringified(PlanType::FinalLogicalPlan));
    }
    let mode = plan_mode(&session_state, &plan);
    let physical = physical_plan(&session_state, &plan, fields.as_deref(), mode).await?;
    if let Some(info) = info {
        info.push(StringifiedPlan::new(
            PlanType::FinalPhysicalPlan,
            displayable(physical.as_ref()).indent(true).to_string(),
        ));
    }
    Ok((physical, (session_state, plan, fields)))
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod history_plan_tests {
    use datafusion::execution::SessionStateBuilder;
    use datafusion::prelude::SessionConfig;
    use datafusion_expr::LogicalPlanBuilder;
    use lakeserve_common_datafusion::history::HistoryOptions;
    use lakeserve_execution::options::default_session_options;

    use super::*;

    /// A session whose history validates plans, with `lakeserve.optimizer.history_plan` `pin`.
    fn state(pin: Option<&str>) -> SessionState {
        let mut options = default_session_options();
        if let Some(pin) = pin {
            options
                .set("lakeserve.optimizer.history_plan", pin)
                .unwrap();
        }
        let history = CardinalityHistory::new(HistoryOptions {
            size_limit: 1 << 20,
            max_drift: 0.2,
            switch_margin: 0.0,
            join_reorder: true,
            validate_plans: true,
        });
        let config = SessionConfig::from(options).with_extension(Arc::new(history));
        SessionStateBuilder::new().with_config(config).build()
    }

    #[test]
    fn a_pinned_history_plan_plans_every_run_untimed() {
        let plan = LogicalPlanBuilder::empty(false).build().unwrap();
        // The history decides, and times the run: a first run plans without the joins it
        // observed.
        let (mode, timed) = planning(&state(None), || query_fingerprint(&plan));
        assert_eq!(mode, PlanMode::WithoutObservedJoins);
        assert!(timed.is_some());
        for (pin, expected) in [
            ("with_history", PlanMode::WithHistory),
            ("without_observed_joins", PlanMode::WithoutObservedJoins),
            ("WITHOUT_HISTORY", PlanMode::WithoutHistory),
        ] {
            let (mode, timed) = planning(&state(Some(pin)), || query_fingerprint(&plan));
            assert_eq!(mode, expected, "{pin}");
            assert!(timed.is_none(), "{pin}");
        }
        assert!(
            default_session_options()
                .set("lakeserve.optimizer.history_plan", "sometimes")
                .is_err()
        );
    }
}
