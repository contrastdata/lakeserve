//! The optimized logical plans of a server's queries, kept for when a query comes again, as those
//! of dashboards and benchmarks do: resolving and optimizing a query over a wide view may take
//! longer than running it.
//!
//! A plan is kept only of a query whose meaning is in its text, its session's settings and the
//! schemas of the files it reads by their paths (see [`allowed`] and [`can_keep`]). It is taken
//! for an equal query of a session with equal settings (see [`Key`]), once the data sources gave
//! the same sources for the files again. Everything after it is as without: the physical plan is
//! made for each run, and lists the files, reads their statistics and sees the history and the
//! load as they are then.

use std::fmt::Write;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::time::Duration;

use datafusion::execution::SessionState;
use datafusion::prelude::SessionContext;
use datafusion_common::config::{ConfigField, ConfigOptions, Visit};
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_common::{Result, plan_err};
use datafusion_expr::{Expr, LogicalPlan, ScalarUDF, Signature, TableSource, Volatility};
use futures::future::poll_fn;
use lakeserve_catalog::manager::CatalogManager;
use lakeserve_catalog::provider::Namespace;
use lakeserve_common::spec;
use lakeserve_common_datafusion::extension::{SessionExtension, SessionExtensionAccessor};
use lakeserve_common_datafusion::options::AutoDistinctRewrite;
use lakeserve_common_datafusion::session::parallelism::planning_state;
use lakeserve_common_datafusion::session::user_defined_type::ClientUserDefinedTypes;
use lakeserve_common_datafusion::utils::datetime::today_reads;
use lakeserve_execution::options::{KeepPlansOptions, LakeserveOptions};
use lakeserve_function::scalar::datetime::spark_timestamp::SparkTimestamp;
use lakeserve_function::scalar::misc::scalar_subquery_result::ScalarSubqueryResult;
use lakeserve_function::scalar::multi_expr::MultiExpr;
use lakeserve_memory::{Tracked, detached};
use lakeserve_source::datasource::DataSourceRegistry;
use moka::sync::Cache;

use crate::config::PlanConfig;
use crate::error::PlanResult;
use crate::execute_logical_plan;
use crate::resolver::PlanResolver;
use crate::resolver::inputs::{FileRead, PlanInputs};
use crate::resolver::plan::NamedPlan;

mod allowed;
#[cfg(test)]
mod tests;

/// The most bytes of plans that a server keeps, as [`size`] estimates them.
const MAX_BYTES: u64 = 32 * 1024 * 1024;
/// The bytes a plan counts at least, so that a server keeps at most 512 plans.
const MIN_PLAN_BYTES: u32 = 64 * 1024;
/// The largest plan that is kept: a larger one would take the place of too many others.
const MAX_PLAN_BYTES: u32 = 4 * 1024 * 1024;
/// How long a plan is kept that no query takes.
const IDLE: Duration = Duration::from_secs(600);

/// The kept plans of a server: an extension of its sessions, which all share it. The queries of
/// a session without it are planned anew each time.
#[derive(Debug)]
pub struct KeptPlans(Cache<Arc<Key>, Arc<KeptPlan>>);

impl Default for KeptPlans {
    fn default() -> Self {
        Self(
            Cache::builder()
                .max_capacity(MAX_BYTES)
                .weigher(|_, plan: &Arc<KeptPlan>| plan.bytes)
                .time_to_idle(IDLE)
                .build(),
        )
    }
}

impl SessionExtension for KeptPlans {
    fn name() -> &'static str {
        "KeptPlans"
    }
}

impl KeptPlans {
    // What the cache lets go of is freed in these calls, and counts toward no query either.
    fn get(&self, key: &Key) -> Option<Arc<KeptPlan>> {
        detached(|| self.0.get(key))
    }

    fn insert(&self, key: Key, plan: KeptPlan) {
        if plan.bytes <= MAX_PLAN_BYTES {
            detached(|| self.0.insert(Arc::new(key), Arc::new(plan)));
        }
    }

    /// How many plans are kept.
    #[cfg(test)]
    fn len(&self) -> u64 {
        self.0.run_pending_tasks();
        self.0.entry_count()
    }
}

/// What a plan depends on that is known before its query resolves, compared whole.
#[derive(Debug, PartialEq)]
struct Key {
    hash: u64,
    session: SessionKey,
    config: Arc<PlanConfig>,
    query: Arc<spec::QueryPlan>,
}

impl Eq for Key {}

impl Hash for Key {
    fn hash<H: Hasher>(&self, state: &mut H) {
        state.write_u64(self.hash);
    }
}

impl Key {
    /// The key of `query` in a session that plans it in `state`; none if the query cannot be
    /// hashed.
    fn try_new(
        query: Arc<spec::QueryPlan>,
        config: Arc<PlanConfig>,
        state: &SessionState,
    ) -> PlanResult<Option<Self>> {
        let session = SessionKey::try_new(state)?;
        let mut hasher = HashWriter(DefaultHasher::new());
        session.hash(&mut hasher.0);
        config.hash(&mut hasher.0);
        if serde_json::to_writer(&mut hasher, query.as_ref()).is_err() {
            return Ok(None);
        }
        Ok(Some(Self {
            hash: hasher.0.finish(),
            session,
            config,
            query,
        }))
    }
}

/// What planning reads of a session besides its [`PlanConfig`]. The optimizer rules are those of
/// the server, but for the one that asks whether the session set its option.
#[derive(Debug, PartialEq, Eq, Hash)]
struct SessionKey {
    /// Every option and its value, as planning has them: after the load and the workers of the
    /// server had their say (see [`planning_state`]).
    options: String,
    automatic_distinct_rewrite: Option<bool>,
    default_catalog: Arc<str>,
    default_database: Namespace,
}

impl SessionKey {
    fn try_new(state: &SessionState) -> PlanResult<Self> {
        let catalogs = state.extension::<CatalogManager>()?;
        Ok(Self {
            options: options_text(state.config().options()),
            automatic_distinct_rewrite: state
                .config()
                .get_extension::<AutoDistinctRewrite>()
                .map(|rewrite| rewrite.is_automatic()),
            default_catalog: catalogs.default_catalog()?,
            default_database: catalogs.default_database()?,
        })
    }
}

/// All options, extensions' included, as text. No key or value can be taken for another: each
/// value stands with its length.
fn options_text(options: &ConfigOptions) -> String {
    struct Text(String);

    impl Text {
        fn push(&mut self, key: &str, value: Option<&str>) {
            // Writing to a string does not fail.
            let _ = match value {
                Some(value) => write!(self.0, "{key}={}:{value};", value.len()),
                None => write!(self.0, "{key};"),
            };
        }
    }

    impl Visit for Text {
        fn some<V: std::fmt::Display>(&mut self, key: &str, value: V, _: &'static str) {
            self.push(key, Some(&value.to_string()));
        }

        fn none(&mut self, key: &str, _: &'static str) {
            self.push(key, None);
        }
    }

    let mut text = Text(String::with_capacity(16 * 1024));
    options.visit(&mut text, "", "");
    for (prefix, extension) in options.extensions.iter() {
        text.push(prefix, None);
        for entry in extension.entries() {
            text.push(&entry.key, entry.value.as_deref());
        }
    }
    text.0
}

/// Hashes what is written to it.
struct HashWriter(DefaultHasher);

impl std::io::Write for HashWriter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.write(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// The optimized logical plan of a query, and what it was made from.
#[derive(Debug)]
pub(crate) struct KeptPlan {
    plan: LogicalPlan,
    fields: Option<Vec<String>>,
    files: Vec<FileRead>,
    /// The number of the last alias that was made up for it.
    last_alias: usize,
    bytes: u32,
}

impl KeptPlan {
    /// Whether the files the plan reads would give the same plan now.
    async fn is_current(&self, session: &SessionState) -> bool {
        let Ok(registry) = session.extension::<DataSourceRegistry>() else {
            return false;
        };
        for file in &self.files {
            if !file.is_current(&registry, session).await {
                return false;
            }
        }
        true
    }

    /// Fails if `plan`, made anew for a query that this plan was kept for, is another.
    fn verify(&self, plan: &LogicalPlan, fields: Option<&[String]>) -> Result<()> {
        let kept = self.plan.display_indent_schema().to_string();
        let planned = plan.display_indent_schema().to_string();
        if kept != planned || self.fields.as_deref() != fields {
            return plan_err!(
                "the plan kept for this query differs from the one made again; set \
                 lakeserve.optimizer.keep_plans.enabled = false to plan every query anew\n\
                 kept, with the fields {:?}:\n{kept}\nmade again, with the fields {fields:?}:\n\
                 {planned}",
                self.fields
            );
        }
        Ok(())
    }
}

/// The logical plan of a statement: resolved, or one kept of the same query, already optimized.
pub struct StatementPlan(pub(crate) Made);

pub(crate) enum Made {
    Now {
        named: NamedPlan,
        /// What to keep the plan with once it is optimized, if it may be.
        keep: Option<Box<Keep>>,
    },
    Before {
        kept: Arc<KeptPlan>,
        /// The state to plan it in, whose options the plan was made with.
        state: Box<SessionState>,
    },
}

impl StatementPlan {
    /// The resolved plan, for a caller that may run it otherwise; none for a query whose plan
    /// was kept.
    pub fn resolved(&self) -> Option<&LogicalPlan> {
        match &self.0 {
            Made::Now { named, .. } => Some(&named.plan),
            Made::Before { .. } => None,
        }
    }

    /// The optimized plan, with the names of its fields and the state it is planned in.
    pub(crate) async fn optimize(
        self,
        ctx: &SessionContext,
    ) -> Result<(SessionState, LogicalPlan, Option<Vec<String>>)> {
        match self.0 {
            Made::Before { kept, state } => {
                // What planning adds to the plan is named as if it had been optimized now.
                let aliases = &state.execution_props().alias_generator;
                aliases.update_min_id(kept.last_alias);
                Ok((*state, kept.plan.clone(), kept.fields.clone()))
            }
            Made::Now { named, keep } => {
                let NamedPlan { plan, fields } = named;
                let (state, plan) = execute_logical_plan(ctx, plan).await?.into_parts();
                // A query that runs in other processes is planned in their partitions.
                let state = planning_state(state);
                let plan = match keep {
                    Some(keep) => keep.optimize(&state, &plan, &fields)?,
                    None => state.optimize(&plan)?,
                };
                Ok((state, plan, fields))
            }
        }
    }
}

impl From<NamedPlan> for StatementPlan {
    fn from(named: NamedPlan) -> Self {
        Self(Made::Now { named, keep: None })
    }
}

/// What the plan of a query is kept with.
pub(crate) struct Keep {
    plans: Arc<KeptPlans>,
    query: Arc<spec::QueryPlan>,
    config: Arc<PlanConfig>,
    files: Vec<FileRead>,
    /// The plan that was kept, if this one is made to verify it.
    kept: Option<Arc<KeptPlan>>,
}

impl Keep {
    /// Optimizes `plan` in `state` and keeps it, unless its constants hold for today only.
    fn optimize(
        self,
        state: &SessionState,
        plan: &LogicalPlan,
        fields: &Option<Vec<String>>,
    ) -> Result<LogicalPlan> {
        // What is kept outlives the query, so it is allocated for none.
        detached(|| {
            let reads = today_reads();
            let plan = state.optimize(plan)?;
            if let Some(kept) = &self.kept {
                kept.verify(&plan, fields.as_deref())?;
            }
            // The key is made again: the load may have changed what the query is planned with.
            if today_reads() == reads
                && let Some(key) = Key::try_new(self.query, self.config, state)
                    .map_err(|e| datafusion_common::DataFusionError::External(Box::new(e)))?
            {
                let aliases = &state.execution_props().alias_generator;
                let kept = KeptPlan {
                    last_alias: (aliases.next("").trim_start_matches('_').parse())
                        .unwrap_or_default(),
                    bytes: size(&plan)?,
                    plan: plan.clone(),
                    fields: fields.clone(),
                    files: self.files,
                };
                self.plans.insert(key, kept);
            }
            Ok(plan)
        })
    }
}

/// The logical plan of `plan`: the one kept of the same query, if it still holds, or else as the
/// session's resolver resolves it.
pub(crate) async fn statement_plan(
    ctx: &SessionContext,
    config: Arc<PlanConfig>,
    plan: spec::Plan,
) -> PlanResult<StatementPlan> {
    let session = ctx.state();
    let candidate = match plan {
        spec::Plan::Query(query) => match kept_plans(&session)? {
            Some((plans, options)) if allowed::query(&query) => Ok((query, plans, options)),
            _ => Err(spec::Plan::Query(query)),
        },
        command => Err(command),
    };
    let resolver = PlanResolver::new(ctx, Arc::clone(&config));
    let (query, plans, options) = match candidate {
        Ok(candidate) => candidate,
        Err(plan) => return Ok(resolver.resolve_named_plan(plan).await?.into()),
    };
    let query = Arc::new(query);
    let state = planning_state(session.clone());
    let mut kept = match Key::try_new(Arc::clone(&query), Arc::clone(&config), &state)? {
        Some(key) => plans.get(&key),
        None => None,
    };
    if let Some(plan) = &kept
        && !plan.is_current(&session).await
    {
        kept = None;
    }
    if let Some(kept) = kept.take_if(|_| !options.verify) {
        let state = Box::new(state);
        return Ok(StatementPlan(Made::Before { kept, state }));
    }
    // The plan and its key may outlive the query, so they are allocated for none.
    let (named, inputs, today) = Tracked::detached(async {
        let query = spec::QueryPlan::clone(&query);
        until_today(pin!(resolver.resolve_query_with_inputs(query))).await
    })
    .await?;
    let keep = if !today && can_keep(&session, &named.plan, &inputs)? {
        detached(|| {
            Some(Box::new(Keep {
                plans,
                query: Arc::new(spec::QueryPlan::clone(&query)),
                config: Arc::new(PlanConfig::clone(&config)),
                files: inputs.files,
                kept,
            }))
        })
    } else {
        None
    };
    Ok(StatementPlan(Made::Now { named, keep }))
}

/// Runs `resolving`, and tells whether it read today's date.
async fn until_today(
    mut resolving: Pin<&mut impl Future<Output = PlanResult<(NamedPlan, PlanInputs)>>>,
) -> PlanResult<(NamedPlan, PlanInputs, bool)> {
    let mut today = false;
    let (named, inputs) = poll_fn(|cx| {
        // Each poll stays on its thread, which counts the reads.
        let reads = today_reads();
        let poll = resolving.as_mut().poll(cx);
        today |= today_reads() != reads;
        poll
    })
    .await?;
    Ok((named, inputs, today))
}

/// The kept plans of the server, if the session takes and keeps any. One whose client or caller
/// registered functions or types does not: they would stand in its plans.
fn kept_plans(state: &SessionState) -> PlanResult<Option<(Arc<KeptPlans>, KeepPlansOptions)>> {
    let Some(plans) = state.config().get_extension::<KeptPlans>() else {
        return Ok(None);
    };
    let options = &LakeserveOptions::of(state.config().options())?
        .optimizer
        .keep_plans;
    if !options.enabled
        || !state.table_functions().is_empty()
        || state.extension::<CatalogManager>()?.has_functions()?
        || has_client_types(state)
    {
        return Ok(None);
    }
    Ok(Some((plans, options.clone())))
}

fn has_client_types(state: &SessionState) -> bool {
    state
        .config()
        .get_extension::<ClientUserDefinedTypes>()
        .is_some_and(|types| !types.is_empty())
}

/// Whether the resolved `plan`, which read `inputs`, is the plan of its query for as long as the
/// files it read give the same sources: it reads nothing but them, and no function in it takes
/// its value from the time of planning.
fn can_keep(session: &SessionState, plan: &LogicalPlan, inputs: &PlanInputs) -> Result<bool> {
    let registry = session.extension::<DataSourceRegistry>()?;
    if inputs.others
        || has_client_types(session)
        || !inputs.files.iter().all(|file| file.can_be_kept(&registry))
    {
        return Ok(false);
    }
    let recorded = |source: &Arc<dyn TableSource>| {
        inputs
            .files
            .iter()
            .any(|file| Arc::ptr_eq(file.source(), source))
    };
    let mut keeps = true;
    plan.apply_with_subqueries(|node| {
        keeps = match node {
            LogicalPlan::TableScan(scan) => recorded(&scan.source),
            LogicalPlan::Extension(extension) => {
                matches!(
                    extension.node.name(),
                    "RequiredSort" | "SortWithinPartitions"
                )
            }
            LogicalPlan::Projection(_)
            | LogicalPlan::Filter(_)
            | LogicalPlan::Window(_)
            | LogicalPlan::Aggregate(_)
            | LogicalPlan::Sort(_)
            | LogicalPlan::Join(_)
            | LogicalPlan::Union(_)
            | LogicalPlan::EmptyRelation(_)
            | LogicalPlan::Subquery(_)
            | LogicalPlan::SubqueryAlias(_)
            | LogicalPlan::Limit(_)
            | LogicalPlan::Values(_)
            | LogicalPlan::Distinct(_)
            | LogicalPlan::Unnest(_)
            | LogicalPlan::MaterializedCte(_) => true,
            _ => false,
        };
        if keeps {
            node.apply_expressions(|expr| {
                keeps = keeps && is_repeatable(expr)?;
                Ok(TreeNodeRecursion::Continue)
            })?;
        }
        Ok(match keeps {
            true => TreeNodeRecursion::Continue,
            false => TreeNodeRecursion::Stop,
        })
    })?;
    Ok(keeps)
}

/// Whether the functions of `expr` give the same values for the same arguments in every query.
/// Those that do not are of two kinds. The optimizer replaces a stable one, such as `now()`, by
/// its value for the query it plans, which would then be that of every later query. A volatile
/// one, such as `rand()`, it leaves alone, but resolving evaluates the arguments of some
/// functions and the bounds of a limit.
pub(crate) fn is_repeatable(expr: &Expr) -> Result<bool> {
    let same = |signature: &Signature| signature.volatility == Volatility::Immutable;
    let mut repeatable = true;
    expr.apply(|expr| {
        repeatable = match expr {
            Expr::ScalarFunction(function) => {
                same(function.func.signature()) || is_exempt(&function.func)
            }
            Expr::HigherOrderFunction(function) => {
                function.func.signature().volatility == Volatility::Immutable
            }
            Expr::AggregateFunction(function) => same(function.func.signature()),
            Expr::WindowFunction(function) => same(&function.fun.signature()),
            Expr::ScalarVariable(..) => false,
            _ => true,
        };
        Ok(match repeatable {
            true => TreeNodeRecursion::Continue,
            false => TreeNodeRecursion::Stop,
        })
    })?;
    Ok(repeatable)
}

/// Whether `function` may stand in a kept plan although its signature says that its value may
/// change. Parsing a timestamp takes today's date for a string with only a time: a plan in which
/// that was evaluated already is not kept (see [`today_reads`]), and one that does so as it runs
/// takes the day it runs. The other two hold their arguments in place.
fn is_exempt(function: &ScalarUDF) -> bool {
    let function = function.inner();
    function.is::<SparkTimestamp>()
        || function.is::<ScalarSubqueryResult>()
        || function.is::<MultiExpr>()
}

/// An estimate of the bytes that `plan` takes, by its nodes, expressions and columns.
fn size(plan: &LogicalPlan) -> Result<u32> {
    const COLUMN_BYTES: usize = 128;
    let mut bytes = 0;
    plan.apply_with_subqueries(|node| {
        bytes += size_of::<LogicalPlan>() + node.schema().fields().len() * COLUMN_BYTES;
        node.apply_expressions(|expr| {
            expr.apply(|expr| {
                bytes += size_of_val(expr);
                if let Expr::Literal(value, _) = expr {
                    bytes += value.size();
                }
                Ok(TreeNodeRecursion::Continue)
            })
        })
    })?;
    // The key holds the query and the options, which are about as large.
    Ok(u32::try_from(2 * bytes)
        .unwrap_or(u32::MAX)
        .max(MIN_PLAN_BYTES))
}
