//! The optimized logical plans of a server's queries, kept for when a query comes again, as those
//! of dashboards and benchmarks do: resolving and optimizing a query over a wide view may take
//! longer than running it.
//!
//! A plan is kept only of a query whose meaning is in its text, its session's settings, the
//! schemas of the files it reads by their paths and the tables that catalogs have under the names
//! it reads (see [`allowed`] and [`can_keep`]). It is taken for an equal query of a session with
//! equal settings (see [`Key`]), once that session read the files and tables again, as itself, and
//! got the same sources. Tables that a commit changed are other sources.
//!
//! How many other queries run is no part of that: few plans depend on it, and those are kept once
//! for each number of cores that it leaves a query (see [`Key::cores`]).
//!
//! Queries that differ only in the constants that their conditions compare with share a plan too,
//! the [`template`] of their [`shape`], into which each puts its own.
//!
//! With it, a server without workers keeps the physical plans that it was planned to (see
//! [`physical`]). Each run lists the files, and asks the history and the load, and runs a copy of
//! the plan that was made from the same answers, or else plans anew.

use std::fmt::{self, Write};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use datafusion::execution::SessionState;
use datafusion::execution::memory_pool::MemoryLimit;
use datafusion::prelude::SessionContext;
use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_common::{Result, ScalarValue, plan_err};
use datafusion_expr::{Expr, LogicalPlan, ScalarUDF, Signature, Volatility};
use futures::future::poll_fn;
use lakeserve_catalog::manager::CatalogManager;
use lakeserve_catalog::provider::Namespace;
use lakeserve_common::spec;
use lakeserve_common_datafusion::extension::{SessionExtension, SessionExtensionAccessor};
use lakeserve_common_datafusion::options::{AutoDistinctRewrite, PlanResources, free_cores_reads};
use lakeserve_common_datafusion::session::parallelism::planning_state;
use lakeserve_common_datafusion::session::user_defined_type::ClientUserDefinedTypes;
use lakeserve_common_datafusion::utils::datetime::today_reads;
use lakeserve_execution::options::{KeepPlansOptions, LakeserveOptions, MadeOfOptions};
use lakeserve_function::scalar::datetime::spark_timestamp::SparkTimestamp;
use lakeserve_function::scalar::misc::scalar_subquery_result::ScalarSubqueryResult;
use lakeserve_function::scalar::multi_expr::MultiExpr;
use lakeserve_function::scalar::spark_cast::SparkCast;
use lakeserve_memory::{Tracked, detached};
use lakeserve_source::datasource::DataSourceRegistry;
use moka::sync::Cache;

pub(crate) use self::physical::KeptQuery;
use self::physical::{KeptPhysical, PhysicalKey};
use self::shape::Shape;
use self::template::Template;
use crate::config::PlanConfig;
use crate::error::PlanResult;
use crate::execute_logical_plan;
use crate::resolver::PlanResolver;
use crate::resolver::inputs::PlanInputs;
use crate::resolver::plan::NamedPlan;

mod allowed;
mod physical;
mod shape;
pub(crate) mod template;
#[cfg(test)]
mod tests;

/// A server keeps logical plans of up to this part of the memory that its queries run within, and
/// physical plans of as much, as `size` estimates them: a few hundred queries that come in turn,
/// each planned in up to three ways while the history is validated, find their plans again.
const MEMORY_SHARE: u64 = 64;
/// The bounds of that size.
const MIN_BYTES: u64 = 32 * 1024 * 1024;
const MAX_BYTES: u64 = 256 * 1024 * 1024;
/// The bytes a plan counts at least, so that a server keeps at most 512 plans in 32 MiB.
const MIN_PLAN_BYTES: u32 = 64 * 1024;
/// The largest plan that is kept: a larger one would take the place of too many others.
const MAX_PLAN_BYTES: u32 = 4 * 1024 * 1024;
/// The largest query whose plan is kept, as the length of its `Debug` text. What it takes to plan
/// a query and to keep it is allocated for no query, so it is bounded; a larger one is planned in
/// its own memory.
const MAX_QUERY_BYTES: usize = 128 * 1024;
/// The most queries whose first run is remembered.
const MAX_SEEN: u64 = 16 * 1024;
/// How long a plan is kept that no query takes, and a first run is remembered.
const IDLE: Duration = Duration::from_secs(600);

/// The kept plans of a server: an extension of its sessions, which all share it. The queries of
/// a session without it are planned anew each time.
///
/// The plan of a query is kept from its second run on. Most queries of many servers never come
/// again: the first run leaves only the hash of its key, and costs little more than without. So
/// is the template of a shape, from the second query on that has it and did not run before.
#[derive(Debug)]
pub struct KeptPlans {
    plans: Cache<Arc<Key>, Arc<KeptPlan>>,
    seen: Cache<u64, ()>,
    /// The hashes of the keys of shapes whose queries are planned one by one.
    without_template: Cache<u64, ()>,
    physical: Cache<PhysicalKey, Arc<KeptPhysical>>,
    /// How many runs took a copy of a kept physical plan.
    copied: AtomicU64,
    /// How many runs put their constants into the template of their shape.
    filled: AtomicU64,
}

impl Default for KeptPlans {
    fn default() -> Self {
        Self::within(MemoryLimit::Unknown)
    }
}

impl KeptPlans {
    /// The kept plans of a server whose queries run within `memory`.
    pub fn within(memory: MemoryLimit) -> Self {
        let max_bytes = match memory {
            MemoryLimit::Finite(bytes) => (bytes as u64 / MEMORY_SHARE).clamp(MIN_BYTES, MAX_BYTES),
            MemoryLimit::Infinite | MemoryLimit::Unknown => MIN_BYTES,
        };
        let hashes = || {
            Cache::builder()
                .max_capacity(MAX_SEEN)
                .time_to_idle(IDLE)
                .build()
        };
        Self {
            plans: Cache::builder()
                .max_capacity(max_bytes)
                .weigher(|_, plan: &Arc<KeptPlan>| plan.bytes)
                .time_to_idle(IDLE)
                .build(),
            seen: hashes(),
            without_template: hashes(),
            physical: physical::cache(max_bytes),
            copied: AtomicU64::new(0),
            filled: AtomicU64::new(0),
        }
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
        detached(|| self.plans.get(key))
    }

    fn insert(&self, key: Key, plan: Arc<KeptPlan>) {
        if plan.bytes <= MAX_PLAN_BYTES {
            detached(|| self.plans.insert(Arc::new(key), plan));
        }
    }

    fn remove(&self, key: &Key) {
        detached(|| self.plans.invalidate(key));
    }

    /// Whether a query with `key` ran before; it did from now on.
    fn ran_before(&self, key: &Key) -> bool {
        detached(|| {
            let before = self.seen.contains_key(&key.hash);
            if !before {
                self.seen.insert(key.hash, ());
            }
            before
        })
    }

    /// How many queries so far ran a copy of a physical plan that was kept.
    pub fn physical_plans_copied(&self) -> u64 {
        self.copied.load(Ordering::Relaxed)
    }

    /// How many queries so far put their constants into a template that was kept.
    pub fn templates_filled(&self) -> u64 {
        self.filled.load(Ordering::Relaxed)
    }

    /// The plan that is kept with `key`, or with it and the cores that `state` has, if what it
    /// read is the same in the session of `ctx`, and whether any was kept. One that is not is let
    /// go.
    async fn current(
        &self,
        key: &mut Key,
        ctx: &SessionContext,
        state: &SessionState,
    ) -> (Option<Arc<KeptPlan>>, bool) {
        let cores = PlanResources::local_cores(state.config().options());
        let mut had = false;
        for cores in [None, Some(cores)] {
            key.cores = cores;
            let Some(plan) = self.get(key) else {
                continue;
            };
            had = true;
            if plan.inputs.are_current(ctx, &key.config).await {
                return (Some(plan), had);
            }
            self.remove(key);
        }
        (None, had)
    }

    /// How many plans are kept.
    #[cfg(test)]
    fn len(&self) -> u64 {
        self.plans.run_pending_tasks();
        self.plans.entry_count()
    }
}

/// What a plan depends on that is known before its query resolves, compared whole.
#[derive(Debug, PartialEq)]
struct Key {
    /// Of all that follows but the cores.
    hash: u64,
    /// The cores that the query has beside those that run; none for a plan that is the same
    /// whatever they are.
    cores: Option<usize>,
    session: SessionKey,
    config: Arc<PlanConfig>,
    query: Arc<spec::QueryPlan>,
}

impl Eq for Key {}

impl Hash for Key {
    fn hash<H: Hasher>(&self, state: &mut H) {
        state.write_u64(self.hash);
        self.cores.hash(state);
    }
}

impl Key {
    /// The key of `query` in a session that plans it in `state`, for a plan that is the same
    /// whatever else runs; none if the query is larger than [`MAX_QUERY_BYTES`].
    fn try_new(
        query: Arc<spec::QueryPlan>,
        config: Arc<PlanConfig>,
        state: &SessionState,
    ) -> PlanResult<Option<Self>> {
        Ok(Self::of(query, config, SessionKey::try_new(state)?))
    }

    fn of(
        query: Arc<spec::QueryPlan>,
        config: Arc<PlanConfig>,
        session: SessionKey,
    ) -> Option<Self> {
        let mut writer = HashWriter {
            hasher: DefaultHasher::new(),
            left: MAX_QUERY_BYTES,
        };
        session.hash(&mut writer.hasher);
        config.hash(&mut writer.hasher);
        // The text names every node and value, so queries that differ rarely hash alike, and it
        // is written without allocating.
        if write!(writer, "{query:?}").is_err() {
            return None;
        }
        Some(Self {
            hash: writer.hasher.finish(),
            cores: None,
            session,
            config,
            query,
        })
    }

    /// A copy that shares nothing that the query it was made for allocated, to keep a plan with.
    fn copy(&self) -> Self {
        Self {
            hash: self.hash,
            cores: self.cores,
            session: self.session.clone(),
            config: Arc::new(PlanConfig::clone(&self.config)),
            query: Arc::new(spec::QueryPlan::clone(&self.query)),
        }
    }
}

/// What planning reads of a session besides its [`PlanConfig`]. The optimizer rules are those of
/// the server, but for the one that asks whether the session set its option.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct SessionKey {
    /// Every option and its value, as planning has them: after the workers of the server had
    /// their say (see [`planning_state`]), and without the load.
    options: Arc<OptionsText>,
    automatic_distinct_rewrite: Option<bool>,
    default_catalog: Arc<str>,
    default_database: Namespace,
}

impl SessionKey {
    fn try_new(state: &SessionState) -> PlanResult<Self> {
        static TEXTS: MadeOfOptions<Arc<OptionsText>> = MadeOfOptions::new();
        let catalogs = state.extension::<CatalogManager>()?;
        Ok(Self {
            options: TEXTS.get(state.config().options(), |options| {
                Arc::new(OptionsText::new(options_text(options)))
            }),
            automatic_distinct_rewrite: state
                .config()
                .get_extension::<AutoDistinctRewrite>()
                .map(|rewrite| rewrite.is_automatic()),
            default_catalog: catalogs.default_catalog()?,
            default_database: catalogs.default_database()?,
        })
    }
}

/// The text of a session's options, which the queries of sessions with the same options share.
#[derive(Debug)]
struct OptionsText {
    text: String,
    hash: u64,
}

impl OptionsText {
    fn new(text: String) -> Self {
        let mut hasher = DefaultHasher::new();
        text.hash(&mut hasher);
        Self {
            hash: hasher.finish(),
            text,
        }
    }
}

impl PartialEq for OptionsText {
    fn eq(&self, other: &Self) -> bool {
        std::ptr::eq(self, other) || self.text == other.text
    }
}

impl Eq for OptionsText {}

impl Hash for OptionsText {
    fn hash<H: Hasher>(&self, state: &mut H) {
        state.write_u64(self.hash);
    }
}

/// All options, extensions' included, as text: by their derived `Debug`, which names every field
/// of them, so that one added later is part of it, and quotes strings.
fn options_text(options: &ConfigOptions) -> String {
    let mut text = String::with_capacity(32 * 1024);
    // Writing to a string does not fail.
    let _ = write!(text, "{options:?}");
    text
}

/// Hashes what is written to it, and fails once that is more than the bytes `left`.
struct HashWriter {
    hasher: DefaultHasher,
    left: usize,
}

impl Write for HashWriter {
    fn write_str(&mut self, text: &str) -> fmt::Result {
        self.left = self.left.checked_sub(text.len()).ok_or(fmt::Error)?;
        self.hasher.write(text.as_bytes());
        Ok(())
    }
}

/// The optimized logical plan of a query or a shape, and what it was made from.
#[derive(Debug)]
pub(crate) struct KeptPlan {
    plan: LogicalPlan,
    fields: Option<Vec<String>>,
    inputs: Arc<PlanInputs>,
    /// How `plan`, if it is that of a shape, becomes the plan of a query.
    template: Option<Template>,
    /// The number of the last alias that was made up for it.
    last_alias: usize,
    bytes: u32,
    physical: physical::OfPlan,
}

impl KeptPlan {
    /// Fails if `plan`, made anew for a query that this plan was kept for, is another.
    fn verify(&self, plan: &LogicalPlan, fields: Option<&[String]>) -> Result<()> {
        let kept = template::comparable(&self.plan)?;
        let planned = template::comparable(plan)?;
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
        /// What to make the template of its shape from once it is optimized, if it is to.
        shaped: Option<Box<KeepShape>>,
    },
    /// The optimized plan that the template of the query's shape gave.
    Filled {
        plan: LogicalPlan,
        fields: Option<Vec<String>>,
        /// The state to plan it in, whose options the template was made with.
        state: Box<SessionState>,
    },
    Before {
        kept: Arc<KeptPlan>,
        plans: Arc<KeptPlans>,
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
            Made::Filled { .. } | Made::Before { .. } => None,
        }
    }

    /// The plan as it is, resolved or optimized.
    pub(crate) fn logical(&self) -> &LogicalPlan {
        match &self.0 {
            Made::Now { named, .. } => &named.plan,
            Made::Filled { plan, .. } => plan,
            Made::Before { kept, .. } => &kept.plan,
        }
    }

    /// The optimized plan, with the names of its fields and the state it is planned in.
    pub(crate) async fn optimize(self, ctx: &SessionContext) -> Result<Optimized> {
        match self.0 {
            Made::Before { kept, plans, state } => {
                // What planning adds to the plan is named as if it had been optimized now.
                let aliases = &state.execution_props().alias_generator;
                aliases.update_min_id(kept.last_alias);
                Ok(Optimized {
                    state: *state,
                    plan: kept.plan.clone(),
                    fields: kept.fields.clone(),
                    kept: Some(KeptQuery::new(plans, kept, false)),
                })
            }
            Made::Filled {
                plan,
                fields,
                state,
            } => Ok(Optimized {
                state: *state,
                plan,
                fields,
                kept: None,
            }),
            Made::Now {
                named,
                keep,
                shaped,
            } => {
                let NamedPlan { plan, fields } = named;
                if let Some(shaped) = shaped {
                    let (state, plan) = shaped.optimize(&plan, &fields)?;
                    return Ok(Optimized {
                        state,
                        plan,
                        fields,
                        kept: None,
                    });
                }
                if let Some(keep) = keep {
                    let (state, plan, kept) = keep.optimize(&plan, &fields)?;
                    return Ok(Optimized {
                        state,
                        plan,
                        fields,
                        kept,
                    });
                }
                let (state, plan) = execute_logical_plan(ctx, plan).await?.into_parts();
                // A query that runs in other processes is planned in their partitions.
                let state = planning_state(state);
                let plan = state.optimize(&plan)?;
                Ok(Optimized {
                    state,
                    plan,
                    fields,
                    kept: None,
                })
            }
        }
    }
}

/// The optimized plan of a statement.
pub(crate) struct Optimized {
    /// The state to plan it in.
    pub state: SessionState,
    pub plan: LogicalPlan,
    /// The names of its fields.
    pub fields: Option<Vec<String>>,
    /// The kept query that `plan` is of, with which its physical plans are kept.
    pub kept: Option<KeptQuery>,
}

impl From<NamedPlan> for StatementPlan {
    fn from(named: NamedPlan) -> Self {
        Self(Made::Now {
            named,
            keep: None,
            shaped: None,
        })
    }
}

/// What the plan of a query is kept with.
pub(crate) struct Keep {
    plans: Arc<KeptPlans>,
    key: Key,
    /// The state to plan it in, whose options are those of the key.
    state: SessionState,
    inputs: PlanInputs,
    /// The plan that was kept, if this one is made to verify it.
    kept: Option<Arc<KeptPlan>>,
}

impl Keep {
    /// Optimizes `plan` and keeps it, unless its constants hold for today only. Returns it with
    /// the state to plan it in.
    fn optimize(
        self,
        plan: &LogicalPlan,
        fields: &Option<Vec<String>>,
    ) -> Result<(SessionState, LogicalPlan, Option<KeptQuery>)> {
        // What is kept outlives the query, so it is allocated for none.
        detached(|| {
            let state = self.state;
            let (reads, cores_reads) = (today_reads(), free_cores_reads());
            let plan = state.optimize(plan)?;
            let mut key = self.key;
            key.cores = (free_cores_reads() != cores_reads)
                .then(|| PlanResources::local_cores(state.config().options()));
            if let Some(kept) = self.kept {
                kept.verify(&plan, fields.as_deref())?;
                return Ok((state, plan, Some(KeptQuery::new(self.plans, kept, true))));
            }
            let mut query = None;
            if today_reads() == reads {
                let kept = Arc::new(KeptPlan {
                    last_alias: last_alias(&state),
                    bytes: size(&plan)?,
                    plan: plan.clone(),
                    fields: fields.clone(),
                    inputs: Arc::new(self.inputs),
                    template: None,
                    physical: Default::default(),
                });
                self.plans.insert(key, Arc::clone(&kept));
                query = Some(KeptQuery::new(self.plans, kept, false));
            }
            Ok((state, plan, query))
        })
    }
}

/// The number of the last alias that was made up in `state`.
fn last_alias(state: &SessionState) -> usize {
    let alias = state.execution_props().alias_generator.next("");
    alias.trim_start_matches('_').parse().unwrap_or_default()
}

/// What the template of a query's shape is made from.
pub(crate) struct KeepShape {
    plans: Arc<KeptPlans>,
    /// The key of the shape.
    key: Key,
    /// The state to plan in, whose options are those of the key.
    state: SessionState,
    named: NamedPlan,
    inputs: PlanInputs,
    constants: Vec<ScalarValue>,
}

impl KeepShape {
    /// Optimizes `plan`, that of the query, and keeps a template of its shape if that would have
    /// given the same. Returns it with the state to plan it in.
    fn optimize(
        self,
        plan: &LogicalPlan,
        fields: &Option<Vec<String>>,
    ) -> Result<(SessionState, LogicalPlan)> {
        let state = template::first_query(&self.state);
        let plan = state.optimize(plan)?;
        // What is kept outlives the query, so it is allocated for none.
        detached(|| {
            let hash = self.key.hash;
            let plans = Arc::clone(&self.plans);
            let kept = match self.named.fields == *fields {
                true => self.keep(&plan),
                false => Ok(false),
            };
            if !kept.unwrap_or_else(|error| {
                log::debug!("The queries of a shape are planned one by one: {error}");
                false
            }) {
                plans.without_template.insert(hash, ());
            }
        });
        Ok((state, plan))
    }

    /// Keeps the template of the shape if it gives `optimized`, and returns whether it does.
    fn keep(self, optimized: &LogicalPlan) -> Result<bool> {
        let state = template::first_query(&self.state);
        let (reads, cores_reads) = (today_reads(), free_cores_reads());
        let made = Template::try_new(self.named.plan, &self.constants, optimized, &state)?;
        let Some((plan, template)) = made.filter(|_| today_reads() == reads) else {
            return Ok(false);
        };
        let mut key = self.key;
        key.cores = (free_cores_reads() != cores_reads)
            .then(|| PlanResources::local_cores(state.config().options()));
        let kept = Arc::new(KeptPlan {
            last_alias: last_alias(&state),
            bytes: size(&plan)?,
            plan,
            fields: self.named.fields,
            inputs: Arc::new(self.inputs),
            template: Some(template),
            physical: Default::default(),
        });
        self.plans.insert(key, kept);
        Ok(true)
    }
}

/// The key and the constants of the shape of the query with `key`, if queries of its shape may
/// share a template.
fn shape_of(
    key: &Key,
    plans: &KeptPlans,
    resolver: &PlanResolver<'_>,
) -> Option<(Key, Vec<ScalarValue>)> {
    let Shape { query, constants } = Shape::of(&key.query, resolver)?;
    let key = Key::of(
        Arc::new(query),
        Arc::clone(&key.config),
        key.session.clone(),
    )?;
    if detached(|| plans.without_template.contains_key(&key.hash)) {
        return None;
    }
    let constants = constants
        .into_iter()
        .map(|constant| resolver.constant(constant))
        .collect::<PlanResult<_>>()
        .ok()?;
    Some((key, constants))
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
    let mut key = Key::try_new(Arc::clone(&query), Arc::clone(&config), &state)?;
    let (mut kept, had) = match &mut key {
        Some(key) => plans.current(key, ctx, &state).await,
        None => (None, false),
    };
    if let Some(kept) = kept.take_if(|_| !options.verify) {
        let state = Box::new(state);
        return Ok(StatementPlan(Made::Before { kept, plans, state }));
    }
    let ran_before = had || key.as_ref().is_some_and(|key| plans.ran_before(key));
    let mut shape = (key.as_ref())
        .filter(|_| options.templates && !options.verify && !had)
        .and_then(|key| shape_of(key, &plans, &resolver));
    if let Some((shape, constants)) = &mut shape
        && let (Some(kept), _) = plans.current(shape, ctx, &state).await
        && let Some(template) = &kept.template
    {
        // What planning adds to the plan is named as if it had been optimized now.
        let aliases = &state.execution_props().alias_generator;
        aliases.update_min_id(kept.last_alias);
        let fill = || template.fill(&kept.plan, constants, &state);
        // If it cannot be computed what the constants are for, the query says so as it is planned.
        if ran_before && let Some(key) = &key {
            let filled = detached(|| {
                let plan = fill().ok()?;
                let filled = Arc::new(KeptPlan {
                    last_alias: last_alias(&state),
                    bytes: size(&plan).ok()?,
                    plan,
                    fields: kept.fields.clone(),
                    inputs: Arc::clone(&kept.inputs),
                    template: None,
                    physical: Default::default(),
                });
                let mut key = key.copy();
                key.cores = shape.cores;
                plans.insert(key, Arc::clone(&filled));
                Some(filled)
            });
            if let Some(kept) = filled {
                plans.filled.fetch_add(1, Ordering::Relaxed);
                let state = Box::new(state);
                return Ok(StatementPlan(Made::Before { kept, plans, state }));
            }
        } else if let Ok(plan) = fill() {
            plans.filled.fetch_add(1, Ordering::Relaxed);
            return Ok(StatementPlan(Made::Filled {
                plan,
                fields: kept.fields.clone(),
                state: Box::new(state),
            }));
        }
    }
    let Some(key) = key.filter(|_| ran_before) else {
        let shape = shape.filter(|(key, _)| plans.ran_before(key));
        let shaped = match shape {
            Some((key, constants)) => {
                resolve_shape(key, constants, &session, state, plans, &resolver).await?
            }
            None => None,
        };
        let query = spec::Plan::Query(Arc::unwrap_or_clone(query));
        let named = resolver.resolve_named_plan(query).await?;
        return Ok(StatementPlan(Made::Now {
            named,
            keep: None,
            shaped,
        }));
    };
    // The plan may outlive the query, so it is allocated for none.
    let (resolved, today) = Tracked::detached(async {
        let query = spec::QueryPlan::clone(&query);
        watching(today_reads, resolver.resolve_query_with_inputs(query)).await
    })
    .await;
    let (named, inputs) = resolved?;
    let keep = if !today && can_keep(&session, &named.plan, &inputs)? {
        Some(Box::new(Keep {
            plans,
            key: detached(|| key.copy()),
            state,
            inputs,
            kept,
        }))
    } else {
        None
    };
    Ok(StatementPlan(Made::Now {
        named,
        keep,
        shaped: None,
    }))
}

/// The resolved plan of the shape with `key`, to make a template from; none if no plan of it can
/// be kept.
async fn resolve_shape(
    key: Key,
    constants: Vec<ScalarValue>,
    session: &SessionState,
    state: SessionState,
    plans: Arc<KeptPlans>,
    resolver: &PlanResolver<'_>,
) -> PlanResult<Option<Box<KeepShape>>> {
    // The plan outlives the query, so it is allocated for none.
    let (resolved, today) = Tracked::detached(async {
        let query = spec::QueryPlan::clone(&key.query);
        watching(today_reads, resolver.resolve_query_with_inputs(query)).await
    })
    .await;
    if let Ok((named, inputs)) = resolved
        && !today
        && can_keep(session, &named.plan, &inputs)?
    {
        return Ok(Some(Box::new(KeepShape {
            plans,
            key: detached(|| key.copy()),
            state,
            named,
            inputs,
            constants,
        })));
    }
    detached(|| plans.without_template.insert(key.hash, ()));
    Ok(None)
}

/// Runs `planning`, and tells whether this changed the count `reads`, which each thread keeps of
/// how often it read something.
async fn watching<F: Future>(reads: fn() -> u64, planning: F) -> (F::Output, bool) {
    let mut planning = pin!(planning);
    let mut read = false;
    let planned = poll_fn(|cx| {
        // Each poll stays on its thread.
        let before = reads();
        let poll = planning.as_mut().poll(cx);
        read |= reads() != before;
        poll
    })
    .await;
    (planned, read)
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
/// files and tables it read give the same sources: it reads nothing but them, and no function in it takes
/// its value from the time of planning.
fn can_keep(session: &SessionState, plan: &LogicalPlan, inputs: &PlanInputs) -> Result<bool> {
    let registry = session.extension::<DataSourceRegistry>()?;
    if has_client_types(session) || !inputs.can_be_kept(&registry) {
        return Ok(false);
    }
    let mut keeps = true;
    plan.apply_with_subqueries(|node| {
        keeps = match node {
            LogicalPlan::TableScan(scan) => inputs.have(&scan.source),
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
        || function.is::<SparkCast>()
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
