//! The physical plans of kept queries, on a server without workers.
//!
//! What a query plans to depends on more than its logical plan: on the files that its scans list,
//! and their statistics; on what the history answers; and, if it has a reduction to size, on how
//! many queries run. A plan is kept with those of these that its planning asked for, and a run
//! takes it only if they are the same again. The files of a table are, for as long as its catalog has the same metadata for it,
//! which each run asks before it takes the logical plan. What planning decides by the free memory
//! it decides for each run, on the plan it gets from here (see `sized_plan`).
//!
//! A query that runs alone may be kept with two plans, of a reduction in the partitions that the
//! planner's rule gives it and in one per core, to run in what takes less time (see
//! [`WidthByTime`]).
//!
//! A kept plan never runs. Each run gets a copy with metrics, shared state and dynamic filters of
//! its own (see [`renewed_plan`]), which reads its files as its own session does. Runs of one query
//! at the same time share nothing that running changes.

use std::any::Any;
use std::collections::HashSet;
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError, Weak};

use datafusion::datasource::physical_plan::{FileScanConfig, ParquetSource};
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::SessionState;
use datafusion::physical_expr::expressions::DynamicFilterPhysicalExpr;
use datafusion::physical_plan::execution_plan::renewed_plan;
use datafusion::physical_plan::{ExecutionPlan, displayable};
use datafusion_common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion_common::{Result, plan_err};
use datafusion_expr::{LogicalPlan, TableScan};
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
use lakeserve_common_datafusion::history::{CardinalityHistory, Consulted, PlanMode, consulting};
use lakeserve_common_datafusion::logical_rewriter::rewriting;
use lakeserve_common_datafusion::options::free_cores_reads;
use lakeserve_common_datafusion::scan::{KeptParts, parquet_reader_factory};
use lakeserve_common_datafusion::session::parallelism::{next_local_share, session_topology};
use lakeserve_common_datafusion::session::topology::Deployment;
use lakeserve_common_datafusion::session::width::{WidthByTime, WidthRun, sized};
use lakeserve_common_datafusion::statistics::estimating_for;
use lakeserve_execution::options::LakeserveOptions;
use lakeserve_execution::row_fetch::RowFetchExec;
use lakeserve_memory::{Tracked, detached};
use lakeserve_source::datasource::DataSourceRegistry;
use moka::sync::Cache;

use crate::kept::{IDLE, KeptPlan, KeptPlans, watching};
use crate::plan_fingerprint;

/// The largest physical plan that is kept.
const MAX_PLAN_BYTES: u32 = 4 * 1024 * 1024;

/// What a physical plan is of: the kept query, by its number, and what tells its plans apart.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(super) struct PhysicalKey {
    query: u64,
    /// How the query plans with the history; none for a plan that is the same in every mode.
    mode: Option<PlanMode>,
    /// The cores that the query has beside those that run; none for a plan that is the same
    /// whatever they are.
    share: Option<usize>,
    /// Whether its reductions have a partition per core whatever their rows: see [`WidthByTime`].
    full: bool,
}

pub(super) fn cache(max_bytes: u64) -> Cache<PhysicalKey, Arc<KeptPhysical>> {
    Cache::builder()
        .max_capacity(max_bytes)
        .weigher(|_, plan: &Arc<KeptPhysical>| plan.bytes)
        .time_to_idle(IDLE)
        .build()
}

/// A physical plan, which never runs, and what it was made from.
#[derive(Debug)]
pub(super) struct KeptPhysical {
    plan: Arc<dyn ExecutionPlan>,
    files: PlannedFiles,
    consulted: Consulted,
    /// The [`plan_fingerprint`] of the plan and of its copies, once one was asked for.
    fingerprint: Arc<OnceLock<u64>>,
    /// Whether the partitions of the query's reductions are chosen by time: whether the planner's
    /// rule lowers them, and the history plays no part in the plan.
    sized: bool,
    bytes: u32,
}

/// The files that each scan of a query was planned with, as its data source tells them apart:
/// none for a query of tables alone, whose files are those of their metadata. They are held weakly,
/// so that a kept plan does not keep them for others; no others can have their addresses meanwhile.
struct PlannedFiles(Vec<Weak<dyn Any + Send + Sync>>);

impl fmt::Debug for PlannedFiles {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("PlannedFiles").field(&self.0.len()).finish()
    }
}

impl PartialEq for PlannedFiles {
    fn eq(&self, other: &Self) -> bool {
        self.0.len() == other.0.len()
            && self
                .0
                .iter()
                .zip(&other.0)
                .all(|(a, b)| std::ptr::addr_eq(a.as_ptr(), b.as_ptr()))
    }
}

/// What a [`KeptPlan`] knows of its physical plans.
#[derive(Debug)]
pub(crate) struct OfPlan {
    /// The number of the query, by which its physical plans are found.
    query: u64,
    fingerprint: OnceLock<u64>,
    width: Arc<WidthByTime>,
    /// Whether a plan of the query had an operator that cannot be copied.
    cannot_be_copied: AtomicBool,
}

impl Default for OfPlan {
    fn default() -> Self {
        static QUERIES: AtomicU64 = AtomicU64::new(0);
        Self {
            query: QUERIES.fetch_add(1, Ordering::Relaxed),
            fingerprint: OnceLock::new(),
            width: Arc::default(),
            cannot_be_copied: AtomicBool::new(false),
        }
    }
}

/// The copy of a kept plan that a run took.
struct Taken {
    /// Held weakly, so that no other plan has its address.
    copy: Weak<dyn ExecutionPlan>,
    /// The [`plan_fingerprint`] that it shares with the kept plan.
    fingerprint: Arc<OnceLock<u64>>,
    /// Whether it was planned with a partition per core, if that is chosen by time.
    full: Option<bool>,
}

/// A query whose optimized logical plan is kept, to plan with the physical plans kept of it.
pub(crate) struct KeptQuery {
    plans: Arc<KeptPlans>,
    plan: Arc<KeptPlan>,
    /// Whether to plan anew all the same, and fail if that gives another plan than the kept one.
    verify: bool,
    /// The copy that this run took.
    taken: Mutex<Option<Taken>>,
}

impl KeptQuery {
    pub(super) fn new(plans: Arc<KeptPlans>, plan: Arc<KeptPlan>, verify: bool) -> Self {
        Self {
            plans,
            plan,
            verify,
            taken: Mutex::new(None),
        }
    }

    /// The [`plan_fingerprint`] of `plan`, which formats all of it only if it is not a copy of a
    /// kept plan or the first one.
    pub(crate) fn plan_fingerprint(&self, plan: &Arc<dyn ExecutionPlan>) -> u64 {
        let taken = self.taken.lock().unwrap_or_else(PoisonError::into_inner);
        match &*taken {
            Some(taken) if std::ptr::addr_eq(taken.copy.as_ptr(), Arc::as_ptr(plan)) => {
                *taken.fingerprint.get_or_init(|| plan_fingerprint(plan))
            }
            _ => plan_fingerprint(plan),
        }
    }

    /// The run of `plan` that starts now, if its time tells in how many partitions the next runs
    /// of the query are planned.
    pub(crate) fn width_run(&self, plan: &Arc<dyn ExecutionPlan>) -> Option<WidthRun> {
        let taken = self.taken.lock().unwrap_or_else(PoisonError::into_inner);
        let full = taken
            .as_ref()
            .filter(|taken| std::ptr::addr_eq(taken.copy.as_ptr(), Arc::as_ptr(plan)))?
            .full?;
        Some(self.plan.physical.width.start(full))
    }

    /// `copy` of a kept plan with `fingerprint`, for this run in `state`.
    fn take(
        &self,
        state: &SessionState,
        copy: Arc<dyn ExecutionPlan>,
        fingerprint: &Arc<OnceLock<u64>>,
        full: Option<bool>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let copy = read_by(state, copy)?;
        let taken = Taken {
            copy: Arc::downgrade(&copy),
            fingerprint: Arc::clone(fingerprint),
            full,
        };
        *self.taken.lock().unwrap_or_else(PoisonError::into_inner) = Some(taken);
        Ok(copy)
    }

    /// The fingerprint of the query, as [`crate::query_fingerprint`] makes it.
    pub(crate) fn fingerprint(&self) -> u64 {
        let fingerprint = &self.plan.physical.fingerprint;
        *fingerprint.get_or_init(|| crate::query_fingerprint(&self.plan.plan))
    }

    /// The physical plan of the query in `state`, planned in `mode`, whose scope this runs in: a
    /// copy of a kept one, or one made now, which is kept if it can be.
    pub(crate) async fn create_plan(
        &self,
        state: &SessionState,
        mode: PlanMode,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let anew = || crate::create_plan(state, &self.plan.plan, mode);
        let of_plan = &self.plan.physical;
        let options = &LakeserveOptions::of(state.config().options())?.optimizer;
        let Some(share) = share(state).filter(|_| options.keep_plans.physical) else {
            return anew().await;
        };
        if of_plan.cannot_be_copied.load(Ordering::Relaxed) {
            return anew().await;
        }
        let Some(files) = self.listed_files(state).await else {
            return anew().await;
        };
        // Beside other queries a reduction has its share of the cores.
        let idle = share == state.config().target_partitions();
        let full = idle && of_plan.width.full();
        let anew = || sized(full, anew());
        // The partitions of a reduction are chosen by its share.
        let key = |mode, share: Option<usize>| PhysicalKey {
            query: of_plan.query,
            mode,
            share,
            full: full && share.is_some(),
        };
        let history = state.config().get_extension::<CardinalityHistory>();
        for key in [
            key(None, None),
            key(None, Some(share)),
            key(Some(mode), None),
            key(Some(mode), Some(share)),
        ] {
            // What the cache lets go of meanwhile is freed for no query.
            let kept = detached(|| self.plans.physical.get(&key));
            if let Some(kept) = kept
                && kept.files == files
                && kept.consulted.holds(history.as_deref())
                && let Some(plan) = renewed_plan(&kept.plan)?
            {
                if self.verify {
                    verify(&kept.plan, &anew().await.0?)?;
                }
                self.plans.copied.fetch_add(1, Ordering::Relaxed);
                let full = kept.sized.then_some(full);
                return self.take(state, plan, &kept.fingerprint, full);
            }
        }

        // What is kept outlives the query, so it is allocated for none.
        let planning = watching(free_cores_reads, rewriting(consulting(anew())));
        let ((((plan, lowered), consulted), planned_from), shared) =
            Tracked::detached(planning).await;
        let plan = plan?;
        // The scans listed the files themselves, between the two listings here.
        if self.listed_files(state).await.as_ref() != Some(&files)
            || !self.plans_tables_alike(state, &planned_from).await
        {
            return Ok(plan);
        }
        // The copy leaves how its scans were read in parts to the later ones.
        let plan = with_places_for_parts(plan)?;
        let Some(copy) = renewed_plan(&plan)?.filter(|copy| !share_filters(&plan, copy)) else {
            log::debug!(
                "a plan of a repeated query cannot be copied, and is not kept:\n{}",
                displayable(plan.as_ref()).indent(false)
            );
            of_plan.cannot_be_copied.store(true, Ordering::Relaxed);
            return Ok(plan);
        };
        let bytes = size(&plan);
        let fingerprint = Arc::<OnceLock<u64>>::default();
        // Without anything of the history, every mode plans as this one.
        let any = mode == PlanMode::WithHistory && consulted.nothing_known();
        let sized = any && idle && lowered;
        if full && !sized {
            // No run of this plan would be timed, to say that the rule's is faster by now.
            of_plan.width.forget();
        }
        if bytes <= MAX_PLAN_BYTES {
            detached(|| {
                let kept = KeptPhysical {
                    plan,
                    files,
                    consulted,
                    fingerprint: Arc::clone(&fingerprint),
                    sized,
                    bytes,
                };
                let key = key((!any).then_some(mode), shared.then_some(share));
                self.plans.physical.insert(key, Arc::new(kept));
            });
        }
        self.take(state, copy, &fingerprint, sized.then_some(full))
    }

    /// The files that the scans of a query that reads files by their paths would read now; none if a
    /// data source cannot tell.
    async fn listed_files(&self, state: &SessionState) -> Option<PlannedFiles> {
        if self.plan.inputs.files.is_empty() {
            return Some(PlannedFiles(vec![]));
        }
        self.files(state, &self.plan.plan).await
    }

    /// Whether planning a query of tables alone again would read their files as it did when it
    /// made the logical plans `planned_from`: what it adds to the scans there, as the order of the
    /// first rows that a query takes, says which files they read.
    async fn plans_tables_alike(&self, state: &SessionState, planned_from: &[LogicalPlan]) -> bool {
        if !self.plan.inputs.files.is_empty() {
            return true;
        }
        let [plan] = planned_from else {
            return false;
        };
        self.files(state, plan).await.is_some()
    }

    /// The files that the scans of `plan` would read now; none if a data source cannot tell.
    async fn files(&self, state: &SessionState, plan: &LogicalPlan) -> Option<PlannedFiles> {
        let registry = state.extension::<DataSourceRegistry>().ok()?;
        let mut files = vec![];
        for scan in scans(plan) {
            let inputs = &self.plan.inputs;
            let planned = inputs.planned_files(&registry, &scan, state);
            let Some(planned) = estimating_for(plan, planned).await else {
                log::debug!(
                    "no physical plan of a repeated query is kept, whose scan of {} may be planned \
                     otherwise the next time",
                    scan.table_name
                );
                return None;
            };
            files.push(Arc::downgrade(&planned));
        }
        Some(PlannedFiles(files))
    }
}

/// The scans of `plan` and of its subqueries.
fn scans(plan: &LogicalPlan) -> Vec<TableScan> {
    let mut scans = vec![];
    // The closure does not fail.
    let _ = plan.apply_with_subqueries(|node| {
        if let LogicalPlan::TableScan(scan) = node {
            scans.push(scan.clone());
        }
        Ok(TreeNodeRecursion::Continue)
    });
    scans
}

/// The cores that a query planned now has beside those that run, or `None` where workers may run
/// it, which it is then planned for.
fn share(state: &SessionState) -> Option<usize> {
    let topology = session_topology(state.config())?;
    (topology.deployment() == Deployment::SingleProcess)
        .then(|| next_local_share(&topology, state.config().target_partitions()))
}

/// Whether a dynamic filter of `plan` is one of `copy` too: an operator then holds one that it
/// does not say it holds, or that it did not replace in its copy.
fn share_filters(plan: &Arc<dyn ExecutionPlan>, copy: &Arc<dyn ExecutionPlan>) -> bool {
    match (dynamic_filters(plan), dynamic_filters(copy)) {
        (Ok(a), Ok(b)) => a.len() != b.len() || !a.is_disjoint(&b),
        _ => true,
    }
}

fn dynamic_filters(plan: &Arc<dyn ExecutionPlan>) -> Result<HashSet<Option<u64>>> {
    let mut filters = HashSet::new();
    plan.apply(|node| {
        node.apply_expressions(&mut |expr| {
            expr.apply(|expr| {
                if expr.is::<DynamicFilterPhysicalExpr>() {
                    filters.insert(expr.expression_id());
                }
                Ok(TreeNodeRecursion::Continue)
            })
        })
    })?;
    Ok(filters)
}

/// `plan` with a place in each scan of Parquet files for the parts that a run reads it in.
fn with_places_for_parts(plan: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
    plan.transform_up(|node| {
        let Some(scan) = node.downcast_ref::<DataSourceExec>() else {
            return Ok(Transformed::no(node));
        };
        let Some((config, _)) = scan.downcast_to_file_source::<ParquetSource>() else {
            return Ok(Transformed::no(node));
        };
        let mut config = config.clone();
        config.file_groups = KeptParts::attach(&config.file_groups);
        let scan = scan.clone().with_equivalent_data_source(Arc::new(config));
        Ok(Transformed::yes(Arc::new(scan) as Arc<dyn ExecutionPlan>))
    })
    .data()
}

/// `plan`, the copy of a plan that another session may have made, reading its files as the
/// session of `state` does: through its caches, and counted as its reads.
fn read_by(state: &SessionState, plan: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
    plan.transform_up(|node| {
        if let Some(scan) = scan_read_by(state, &node)? {
            return Ok(Transformed::yes(scan));
        }
        // Its scan is not a child.
        if let Some(fetch) = node.downcast_ref::<RowFetchExec>()
            && let Some(source) = scan_read_by(state, fetch.source())?
        {
            return Ok(Transformed::yes(Arc::new(
                fetch.with_equivalent_source(source),
            )));
        }
        Ok(Transformed::no(node))
    })
    .data()
}

/// `scan` as [`read_by`] has it, if it is a scan of Parquet files.
fn scan_read_by(
    state: &SessionState,
    scan: &Arc<dyn ExecutionPlan>,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let Some(scan) = scan.downcast_ref::<DataSourceExec>() else {
        return Ok(None);
    };
    let Some((config, source)) = scan.downcast_to_file_source::<ParquetSource>() else {
        return Ok(None);
    };
    let runtime = state.runtime_env();
    let store = runtime.object_store(&config.object_store_url)?;
    let factory = parquet_reader_factory(
        state.config(),
        &config.object_store_url,
        store,
        &runtime.cache_manager,
    );
    let source = source.clone().with_parquet_file_reader_factory(factory);
    let mut config = config.clone();
    config.file_source = Arc::new(source);
    if let Ok(registry) = state.extension::<DataSourceRegistry>() {
        registry.read_files_by(runtime, state.config(), &mut config.file_groups)?;
    }
    let scan = scan.clone().with_equivalent_data_source(Arc::new(config));
    Ok(Some(Arc::new(scan)))
}

/// Fails if `planned`, made anew where a copy of `kept` would run, is another plan.
fn verify(kept: &Arc<dyn ExecutionPlan>, planned: &Arc<dyn ExecutionPlan>) -> Result<()> {
    let text = |plan: &Arc<dyn ExecutionPlan>| {
        let plan = displayable(plan.as_ref()).set_show_schema(true);
        plan.indent(true).to_string()
    };
    let (kept, planned) = (text(kept), text(planned));
    if kept != planned {
        return plan_err!(
            "the physical plan kept for this query differs from the one made again; set \
             lakeserve.optimizer.keep_plans.enabled = false to plan every query anew\n\
             kept:\n{kept}\nmade again:\n{planned}"
        );
    }
    Ok(())
}

/// An estimate of the bytes that `plan` takes, most of which are the files of its scans: as many
/// again for the parts they are read in.
fn size(plan: &Arc<dyn ExecutionPlan>) -> u32 {
    const NODE_BYTES: usize = 4096;
    const FILE_BYTES: usize = 1024;
    const COLUMN_BYTES: usize = 128;
    let mut bytes = 0;
    // The closure does not fail.
    let _ = plan.apply(|node| {
        bytes += NODE_BYTES + node.schema().fields().len() * COLUMN_BYTES;
        if let Some(scan) = node.downcast_ref::<DataSourceExec>()
            && let Some(config) = scan.data_source().downcast_ref::<FileScanConfig>()
        {
            let files: usize = config.file_groups.iter().map(|group| group.len()).sum();
            let columns = config.file_schema().fields().len();
            bytes += files * FILE_BYTES + columns * COLUMN_BYTES;
        }
        Ok(TreeNodeRecursion::Continue)
    });
    u32::try_from(bytes).unwrap_or(u32::MAX)
}
