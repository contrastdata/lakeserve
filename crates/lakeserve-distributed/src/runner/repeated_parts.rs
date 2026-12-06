//! Parts of a plan that it computes more than once, computed once before the rest of their query
//! on a cluster (`lakeserve.distributed.repeated_parts`).
//!
//! A query that refers to a common table expression or a subquery in several places is planned
//! with a copy of it in each. In one process, [`share_subplans`] has the copies that read the same
//! rows and filters return the rows that the first computes. On a cluster the copies run in stages
//! of their own, which no one process runs all of: TPC-DS q14a computed the items its three
//! branches sell in all channels three times, two thirds of its work.
//!
//! This pass finds the same parts ([`repeated_parts`]), evaluates each once as a query of its own,
//! as Spark reuses an exchange that another computes and Snowflake and DuckDB materialize a
//! common table expression that a query reads more than once, and puts its rows in place of every
//! copy, sent to each worker once ([`share_build`]). The copies then cost a scan of rows held in
//! memory, and the joins that read them see their exact size, which join pruning then decides
//! their distribution by. The copies of a part read the same runtime filters, if any, and an
//! evaluated part keeps the filters that its own joins fill: nothing that filtered the copies'
//! rows is lost.
//!
//! A part is evaluated where it is worth it: the scans of the copies it saves read at least
//! `build_once_min_bytes` and a tenth of what its query's scans read, since it runs before the rest
//! of the query rather than beside it; it reads no runtime filter that a node outside it fills,
//! which it would run without; and its rows are not estimated to pass
//! `repeated_parts_max_bytes`. A part whose rows pass that, or the query's memory, as they come
//! is let go, and its copies run as planned, in later queries too, on the same data; so do the
//! copies of one whose rows would make the query run on fewer processes, which is known before
//! the part runs.
//!
//! [`share_subplans`]: lakeserve_execution::shared_subplans::share_subplans

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use datafusion::arrow::array::RecordBatch;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{DataFusionError, Result};
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::datasource::physical_plan::{FileScanConfig, FileSource};
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::physical_expr::Partitioning;
use datafusion::physical_expr::expressions::DynamicFilterPhysicalExpr;
use datafusion::physical_expr::utils::split_conjunction;
use datafusion::physical_optimizer::sanity_checker::check_plan_tree_sanity;
use datafusion::physical_plan::fingerprint::Fingerprint;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};
use datafusion::physical_plan::{
    ChildrenPropertiesMode, ExecutionPlan, ExecutionPlanProperties, ReplaceChildrenOptions,
};
use datafusion::prelude::SessionContext;
use futures::StreamExt;
use lakeserve_common_datafusion::scan::parquet_scan;
use lakeserve_common_datafusion::session::topology::PlacementClass;
use lakeserve_common_datafusion::statistics::planning_statistics_registry;
use lakeserve_common_datafusion::utils::plan::node_id;
use lakeserve_execution::kept_rows::reusing_rows;
use lakeserve_execution::options::LakeserveOptions;
use lakeserve_execution::shared_subplans::repeated_parts;

use super::DistributedJobRunner;
use super::join_pruning::{compact, fresh_copy};
use crate::planner::{
    Effects, classify, effects, mark_evaluated_build, scan_bytes_of, strip_orphaned_dynamic_filters,
};
use crate::shared_build::{SharedRows, share_build};

/// The most parts of one query that are evaluated first.
const MAX_PARTS: usize = 8;

/// Process counters of the pass, reported at `/metrics`.
pub struct RepeatedPartsCounters {
    /// Parts evaluated first whose rows stand in for their copies.
    pub evaluated: AtomicU64,
    /// Copies of those parts that read the rows in place of running.
    pub copies_replaced: AtomicU64,
    /// Bytes of the rows of those parts.
    pub bytes: AtomicU64,
    /// Parts evaluated first whose rows passed a cap or that failed: their copies ran as planned.
    pub let_go: AtomicU64,
}

pub static REPEATED_PARTS: RepeatedPartsCounters = RepeatedPartsCounters {
    evaluated: AtomicU64::new(0),
    copies_replaced: AtomicU64::new(0),
    bytes: AtomicU64::new(0),
    let_go: AtomicU64::new(0),
};

/// The most parts that this process remembers it let go of.
const MAX_LET_GO: usize = 1024;

/// The parts, by key, whose rows passed the caps when this process evaluated them: their copies
/// run as planned in later queries, rather than run once more to be let go again. A key covers
/// the data that a part reads, and a part over other data is tried afresh.
static LET_GO: Mutex<VecDeque<Fingerprint>> = Mutex::new(VecDeque::new());

fn let_go(key: Fingerprint) {
    let mut keys = LET_GO.lock().unwrap_or_else(PoisonError::into_inner);
    if keys.len() >= MAX_LET_GO {
        keys.pop_front();
    }
    keys.push_back(key);
}

fn was_let_go(key: &Fingerprint) -> bool {
    LET_GO
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .contains(key)
}

/// What the pass did to a query: its plan, and the rows it holds for it until the query ends.
pub(crate) struct Evaluated {
    pub(crate) plan: Arc<dyn ExecutionPlan>,
    pub(crate) memory: Option<PartsMemory>,
}

/// The memory of the rows of the parts evaluated first, and the rows sent to the workers, held
/// while the query runs.
pub(crate) struct PartsMemory {
    reservations: Vec<MemoryReservation>,
    shared: Vec<Arc<SharedRows>>,
}

/// A part chosen to be evaluated: the first of its copies, and the nodes of all of them.
struct Chosen {
    part: Arc<dyn ExecutionPlan>,
    copies: HashSet<usize>,
}

impl DistributedJobRunner {
    /// `plan` with each part that it computes more than once evaluated first, and its copies
    /// reading its rows, on a cluster where that is worth it.
    pub(super) async fn evaluate_repeated_parts(
        &self,
        ctx: &SessionContext,
        plan: Arc<dyn ExecutionPlan>,
    ) -> Result<Evaluated> {
        let unchanged = |plan| Evaluated { plan, memory: None };
        let Some(cluster) = &self.cluster else {
            return Ok(unchanged(plan));
        };
        let config = ctx.state_ref().read().config().options().clone();
        let options = LakeserveOptions::of(&config)?;
        if !options.distributed.repeated_parts || effects(&plan)? != Effects::None {
            return Ok(unchanged(plan));
        }
        // A plan that one process runs whole shares its parts itself.
        let class = classify(cluster, &plan, &options.distributed)?.class;
        if class == PlacementClass::Local {
            return Ok(unchanged(plan));
        }
        let max_bytes =
            usize::try_from(options.distributed.repeated_parts_max_bytes).unwrap_or(usize::MAX);
        let worth = Worth {
            min_saved_bytes: options.distributed.build_once_min_bytes,
            plan_scan_bytes: scan_bytes(&plan)?,
            max_bytes,
        };
        let inline_bytes = options.distributed.replicated_rows_inline_max_size;
        let pool = Arc::clone(&ctx.runtime_env().memory_pool);
        let mut memory = PartsMemory {
            reservations: vec![],
            shared: vec![],
        };
        let state = ctx.state();
        // One context for the pass, which keeps the estimates of the nodes it walked.
        let statistics = match planning_statistics_registry(&state) {
            Some(registry) => StatisticsContext::new_with_registry(registry.clone()),
            None => StatisticsContext::new(),
        };
        let mut tried = HashSet::new();
        let mut plan = plan;
        for _ in 0..MAX_PARTS {
            let Some((key, chosen)) = choose(&plan, &config, &tried, &worth, &statistics)? else {
                break;
            };
            tried.insert(key);
            // Whether the copies can read rows in place, and the query still runs where it
            // would, is known before the part runs: rows of the part's schema stand in for it.
            let placeholder = MemorySourceConfig::try_new(&[vec![]], chosen.part.schema(), None)?;
            match substitute(&plan, &chosen.copies, &placeholder, &config)? {
                Some(substituted)
                    if classify(cluster, &substituted, &options.distributed)?.class == class => {}
                _ => {
                    log::debug!("repeated parts: a part's rows could not stand in for its copies");
                    continue;
                }
            }
            let mut reservation = MemoryConsumer::new("RepeatedPart").register(&pool);
            let Some(batches) = self
                .evaluate_part(ctx, &chosen.part, max_bytes, &mut reservation)
                .await
            else {
                REPEATED_PARTS.let_go.fetch_add(1, Ordering::Relaxed);
                let_go(key);
                continue;
            };
            let bytes = batches
                .iter()
                .map(RecordBatch::get_array_memory_size)
                .sum::<usize>();
            let schema = chosen.part.schema();
            let source = MemorySourceConfig::try_new(&[batches], schema, None)?;
            mark_evaluated_build(&source);
            let shared = match bytes > inline_bytes {
                true => Some(share_build(&source)?),
                false => None,
            };
            let Some(substituted) = substitute(&plan, &chosen.copies, &source, &config)? else {
                log::debug!("repeated parts: a part's rows could not stand in for its copies");
                continue;
            };
            // Rows held in memory in place of the scans of a part could make the query look
            // small enough for fewer processes, which would run the rest of its work.
            if classify(cluster, &substituted, &options.distributed)?.class != class {
                log::debug!("repeated parts: a part's rows would change where the query runs");
                continue;
            }
            log::debug!(
                "repeated parts: evaluated a part of {} copies once, {} bytes",
                chosen.copies.len(),
                bytes
            );
            REPEATED_PARTS.evaluated.fetch_add(1, Ordering::Relaxed);
            REPEATED_PARTS
                .copies_replaced
                .fetch_add(chosen.copies.len() as u64, Ordering::Relaxed);
            REPEATED_PARTS
                .bytes
                .fetch_add(bytes as u64, Ordering::Relaxed);
            plan = substituted;
            memory.reservations.push(reservation);
            memory.shared.extend(shared);
        }
        let evaluated = !memory.reservations.is_empty();
        Ok(Evaluated {
            plan,
            memory: evaluated.then_some(memory),
        })
    }

    /// The rows of `part`, evaluated as a query of its own, if they stay within `max_bytes` and
    /// the memory of the query, which `reservation` holds them in.
    async fn evaluate_part(
        &self,
        ctx: &SessionContext,
        part: &Arc<dyn ExecutionPlan>,
        max_bytes: usize,
        reservation: &mut MemoryReservation,
    ) -> Option<Vec<RecordBatch>> {
        let result = async {
            // A copy with state of its own, whose joins keep their dynamic filters; filters that
            // nodes outside it fill are left out of it, as no node of the copy fills them.
            let copy = strip_orphaned_dynamic_filters(fresh_copy(part)?)?;
            // EXPLAIN ANALYZE shows how the query ran, and not the parts it evaluated first.
            let unrecorded = &Self {
                analysis: self.analysis.clone().filter(|a| a.reuse.is_none()),
                ..self.clone()
            };
            let run = |plan: Arc<dyn ExecutionPlan>, keeps| async move {
                unrecorded.execute_at_priority(ctx, plan, None, keeps).await
            };
            let mut stream = reusing_rows(ctx, copy, run, None).await?;
            let mut batches = vec![];
            let mut bytes = 0usize;
            while let Some(batch) = stream.next().await.transpose()? {
                let batch = compact(&batch)?;
                let size = batch.get_array_memory_size();
                bytes += size;
                if bytes > max_bytes || reservation.try_grow(size).is_err() {
                    log::debug!("repeated parts: let go of a part past {bytes} bytes");
                    return Ok::<_, DataFusionError>(None);
                }
                batches.push(batch);
            }
            Ok(Some(batches))
        }
        .await;
        match result {
            Ok(Some(batches)) => Some(batches),
            Ok(None) => {
                reservation.free();
                None
            }
            Err(e) => {
                log::debug!("repeated parts: a part failed, its copies run as planned: {e}");
                reservation.free();
                None
            }
        }
    }
}

/// The largest part of `plan` that it computes more than once, not `tried` nor let go of before,
/// and that is `worth` evaluating first by the estimates of `statistics`, with its key.
fn choose(
    plan: &Arc<dyn ExecutionPlan>,
    config: &datafusion::config::ConfigOptions,
    tried: &HashSet<Fingerprint>,
    worth: &Worth,
    statistics: &StatisticsContext,
) -> Result<Option<(Fingerprint, Chosen)>> {
    let parts = repeated_parts(plan, config, &|_| false)?;
    if parts.is_empty() {
        return Ok(None);
    }
    let mut copies: HashMap<Fingerprint, Vec<usize>> = HashMap::new();
    for (node, key) in &parts {
        copies.entry(*key).or_default().push(*node);
    }
    // The nodes of the plan by id, with the size of each subtree.
    let mut nodes: HashMap<usize, (Arc<dyn ExecutionPlan>, usize)> = HashMap::new();
    fn walk(
        node: &Arc<dyn ExecutionPlan>,
        nodes: &mut HashMap<usize, (Arc<dyn ExecutionPlan>, usize)>,
    ) -> usize {
        let size = 1 + node
            .children()
            .into_iter()
            .map(|child| walk(child, nodes))
            .sum::<usize>();
        nodes.insert(node_id(node), (Arc::clone(node), size));
        size
    }
    walk(plan, &mut nodes);
    let mut best: Option<(usize, Fingerprint, Chosen)> = None;
    for (key, ids) in copies {
        if ids.len() < 2 || tried.contains(&key) || was_let_go(&key) {
            continue;
        }
        let Some(first) = ids.iter().min() else {
            continue;
        };
        let Some((part, size)) = nodes.get(first) else {
            continue;
        };
        log::debug!(
            "repeated parts: candidate {} of {} copies, {size} nodes",
            part.name(),
            ids.len()
        );
        if best.as_ref().is_some_and(|(best, _, _)| *best >= *size) {
            continue;
        }
        if !worth.of(part, ids.len(), statistics)? {
            continue;
        }
        best = Some((
            *size,
            key,
            Chosen {
                part: Arc::clone(part),
                copies: ids.into_iter().collect(),
            },
        ));
    }
    Ok(best.map(|(_, key, chosen)| (key, chosen)))
}

/// When a part is worth evaluating first.
struct Worth {
    /// The least bytes that the scans of the copies that no longer run must read.
    min_saved_bytes: u64,
    /// The bytes that the scans of the whole plan read.
    plan_scan_bytes: u64,
    /// The most bytes of rows the part may return.
    max_bytes: usize,
}

/// The least share of the scans of its query that the copies of a part that no longer run must
/// read: a part that saves less costs its query more as a query of its own, which runs before the
/// rest rather than beside it, than it saves.
const MIN_SAVED_SHARE: u64 = 10;

impl Worth {
    /// Whether `part`, of which a plan has `copies`, is worth evaluating first: the scans of the
    /// copies it saves read enough, it reads no filter that a node outside it fills, which it
    /// would run without, and it is not estimated to return more than it may.
    fn of(
        &self,
        part: &Arc<dyn ExecutionPlan>,
        copies: usize,
        statistics: &StatisticsContext,
    ) -> Result<bool> {
        let saved = scan_bytes(part)?.saturating_mul(copies.saturating_sub(1) as u64);
        if saved < self.min_saved_bytes
            || saved.saturating_mul(MIN_SAVED_SHARE) < self.plan_scan_bytes
        {
            log::debug!(
                "repeated parts: {} of {copies} copies saves {saved} of {} scanned bytes",
                part.name(),
                self.plan_scan_bytes
            );
            return Ok(false);
        }
        if reads_outside_filters(part)? {
            log::debug!(
                "repeated parts: {} reads a filter filled outside it",
                part.name()
            );
            return Ok(false);
        }
        let estimate = statistics.compute(part.as_ref(), &StatisticsArgs::new())?;
        let bytes = estimate.total_byte_size.get_value().copied();
        if bytes.is_some_and(|bytes| bytes > self.max_bytes) {
            log::debug!(
                "repeated parts: {} is estimated at {bytes:?} bytes",
                part.name()
            );
            return Ok(false);
        }
        Ok(true)
    }
}

/// Whether a scan of `part` reads a dynamic filter that no node of `part` fills.
fn reads_outside_filters(part: &Arc<dyn ExecutionPlan>) -> Result<bool> {
    let mut produced = HashSet::new();
    part.apply(|node| {
        produced.extend(
            node.dynamic_expressions_produced()
                .iter()
                .filter_map(|expr| expr.expression_id()),
        );
        Ok(TreeNodeRecursion::Continue)
    })?;
    let mut outside = false;
    part.apply(|node| {
        if let Some((_, source)) = parquet_scan(node)
            && let Some(predicate) = source.filter()
        {
            outside |= split_conjunction(&predicate).into_iter().any(|expr| {
                expr.is::<DynamicFilterPhysicalExpr>()
                    && !expr
                        .expression_id()
                        .is_some_and(|id| produced.contains(&id))
            });
        }
        Ok(match outside {
            true => TreeNodeRecursion::Stop,
            false => TreeNodeRecursion::Continue,
        })
    })?;
    Ok(outside)
}

/// The bytes that the file scans of `plan` read.
fn scan_bytes(plan: &Arc<dyn ExecutionPlan>) -> Result<u64> {
    let mut bytes = 0u64;
    plan.apply(|node| {
        if let Some(config) = node
            .downcast_ref::<DataSourceExec>()
            .and_then(|source| source.data_source().downcast_ref::<FileScanConfig>())
        {
            bytes = bytes.saturating_add(scan_bytes_of(config));
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(bytes)
}

/// `plan` with each of `copies` replaced by a scan of `source`, laid out in partitions as the copy
/// was, if the plan's requirements still hold.
fn substitute(
    plan: &Arc<dyn ExecutionPlan>,
    copies: &HashSet<usize>,
    source: &MemorySourceConfig,
    config: &datafusion::config::ConfigOptions,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    fn walk(
        node: &Arc<dyn ExecutionPlan>,
        copies: &HashSet<usize>,
        source: &MemorySourceConfig,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        if copies.contains(&node_id(node)) {
            // One scan for each copy, of the same rows: a node is in a plan once.
            let scan: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(source.clone());
            let laid_out: Arc<dyn ExecutionPlan> = match node.output_partitioning() {
                partitioning @ Partitioning::Hash(_, _) => {
                    Arc::new(RepartitionExec::try_new(scan, partitioning.clone())?)
                }
                partitioning if partitioning.partition_count() > 1 => {
                    Arc::new(RepartitionExec::try_new(
                        scan,
                        Partitioning::RoundRobinBatch(partitioning.partition_count()),
                    )?)
                }
                _ => scan,
            };
            return Ok(Some(laid_out));
        }
        let children = node.children();
        let mut changed = false;
        let mut replaced = Vec::with_capacity(children.len());
        for child in children {
            match walk(child, copies, source)? {
                Some(child) => {
                    changed = true;
                    replaced.push(child);
                }
                None => replaced.push(Arc::clone(child)),
            }
        }
        if !changed {
            return Ok(None);
        }
        Ok(Some(Arc::clone(node).replace_children(
            replaced,
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )?))
    }
    let Some(substituted) = walk(plan, copies, source)? else {
        return Ok(None);
    };
    // A copy whose consumer relied on its order, or on what its partitions held beyond their
    // hash, keeps running as planned.
    if check_plan_tree_sanity(&substituted, &config.optimizer).is_err() {
        return Ok(None);
    }
    Ok(Some(substituted))
}
