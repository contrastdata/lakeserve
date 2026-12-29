//! Materialized common table expressions on a cluster: each computed first, as a query of its
//! own, and its rows put in place of its scans.
//!
//! A [`MaterializedCteExec`] computes the body of a CTE once in the process that runs it, and its
//! scans return the rows that it keeps there: no stage can hold a scan without the node, which
//! keeps a plan that holds one in one process. On a cluster the body is evaluated first, as
//! [repeated parts](super::repeated_parts) are, split between the workers as any query is, and
//! the scans read its rows, sent to each worker once; the node is then its continuation, which
//! the rest of the query runs as any plan does. A query that the coordinator would run whole
//! computes its CTEs itself. A body whose rows pass `repeated_parts_max_bytes`, or the query's
//! memory, as they come, or that reads the value of a scalar subquery not evaluated yet, is left
//! in place, and its CTE runs in one process.

use std::collections::HashSet;
use std::sync::Arc;

use datafusion::arrow::array::RecordBatch;
use datafusion::common::Result;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::execution::memory_pool::MemoryConsumer;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::materialized_cte::MaterializedCteExec;
use datafusion::prelude::SessionContext;
use futures::future::BoxFuture;
use lakeserve_common_datafusion::session::topology::PlacementClass;
use lakeserve_common_datafusion::utils::plan::node_id;
use lakeserve_execution::options::LakeserveOptions;
use lakeserve_physical_plan::materialized_cte::scanned_cte;

use super::DistributedJobRunner;
use super::recursion::reads_iteration;
use super::repeated_parts::{Evaluated, PartsMemory, substitute};
use crate::planner::{classify, mark_evaluated_build, runs_in_process, uses_scalar_subquery};
use crate::shared_build::share_build;

impl DistributedJobRunner {
    /// `plan` with each materialized CTE that it computes evaluated first, and its scans reading
    /// its rows, on a cluster: see the module's documentation.
    pub(super) fn evaluate_materialized_ctes<'a>(
        &'a self,
        ctx: &'a SessionContext,
        plan: Arc<dyn ExecutionPlan>,
    ) -> BoxFuture<'a, Result<Evaluated>> {
        Box::pin(async move {
            let Some(cluster) = &self.cluster else {
                return Ok(Evaluated { plan, memory: None });
            };
            if !holds_cte(&plan)? {
                return Ok(Evaluated { plan, memory: None });
            }
            let config = ctx.state_ref().read().config().options().clone();
            let options = LakeserveOptions::of(&config)?;
            // A plan that this process runs whole computes its CTEs itself.
            if classify(cluster, &plan, &options.distributed)?.class == PlacementClass::Local {
                return Ok(Evaluated { plan, memory: None });
            }
            let max_bytes =
                usize::try_from(options.distributed.repeated_parts_max_bytes).unwrap_or(usize::MAX);
            let inline_bytes = options.distributed.replicated_rows_inline_max_size;
            let pool = Arc::clone(&ctx.runtime_env().memory_pool);
            let mut memory = PartsMemory::default();
            let mut tried = HashSet::new();
            let mut plan = plan;
            while let Some(cte) = next_cte(&plan, &tried)? {
                tried.insert(cte.id);
                // Its rows are others in each iteration of the recursive query around it.
                if reads_iteration(&cte.body)? {
                    continue;
                }
                if uses_scalar_subquery(&cte.body)? {
                    log::debug!(
                        "materialized CTEs: a body reads a scalar subquery, evaluated after"
                    );
                    continue;
                }
                // The CTEs that the body declares itself, first, and once: whether or not the
                // body's rows then stand in for its scans, they are not tried again.
                tried.extend(ctes_within(&cte.body)?);
                let body = self.evaluate_materialized_ctes(ctx, cte.body).await?;
                if runs_in_process(&body.plan, cluster.codecs())? {
                    continue;
                }
                let mut reservation = MemoryConsumer::new("MaterializedCte").register(&pool);
                let Some(batches) = self
                    .evaluate_part(ctx, &body.plan, max_bytes, &mut reservation)
                    .await
                else {
                    log::debug!("materialized CTEs: a body runs in one process with its query");
                    continue;
                };
                let bytes = batches
                    .iter()
                    .map(RecordBatch::get_array_memory_size)
                    .sum::<usize>();
                let rows = batches.iter().map(RecordBatch::num_rows).sum::<usize>();
                let source = MemorySourceConfig::try_new(&[batches], body.plan.schema(), None)?;
                mark_evaluated_build(&source);
                let shared = match bytes > inline_bytes {
                    true => Some(share_build(&source)?),
                    false => None,
                };
                let collectable = rows
                    <= config.optimizer.hash_join_single_partition_threshold_rows
                    && bytes <= config.optimizer.hash_join_single_partition_threshold;
                let continued = continued(&plan, cte.node)?;
                let scans = scans_of(&continued, cte.id)?;
                let Some(substituted) =
                    substitute(&continued, &scans, &source, &config, collectable)?
                else {
                    log::debug!(
                        "materialized CTEs: a body's rows could not stand in for its scans"
                    );
                    continue;
                };
                log::debug!(
                    "materialized CTEs: evaluated a body first for {} scans, {bytes} bytes",
                    scans.len()
                );
                plan = substituted;
                if let Some(held) = body.memory {
                    memory.reservations.extend(held.reservations);
                    memory.shared.extend(held.shared);
                }
                memory.reservations.push(reservation);
                memory.shared.extend(shared);
            }
            let evaluated = !memory.reservations.is_empty();
            Ok(Evaluated {
                plan,
                memory: evaluated.then_some(memory),
            })
        })
    }
}

/// A [`MaterializedCteExec`] of a plan.
struct Cte {
    /// The node, by [`node_id`].
    node: usize,
    /// The id that its scans read it by.
    id: u64,
    body: Arc<dyn ExecutionPlan>,
}

fn holds_cte(plan: &Arc<dyn ExecutionPlan>) -> Result<bool> {
    plan.exists(|node| Ok(node.is::<MaterializedCteExec>()))
}

/// The first CTE of `plan` from the top, not `tried`: one declared before those in its scope,
/// whose bodies may scan it.
fn next_cte(plan: &Arc<dyn ExecutionPlan>, tried: &HashSet<u64>) -> Result<Option<Cte>> {
    let mut found = None;
    plan.apply(|node| {
        if let Some(cte) = node.downcast_ref::<MaterializedCteExec>()
            && !tried.contains(&cte.buffer().id())
        {
            found = Some(Cte {
                node: node_id(node),
                id: cte.buffer().id(),
                body: Arc::clone(cte.body()),
            });
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(found)
}

/// The ids of the CTEs that `plan` declares.
fn ctes_within(plan: &Arc<dyn ExecutionPlan>) -> Result<Vec<u64>> {
    let mut ids = vec![];
    plan.apply(|node| {
        if let Some(cte) = node.downcast_ref::<MaterializedCteExec>() {
            ids.push(cte.buffer().id());
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(ids)
}

/// `plan` with the CTE `node` in place of its continuation, which returns the rows it does.
fn continued(plan: &Arc<dyn ExecutionPlan>, node: usize) -> Result<Arc<dyn ExecutionPlan>> {
    Arc::clone(plan)
        .transform_down(|plan| {
            if node_id(&plan) != node {
                return Ok(Transformed::no(plan));
            }
            match plan.children()[..] {
                [_, continuation] => Ok(Transformed::new(
                    Arc::clone(continuation),
                    true,
                    TreeNodeRecursion::Jump,
                )),
                _ => Ok(Transformed::no(plan)),
            }
        })
        .map(|transformed| transformed.data)
}

/// The scans of the CTE `id` in `plan`, by [`node_id`].
fn scans_of(plan: &Arc<dyn ExecutionPlan>, id: u64) -> Result<HashSet<usize>> {
    let mut scans = HashSet::new();
    plan.apply(|node| {
        if scanned_cte(node.as_ref()) == Some(id) {
            scans.insert(node_id(node));
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(scans)
}
