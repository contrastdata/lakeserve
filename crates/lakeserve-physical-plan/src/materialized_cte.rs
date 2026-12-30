//! The scans of a materialized common table expression, with the body whose rows they return.
//!
//! DataFusion's [`MaterializedCteScanExec`] reads the rows that the body of its CTE buffered,
//! which it holds no plan of: nothing tells two scans of different bodies apart, so it has no
//! fingerprint, and neither does any plan that holds one, whose rows are then never kept nor
//! reused. [`CteScanExec`] is such a scan with the body, whose fingerprint it has: it returns
//! every row of the body, as the body does. It is the scan to every other reader of the plan,
//! which it delegates downcasts to, and runs as the scan does: the body is no input of it, and
//! runs only as the input of its [`MaterializedCteExec`].

use std::any::Any;
use std::collections::HashSet;
use std::fmt::{self, Formatter};
use std::sync::Arc;

use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{Result, Statistics};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::FilterRenewal;
use datafusion::physical_plan::execution_plan::{CardinalityEffect, ReplaceChildrenOptions};
use datafusion::physical_plan::fingerprint::{Fingerprinter, NoFingerprint, NodeFingerprint};
use datafusion::physical_plan::materialized_cte::{MaterializedCteExec, MaterializedCteScanExec};
use datafusion::physical_plan::metrics::MetricsSet;
use datafusion::physical_plan::statistics::{ChildStats, StatisticsArgs};
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use lakeserve_common_datafusion::fingerprint::fingerprint_within;

/// A scan of a materialized CTE, with the body of the CTE: see the module's documentation.
#[derive(Debug)]
pub struct CteScanExec {
    scan: Arc<dyn ExecutionPlan>,
    body: Arc<dyn ExecutionPlan>,
}

impl CteScanExec {
    /// `scan`, a [`MaterializedCteScanExec`], with `body`, the body of its CTE.
    pub fn new(scan: Arc<dyn ExecutionPlan>, body: Arc<dyn ExecutionPlan>) -> Self {
        Self { scan, body }
    }

    /// The scan.
    pub fn scan(&self) -> &Arc<dyn ExecutionPlan> {
        &self.scan
    }

    /// The body of the CTE whose rows the scan returns.
    pub fn body(&self) -> &Arc<dyn ExecutionPlan> {
        &self.body
    }
}

/// The id of the CTE that `node` scans, if it scans one: a [`MaterializedCteScanExec`] or a
/// [`CteScanExec`].
pub fn scanned_cte(node: &dyn ExecutionPlan) -> Option<u64> {
    node.downcast_ref::<MaterializedCteScanExec>()
        .map(MaterializedCteScanExec::id)
}

/// `plan` with each scan of a materialized CTE that a [`MaterializedCteExec`] of `plan` computes
/// a [`CteScanExec`] with the body as the node has it, which tells the scans of different bodies
/// apart: those of its continuation, and those beside it, as in a scalar subquery that reads the
/// CTE too.
pub fn with_cte_bodies(plan: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
    let mut plan = plan;
    let mut given = HashSet::new();
    // From the top: the body of a CTE declared later may scan one declared before it, whose
    // scans are given their body first, and the later CTE's scans then the body with them.
    while let Some((id, body)) = next_cte(&plan, &given)? {
        given.insert(id);
        plan = plan
            .transform_up(|node| {
                if scanned_cte(node.as_ref()) != Some(id) {
                    return Ok(Transformed::no(node));
                }
                let scan = match (node.as_ref() as &dyn Any).downcast_ref::<CteScanExec>() {
                    Some(scan) => Arc::clone(&scan.scan),
                    None => node,
                };
                Ok(Transformed::yes(
                    Arc::new(CteScanExec::new(scan, Arc::clone(&body))) as Arc<dyn ExecutionPlan>,
                ))
            })?
            .data;
    }
    Ok(plan)
}

/// The id and the body of the first [`MaterializedCteExec`] of `plan` from the top that is not
/// `given`.
fn next_cte(
    plan: &Arc<dyn ExecutionPlan>,
    given: &HashSet<u64>,
) -> Result<Option<(u64, Arc<dyn ExecutionPlan>)>> {
    let mut next = None;
    plan.apply(|node| {
        if let Some(cte) = node.downcast_ref::<MaterializedCteExec>()
            && !given.contains(&cte.buffer().id())
        {
            next = Some((cte.buffer().id(), Arc::clone(cte.body())));
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(next)
}

impl DisplayAs for CteScanExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut Formatter) -> fmt::Result {
        self.scan.fmt_as(t, f)
    }
}

impl ExecutionPlan for CteScanExec {
    fn name(&self) -> &'static str {
        "CteScanExec"
    }

    fn downcast_delegate(&self) -> Option<&dyn ExecutionPlan> {
        Some(self.scan.as_ref())
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.scan.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn replace_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
        _options: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    /// The copy has the body as it is in this plan. It never runs there, and only tells what rows
    /// the scan returns, which are those of the copy's own body.
    fn renewed(
        &self,
        children: Vec<Arc<dyn ExecutionPlan>>,
        renewal: &mut FilterRenewal,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        let scan = self.scan.renewed(children, renewal)?;
        let body = Arc::clone(&self.body);
        Ok(scan.map(|scan| Arc::new(Self::new(scan, body)) as Arc<dyn ExecutionPlan>))
    }

    /// The fingerprint of the body: the scan returns every row of it.
    fn fingerprint(&self, state: &mut Fingerprinter) -> Result<NodeFingerprint, NoFingerprint> {
        let body = fingerprint_within(self.body.as_ref());
        if body.partial {
            return Err(NoFingerprint::new(
                "the body of the CTE returns the states of an aggregation",
            ));
        }
        state.write_fingerprint(&body.fingerprint?);
        Ok(match body.any_valid {
            true => NodeFingerprint::AnyValid,
            false => NodeFingerprint::Deterministic,
        })
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        self.scan.execute(partition, context)
    }

    fn metrics(&self) -> Option<MetricsSet> {
        self.scan.metrics()
    }

    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
        self.scan.child_stats_requests(partition)
    }

    fn statistics_from_inputs(
        &self,
        input_stats: &[Arc<Statistics>],
        args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        self.scan.statistics_from_inputs(input_stats, args)
    }

    fn cardinality_effect(&self) -> CardinalityEffect {
        self.scan.cardinality_effect()
    }
}

#[cfg(test)]
mod tests;
