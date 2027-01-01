use std::sync::Arc;

use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PlanProperties,
};
use datafusion_common::{DataFusionError, Result, exec_err, internal_err};
use futures::{StreamExt, TryStreamExt};

/// A physical plan node that enforces a barrier between preconditions and the actual plan, and
/// between the actual plan and its completions.
///
/// The children of this node are the preconditions (possibly none), the completions (usually
/// none) and the actual plan, which is the last child.
///
/// When `execute(partition, context)` is called, it exhausts partition `p` of each precondition
/// child sequentially before executing and returning partition `p` of the actual plan. This
/// guarantees that the side effects of the preconditions (e.g. catalog commands) are complete
/// before the actual plan starts producing output.
///
/// The completions run once the actual plan has ended without an error, and its rows are returned
/// only after them, so that a statement with completions reports success only when all of it is
/// done. Such a plan must have a single partition, which the optimizer rule ensures; its rows are
/// held in memory until then, so that it should return few, as a write does.
///
/// **Partition matching**: The `EnforceBarrierPartitioning` physical optimizer rule (which
/// runs at the end of the optimizer pipeline) ensures that all preconditions are wrapped with
/// `RepartitionExec` (round-robin) or `CoalescePartitionsExec` to match the partition count
/// of the actual plan. By wrapping the preconditions this way, the actual plan will not start
/// until all partitions of the preconditions are completed, even if we only call `execute()` for
/// one partition of the precondition.
///
/// **Distributed execution note**: In distributed processing, `BarrierExec` does not prevent
/// tasks in dependent stages from being _scheduled_. The barrier is only meaningful within a
/// single stage: the write node and `BarrierExec` belong to the same stage, so the actual write
/// only starts after preconditions for the corresponding partition have been exhausted.
#[derive(Debug, Clone)]
pub struct BarrierExec {
    preconditions: Vec<Arc<dyn ExecutionPlan>>,
    completions: Vec<Arc<dyn ExecutionPlan>>,
    plan: Arc<dyn ExecutionPlan>,
    properties: Arc<PlanProperties>,
}

impl BarrierExec {
    pub fn new(preconditions: Vec<Arc<dyn ExecutionPlan>>, plan: Arc<dyn ExecutionPlan>) -> Self {
        let properties = Arc::new(plan.properties().as_ref().clone());
        Self {
            preconditions,
            completions: vec![],
            plan,
            properties,
        }
    }

    pub fn with_completions(mut self, completions: Vec<Arc<dyn ExecutionPlan>>) -> Self {
        self.completions = completions;
        self
    }

    /// The barrier around another `plan`.
    pub fn with_plan(&self, plan: Arc<dyn ExecutionPlan>) -> Self {
        Self::new(self.preconditions.clone(), plan).with_completions(self.completions.clone())
    }

    /// What is left to run of the barrier when its preconditions have run: the plan alone, or the
    /// plan and its completions.
    pub fn after_preconditions(&self) -> Arc<dyn ExecutionPlan> {
        if self.completions.is_empty() {
            return Arc::clone(&self.plan);
        }
        Arc::new(Self {
            preconditions: vec![],
            ..self.clone()
        })
    }

    pub fn preconditions(&self) -> &[Arc<dyn ExecutionPlan>] {
        &self.preconditions
    }

    pub fn completions(&self) -> &[Arc<dyn ExecutionPlan>] {
        &self.completions
    }

    pub fn plan(&self) -> &Arc<dyn ExecutionPlan> {
        &self.plan
    }
}

impl DisplayAs for BarrierExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "BarrierExec")
    }
}

impl ExecutionPlan for BarrierExec {
    fn name(&self) -> &'static str {
        Self::static_name()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        // Never repartition children based on input partitioning heuristics;
        // partition alignment is handled explicitly by `EnforceBarrierPartitioning`.
        vec![false; self.children().len()]
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        self.preconditions
            .iter()
            .chain(&self.completions)
            .chain(std::iter::once(&self.plan))
            .collect()
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    #[expect(deprecated)]
    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        _options: datafusion::physical_plan::ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.with_new_children(children)
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if children.len() != self.children().len() {
            return internal_err!(
                "{} requires {} children",
                self.name(),
                self.children().len()
            );
        }
        let mut completions = children.split_off(self.preconditions.len());
        let Some(plan) = completions.pop() else {
            return internal_err!("{} requires the actual plan", self.name());
        };
        Ok(Arc::new(
            Self::new(children, plan).with_completions(completions),
        ))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let num_partitions = self.properties.output_partitioning().partition_count();
        if partition >= num_partitions {
            return exec_err!(
                "{}: partition index {} out of range ({})",
                self.name(),
                partition,
                num_partitions
            );
        }
        if !self.completions.is_empty() && num_partitions != 1 {
            return internal_err!(
                "{}: a plan with completions has {num_partitions} partitions",
                self.name()
            );
        }
        // Collect precondition streams to exhaust before running the actual plan.
        let streams: Vec<SendableRecordBatchStream> = self
            .preconditions
            .iter()
            .map(|precondition| precondition.execute(partition, context.clone()))
            .collect::<Result<_>>()?;
        let plan = self.plan.clone();
        let completions = self.completions.clone();
        let schema = self.schema();
        // Exhaust each precondition stream sequentially, then run the actual plan.
        // We use a once-stream that resolves to the actual plan stream, then flatten.
        let outer = futures::stream::once(async move {
            for mut stream in streams {
                exhaust(&mut stream).await?;
            }
            let rows = plan.execute(partition, Arc::clone(&context))?;
            if completions.is_empty() {
                return Ok::<_, DataFusionError>(rows);
            }
            let schema = rows.schema();
            let rows = rows.try_collect::<Vec<_>>().await?;
            for completion in completions {
                for partition in 0..completion.output_partitioning().partition_count() {
                    exhaust(&mut completion.execute(partition, Arc::clone(&context))?).await?;
                }
            }
            let rows = futures::stream::iter(rows.into_iter().map(Ok));
            Ok(Box::pin(RecordBatchStreamAdapter::new(schema, rows)) as SendableRecordBatchStream)
        })
        .try_flatten();
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, outer)))
    }
}

/// Runs a plan for its side effects.
async fn exhaust(stream: &mut SendableRecordBatchStream) -> Result<()> {
    while let Some(batch) = stream.next().await {
        batch?;
    }
    Ok(())
}
