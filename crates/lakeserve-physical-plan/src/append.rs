use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, Distribution, ExecutionPlan, Partitioning, PlanProperties,
};
use datafusion_common::{Result, internal_err};
use futures::{StreamExt, TryStreamExt};
use lakeserve_common_datafusion::command::CommandOutput;
use lakeserve_common_datafusion::utils::items::ItemTaker;
use lakeserve_source::append::{AppendTable, ProducerBatch};

/// Appends its input to a source's table in one commit. An input with no rows commits nothing,
/// unless the table asks for it.
#[derive(Debug, Clone)]
pub struct AppendExec {
    input: Arc<dyn ExecutionPlan>,
    table: Arc<dyn AppendTable>,
    output: CommandOutput,
    producers: Vec<ProducerBatch>,
    properties: Arc<PlanProperties>,
}

impl AppendExec {
    pub fn new(
        input: Arc<dyn ExecutionPlan>,
        table: Arc<dyn AppendTable>,
        output: CommandOutput,
        producers: Vec<ProducerBatch>,
    ) -> Self {
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(output.schema()),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Final,
            Boundedness::Bounded,
        ));
        Self {
            input,
            table,
            output,
            producers,
            properties,
        }
    }
}

impl DisplayAs for AppendExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "AppendExec")
    }
}

impl ExecutionPlan for AppendExec {
    fn name(&self) -> &'static str {
        Self::static_name()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn required_input_distribution(&self) -> Vec<Distribution> {
        vec![Distribution::SinglePartition]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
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
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(Self {
            input: children.one()?,
            ..self.as_ref().clone()
        }))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        if partition != 0 {
            return internal_err!("AppendExec has one partition, not {partition}");
        }
        let input = self.input.execute(0, Arc::clone(&context))?;
        let Self {
            table,
            output,
            producers,
            ..
        } = self.clone();
        let answer = async move {
            let schema = input.schema();
            let input = input.try_filter(|batch| futures::future::ready(batch.num_rows() > 0));
            let mut input = Box::pin(input.fuse());
            let first = input.try_next().await?;
            if first.is_none() && !table.commits_empty() {
                return match output {
                    CommandOutput::Appended => internal_err!("a commit of buffered rows has none"),
                    output => output.empty_batch(),
                };
            }
            let count = Arc::new(AtomicU64::new(0));
            let counter = Arc::clone(&count);
            let rows = futures::stream::iter(first.map(Ok))
                .chain(input)
                .inspect_ok(move |batch| {
                    counter.fetch_add(batch.num_rows() as u64, Ordering::Relaxed);
                });
            let rows = Box::pin(RecordBatchStreamAdapter::new(schema, rows));
            let snapshot_id = table.append(rows, producers, context).await?;
            let count = i64::try_from(count.load(Ordering::Relaxed)).unwrap_or(i64::MAX);
            match output {
                CommandOutput::Empty => output.batch(&[]),
                CommandOutput::Appended => output.batch(&[count, snapshot_id]),
                _ => output.batch(&[count]),
            }
        };
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            futures::stream::once(answer),
        )))
    }
}
