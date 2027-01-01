use std::fmt;
use std::sync::{Arc, Mutex, PoisonError};

use datafusion::arrow::array::RecordBatchOptions;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::execution_plan::CardinalityEffect;
use datafusion::physical_plan::statistics::{ChildStats, StatisticsArgs};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PlanProperties,
};
use datafusion_common::tree_node::TreeNodeRecursion;
use datafusion_common::{Result, Statistics, internal_err};
use futures::{StreamExt, TryStreamExt};
use lakeserve_common_datafusion::observation::{Observation, Observing};
use tokio::sync::mpsc;

/// Returns the rows of its input, and gives the columns that the metrics of an [`Observation`]
/// use to the plan that computes them, which runs next to it.
///
/// Metrics that fail fail the query, before the last of its rows.
#[derive(Debug)]
pub struct ObserveExec {
    input: Arc<dyn ExecutionPlan>,
    observed: Vec<Arc<dyn PhysicalExpr>>,
    metrics: Arc<dyn ExecutionPlan>,
    observation: Arc<Observation>,
    started: Arc<Mutex<Option<Started>>>,
}

/// The metrics' computation, with the number of partitions that have rows for it yet.
#[derive(Debug)]
struct Started {
    observing: Observing,
    open: usize,
}

impl ObserveExec {
    pub fn new(
        input: Arc<dyn ExecutionPlan>,
        observed: Vec<Arc<dyn PhysicalExpr>>,
        metrics: Arc<dyn ExecutionPlan>,
        observation: Arc<Observation>,
    ) -> Self {
        Self {
            input,
            observed,
            metrics,
            observation,
            started: Arc::default(),
        }
    }

    /// The metrics' computation, which the first partition starts.
    fn observing(&self, context: &Arc<TaskContext>) -> Observing {
        let mut started = self.started.lock().unwrap_or_else(PoisonError::into_inner);
        let started = started.get_or_insert_with(|| Started {
            observing: (self.observation).start(Arc::clone(&self.metrics), Arc::clone(context)),
            open: self.input.output_partitioning().partition_count(),
        });
        started.observing.clone()
    }
}

/// The columns `observed` of `batch`, as `schema` has them.
fn observed_columns(
    batch: &RecordBatch,
    observed: &[Arc<dyn PhysicalExpr>],
    schema: &SchemaRef,
) -> Result<RecordBatch> {
    let rows = batch.num_rows();
    let columns = observed
        .iter()
        .map(|column| column.evaluate(batch)?.into_array(rows))
        .collect::<Result<Vec<_>>>()?;
    let options = RecordBatchOptions::new().with_row_count(Some(rows));
    let batch = RecordBatch::try_new_with_options(Arc::clone(schema), columns, &options)?;
    Ok(batch)
}

impl DisplayAs for ObserveExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "ObserveExec: {}", self.observation.name())
    }
}

impl ExecutionPlan for ObserveExec {
    fn name(&self) -> &'static str {
        "ObserveExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.input.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input, &self.metrics]
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        let mut next = TreeNodeRecursion::Continue;
        for column in &self.observed {
            next = next.visit_sibling(|| f(column))?;
        }
        Ok(next)
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true, false]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false, false]
    }

    fn cardinality_effect(&self) -> CardinalityEffect {
        CardinalityEffect::Equal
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
        let Ok([input, metrics]) = <[Arc<dyn ExecutionPlan>; 2]>::try_from(children) else {
            return internal_err!("ObserveExec requires exactly two children");
        };
        Ok(Arc::new(Self::new(
            input,
            self.observed.clone(),
            metrics,
            Arc::clone(&self.observation),
        )))
    }

    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
        vec![ChildStats::At(partition), ChildStats::At(None)]
    }

    /// Estimates, even if the input's are exact: a query answered from them would not read the
    /// rows, and the metrics would be missing.
    fn statistics_from_inputs(
        &self,
        input_stats: &[Arc<Statistics>],
        _args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        Ok(Arc::new(input_stats[0].as_ref().clone().to_inexact()))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let observing = self.observing(&context);
        let input = self.input.execute(partition, context)?;
        let given = observing.feed().and_then(|feed| {
            Some(Given {
                sender: feed.sender()?,
                schema: Arc::clone(feed.schema()),
                observed: self.observed.clone(),
            })
        });
        let rows = input.and_then(move |batch| {
            let given = given.as_ref().map(|given| given.give(&batch));
            async move {
                if let Some(given) = given {
                    given?.await;
                }
                Ok(batch)
            }
        });
        // The last partition to end has the metrics' error, if there is one.
        let started = Arc::clone(&self.started);
        let end = futures::stream::once(async move {
            let last = {
                let mut started = started.lock().unwrap_or_else(PoisonError::into_inner);
                started.as_mut().is_some_and(|started| {
                    started.open = started.open.saturating_sub(1);
                    started.open == 0
                })
            };
            match last {
                true => observing.finish().await.transpose().map(|_| None),
                false => Ok(None),
            }
        });
        let rows = rows
            .map_ok(Some)
            .chain(end)
            .try_filter_map(|batch| std::future::ready(Ok(batch)));
        Ok(Box::pin(RecordBatchStreamAdapter::new(self.schema(), rows)))
    }
}

/// How a partition gives its rows to the metrics.
struct Given {
    sender: mpsc::Sender<RecordBatch>,
    schema: SchemaRef,
    observed: Vec<Arc<dyn PhysicalExpr>>,
}

impl Given {
    /// Gives the metrics their columns of `batch`, once they have read what came before. They
    /// read no more once they failed, which the end of the rows reports.
    fn give(&self, batch: &RecordBatch) -> Result<impl Future<Output = ()> + use<>> {
        let batch = observed_columns(batch, &self.observed, &self.schema)?;
        let sender = self.sender.clone();
        Ok(async move {
            let _ = sender.send(batch).await;
        })
    }
}
