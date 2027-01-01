//! Uncorrelated scalar subqueries evaluated one after another.

use std::sync::Arc;

use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::scalar_subquery::ScalarSubqueryExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, execute_stream,
};
use datafusion_common::{DataFusionError, Result, ScalarValue, internal_err};
use futures::{StreamExt, TryStreamExt};
use lakeserve_common_datafusion::error::condition_error;
use tokio::sync::OnceCell;

type Evaluated = OnceCell<std::result::Result<(), Arc<DataFusionError>>>;

/// Runs the plan below it, a [`ScalarSubqueryExec`], with that node's subqueries evaluated one at
/// a time, each to its end, in place of all of them together.
///
/// Each subquery then has the memory of the query to itself: subqueries that spill, such as
/// grouped aggregates over the same large input, finish where they would exhaust the memory
/// together. Without a [`ScalarSubqueryExec`] below it, such as after a job runner evaluated the
/// subqueries already, the node passes its input's rows through.
#[derive(Debug)]
pub struct SerialScalarSubqueryExec {
    input: Arc<dyn ExecutionPlan>,
    evaluated: Arc<Evaluated>,
    properties: Arc<PlanProperties>,
}

impl SerialScalarSubqueryExec {
    pub fn new(input: Arc<dyn ExecutionPlan>) -> Self {
        let properties = Arc::clone(input.properties());
        Self {
            input,
            evaluated: Arc::default(),
            properties,
        }
    }

    pub fn input(&self) -> &Arc<dyn ExecutionPlan> {
        &self.input
    }
}

impl DisplayAs for SerialScalarSubqueryExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "SerialScalarSubqueryExec")
    }
}

impl ExecutionPlan for SerialScalarSubqueryExec {
    fn name(&self) -> &'static str {
        Self::static_name()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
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
        let [input] = <[_; 1]>::try_from(children).map_err(|children| {
            DataFusionError::Internal(format!(
                "SerialScalarSubqueryExec takes one child, not {}",
                children.len()
            ))
        })?;
        Ok(Arc::new(Self::new(input)))
    }

    fn reset_state(self: Arc<Self>) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(Self::new(Arc::clone(&self.input))))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        if self.input.downcast_ref::<ScalarSubqueryExec>().is_none() {
            return self.input.execute(partition, context);
        }
        let (input, evaluated) = (Arc::clone(&self.input), Arc::clone(&self.evaluated));
        let stream = futures::stream::once(async move {
            let Some(subqueries) = input.downcast_ref::<ScalarSubqueryExec>() else {
                return internal_err!("SerialScalarSubqueryExec lost its subqueries");
            };
            // Every partition waits for the one evaluation.
            evaluated
                .get_or_init(|| async {
                    evaluate_one_at_a_time(subqueries, &context)
                        .await
                        .map_err(Arc::new)
                })
                .await
                .clone()
                .map_err(DataFusionError::Shared)?;
            subqueries.input().execute(partition, context)
        })
        .try_flatten();
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            stream,
        )))
    }
}

async fn evaluate_one_at_a_time(
    exec: &ScalarSubqueryExec,
    context: &Arc<TaskContext>,
) -> Result<()> {
    for subquery in exec.subqueries() {
        // The subquery's stream, and the memory it holds, ends before the next one starts.
        let value = scalar_value(execute_stream(
            Arc::clone(&subquery.plan),
            Arc::clone(context),
        )?)
        .await?;
        exec.results().set(subquery.index, value)?;
    }
    Ok(())
}

/// The value of a scalar subquery: NULL for no row, an error for more than one.
async fn scalar_value(mut stream: SendableRecordBatchStream) -> Result<ScalarValue> {
    let schema = stream.schema();
    if schema.fields().len() != 1 {
        return internal_err!(
            "a scalar subquery returns one column, not {}",
            schema.fields().len()
        );
    }
    let mut value = None;
    while let Some(batch) = stream.next().await.transpose()? {
        if batch.num_rows() == 0 {
            continue;
        }
        if value.is_some() || batch.num_rows() > 1 {
            return Err(condition_error("SCALAR_SUBQUERY_TOO_MANY_ROWS", &[]));
        }
        value = Some(ScalarValue::try_from_array(batch.column(0), 0)?);
    }
    match value {
        Some(value) => Ok(value),
        None => ScalarValue::try_from(schema.field(0).data_type()),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use datafusion::arrow::array::{Int64Array, RecordBatch};
    use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use datafusion::execution::TaskContext;
    use datafusion::logical_expr::physical_planning_context::{
        ScalarSubqueryResults, SubqueryIndex,
    };
    use datafusion::physical_plan::placeholder_row::PlaceholderRowExec;
    use datafusion::physical_plan::scalar_subquery::{ScalarSubqueryExec, ScalarSubqueryLink};
    use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
    use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
    use datafusion::physical_plan::{ExecutionPlan, SendableRecordBatchStream, collect};
    use datafusion_common::{Result, ScalarValue};

    use super::SerialScalarSubqueryExec;

    /// A subquery of one value that counts the subqueries running beside it.
    #[derive(Debug)]
    struct Probe {
        schema: SchemaRef,
        value: i64,
        running: Arc<AtomicUsize>,
        most: Arc<AtomicUsize>,
    }

    impl PartitionStream for Probe {
        fn schema(&self) -> &SchemaRef {
            &self.schema
        }

        fn execute(&self, _: Arc<TaskContext>) -> SendableRecordBatchStream {
            let (schema, value) = (Arc::clone(&self.schema), self.value);
            let (running, most) = (Arc::clone(&self.running), Arc::clone(&self.most));
            let row = futures::stream::once(async move {
                let now = running.fetch_add(1, Ordering::SeqCst) + 1;
                most.fetch_max(now, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(20)).await;
                running.fetch_sub(1, Ordering::SeqCst);
                Ok(RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![Arc::new(Int64Array::from(vec![value]))],
                )?)
            });
            Box::pin(RecordBatchStreamAdapter::new(Arc::clone(&self.schema), row))
        }
    }

    /// Three probing subqueries of the values 10, 11 and 12, the most that ran together, and
    /// where their values are kept.
    fn subqueries() -> Result<(ScalarSubqueryExec, Arc<AtomicUsize>, ScalarSubqueryResults)> {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
        let (running, most) = (Arc::default(), Arc::new(AtomicUsize::new(0)));
        let results = ScalarSubqueryResults::new(3);
        let links = (0..3)
            .map(|index| {
                let probe = Probe {
                    schema: Arc::clone(&schema),
                    value: 10 + index as i64,
                    running: Arc::clone(&running),
                    most: Arc::clone(&most),
                };
                let plan = StreamingTableExec::try_new(
                    Arc::clone(&schema),
                    vec![Arc::new(probe)],
                    None,
                    [],
                    false,
                    None,
                )?;
                Ok(ScalarSubqueryLink {
                    plan: Arc::new(plan),
                    index: SubqueryIndex::new(index),
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let input = Arc::new(PlaceholderRowExec::new(Arc::new(Schema::empty())));
        Ok((
            ScalarSubqueryExec::new(input, links, results.clone()),
            most,
            results,
        ))
    }

    fn values(results: &ScalarSubqueryResults) -> Vec<Option<ScalarValue>> {
        (0..3)
            .map(|index| results.get(SubqueryIndex::new(index)))
            .collect()
    }

    #[tokio::test]
    async fn subqueries_run_one_at_a_time() -> Result<()> {
        let expected = (10..13).map(|value| Some(ScalarValue::Int64(Some(value))));
        let (together, most, results) = subqueries()?;
        collect(Arc::new(together), Arc::default()).await?;
        assert_eq!(values(&results), expected.clone().collect::<Vec<_>>());
        assert_eq!(most.load(Ordering::SeqCst), 3);

        let (serial, most, results) = subqueries()?;
        let serial = Arc::new(SerialScalarSubqueryExec::new(Arc::new(serial)));
        let rows = collect(
            Arc::clone(&serial) as Arc<dyn ExecutionPlan>,
            Arc::default(),
        )
        .await?;
        assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
        assert_eq!(values(&results), expected.collect::<Vec<_>>());
        assert_eq!(most.load(Ordering::SeqCst), 1);
        Ok(())
    }

    #[tokio::test]
    async fn without_subqueries_the_input_passes_through() -> Result<()> {
        let input = Arc::new(PlaceholderRowExec::new(Arc::new(Schema::empty())));
        let rows = collect(
            Arc::new(SerialScalarSubqueryExec::new(input)),
            Arc::default(),
        )
        .await?;
        assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
        Ok(())
    }
}
