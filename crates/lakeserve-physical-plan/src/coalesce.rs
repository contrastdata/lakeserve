use std::collections::VecDeque;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::{Partitioning, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{
    CardinalityEffect, EvaluationType, SchedulingType,
};
use datafusion::physical_plan::statistics::{ChildStats, StatisticsArgs};
use datafusion::physical_plan::stream::RecordBatchReceiverStream;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PlanProperties,
    RecordBatchStream,
};
use datafusion_common::{Result, Statistics, internal_err, plan_err};
use futures::{Stream, StreamExt};

/// A physical plan node for Spark-style coalesce without a shuffle.
///
/// Output partition `i` returns a contiguous range of input partitions one after another. Every
/// input of the range runs from the start, each on a task of its own that keeps a few batches
/// ready: an input may wait for its siblings before it produces anything, as the partitions of a
/// partitioned hash join wait for every build side to complete their dynamic filter.
#[derive(Debug)]
pub struct CoalesceExec {
    input: Arc<dyn ExecutionPlan>,
    output_partitions: usize,
    properties: Arc<PlanProperties>,
}

impl CoalesceExec {
    pub fn new(input: Arc<dyn ExecutionPlan>, output_partitions: usize) -> Self {
        let mut eq_properties = input.equivalence_properties().clone();
        if input.output_partitioning().partition_count() > 1 {
            eq_properties.clear_orderings();
            eq_properties.clear_per_partition_constants();
        }
        let properties = Arc::new(
            PlanProperties::new(
                eq_properties,
                Partitioning::UnknownPartitioning(output_partitions),
                input.pipeline_behavior(),
                input.boundedness(),
            )
            .with_scheduling_type(SchedulingType::Cooperative)
            .with_evaluation_type(EvaluationType::Eager),
        );
        Self {
            input,
            output_partitions,
            properties,
        }
    }

    pub fn input(&self) -> &Arc<dyn ExecutionPlan> {
        &self.input
    }

    pub fn output_partitions(&self) -> usize {
        self.output_partitions
    }
}

impl DisplayAs for CoalesceExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "CoalesceExec: partitions={}", self.output_partitions)
    }
}

impl ExecutionPlan for CoalesceExec {
    fn name(&self) -> &str {
        Self::static_name()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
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
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let (Some(child), true) = (children.pop(), children.is_empty()) else {
            return plan_err!("{} expects exactly one child", self.name());
        };
        Ok(Arc::new(Self::new(child, self.output_partitions)))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        if partition >= self.output_partitions {
            return internal_err!(
                "{} partition index {partition} out of range for {} output partitions",
                self.name(),
                self.output_partitions
            );
        }

        let input_partition_count = self.input.output_partitioning().partition_count();
        if self.output_partitions > input_partition_count {
            return internal_err!(
                "{} cannot increase partition count from {} to {}",
                self.name(),
                input_partition_count,
                self.output_partitions
            );
        }

        let (start, end) =
            coalesced_input_range(partition, input_partition_count, self.output_partitions);
        let streams = if end - start == 1 {
            VecDeque::from([self.input.execute(start, context)?])
        } else {
            (start..end)
                .map(|index| spawn_input(&self.input, index, &context))
                .collect()
        };

        Ok(Box::pin(CoalesceStream {
            schema: self.schema(),
            inputs: streams,
        }))
    }

    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
        vec![if partition.is_none() {
            ChildStats::At(None)
        } else {
            ChildStats::Skip
        }]
    }

    fn statistics_from_inputs(
        &self,
        input_stats: &[Arc<Statistics>],
        args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        if args.partition().is_none() {
            Ok(Arc::clone(&input_stats[0]))
        } else {
            Ok(Arc::new(Statistics::new_unknown(&self.schema())))
        }
    }

    fn cardinality_effect(&self) -> CardinalityEffect {
        CardinalityEffect::Equal
    }
}

// Keep coalescing deterministic by assigning each output partition a contiguous range.
// Unlike Spark Core's locality-aware CoalescedRDD packing, this path does not use
// preferred-location metadata because DataFusion does not expose it.
fn coalesced_input_range(
    partition: usize,
    input_partitions: usize,
    output_partitions: usize,
) -> (usize, usize) {
    let start = partition * input_partitions / output_partitions;
    let end = (partition + 1) * input_partitions / output_partitions;
    (start, end)
}

/// The batches an input running ahead of the one being returned keeps ready: enough to resume
/// without waiting once its turn comes, while the input waits for its turn.
const INPUT_BUFFER_BATCHES: usize = 2;

/// Partition `partition` of `input`, run on a task of its own.
fn spawn_input(
    input: &Arc<dyn ExecutionPlan>,
    partition: usize,
    context: &Arc<TaskContext>,
) -> SendableRecordBatchStream {
    let mut builder = RecordBatchReceiverStream::builder(input.schema(), INPUT_BUFFER_BATCHES);
    let output = builder.tx();
    let (input, context) = (Arc::clone(input), Arc::clone(context));
    builder.spawn(async move {
        let mut stream = input.execute(partition, context)?;
        drop(input);
        while let Some(item) = stream.next().await {
            let is_err = item.is_err();
            // The receiver is gone once the query is cancelled or done.
            if output.send(item).await.is_err() || is_err {
                break;
            }
        }
        Ok(())
    });
    builder.build()
}

struct CoalesceStream {
    schema: SchemaRef,
    inputs: VecDeque<SendableRecordBatchStream>,
}

impl RecordBatchStream for CoalesceStream {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}

impl Stream for CoalesceStream {
    type Item = Result<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        loop {
            let poll = {
                let Some(input) = self.inputs.front_mut() else {
                    return Poll::Ready(None);
                };
                input.as_mut().poll_next(cx)
            };

            match poll {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(None) => {
                    self.inputs.pop_front();
                }
                Poll::Ready(Some(item)) => return Poll::Ready(Some(item)),
            }
        }
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use datafusion::arrow::array::{Int32Array, Int64Array};
    use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::catalog::MemTable;
    use datafusion::datasource::TableProvider;
    use datafusion::execution::TaskContext;
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion::physical_plan::{ExecutionPlan, collect_partitioned, displayable};
    use datafusion::prelude::{ParquetReadOptions, SessionConfig, SessionContext};
    use datafusion_common::{JoinType, Result, exec_datafusion_err};
    use futures::StreamExt;
    use object_store::ObjectStoreExt;
    use object_store::memory::InMemory;
    use object_store::path::Path;
    use parquet::arrow::ArrowWriter;

    use super::{CoalesceExec, coalesced_input_range};

    fn test_plan(partitions: Vec<Vec<RecordBatch>>) -> Arc<dyn ExecutionPlan> {
        let schema = if let Some(batch) = partitions.iter().flatten().next() {
            batch.schema()
        } else {
            test_schema()
        };
        let table = MemTable::try_new(schema, partitions).unwrap();
        let ctx = SessionContext::new();
        futures::executor::block_on(table.scan(&ctx.state(), None, &[], None)).unwrap()
    }

    fn test_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Int32,
            false,
        )]))
    }

    fn test_batch(values: &[i32]) -> RecordBatch {
        RecordBatch::try_new(
            test_schema(),
            vec![Arc::new(Int32Array::from(values.to_vec()))],
        )
        .unwrap()
    }

    async fn collect_values(exec: &CoalesceExec, partition: usize) -> Result<Vec<i32>> {
        let stream = exec.execute(partition, Arc::new(TaskContext::default()))?;
        let batches = stream.collect::<Vec<_>>().await;
        let mut values = vec![];
        for batch in batches {
            let batch = batch?;
            let array = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            values.extend(array.values().iter().copied());
        }
        Ok(values)
    }

    #[tokio::test]
    async fn test_coalesce_exec_reads_contiguous_input_ranges() -> Result<()> {
        let input = test_plan(vec![
            vec![test_batch(&[0, 1])],
            vec![test_batch(&[2, 3])],
            vec![test_batch(&[4, 5])],
            vec![test_batch(&[6, 7])],
        ]);
        let exec = CoalesceExec::new(input, 2);

        assert_eq!(collect_values(&exec, 0).await?, vec![0, 1, 2, 3]);
        assert_eq!(collect_values(&exec, 1).await?, vec![4, 5, 6, 7]);

        Ok(())
    }

    #[test]
    fn test_coalesced_input_range_even_groups() {
        assert_eq!(coalesced_input_range(0, 4, 2), (0, 2));
        assert_eq!(coalesced_input_range(1, 4, 2), (2, 4));
    }

    #[test]
    fn test_coalesced_input_range_uneven_groups() {
        assert_eq!(coalesced_input_range(0, 5, 3), (0, 1));
        assert_eq!(coalesced_input_range(1, 5, 3), (1, 3));
        assert_eq!(coalesced_input_range(2, 5, 3), (3, 5));
    }

    #[tokio::test]
    async fn test_coalesce_exec_merges_even_partition_groups() -> Result<()> {
        let input = test_plan(vec![
            vec![test_batch(&[0, 1])],
            vec![test_batch(&[2])],
            vec![test_batch(&[3, 4])],
            vec![test_batch(&[5])],
        ]);
        let exec = CoalesceExec::new(input, 2);

        assert_eq!(collect_values(&exec, 0).await?, vec![0, 1, 2]);
        assert_eq!(collect_values(&exec, 1).await?, vec![3, 4, 5]);

        Ok(())
    }

    #[tokio::test]
    async fn test_coalesce_exec_merges_uneven_partition_groups() -> Result<()> {
        let input = test_plan(vec![
            vec![test_batch(&[0])],
            vec![test_batch(&[1])],
            vec![test_batch(&[2])],
            vec![test_batch(&[3])],
            vec![test_batch(&[4])],
        ]);
        let exec = CoalesceExec::new(input, 3);

        assert_eq!(collect_values(&exec, 0).await?, vec![0]);
        assert_eq!(collect_values(&exec, 1).await?, vec![1, 2]);
        assert_eq!(collect_values(&exec, 2).await?, vec![3, 4]);

        Ok(())
    }

    #[test]
    fn test_coalesce_exec_rejects_out_of_range_partition() {
        let input = test_plan(vec![vec![test_batch(&[0])], vec![test_batch(&[1])]]);
        let exec = CoalesceExec::new(input, 2);

        assert!(matches!(
            exec.execute(2, Arc::new(TaskContext::default())),
            Err(error) if error.to_string().contains("out of range")
        ));
    }

    /// Writes `values` as the only column, `column`, of a Parquet table in `files` files under
    /// `table/`.
    async fn put_table(
        store: &InMemory,
        table: &str,
        column: &str,
        values: Vec<i64>,
        files: usize,
    ) {
        let schema = Arc::new(Schema::new(vec![Field::new(
            column,
            DataType::Int64,
            false,
        )]));
        for (index, chunk) in values.chunks(values.len().div_ceil(files)).enumerate() {
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int64Array::from(chunk.to_vec()))],
            )
            .unwrap();
            let mut bytes = vec![];
            let mut writer = ArrowWriter::try_new(&mut bytes, Arc::clone(&schema), None).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
            store
                .put(
                    &Path::from(format!("{table}/{index}.parquet")),
                    bytes.into(),
                )
                .await
                .unwrap();
        }
    }

    #[tokio::test]
    async fn test_coalesce_exec_completes_inputs_that_wait_for_one_another() -> Result<()> {
        let store = Arc::new(InMemory::new());
        put_table(&store, "build", "k", (0..64).collect(), 4).await;
        put_table(&store, "probe", "pk", (0..4096).collect(), 4).await;
        let mut config = SessionConfig::new().with_target_partitions(8);
        let optimizer = &mut config.options_mut().optimizer;
        optimizer.hash_join_single_partition_threshold = 0;
        optimizer.hash_join_single_partition_threshold_rows = 0;
        let ctx = SessionContext::new_with_config(config);
        ctx.register_object_store(ObjectStoreUrl::parse("memory://")?.as_ref(), store);
        let read = |table: &str| {
            ctx.read_parquet(format!("memory:///{table}/"), ParquetReadOptions::default())
        };
        let plan = read("build")
            .await?
            .join(read("probe").await?, JoinType::Inner, &["k"], &["pk"], None)?
            .create_physical_plan()
            .await?;
        // Each partition of the join waits for every build side before probing, so that the
        // dynamic filter it pushes into the probe scan is complete.
        let shown = displayable(plan.as_ref()).indent(true).to_string();
        assert!(shown.contains("mode=Partitioned"), "{shown}");
        assert!(shown.contains("DynamicFilter"), "{shown}");

        let exec: Arc<dyn ExecutionPlan> = Arc::new(CoalesceExec::new(plan, 2));
        let batches = tokio::time::timeout(
            Duration::from_secs(30),
            collect_partitioned(exec, ctx.task_ctx()),
        )
        .await
        .map_err(|_| exec_datafusion_err!("the coalesced partitions of the join hang"))??;
        let rows: usize = batches.iter().flatten().map(RecordBatch::num_rows).sum();
        assert_eq!(rows, 64);
        Ok(())
    }

    #[test]
    fn test_coalesce_exec_rejects_partition_increase() {
        let input = test_plan(vec![vec![test_batch(&[0])], vec![test_batch(&[1])]]);
        let exec = CoalesceExec::new(input, 3);

        assert!(matches!(
            exec.execute(0, Arc::new(TaskContext::default())),
            Err(error) if error.to_string().contains("cannot increase partition count")
        ));
    }
}
