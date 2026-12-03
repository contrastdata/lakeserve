//! A union of inputs hashed alike, partition by partition.

use std::sync::Arc;

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::stats::NdvFallback;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{Result, Statistics, plan_err};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::equivalence::calculate_union;
use datafusion::physical_expr::{Distribution, Partitioning, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::fingerprint::{Fingerprinter, NoFingerprint, NodeFingerprint};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    ChildStats, DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties,
    PlanProperties, StatisticsArgs,
};

/// The union of inputs that hash the same keys into the same partitions, partition by partition:
/// output partition `i` holds partition `i` of every input, so the output is partitioned as each
/// input is.
///
/// This is DataFusion's `InterleaveExec` without its check that the inputs say they are hashed
/// alike. In a stage the inputs are the readers of exchanges that the planner hashed alike: each
/// reads the same partitions of its exchange, but says nothing of how their rows were hashed.
#[derive(Debug)]
pub(crate) struct PartitionedUnionExec {
    inputs: Vec<Arc<dyn ExecutionPlan>>,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
}

impl PartitionedUnionExec {
    /// The union of `inputs` as `schema`, whose fields they have in order; they must have as many
    /// partitions as each other.
    pub(crate) fn try_new(inputs: Vec<Arc<dyn ExecutionPlan>>, schema: SchemaRef) -> Result<Self> {
        let Some(first) = inputs.first() else {
            return plan_err!("PartitionedUnionExec needs at least one input");
        };
        let partitioning = first.output_partitioning().clone();
        let count = partitioning.partition_count();
        for input in &inputs {
            if input.output_partitioning().partition_count() != count {
                return plan_err!(
                    "PartitionedUnionExec inputs have {} and {} partitions",
                    count,
                    input.output_partitioning().partition_count()
                );
            }
            let types = |s: &SchemaRef| {
                s.fields()
                    .iter()
                    .map(|f| f.data_type().clone())
                    .collect::<Vec<_>>()
            };
            if types(&input.schema()) != types(&schema) {
                return plan_err!("PartitionedUnionExec inputs differ in their columns' types");
            }
        }
        // Inputs hashed alike keep their partitioning; the readers of exchanges in a stage say
        // they are of unknown partitioning.
        let partitioning = match &partitioning {
            Partitioning::Hash(..)
                if inputs
                    .iter()
                    .all(|input| input.output_partitioning() == &partitioning) =>
            {
                partitioning
            }
            _ => Partitioning::UnknownPartitioning(count),
        };
        // What holds of every input holds of the union, except what holds of a partition alone:
        // a partition interleaves the same partition of every input, so it keeps no order, and a
        // column constant in each input but at another value in each is not constant in it.
        let mut equivalence = calculate_union(
            inputs
                .iter()
                .map(|input| input.equivalence_properties().clone())
                .collect(),
            Arc::clone(&schema),
        )?;
        equivalence.clear_orderings();
        equivalence.clear_per_partition_constants();
        let emission = inputs
            .iter()
            .map(|input| input.pipeline_behavior())
            .reduce(|a, b| if a == b { a } else { EmissionType::Both })
            .unwrap_or(EmissionType::Incremental);
        let boundedness = match inputs
            .iter()
            .all(|input| !input.boundedness().is_unbounded())
        {
            true => Boundedness::Bounded,
            false => Boundedness::Unbounded {
                requires_infinite_memory: false,
            },
        };
        let properties = PlanProperties::new(equivalence, partitioning, emission, boundedness);
        Ok(Self {
            inputs,
            schema,
            properties: Arc::new(properties),
        })
    }

    pub(crate) fn inputs(&self) -> &[Arc<dyn ExecutionPlan>] {
        &self.inputs
    }
}

impl DisplayAs for PartitionedUnionExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "PartitionedUnionExec")
    }
}

impl ExecutionPlan for PartitionedUnionExec {
    fn fingerprint(&self, _state: &mut Fingerprinter) -> Result<NodeFingerprint, NoFingerprint> {
        let Self {
            inputs: _,
            schema: _,
            properties: _,
        } = self;
        Ok(NodeFingerprint::Deterministic)
    }

    fn name(&self) -> &str {
        "PartitionedUnionExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        self.inputs.iter().collect()
    }

    fn required_input_distribution(&self) -> Vec<Distribution> {
        let required = match self.properties.output_partitioning() {
            Partitioning::Hash(keys, _) => Distribution::KeyPartitioned(keys.clone()),
            _ => Distribution::UnspecifiedDistribution,
        };
        vec![required; self.inputs.len()]
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![false; self.inputs.len()]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false; self.inputs.len()]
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
        if children.len() != self.inputs.len() {
            return plan_err!(
                "PartitionedUnionExec expects {} children, got {}",
                self.inputs.len(),
                children.len()
            );
        }
        Ok(Arc::new(Self::try_new(children, Arc::clone(&self.schema))?))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let streams = self
            .inputs
            .iter()
            .map(|input| input.execute(partition, Arc::clone(&context)))
            .collect::<Result<Vec<_>>>()?;
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.schema),
            futures::stream::select_all(streams),
        )))
    }

    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
        vec![ChildStats::At(partition); self.inputs.len()]
    }

    fn statistics_from_inputs(
        &self,
        input_stats: &[Arc<Statistics>],
        _args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        Ok(Arc::new(Statistics::try_merge_iter_with_ndv_fallback(
            input_stats.iter().map(|stats| stats.as_ref()),
            self.schema.as_ref(),
            NdvFallback::Sum,
        )?))
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::arrow::array::Int64Array;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::physical_expr::expressions::Column;
    use datafusion::physical_plan::ExecutionPlanProperties;
    use datafusion::physical_plan::common::collect;
    use datafusion::physical_plan::repartition::RepartitionExec;

    use super::*;
    use crate::proto::{
        RemoteExecutionCodec, decode_remote_physical_plan, encode_remote_physical_plan,
    };

    /// Rows of `a` in two partitions, `first` and `second`.
    fn partitions(first: Vec<i64>, second: Vec<i64>) -> Arc<dyn ExecutionPlan> {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, true)]));
        let batch = |values: Vec<i64>| {
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int64Array::from(values))],
            )
            .unwrap()
        };
        MemorySourceConfig::try_new_exec(
            &[vec![batch(first)], vec![batch(second)]],
            Arc::clone(&schema),
            None,
        )
        .unwrap()
    }

    fn values(batches: &[RecordBatch]) -> Vec<i64> {
        let mut values: Vec<i64> = batches
            .iter()
            .flat_map(|batch| {
                let column = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                column.values().to_vec()
            })
            .collect();
        values.sort_unstable();
        values
    }

    #[tokio::test]
    async fn each_partition_unions_the_same_partition_of_every_input() {
        let left = partitions(vec![1, 2], vec![3]);
        let right = partitions(vec![10], vec![20, 30]);
        let schema = left.schema();
        let union = PartitionedUnionExec::try_new(vec![left, right], schema).unwrap();
        assert_eq!(
            union.properties().output_partitioning().partition_count(),
            2
        );
        let ctx = Arc::new(TaskContext::default());
        let first = collect(union.execute(0, Arc::clone(&ctx)).unwrap())
            .await
            .unwrap();
        assert_eq!(values(&first), [1, 2, 10]);
        let second = collect(union.execute(1, ctx).unwrap()).await.unwrap();
        assert_eq!(values(&second), [3, 20, 30]);
    }

    /// `a` fixed at `values`, one per input: the union's partitions interleave its inputs', so
    /// `a` is constant in them only if it is the same in every input. An aggregation grouped by a
    /// column it took as constant would read it as sorted, and emit a group more than once.
    #[test]
    fn a_column_constant_in_each_input_is_constant_only_at_one_value() {
        use datafusion::common::ScalarValue;
        use datafusion::logical_expr::Operator;
        use datafusion::physical_expr::expressions::{binary, lit};
        use datafusion::physical_plan::filter::FilterExec;

        let union = |values: [i64; 2]| {
            let inputs: Vec<Arc<dyn ExecutionPlan>> = values
                .iter()
                .map(|value| {
                    let input = partitions(vec![1], vec![2]);
                    let fixed = binary(
                        Arc::new(Column::new("a", 0)),
                        Operator::Eq,
                        lit(ScalarValue::Int64(Some(*value))),
                        &input.schema(),
                    )
                    .unwrap();
                    Arc::new(FilterExec::try_new(fixed, input).unwrap()) as _
                })
                .collect();
            let schema = inputs[0].schema();
            PartitionedUnionExec::try_new(inputs, schema).unwrap()
        };
        let a: Arc<dyn PhysicalExpr> = Arc::new(Column::new("a", 0));
        let constant = |union: &PartitionedUnionExec| {
            union
                .properties()
                .equivalence_properties()
                .is_expr_constant(&a)
                .is_some()
        };
        assert!(!constant(&union([1, 2])));
        assert!(constant(&union([1, 1])));
    }

    #[test]
    fn inputs_hashed_alike_keep_their_partitioning_and_others_do_not_need_to_say() {
        let hashed = |plan| -> Arc<dyn ExecutionPlan> {
            let keys = Partitioning::Hash(vec![Arc::new(Column::new("a", 0))], 4);
            Arc::new(RepartitionExec::try_new(plan, keys).unwrap())
        };
        let left = hashed(partitions(vec![1], vec![2]));
        let schema = left.schema();
        let union =
            PartitionedUnionExec::try_new(vec![left, hashed(partitions(vec![3], vec![4]))], schema)
                .unwrap();
        assert!(matches!(
            union.properties().output_partitioning(),
            Partitioning::Hash(_, 4)
        ));
        assert!(matches!(
            union
                .input_distribution_requirements()
                .per_child_distributions()
                .nth(1)
                .unwrap(),
            Distribution::KeyPartitioned(_)
        ));
        // Inputs that do not say how they are partitioned, as a stage's readers of exchanges.
        let unknown = partitions(vec![1], vec![2]);
        let schema = unknown.schema();
        let union =
            PartitionedUnionExec::try_new(vec![unknown, partitions(vec![3], vec![4])], schema)
                .unwrap();
        assert!(matches!(
            union.properties().output_partitioning(),
            Partitioning::UnknownPartitioning(2)
        ));
        // Inputs of different partition counts cannot be unioned partition by partition.
        let one = MemorySourceConfig::try_new_exec(&[vec![]], union.schema(), None).unwrap();
        let schema = one.schema();
        assert!(
            PartitionedUnionExec::try_new(vec![one, partitions(vec![1], vec![2])], schema).is_err()
        );
    }

    #[test]
    fn the_codec_round_trips_it() {
        let hashed = |plan| -> Arc<dyn ExecutionPlan> {
            let keys = Partitioning::Hash(vec![Arc::new(Column::new("a", 0))], 4);
            Arc::new(RepartitionExec::try_new(plan, keys).unwrap())
        };
        let left = hashed(partitions(vec![1], vec![2]));
        let schema = left.schema();
        let plan: Arc<dyn ExecutionPlan> = Arc::new(
            PartitionedUnionExec::try_new(vec![left, hashed(partitions(vec![3], vec![4]))], schema)
                .unwrap(),
        );
        let codec = RemoteExecutionCodec;
        let bytes = encode_remote_physical_plan(&codec, Arc::clone(&plan)).unwrap();
        let decoded = decode_remote_physical_plan(&TaskContext::default(), &codec, &bytes).unwrap();
        let union = decoded.downcast_ref::<PartitionedUnionExec>().unwrap();
        assert_eq!(union.inputs().len(), 2);
        assert_eq!(decoded.schema(), plan.schema());
        assert_eq!(decoded.output_partitioning(), plan.output_partitioning());
    }
}
