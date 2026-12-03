//! Exact top-K pruning of a ranked distinct count, from upper and lower bounds:
//!
//! ```sql
//! SELECT * FROM (
//!   SELECT p, i, n, ROW_NUMBER() OVER (PARTITION BY p ORDER BY n DESC, i) AS rn
//!   FROM (SELECT p, i, COUNT(DISTINCT u) AS n FROM t GROUP BY p, i))
//! WHERE rn <= 10
//! ```
//!
//! (`COUNT(*)` may break ties between `n` and `i`.) The rows of an item bound its distinct
//! count from above. A first pass keeps, for each `p`, a frequent-items sketch of the rows of
//! its items, which gives the most frequent items and an upper bound on the rows of every item
//! it leaves out. A second pass aggregates exactly, over the rows of those shortlisted items
//! only. If for every screened `p` the K-th largest exact count is strictly greater than the
//! bound of the omitted items, no omitted item can reach the top K, and that aggregate replaces
//! the full one; otherwise, or when a pass exceeds its memory, the full aggregate runs unchanged.
//!
//! `shape` holds the plan pattern and its cost gates, `sketch` the two passes. The rule runs
//! as a preparation step of a plan run whole in one process (`crate::prepare`). EXPLAIN shows
//! the plan before preparation, so not this step; EXPLAIN ANALYZE shows the prepared plan, with
//! `RankedDistinctAggregateExec` and its `certified_groups` and `qualification_fallbacks`.

mod shape;
mod sketch;
#[cfg(test)]
mod tests;

use std::fmt::{self, Formatter};
use std::sync::Arc;

use datafusion::arrow::array::BooleanArray;
use datafusion::arrow::compute::filter_record_batch;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion::common::{JoinType, Result, internal_err};
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::execution::TaskContext;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_plan::joins::{HashJoinExec, HashJoinExecBuilder, PartitionMode};
use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, MetricBuilder, MetricsSet};
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties,
    PlanProperties, ReplaceChildrenOptions, SendableRecordBatchStream,
};
use futures::{StreamExt, TryStreamExt};
use tokio::sync::OnceCell;

use self::shape::{RankedDistinct, match_aggregate, match_shape};
use self::sketch::{Cached, Candidates, prepare, strings};

type Plan = Arc<dyn ExecutionPlan>;

pub(crate) fn prune(plan: Plan) -> Result<Plan> {
    plan.transform_down(|node| {
        let Some(shape) = match_shape(&node) else {
            return Ok(Transformed::no(node));
        };
        let grouped = Arc::clone(&shape.final_aggregate);
        let keys = [shape.final_partition, 1 - shape.final_partition];
        let screened: Plan = Arc::new(ScreenedScan {
            input: Arc::clone(&grouped),
            metrics: ExecutionPlanMetricsSet::new(),
            keys,
            source: Source::Prepare(Arc::new(shape), Arc::new(OnceCell::new())),
        });
        let rebuilt = substitute(node, &grouped, &screened)?;
        Ok(Transformed::yes(rebuilt))
    })
    .data()
}

fn substitute(root: Plan, from: &Plan, to: &Plan) -> Result<Plan> {
    root.transform_up(|node| {
        Ok(if Arc::ptr_eq(&node, from) {
            Transformed::yes(Arc::clone(to))
        } else {
            Transformed::no(node)
        })
    })
    .data()
}

struct Prepared {
    output: Plan,
    cached: Arc<Cached>,
}

fn grouped_result(shape: &RankedDistinct, cached: Arc<Cached>) -> Result<Prepared> {
    let schema = shape.final_aggregate.schema();
    let groups = MemorySourceConfig::try_new_exec(&cached.partitions, Arc::clone(&schema), None)?;
    // Membership on a complete grouping key selects the same rows after grouping.
    // Its original build executes exactly once, on either success or fallback.
    let output = if let Some(join) = shape.partial_input.downcast_ref::<HashJoinExec>() {
        let part = shape.final_partition;
        let key = Column::new(schema.field(part).name(), part);
        let membership: Plan = Arc::new(
            HashJoinExecBuilder::new(
                Arc::clone(join.left()),
                groups,
                vec![(Arc::clone(&join.on()[0].0), Arc::new(key))],
                JoinType::RightSemi,
            )
            .with_partition_mode(PartitionMode::CollectLeft)
            .with_null_equality(join.null_equality())
            .with_spill_level(join.spill_level())
            .build()?,
        );
        if join.spill_level().is_some() {
            // A spilling broadcast join can move probe rows between partitions.
            // Restore the final aggregate's distribution for its consumers.
            Arc::new(RepartitionExec::try_new(
                membership,
                shape.final_aggregate.output_partitioning().clone(),
            )?) as Plan
        } else {
            membership
        }
    } else {
        groups as Plan
    };
    Ok(Prepared { output, cached })
}

#[derive(Clone)]
enum Source {
    Prepare(Arc<RankedDistinct>, Arc<OnceCell<Option<Prepared>>>),
    Candidates(Arc<Candidates>),
}

struct ScreenedScan {
    input: Plan,
    keys: [usize; 2],
    source: Source,
    metrics: ExecutionPlanMetricsSet,
}

impl fmt::Debug for ScreenedScan {
    fn fmt(&self, f: &mut Formatter) -> fmt::Result {
        f.debug_struct(self.name())
            .field("keys", &self.keys)
            .finish_non_exhaustive()
    }
}

impl DisplayAs for ScreenedScan {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut Formatter) -> fmt::Result {
        write!(
            f,
            "{}: partition=@{}, item=@{}",
            self.name(),
            self.keys[0],
            self.keys[1]
        )
    }
}

impl ExecutionPlan for ScreenedScan {
    fn name(&self) -> &'static str {
        match self.source {
            Source::Prepare(..) => "RankedDistinctAggregateExec",
            Source::Candidates(..) => "RankedDistinctScanExec",
        }
    }
    fn properties(&self) -> &Arc<PlanProperties> {
        self.input.properties()
    }
    fn children(&self) -> Vec<&Plan> {
        vec![&self.input]
    }
    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }
    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        if matches!(self.source, Source::Prepare(..)) {
            return Ok(TreeNodeRecursion::Continue);
        }
        let schema = self.input.schema();
        for key in self.keys {
            let expr: Arc<dyn PhysicalExpr> = Arc::new(Column::new(schema.field(key).name(), key));
            if f(&expr)? == TreeNodeRecursion::Stop {
                return Ok(TreeNodeRecursion::Stop);
            }
        }
        Ok(TreeNodeRecursion::Continue)
    }
    fn with_new_children(self: Arc<Self>, children: Vec<Plan>) -> Result<Plan> {
        self.replace_children(
            children,
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )
    }
    fn replace_children(
        self: Arc<Self>,
        children: Vec<Plan>,
        _: ReplaceChildrenOptions,
    ) -> Result<Plan> {
        let [input] = children.as_slice() else {
            return internal_err!("ranked distinct scan needs one child");
        };
        let source = match &self.source {
            Source::Prepare(shape, _) => {
                let shape = if Arc::ptr_eq(input, &self.input) {
                    Arc::clone(shape)
                } else if let Some(updated) = match_aggregate(
                    input,
                    shape.final_partition,
                    shape.final_distinct,
                    shape.final_row_count,
                    shape.limit,
                ) {
                    Arc::new(updated)
                } else {
                    return Ok(Arc::clone(input));
                };
                Source::Prepare(shape, Arc::new(OnceCell::new()))
            }
            other => other.clone(),
        };
        Ok(Arc::new(Self {
            input: Arc::clone(input),
            metrics: ExecutionPlanMetricsSet::new(),
            keys: self.keys,
            source,
        }))
    }
    fn reset_state(self: Arc<Self>) -> Result<Plan> {
        let input = Arc::clone(&self.input);
        self.replace_children(
            vec![input],
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )
    }
    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
    fn execute(
        &self,
        partition: usize,
        ctx: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let (source, input, keys) = (self.source.clone(), Arc::clone(&self.input), self.keys);
        let metrics = self.metrics.clone();
        let schema = input.schema();
        let stream = futures::stream::once(async move {
            let candidates = match source {
                Source::Candidates(c) => c,
                Source::Prepare(shape, cell) => {
                    let builder = || MetricBuilder::new(&metrics);
                    let certified = builder().counter("certified_groups", partition);
                    let retained = builder().counter("buffered_group_rows", partition);
                    let fallback = builder().counter("qualification_fallbacks", partition);
                    let result = cell
                        .get_or_try_init(|| async {
                            match prepare(&shape, Arc::clone(&ctx)).await {
                                Err(e)
                                    if matches!(
                                        e.find_root(),
                                        datafusion::common::DataFusionError::ResourcesExhausted(_)
                                    ) =>
                                {
                                    fallback.add(1);
                                    Ok(None)
                                }
                                Ok(value) => {
                                    if let Some(result) = &value {
                                        certified.add(result.certified);
                                        retained.add(
                                            result
                                                .partitions
                                                .iter()
                                                .flatten()
                                                .map(|b| b.num_rows())
                                                .sum(),
                                        );
                                    } else {
                                        fallback.add(1);
                                    }
                                    value
                                        .map(|cached| grouped_result(&shape, cached))
                                        .transpose()
                                }
                                Err(e) => Err(e),
                            }
                        })
                        .await?;
                    let Some(result) = result else {
                        return input.execute(partition, ctx);
                    };
                    let cached = Arc::clone(&result.cached);
                    let stream = result.output.execute(partition, ctx)?.map(move |batch| {
                        let _reservation = &cached;
                        batch
                    });
                    return Ok(
                        Box::pin(RecordBatchStreamAdapter::new(input.schema(), stream))
                            as SendableRecordBatchStream,
                    );
                }
            };
            let dropped = MetricBuilder::new(&metrics).counter("pruned_rows", partition);
            let stream = input.execute(partition, ctx)?;
            let schema = stream.schema();
            let stream = stream
                .map_ok(move |batch| {
                    let groups = strings(batch.column(keys[0]))?;
                    let items = strings(batch.column(keys[1]))?;
                    let mut mask = BooleanArray::builder(batch.num_rows());
                    for (group, item) in groups.zip(items) {
                        mask.append_value(match (group, item) {
                            (Some(g), Some(i)) => candidates.keep(g, i, true),
                            _ => true,
                        });
                    }
                    let mask = mask.finish();
                    let removed = batch.num_rows() - mask.true_count();
                    dropped.add(removed);
                    if removed == 0 {
                        Ok(batch)
                    } else {
                        Ok(filter_record_batch(&batch, &mask)?)
                    }
                })
                .and_then(futures::future::ready);
            Ok::<_, datafusion::common::DataFusionError>(Box::pin(RecordBatchStreamAdapter::new(
                schema, stream,
            ))
                as SendableRecordBatchStream)
        })
        .try_flatten();
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }
}
