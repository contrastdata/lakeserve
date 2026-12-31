//! The physical optimizer rules of a session: [`get_physical_optimizers`] lists DataFusion's rules
//! with Lakeserve's among them, such as the join reorder on estimated or observed cardinalities,
//! semi-join pushdown, empty-input propagation and the partitioning of scans and aggregates.

use std::sync::Arc;

use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_optimizer::aggregate_statistics::AggregateStatistics;
use datafusion::physical_optimizer::combine_partial_final_agg::CombinePartialFinalAggregate;
use datafusion::physical_optimizer::counted_keys::CountedKeys;
use datafusion::physical_optimizer::eliminate_constant_join::EliminateConstantJoin;
use datafusion::physical_optimizer::ensure_coop::EnsureCooperative;
use datafusion::physical_optimizer::filter_pushdown::FilterPushdown;
use datafusion::physical_optimizer::hash_join_buffering::HashJoinBuffering;
use datafusion::physical_optimizer::join_selection::JoinSelection;
use datafusion::physical_optimizer::limit_pushdown::LimitPushdown;
use datafusion::physical_optimizer::limit_pushdown_past_window::LimitPushPastWindows;
use datafusion::physical_optimizer::limited_distinct_aggregation::LimitedDistinctAggregation;
use datafusion::physical_optimizer::output_requirements::OutputRequirements;
use datafusion::physical_optimizer::pushdown_sort::PushdownSort;
use datafusion::physical_optimizer::topk_aggregation::TopKAggregation;
use datafusion::physical_optimizer::topk_repartition::TopKRepartition;
use datafusion::physical_optimizer::update_aggr_exprs::OptimizeAggregateOrder;
use datafusion::physical_optimizer::window_topn::WindowTopN;
use lakeserve_common_datafusion::history::CardinalityHistory;

use crate::aggregate_result_join_keys::AggregateResultJoinKeys;
use crate::barrier::EnforceBarrierPartitioning;
use crate::collect_left::RewriteCollectLeftHashJoin;
use crate::collect_small_builds::CollectSmallBuilds;
use crate::empty_inputs::PropagateEmptyInputs;
use crate::explicit_repartition::RewriteExplicitRepartition;
use crate::file_ordering::{
    BufferFileOrdering, DeclareFileOrdering, DropUnusedFileOrdering, ReverseFileOrdering,
};
use crate::filter_pushdown::PostFilterPushdown;
pub use crate::filter_pushdown::prune_extrema;
use crate::functions_below_joins::FunctionsBelowJoins;
pub use crate::grouping_locality::{GroupingLocality, grouping_locality};
use crate::input_file_name::{
    PushDownInputFileMetadata, PushDownStreamedJoinInputFileMetadata,
    RewriteInputFileMetadataFallback, WrapInputFileMetadataSource,
};
use crate::join_reorder::EarlySemiJoinReduction;
pub use crate::join_reorder::{JoinEstimate, JoinReorder, JoinReorderOptions, reduce_join_groups};
pub use crate::join_shape::{Disagreement, JoinShape, disagreements, join_shapes};
use crate::narrow_partitioning::NarrowAggregatePartitioning;
pub use crate::parallel_distinct::ParallelDistinct;
use crate::parallelism::{LocalParallelism, SizedRequirements};
use crate::projection_pushdown::ContextSafeProjectionPushdown;
use crate::select_semi_join_build_side::SelectSemiJoinBuildSide;
pub use crate::statistics::{statistics_registry, statistics_registry_with_history};

mod aggregate_result_join_keys;
mod barrier;
mod collect_left;
mod collect_small_builds;
mod correlation_cast;
mod cte_scans;
mod dynamic_filter_order;
mod empty_inputs;
mod explicit_repartition;
mod file_ordering;
mod filter_pushdown;
mod functions_below_joins;
mod grouping_locality;
mod input_file_name;
mod join_reorder;
mod join_shape;
mod key_casts;
mod key_summaries;
mod mixed_numeric;
mod narrow_partitioning;
mod parallel_distinct;
pub mod parallelism;
mod projection_pushdown;
mod scan_partitions;
mod select_semi_join_build_side;
mod semi_join_pushdown;
pub mod statistics;

#[derive(Debug, Clone, Default)]
pub struct PhysicalOptimizerOptions {
    /// The server session's partition setting, for a single-process deployment.
    pub local_parallelism: Option<LocalParallelism>,
    pub enable_join_reorder: bool,
    /// Omit dynamic join filters on bounded, single-batch local Parquet probes.
    pub skip_small_join_filters: bool,
    pub join_reorder: JoinReorderOptions,
    /// Rules that run once sorts and limits are in place, before the filter pushdown that
    /// hands scans the dynamic filters of the operators above them.
    pub before_filter_pushdown: Vec<Arc<dyn PhysicalOptimizerRule + Send + Sync>>,
    /// Rules that run once joins have their modes, before the enforcement of distribution and
    /// sorting: they choose how scans partition their output.
    pub before_requirements: Vec<Arc<dyn PhysicalOptimizerRule + Send + Sync>>,
    /// The rows that earlier queries observed of scans and joins, which the join reorder takes
    /// in place of its estimates, if the server keeps them.
    pub history: Option<Arc<CardinalityHistory>>,
}

pub fn get_physical_optimizers(
    options: PhysicalOptimizerOptions,
) -> Vec<Arc<dyn PhysicalOptimizerRule + Send + Sync>> {
    let mut rules: Vec<Arc<dyn PhysicalOptimizerRule + Send + Sync>> = vec![
        Arc::new(OutputRequirements::new_add_mode()),
        // First of all: what the rules after it estimate, reorder, choose modes for and
        // distribute over workers is what the plan returns once the scans that planning found
        // empty are, and not the joins and aggregations over them that return no rows. Nothing
        // after it plans another empty scan, and it runs before anything links operators across
        // the plan or enforces what an operator needs of its inputs.
        Arc::new(PropagateEmptyInputs),
        Arc::new(statistics::EstimateScalarSubqueries),
        // Before the rules that move joins: a projection above joins hides them.
        Arc::new(key_casts::LowerKeyCasts),
        Arc::new(semi_join_pushdown::PushDownSemiJoins),
        // FIXME: DataFusion's CAST statistics can retain invalid exact bounds/null
        // counts. Fix their propagation for non-order-preserving and fallible casts.
        Arc::new(AggregateStatistics::new()),
        // After AggregateStatistics, which can fold a scalar subquery into a row of literals, so
        // that a join against such a row becomes a filter that keeps the other input's order.
        Arc::new(EliminateConstantJoin::new()),
    ];
    let join_reorder = options.enable_join_reorder.then(|| JoinReorderOptions {
        // The join reorder plans with the history only if it is asked to.
        history: options
            .history
            .clone()
            .filter(|history| history.options().join_reorder),
        ..options.join_reorder
    });
    if let Some(join_reorder) = &join_reorder {
        rules.push(Arc::new(EarlySemiJoinReduction::new(join_reorder.clone())));
    }
    rules.push(Arc::new(JoinSelection::new()));
    rules.push(Arc::new(CollectSmallBuilds));
    rules.push(Arc::new(SelectSemiJoinBuildSide));
    // After the rules that give joins their modes: the join reorder decides the order, build
    // sides and modes of the joins it plans, by the costs it plans them with, so that join
    // selection does not decide them again by other estimates (see `join_shape`). Later rules
    // change them only for what the reorder does not model, such as bucketed inputs or the
    // dynamic filters that reduce a pre-aggregated build.
    if let Some(join_reorder) = join_reorder {
        rules.push(Arc::new(JoinReorder::new(join_reorder)));
    }
    // Where the joins have their order, which a projection between them would hide, and before the
    // rules that aggregate below joins, which take the columns it computes there.
    rules.push(Arc::new(FunctionsBelowJoins));
    rules.push(Arc::new(AggregateResultJoinKeys));
    rules.push(Arc::new(LimitedDistinctAggregation::new()));
    rules.push(Arc::new(correlation_cast::OptimizeCorrelationCasts));
    rules.push(Arc::new(FilterPushdown::new()));
    // WindowTopN checks DataFusion's `enable_window_topn`, which defaults to false because
    // PartitionedTopKExec can regress memory and runtime for high-cardinality partition keys.
    // Revisit the opt-in default when that trade-off is addressed.
    rules.push(Arc::new(WindowTopN::new()));
    rules.push(Arc::new(WrapInputFileMetadataSource::new()));
    rules.push(Arc::new(PushDownInputFileMetadata::new()));
    // After the input-file metadata wrapper, which clears the orderings of the scans it wraps,
    // and before the rules that choose how scans partition their output, which keep an ordered
    // scan's partitions: the enforcement of sorting then drops the sorts that the files' order
    // satisfies.
    rules.push(Arc::new(DeclareFileOrdering::new(
        options.local_parallelism.is_some(),
    )));
    rules.extend(options.before_requirements);
    rules.push(Arc::new(SizedRequirements {
        local_parallelism: options.local_parallelism,
    }));
    rules.push(Arc::new(DropUnusedFileOrdering));
    rules.push(Arc::new(NarrowAggregatePartitioning));
    rules.push(Arc::new(scan_partitions::OptimizeScanPartitions));
    rules.push(Arc::new(CombinePartialFinalAggregate::new()));
    rules.push(Arc::new(OptimizeAggregateOrder::new()));
    rules.push(Arc::new(ContextSafeProjectionPushdown::new()));
    rules.push(Arc::new(OutputRequirements::new_remove_mode()));
    rules.push(Arc::new(TopKAggregation::new()));
    rules.push(Arc::new(LimitPushPastWindows::new()));
    rules.push(Arc::new(HashJoinBuffering::new()));
    rules.push(Arc::new(LimitPushdown::new()));
    rules.push(Arc::new(TopKRepartition::new()));
    // Once limits are pushed down, which bound what a scan read backwards holds of each run, and
    // before projections are pushed into scans again, which could take the keys it reverses the
    // runs by out of a scan whose order nothing above reads any more, or rules that move parts
    // of the plan out of it (such as CTE bodies) run.
    rules.push(Arc::new(ReverseFileOrdering));
    rules.push(Arc::new(ContextSafeProjectionPushdown::new()));
    rules.push(Arc::new(PushdownSort::new()));
    // After limits are pushed down, which bounds what a scan that a merge reads in order buffers,
    // forwards or backwards.
    rules.push(Arc::new(BufferFileOrdering));
    rules.extend(options.before_filter_pushdown);
    rules.push(Arc::new(CountedKeys::new()));
    rules.push(Arc::new(EnsureCooperative::new()));
    rules.push(Arc::new(PostFilterPushdown {
        skip_small_join_filters: options.skip_small_join_filters,
    }));
    rules.push(Arc::new(PushDownStreamedJoinInputFileMetadata));
    rules.push(Arc::new(RewriteInputFileMetadataFallback::new()));
    rules.push(Arc::new(RewriteExplicitRepartition::new()));
    rules.push(Arc::new(RewriteCollectLeftHashJoin::new()));
    rules.push(Arc::new(EnforceBarrierPartitioning::new()));
    rules.push(Arc::new(cte_scans::CteScanBodies));
    // The physical planner checks the final plan's requirements after the rules.

    rules
}

#[cfg(test)]
mod tests {
    use datafusion::physical_optimizer::optimizer::PhysicalOptimizer;

    use super::*;

    #[test]
    fn test_optimizer_rules() -> datafusion::common::Result<()> {
        let datafusion_optimizers = PhysicalOptimizer::default().rules;

        let datafusion_optimizer_names: Vec<&str> =
            datafusion_optimizers.iter().map(|opt| opt.name()).collect();
        // `JoinReorder` and `JoinSelection` estimate cardinality from the `FilterExec` above
        // a scan, which `FilterPushdown` removes when the source applies the predicate exactly
        // (e.g. Parquet with `pushdown_filters`). Enabling join reorder must not move it earlier.
        for enable_join_reorder in [false, true] {
            let optimizers = get_physical_optimizers(PhysicalOptimizerOptions {
                enable_join_reorder,
                ..Default::default()
            });
            let names: Vec<_> = optimizers.iter().map(|rule| rule.name()).collect();
            assert!(names.windows(3).any(|rules| rules
                == [
                    PostFilterPushdown::default().name(),
                    PushDownStreamedJoinInputFileMetadata.name(),
                    RewriteInputFileMetadataFallback::new().name(),
                ]));
            let actual_datafusion_optimizer_names: Vec<&str> = optimizers
                .iter()
                .map(|opt| opt.name())
                .filter(|name| datafusion_optimizer_names.contains(name))
                .collect();
            assert_eq!(
                datafusion_optimizer_names, actual_datafusion_optimizer_names,
                "the custom physical optimizer rules should include all the default DataFusion optimizer rules in the same order (enable_join_reorder = {enable_join_reorder})"
            );
        }

        Ok(())
    }

    #[test]
    fn empty_inputs_are_propagated_before_joins_are_ordered_and_requirements_enforced() {
        for enable_join_reorder in [false, true] {
            let optimizers = get_physical_optimizers(PhysicalOptimizerOptions {
                enable_join_reorder,
                ..Default::default()
            });
            let names: Vec<_> = optimizers.iter().map(|rule| rule.name()).collect();
            let position = |name: &str| names.iter().position(|rule| *rule == name);
            let propagated = position(PropagateEmptyInputs.name());
            assert_eq!(propagated, Some(1), "{names:?}");
            for later in [
                AggregateStatistics::new().name(),
                JoinSelection::new().name(),
                JoinReorder::new(JoinReorderOptions::default()).name(),
                SizedRequirements::default().name(),
                PostFilterPushdown::default().name(),
            ] {
                if let Some(later) = position(later) {
                    assert!(propagated < Some(later), "{names:?}");
                }
            }
        }
    }
}
