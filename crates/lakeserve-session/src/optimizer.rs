use std::sync::Arc;

use datafusion::common::Result;
use datafusion::common::tree_node::Transformed;
use datafusion::logical_expr::{Expr, LogicalPlan};
use datafusion::optimizer::single_distinct_to_groupby::SingleDistinctToGroupBy;
use datafusion::optimizer::{AnalyzerRule, ApplyOrder, OptimizerConfig, OptimizerRule};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use lakeserve_common_datafusion::options::AutoDistinctRewrite;
use lakeserve_common_datafusion::session::topology::Deployment;
use lakeserve_execution::optimizer::bucket_aware::BucketAwarePartitioning;
use lakeserve_execution::optimizer::duplicate_insensitive::DuplicateInsensitiveJoins;
use lakeserve_execution::optimizer::eager_aggregation::EagerAggregation;
use lakeserve_execution::optimizer::group_limit::GroupLimit;
use lakeserve_execution::optimizer::grouped_extrema::GroupedExtrema;
use lakeserve_execution::optimizer::late_materialization::LateMaterialization;
use lakeserve_execution::optimizer::partition_pre_aggregation::PartitionPreAggregation;
use lakeserve_execution::optimizer::pre_aggregated_probe_side::PreAggregatedProbeSide;
use lakeserve_execution::optimizer::predicate_transfer::PredicateTransfer;
use lakeserve_execution::optimizer::window_group_limit::WindowGroupLimit;
use lakeserve_execution::options::LakeserveOptions;
use lakeserve_logical_optimizer::fused_aggregates::FuseScalarAggregates;
use lakeserve_logical_optimizer::materialized_cte::ReviseMaterializedCtes;

pub(crate) mod distinct_membership;
mod grouped_distinct;
mod input_file_metadata;

pub fn default_analyzer_rules() -> Vec<Arc<dyn AnalyzerRule + Send + Sync>> {
    let mut rules = lakeserve_logical_optimizer::default_analyzer_rules();
    rules.push(Arc::new(input_file_metadata::ResolveInputFileMetadata));
    // The CTEs that a plan computes once are revised by what their references read before the
    // plan is analyzed, by an analysis of a copy of it with the rules that follow.
    let ctes = ReviseMaterializedCtes::new(rules.clone());
    std::iter::once(Arc::new(ctes) as Arc<dyn AnalyzerRule + Send + Sync>)
        .chain(rules)
        .collect()
}

pub fn default_optimizer_rules() -> Vec<Arc<dyn OptimizerRule + Send + Sync>> {
    let rules = lakeserve_logical_optimizer::default_optimizer_rules();
    let fuse = FuseScalarAggregates::new(grouped_distinct::column_distinct_count, |options| {
        LakeserveOptions::of(options).is_ok_and(|options| options.optimizer.fuse_scalar_aggregates)
    });
    let fuse: Arc<dyn OptimizerRule + Send + Sync> = Arc::new(fuse);
    rules
        .into_iter()
        .filter(|r| r.name() != "push_down_leaf_projections")
        .map(|rule| {
            if rule.name() == fuse.name() {
                Arc::clone(&fuse)
            } else {
                rule
            }
        })
        .collect()
}

/// The logical rules that every server session runs after the defaults, once joins and their
/// inputs are in their final shape.
pub fn server_optimizer_rules() -> Vec<Arc<dyn OptimizerRule + Send + Sync>> {
    vec![Arc::new(EagerAggregation), Arc::new(GroupedExtrema)]
}

/// The physical rules that every server session runs before the filter pushdown that hands scans
/// their dynamic filters.
pub fn server_physical_optimizer_rules() -> Vec<Arc<dyn PhysicalOptimizerRule + Send + Sync>> {
    vec![
        Arc::new(LateMaterialization),
        Arc::new(GroupLimit),
        Arc::new(WindowGroupLimit),
    ]
}

/// The plan rewrites whose operators run in one process, for a coordinator that runs every query
/// itself: predicate transfer, last among the rules before the filter pushdown that hands scans
/// their dynamic filters (after [`server_physical_optimizer_rules`]).
pub fn local_physical_optimizer_rules() -> Vec<Arc<dyn PhysicalOptimizerRule + Send + Sync>> {
    vec![Arc::new(PredicateTransfer)]
}

/// The physical rules that every server session runs once joins have their modes, before the
/// enforcement of distribution: they choose how scans partition their output.
pub fn server_partitioning_rules() -> Vec<Arc<dyn PhysicalOptimizerRule + Send + Sync>> {
    vec![
        Arc::new(PreAggregatedProbeSide),
        Arc::new(PartitionPreAggregation),
        Arc::new(BucketAwarePartitioning),
        Arc::new(DuplicateInsensitiveJoins),
    ]
}

/// Keep the native applicability and schema checks on automatic distinct rewrites.
#[derive(Debug)]
struct AutoDistinctCount {
    rule: Arc<dyn OptimizerRule + Send + Sync>,
    /// The rule that also merges the states of `avg` and the like beside the distinct count.
    merged_states: Arc<dyn OptimizerRule + Send + Sync>,
    scope: Arc<AutoDistinctRewrite>,
}

impl OptimizerRule for AutoDistinctCount {
    fn name(&self) -> &str {
        self.rule.name()
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        self.rule.apply_order()
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        if !self.scope.is_automatic() {
            return self.rule.rewrite(plan, config);
        }
        // A cluster deduplicates by value on all its workers: with the accumulators, the values
        // of a group meet in its one partition, and a few groups leave most workers idle. Many
        // groups already spread over the partitions, so their accumulators stay.
        // scope: the deployment's, until the planned placement reaches logical rules.
        if self.scope.deployment == Deployment::Mesh {
            if let LogicalPlan::Aggregate(aggregate) = &plan
                && grouped_distinct::has_many_groups(aggregate)
            {
                return Ok(Transformed::no(plan));
            }
            return self.rule.rewrite(plan, config);
        }
        // The accumulators of distinct strings keep every value of a partition once for each
        // partition it occurs in, emit them all as one state and intern them again in the
        // partition of their group, none of which spills. Grouping (group, value) pairs first
        // spreads the values over the partitions and spills as any aggregation does, also
        // under load, when the accumulators would take the most memory.
        if let LogicalPlan::Aggregate(aggregate) = &plan
            && !aggregate.group_expr.is_empty()
            && config.options().execution.target_partitions > 1
            && grouped_distinct::counts_distinct_bytes(aggregate)
            && !grouped_distinct::has_many_groups(aggregate)
        {
            return self
                .merged_states
                .rewrite(plan, &grouped_distinct::GroupedConfig::new(config));
        }
        if let LogicalPlan::Aggregate(aggregate) = &plan
            && let [Expr::AggregateFunction(count)] = aggregate.aggr_expr.as_slice()
            && count.func.name() == "count"
            && count.params.distinct
        {
            if aggregate.group_expr.is_empty() {
                return self.rule.rewrite(plan, config);
            }
            if let [arg] = count.params.args.as_slice()
                && count
                    .func
                    .inner()
                    .is::<datafusion::functions_aggregate::count::Count>()
                && count.params.filter.is_none()
                && count.params.order_by.is_empty()
                && config.options().execution.target_partitions > 1
            {
                if grouped_distinct::eligible(aggregate, arg) {
                    return self
                        .rule
                        .rewrite(plan, &grouped_distinct::GroupedConfig::new(config));
                }
                // Few groups leave most partitions idle with the accumulators, as on a cluster.
                // The planning state turns the rewrite off when another query runs or memory is
                // short, and then the accumulators stay.
                if grouped_distinct::has_few_groups(aggregate) {
                    return self.rule.rewrite(plan, config);
                }
            }
        }
        Ok(Transformed::no(plan))
    }
}

pub(crate) fn optimizer_rules_for(
    scope: Option<Arc<AutoDistinctRewrite>>,
) -> Vec<Arc<dyn OptimizerRule + Send + Sync>> {
    let mut rules = default_optimizer_rules();
    if let Some(scope) = scope {
        for rule in &mut rules {
            if rule.name() == SingleDistinctToGroupBy::new().name() {
                *rule = Arc::new(AutoDistinctCount {
                    rule: Arc::clone(rule),
                    merged_states: Arc::new(
                        lakeserve_logical_optimizer::single_distinct_to_group_by()
                            .with_merged_states(true),
                    ),
                    scope: Arc::clone(&scope),
                });
            }
        }
    }
    rules
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn automatic_distinct_rewrite_is_scoped_to_clusters_and_the_local_global_count() -> Result<()> {
        use datafusion::functions_aggregate::count::{count, count_distinct};
        use datafusion::logical_expr::{LogicalPlanBuilder, col, lit};
        use datafusion::optimizer::OptimizerContext;

        let input = LogicalPlanBuilder::values(vec![vec![lit(1i64)], vec![lit(2i64)]])?;
        let distinct = count_distinct(col("column1"));
        let lone = input
            .clone()
            .aggregate(Vec::<Expr>::new(), [distinct.clone()])?
            .build()?;
        let grouped = input
            .clone()
            .aggregate([col("column1")], [distinct.clone()])?
            .build()?;
        let mixed = input
            .aggregate(Vec::<Expr>::new(), [count(lit(1i64)), distinct])?
            .build()?;
        let config = OptimizerContext::new();
        for runs_locally in [false, true] {
            let scope = Arc::new(AutoDistinctRewrite::new(match runs_locally {
                true => Deployment::SingleProcess,
                false => Deployment::Mesh,
            }));
            let rule = optimizer_rules_for(Some(Arc::clone(&scope)))
                .into_iter()
                .find(|r| r.name() == SingleDistinctToGroupBy::new().name())
                .ok_or_else(|| {
                    datafusion::common::internal_datafusion_err!("missing distinct rewrite")
                })?;
            assert!(rule.rewrite(lone.clone(), &config)?.transformed);
            assert_eq!(
                rule.rewrite(grouped.clone(), &config)?.transformed,
                !runs_locally
            );
            assert_eq!(
                rule.rewrite(mixed.clone(), &config)?.transformed,
                !runs_locally
            );
            scope.record_set(true);
            assert!(rule.rewrite(mixed.clone(), &config)?.transformed);
        }
        Ok(())
    }

    #[test]
    fn a_local_grouped_count_of_distinct_strings_is_rewritten_beside_avg() -> Result<()> {
        use datafusion::functions_aggregate::average::avg;
        use datafusion::functions_aggregate::count::{count, count_distinct};
        use datafusion::logical_expr::{LogicalPlanBuilder, col, lit};
        use datafusion::optimizer::OptimizerContext;

        let input = LogicalPlanBuilder::values(vec![
            vec![lit(1i64), lit("a"), lit(2i64)],
            vec![lit(2i64), lit("b"), lit(3i64)],
        ])?;
        let aggregate = |value: &str| {
            input
                .clone()
                .aggregate(
                    [col("column1")],
                    [
                        count(lit(1i64)),
                        count_distinct(col(value)),
                        avg(col("column3")),
                    ],
                )?
                .build()
        };
        // A query running beside this one turns the rewrite off in the planning state.
        let mut options = datafusion::common::config::ConfigOptions::new();
        options.optimizer.enable_single_distinct_to_group_by = false;
        let config = OptimizerContext::new_with_config_options(Arc::new(options));
        let rule = optimizer_rules_for(Some(Arc::new(AutoDistinctRewrite::new(
            Deployment::SingleProcess,
        ))))
        .into_iter()
        .find(|r| r.name() == SingleDistinctToGroupBy::new().name())
        .ok_or_else(|| datafusion::common::internal_datafusion_err!("missing distinct rewrite"))?;
        let strings = rule.rewrite(aggregate("column2")?, &config)?;
        assert!(strings.transformed);
        let text = strings.data.display_indent().to_string();
        assert!(text.contains("alias1"), "{text}");
        assert!(!rule.rewrite(aggregate("column3")?, &config)?.transformed);
        Ok(())
    }

    #[test]
    fn default_rules_skip_leaf_projection_pushdown() {
        let rules = default_optimizer_rules();
        assert!(
            !rules
                .iter()
                .any(|rule| rule.name() == "push_down_leaf_projections")
        );
    }
}
