use std::sync::Arc;

use datafusion::common::Result;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::config::ConfigOptions;
use datafusion::physical_optimizer::filter_pushdown::FilterPushdown;
use datafusion::physical_optimizer::{
    ConfigOnlyContext, PhysicalOptimizerContext, PhysicalOptimizerRule,
};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::filter_pushdown::{ChildPushdownResult, FilterPushdownPhase};

mod extrema;
pub use extrema::prune_extrema;

#[derive(Debug)]
pub struct PostFilterPushdown;

impl PhysicalOptimizerRule for PostFilterPushdown {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.optimize_with_context(plan, &ConfigOnlyContext::new(config))
    }

    fn optimize_with_context(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        context: &dyn PhysicalOptimizerContext,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let config = context.config_options();
        let plan = if config.optimizer.enable_aggregate_dynamic_filter_pushdown {
            suppress_multi_aggregate_filters(plan, config)?
        } else {
            plan
        };
        let plan = FilterPushdown::new_post_optimization().optimize(plan, config)?;
        let plan = crate::mixed_numeric::specialize(plan, config)?;
        // Once the dynamic filters reach their scans: which joins' key summaries prune them, and
        // the order in which each scan measures them.
        let plan = crate::key_summaries::keep_pruning_summaries(plan, config)?;
        let statistics = crate::statistics::session_statistics(context);
        crate::dynamic_filter_order::order_dynamic_filters(plan, &statistics, config)
    }

    fn name(&self) -> &str {
        "FilterPushdown(Post)"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// Keep single-bound pruning independent of other aggregates in the plan.
///
/// DataFusion fixed the NULL-bound race (apache/datafusion#25579), but maintaining
/// several shared bounds and evaluating their disjunction can still cost more than
/// the scan saves, especially with many partitions or missing file statistics.
/// Decline that producer before pushdown, using AggregateExec's own cleanup for
/// a child that took no filters. Local preparation can restore it once it
/// knows the scan's queue and that the query needs to run (see [`prune_extrema`]).
fn suppress_multi_aggregate_filters(
    plan: Arc<dyn ExecutionPlan>,
    config: &ConfigOptions,
) -> Result<Arc<dyn ExecutionPlan>> {
    plan.transform_up(|node| {
        let Some(aggregate) = node.downcast_ref::<AggregateExec>() else {
            return Ok(Transformed::no(node));
        };
        if aggregate.aggr_expr().len() <= 1 || aggregate.dynamic_expressions_produced().is_empty() {
            return Ok(Transformed::no(node));
        }
        let result = aggregate.handle_child_pushdown_result(
            FilterPushdownPhase::Post,
            ChildPushdownResult {
                parent_filters: vec![],
                self_filters: vec![vec![]],
            },
            config,
        )?;
        Ok(match result.updated_node {
            Some(updated) => Transformed::yes(updated),
            None => Transformed::no(node),
        })
    })
    .data()
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::common::stats::Precision;
    use datafusion::common::{ColumnStatistics, ScalarValue, Statistics};
    use datafusion::datasource::physical_plan::{FileScanConfigBuilder, ParquetSource};
    use datafusion::datasource::source::DataSourceExec;
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion::functions_aggregate::min_max::{max_udaf, min_udaf};
    use datafusion::physical_expr::aggregate::AggregateExprBuilder;
    use datafusion::physical_expr::expressions::col;
    use datafusion::physical_plan::aggregates::{AggregateMode, PhysicalGroupBy};
    use datafusion_datasource::file_groups::FileGroup;
    use datafusion_datasource::{PartitionedFile, ScanCost};
    use lakeserve_common_datafusion::scan::RowGroupStatistics;

    use super::*;

    fn aggregate_plan(multiple: bool, groups: Vec<FileGroup>) -> Result<Arc<dyn ExecutionPlan>> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("v", DataType::Int64, true),
            Field::new("w", DataType::Int64, true),
        ]));
        let source = Arc::new(ParquetSource::new(Arc::clone(&schema)));
        let scan = FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), source)
            .with_file_groups(groups)
            .build();
        let functions = if multiple {
            vec![(min_udaf(), "v"), (max_udaf(), "w")]
        } else {
            vec![(min_udaf(), "v")]
        };
        let aggregates = functions
            .into_iter()
            .map(|(function, column)| {
                let name = function.name().to_string();
                AggregateExprBuilder::new(function, vec![col(column, &schema)?])
                    .schema(Arc::clone(&schema))
                    .alias(name)
                    .build()
                    .map(Arc::new)
            })
            .collect::<Result<Vec<_>>>()?;
        let filters = vec![None; aggregates.len()];
        Ok(Arc::new(AggregateExec::try_new(
            AggregateMode::Partial,
            PhysicalGroupBy::new_single(vec![]),
            aggregates,
            filters,
            DataSourceExec::from_data_source(scan),
            schema,
        )?))
    }

    fn unit(i: i64, rows: usize, overlap: bool) -> PartitionedFile {
        let column = |lo, hi| {
            ColumnStatistics::new_unknown()
                .with_min_value(Precision::Inexact(ScalarValue::Int64(Some(lo))))
                .with_max_value(Precision::Inexact(ScalarValue::Int64(Some(hi))))
        };
        let low = 100 * i;
        let second = if overlap {
            column(0, 3199)
        } else {
            column(low, low + 99)
        };
        let stats = Statistics {
            num_rows: Precision::Exact(rows),
            total_byte_size: Precision::Absent,
            column_statistics: vec![column(low, low + 99), second],
        };
        PartitionedFile::new(format!("{i}.parquet"), 1 << 20)
            .with_extension(RowGroupStatistics(Arc::new(stats)))
    }

    // Eight streams of 32 row groups, each with bounds inherited from its file.
    fn groups(rows: usize, overlap: bool) -> Vec<FileGroup> {
        (0..8)
            .map(|g| {
                FileGroup::new(
                    (0..32)
                        .map(|i| unit(i, rows, overlap).with_range(g * 1024, (g + 1) * 1024))
                        .collect(),
                )
            })
            .collect()
    }

    #[test]
    fn disjunction_needs_queued_work_that_no_bound_can_improve() -> Result<()> {
        let mut config = ConfigOptions::default();
        config.execution.target_partitions = 8;
        let pushed = |config: &ConfigOptions, groups| -> Result<bool> {
            let plan = PostFilterPushdown.optimize(aggregate_plan(true, groups)?, config)?;
            assert!(plan.dynamic_expressions_produced().is_empty());
            let plan = prune_extrema(plan, config)?;
            Ok(!plan.dynamic_expressions_produced().is_empty())
        };
        assert!(pushed(&config, groups(16384, false))?);
        assert!(!pushed(&config, groups(16384, true))?);
        assert!(!pushed(&config, groups(64, false))?);
        let mut missing = groups(16384, false);
        missing.push(FileGroup::new(vec![PartitionedFile::new("unknown", 1)]));
        assert!(!pushed(&config, missing)?);
        config.execution.target_partitions = 192;
        assert!(!pushed(&config, groups(16384, false))?);
        config.execution.target_partitions = 8;
        config.execution.enable_file_stream_work_stealing = false;
        assert!(!pushed(&config, groups(16384, false))?);
        config.execution.enable_file_stream_work_stealing = true;
        config.optimizer.enable_aggregate_dynamic_filter_pushdown = false;
        assert!(!pushed(&config, groups(16384, false))?);
        Ok(())
    }

    #[test]
    fn saving_many_cheap_reads_may_save_little_of_the_scan() -> Result<()> {
        let mut config = ConfigOptions::default();
        config.execution.target_partitions = 2;
        let pushed = |first_cost| -> Result<bool> {
            let files = [0, 15]
                .into_iter()
                .chain(1..15)
                .map(|i| {
                    unit(i, 16384, false).with_extension(ScanCost(if i == 0 {
                        first_cost
                    } else {
                        1
                    }))
                })
                .collect();
            let plan = aggregate_plan(true, vec![FileGroup::new(files)])?;
            let plan = PostFilterPushdown.optimize(plan, &config)?;
            let plan = prune_extrema(plan, &config)?;
            Ok(!plan.dynamic_expressions_produced().is_empty())
        };
        assert!(pushed(1)?);
        assert!(!pushed(20)?);
        Ok(())
    }

    #[test]
    fn a_late_bound_cannot_save_reads_in_flight() -> Result<()> {
        let mut config = ConfigOptions::default();
        config.execution.target_partitions = 2;
        // The high endpoint in unit 15 is needed to rule out unit 14's
        // range. Counting all 16 repeats as savings would meet the half-scan
        // threshold, but several will be open before that bound is known.
        let files = (0..16)
            .chain(std::iter::repeat_n(14, 16))
            .enumerate()
            .map(|(i, value)| {
                unit(value, 16384, false).with_range(i as i64 * 1024, (i as i64 + 1) * 1024)
            })
            .collect();
        let plan = aggregate_plan(true, vec![FileGroup::new(files)])?;
        let plan = PostFilterPushdown.optimize(plan, &config)?;
        let plan = prune_extrema(plan, &config)?;
        assert!(plan.dynamic_expressions_produced().is_empty());
        Ok(())
    }

    #[test]
    fn multi_aggregate_filters_without_statistics_are_not_pushed_down() -> Result<()> {
        let plan = PostFilterPushdown
            .optimize(aggregate_plan(true, vec![])?, &ConfigOptions::default())?;
        assert!(plan.dynamic_expressions_produced().is_empty());
        Ok(())
    }

    #[test]
    fn explicit_disable_is_respected_for_single_aggregates() -> Result<()> {
        let mut config = ConfigOptions::default();
        config.optimizer.enable_aggregate_dynamic_filter_pushdown = false;
        let plan = PostFilterPushdown.optimize(aggregate_plan(false, vec![])?, &config)?;
        assert!(plan.dynamic_expressions_produced().is_empty());
        Ok(())
    }

    #[test]
    fn single_aggregate_filters_remain_enabled() -> Result<()> {
        let plan = PostFilterPushdown
            .optimize(aggregate_plan(false, vec![])?, &ConfigOptions::default())?;
        assert_eq!(plan.dynamic_expressions_produced().len(), 1);
        Ok(())
    }
}
