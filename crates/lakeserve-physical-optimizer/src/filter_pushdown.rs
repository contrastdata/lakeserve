use std::sync::Arc;

use datafusion::common::Result;
use datafusion::common::stats::Precision;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::config::ConfigOptions;
use datafusion::datasource::physical_plan::FileSource;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_optimizer::filter_pushdown::FilterPushdown;
use datafusion::physical_optimizer::{
    ConfigOnlyContext, PhysicalOptimizerContext, PhysicalOptimizerRule,
};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::filter_pushdown::{ChildPushdownResult, FilterPushdownPhase};
use datafusion::physical_plan::joins::{HashJoinExec, NestedLoopJoinExec, PartitionMode};
use lakeserve_common_datafusion::scan::parquet_scan;

mod extrema;
pub use extrema::prune_extrema;

/// Bound both the file a filter could avoid opening and the decoded keys
/// the join would otherwise hash. A dictionary can fit many megabytes of
/// string keys into a file of just a few kilobytes.
const MAX_PROBE_BYTES: usize = 64 << 10;

fn bounded_keys(join: &HashJoinExec, rows: usize) -> bool {
    let schema = join.right().schema();
    let width = join.on().iter().try_fold(0usize, |sum, (_, key)| {
        let column = key.downcast_ref::<Column>()?;
        let field = schema.fields().get(column.index())?;
        sum.checked_add(field.data_type().primitive_width()?)
    });
    width.is_some_and(|bytes| rows.saturating_mul(bytes) <= MAX_PROBE_BYTES)
}

/// A join filter costs a build, propagation and a scan predicate even
/// when the probe fits in one batch. The option applies to the entire
/// pass, so every hash join must meet the same bounds.
fn small_local_probes(plan: &Arc<dyn ExecutionPlan>, batch_size: usize) -> Result<bool> {
    let mut found = false;
    let keep = plan.exists(|node| {
        let Some(join) = node.downcast_ref::<HashJoinExec>() else {
            // Nested loop joins use this same option to route parent filters.
            return Ok(node.is::<NestedLoopJoinExec>());
        };
        found = true;
        let Some((scan, source)) = parquet_scan(join.right()) else {
            return Ok(true);
        };
        let mut files = scan.file_groups.iter().flat_map(|group| group.iter());
        let Some(file) = files.next() else {
            return Ok(true);
        };
        if *join.partition_mode() != PartitionMode::CollectLeft
            || scan.object_store_url != ObjectStoreUrl::local_filesystem()
            || files.next().is_some()
            || file.range.is_some()
            || file.object_meta.size > MAX_PROBE_BYTES as u64
            // Rejecting a row group can avoid evaluating the scan predicate over
            // arbitrarily large decoded values, even with a small fixed-width key.
            || source.filter().is_some()
        {
            return Ok(true);
        }
        let rows = file
            .statistics
            .as_ref()
            .map_or_else(|| scan.statistics().num_rows, |s| s.num_rows);
        Ok(!matches!(rows, Precision::Exact(n) if n <= batch_size && bounded_keys(join, n)))
    })?;
    Ok(found && !keep)
}

#[derive(Debug, Default)]
pub struct PostFilterPushdown {
    pub skip_small_join_filters: bool,
}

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
        let pushdown = FilterPushdown::new_post_optimization();
        let plan = if self.skip_small_join_filters
            && config.optimizer.enable_join_dynamic_filter_pushdown
            && small_local_probes(&plan, config.execution.batch_size.get())?
        {
            let mut options = config.clone();
            options.optimizer.enable_join_dynamic_filter_pushdown = false;
            pushdown.optimize(plan, &options)?
        } else {
            pushdown.optimize(plan, config)?
        };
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
/// a child that took no filters. Preparation can restore it once it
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
    use datafusion::common::{ColumnStatistics, JoinType, NullEquality, ScalarValue, Statistics};
    use datafusion::datasource::physical_plan::{FileScanConfigBuilder, ParquetSource};
    use datafusion::datasource::source::DataSourceExec;
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion::functions_aggregate::min_max::{max_udaf, min_udaf};
    use datafusion::physical_expr::PhysicalExpr;
    use datafusion::physical_expr::aggregate::AggregateExprBuilder;
    use datafusion::physical_expr::expressions::{CastExpr, IsNotNullExpr, col};
    use datafusion::physical_plan::aggregates::{AggregateMode, PhysicalGroupBy};
    use datafusion::physical_plan::union::UnionExec;
    use datafusion_datasource::file_groups::FileGroup;
    use datafusion_datasource::{PartitionedFile, ScanCost};
    use lakeserve_common_datafusion::scan::RowGroupStatistics;

    use super::*;

    fn probe(files: Vec<PartitionedFile>, url: ObjectStoreUrl) -> Arc<dyn ExecutionPlan> {
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        let source = Arc::new(ParquetSource::new(schema));
        let mut builder = FileScanConfigBuilder::new(url, source);
        for file in files {
            builder = builder.with_file(file);
        }
        DataSourceExec::from_data_source(builder.build())
    }

    fn file(rows: Precision<usize>, size: u64) -> PartitionedFile {
        let schema = Schema::new(vec![Field::new("k", DataType::Int64, false)]);
        let mut stats = Statistics::new_unknown(&schema);
        stats.num_rows = rows;
        PartitionedFile::new("p", size).with_statistics(Arc::new(stats))
    }

    fn join(
        probe_side: Arc<dyn ExecutionPlan>,
        mode: PartitionMode,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(HashJoinExec::try_new(
            Arc::clone(&probe_side),
            probe_side,
            vec![(Arc::new(Column::new("k", 0)), Arc::new(Column::new("k", 0)))],
            None,
            &JoinType::Inner,
            None,
            mode,
            NullEquality::NullEqualsNothing,
            false,
        )?))
    }

    #[test]
    fn bounded_local_probes_only() -> Result<()> {
        let local = ObjectStoreUrl::local_filesystem();
        let small = || file(Precision::Exact(32), MAX_PROBE_BYTES as u64);
        let scan = || probe(vec![small()], local.clone());
        let collect = |p| join(p, PartitionMode::CollectLeft);
        assert!(!small_local_probes(&scan(), 32)?);
        assert!(small_local_probes(&collect(scan())?, 32)?);
        assert!(!small_local_probes(&collect(scan())?, 31)?);
        assert!(!small_local_probes(
            &join(scan(), PartitionMode::Partitioned)?,
            32
        )?);
        let mut slice = small();
        slice.range = Some(datafusion::datasource::listing::FileRange { start: 0, end: 16 });
        for p in [
            probe(vec![], local.clone()),
            probe(vec![small()], ObjectStoreUrl::parse("s3://example")?),
            probe(vec![small(), small()], local.clone()),
            probe(vec![slice], local.clone()),
            probe(vec![file(Precision::Inexact(2), 1)], local.clone()),
            probe(vec![file(Precision::Absent, 1)], local.clone()),
            probe(
                vec![file(Precision::Exact(1), MAX_PROBE_BYTES as u64 + 1)],
                local.clone(),
            ),
        ] {
            let other = collect(p)?;
            assert!(!small_local_probes(&other, 32)?);
            let mixed = UnionExec::try_new(vec![collect(scan())?, other])?;
            assert!(!small_local_probes(&mixed, 32)?);
        }
        Ok(())
    }

    #[test]
    fn a_probe_predicate_keeps_the_join_filter_even_on_a_small_file() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("payload", DataType::Utf8View, true),
        ]));
        let source = ParquetSource::new(Arc::clone(&schema))
            .with_predicate(Arc::new(IsNotNullExpr::new(col("payload", &schema)?)))
            .with_pushdown_filters(true);
        let mut stats = Statistics::new_unknown(&schema);
        stats.num_rows = Precision::Exact(32);
        let file = PartitionedFile::new("p", 512).with_statistics(Arc::new(stats));
        let scan = FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), Arc::new(source))
            .with_file(file)
            .build();
        let plan = join(
            DataSourceExec::from_data_source(scan),
            PartitionMode::CollectLeft,
        )?;
        assert!(!small_local_probes(&plan, 32)?);
        let rule = PostFilterPushdown {
            skip_small_join_filters: true,
        };
        let result = rule.optimize(plan, &ConfigOptions::default())?;
        assert!(!result.dynamic_expressions_produced().is_empty());
        Ok(())
    }

    #[test]
    fn nested_loop_in_another_branch_keeps_pushdown() -> Result<()> {
        let scan = || {
            probe(
                vec![file(Precision::Exact(32), 512)],
                ObjectStoreUrl::local_filesystem(),
            )
        };
        let hash = join(scan(), PartitionMode::CollectLeft)?;
        assert!(small_local_probes(&hash, 32)?);
        let nested = NestedLoopJoinExec::try_new(scan(), scan(), None, &JoinType::Inner, None)?;
        let mixed = UnionExec::try_new(vec![hash, Arc::new(nested)])?;
        assert!(!small_local_probes(&mixed, 32)?);
        Ok(())
    }

    #[test]
    fn small_file_with_expensive_keys_keeps_filter() -> Result<()> {
        for (kind, rows) in [
            (DataType::Utf8View, 32),
            (DataType::Int64, MAX_PROBE_BYTES / 8 + 1),
        ] {
            let schema = Arc::new(Schema::new(vec![Field::new("k", kind, false)]));
            let source = Arc::new(ParquetSource::new(Arc::clone(&schema)));
            let mut stats = Statistics::new_unknown(&schema);
            stats.num_rows = Precision::Exact(rows);
            let file = PartitionedFile::new("compressed", 1024).with_statistics(Arc::new(stats));
            let scan = FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), source)
                .with_file(file)
                .build();
            let plan = join(
                DataSourceExec::from_data_source(scan),
                PartitionMode::CollectLeft,
            )?;
            assert!(!small_local_probes(&plan, rows)?);
        }
        Ok(())
    }

    #[test]
    fn key_budget_counts_every_key_and_rejects_expressions() -> Result<()> {
        let scan = probe(
            vec![file(Precision::Exact(32), 512)],
            ObjectStoreUrl::local_filesystem(),
        );
        let build = |key: Arc<dyn PhysicalExpr>, copies| {
            HashJoinExec::try_new(
                Arc::clone(&scan),
                Arc::clone(&scan),
                vec![(Arc::clone(&key), key); copies],
                None,
                &JoinType::Inner,
                None,
                PartitionMode::CollectLeft,
                NullEquality::NullEqualsNothing,
                false,
            )
        };
        let key = col("k", &scan.schema())?;
        let pair = build(Arc::clone(&key), 2)?;
        assert!(bounded_keys(&pair, MAX_PROBE_BYTES / 16));
        assert!(!bounded_keys(&pair, MAX_PROBE_BYTES / 16 + 1));
        let cast = build(Arc::new(CastExpr::new(key, DataType::Float64, None)), 1)?;
        assert!(!bounded_keys(&cast, 1));
        Ok(())
    }

    #[test]
    fn small_join_preserves_session_and_large_join_keeps_filter() -> Result<()> {
        let mut config = ConfigOptions::new();
        config.optimizer.enable_join_dynamic_filter_pushdown = true;
        let plan = |size| {
            join(
                probe(
                    vec![file(Precision::Exact(10), size)],
                    ObjectStoreUrl::local_filesystem(),
                ),
                PartitionMode::CollectLeft,
            )
        };
        let filtered = |p: Arc<dyn ExecutionPlan>| {
            p.exists(|n| {
                Ok(n.downcast_ref::<HashJoinExec>()
                    .is_some_and(|j| !j.dynamic_expressions_produced().is_empty()))
            })
        };
        let rule = PostFilterPushdown {
            skip_small_join_filters: true,
        };
        let apply = |p| rule.optimize(p, &config);
        assert!(filtered(
            PostFilterPushdown::default().optimize(plan(512)?, &config)?
        )?);
        assert!(!filtered(apply(plan(512)?)?)?);
        assert!(config.optimizer.enable_join_dynamic_filter_pushdown);
        assert!(filtered(apply(plan(MAX_PROBE_BYTES as u64 + 1)?)?)?);
        config.optimizer.enable_join_dynamic_filter_pushdown = false;
        assert!(!filtered(
            rule.optimize(plan(MAX_PROBE_BYTES as u64 + 1)?, &config)?
        )?);
        Ok(())
    }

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

    fn unit_stats(i: i64, rows: usize, overlap: bool) -> Arc<Statistics> {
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
        Arc::new(Statistics {
            num_rows: Precision::Exact(rows),
            total_byte_size: Precision::Absent,
            column_statistics: vec![column(low, low + 99), second],
        })
    }

    fn unit(i: i64, rows: usize, overlap: bool) -> PartitionedFile {
        PartitionedFile::new(format!("{i}.parquet"), 1 << 20)
            .with_extension(RowGroupStatistics(unit_stats(i, rows, overlap)))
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
            let plan =
                PostFilterPushdown::default().optimize(aggregate_plan(true, groups)?, config)?;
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
    fn placed_files_need_bounds_for_the_work_this_worker_keeps() -> Result<()> {
        use datafusion::datasource::physical_plan::parquet::{
            ParquetAccessPlan, ParquetRowSelection,
        };
        use datafusion::parquet::arrow::arrow_reader::RowSelector;
        use lakeserve_common_datafusion::scan::{ScanPart, Steered};

        let mut config = ConfigOptions::default();
        config.execution.target_partitions = 2;
        let pushed = |files| -> Result<bool> {
            let input = aggregate_plan(true, vec![FileGroup::new(files)])?;
            let plan = PostFilterPushdown::default().optimize(input, &config)?;
            let plan = prune_extrema(plan, &config)?;
            Ok(!plan.dynamic_expressions_produced().is_empty())
        };
        // As decoded on a worker, only file statistics and ranges survive.
        let files = |order: Vec<i64>| {
            order
                .into_iter()
                .map(|i| {
                    PartitionedFile::new(format!("{i}.parquet"), 1 << 20)
                        .with_range(0, 1 << 20)
                        .with_statistics(unit_stats(i, 16384, false))
                })
                .collect::<Vec<_>>()
        };
        let early = files([0, 15].into_iter().chain(1..15).collect());
        assert!(pushed(early.clone())?);
        assert!(!pushed(files((0..16).collect()))?);
        assert!(!pushed(early[..6].to_vec())?);
        let mut missing = early.clone();
        missing[1].statistics = None;
        assert!(!pushed(missing)?);
        for changed in [
            early[1].clone().with_range(1, 1 << 20),
            early[1].clone().with_range(0, (1 << 20) - 1),
            early[1]
                .clone()
                .with_extension(ParquetAccessPlan::new_none(1)),
            early[1].clone().with_extension(ParquetRowSelection::new(
                vec![RowSelector::skip(16384)].into(),
            )),
            early[1].clone().with_extension(ScanPart {
                index: 0,
                of: 2,
                together: true,
            }),
            early[1]
                .clone()
                .with_extension(Steered { scan: 1, task: 2 }),
        ] {
            let mut copy = early.clone();
            copy[1] = changed;
            assert!(!pushed(copy)?);
        }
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
            let plan = PostFilterPushdown::default().optimize(plan, &config)?;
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
        let plan = PostFilterPushdown::default().optimize(plan, &config)?;
        let plan = prune_extrema(plan, &config)?;
        assert!(plan.dynamic_expressions_produced().is_empty());
        Ok(())
    }

    #[test]
    fn multi_aggregate_filters_without_statistics_are_not_pushed_down() -> Result<()> {
        let plan = PostFilterPushdown::default()
            .optimize(aggregate_plan(true, vec![])?, &ConfigOptions::default())?;
        assert!(plan.dynamic_expressions_produced().is_empty());
        Ok(())
    }

    #[test]
    fn explicit_disable_is_respected_for_single_aggregates() -> Result<()> {
        let mut config = ConfigOptions::default();
        config.optimizer.enable_aggregate_dynamic_filter_pushdown = false;
        let plan =
            PostFilterPushdown::default().optimize(aggregate_plan(false, vec![])?, &config)?;
        assert!(plan.dynamic_expressions_produced().is_empty());
        Ok(())
    }

    #[test]
    fn single_aggregate_filters_remain_enabled() -> Result<()> {
        let plan = PostFilterPushdown::default()
            .optimize(aggregate_plan(false, vec![])?, &ConfigOptions::default())?;
        assert_eq!(plan.dynamic_expressions_produced().len(), 1);
        Ok(())
    }
}
