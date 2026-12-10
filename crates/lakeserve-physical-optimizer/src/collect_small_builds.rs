use std::sync::Arc;

use datafusion::common::Statistics;
use datafusion::config::ConfigOptions;
use datafusion::error::Result;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_optimizer::{
    ConfigOnlyContext, PhysicalOptimizerContext, PhysicalOptimizerRule,
};
use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::{ExecutionPlan, replace_children_if_necessary};

use crate::join_shape::{
    Grouping, GroupingSet, InputSize, SharedBuilds, clusters_groups, shares_build_of,
};
use crate::statistics::column_groups::grouped_columns_estimate;
use crate::statistics::{SessionStatistics, session_statistics};

/// Collects the build side of an inner, semi or anti hash join that join selection partitioned when
/// the build is small beside its probe, as [`SharedBuilds`] tells it.
///
/// A partitioned join stays where an aggregation above it groups its rows by columns of the build
/// side that its keys cluster (see [`clusters_groups`]). A collected join whose probe its scan's
/// partitions would leave to few threads gains an exchange (see
/// [`crate::scan_partitions::OptimizeScanPartitions`]).
#[derive(Debug, Default)]
pub struct CollectSmallBuilds;

impl PhysicalOptimizerRule for CollectSmallBuilds {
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
        let Some(shared) = SharedBuilds::of(context.config_options()) else {
            return Ok(plan);
        };
        let statistics = session_statistics(context);
        collect(plan, None, shared, &statistics)
    }

    fn name(&self) -> &str {
        "CollectSmallBuilds"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// `plan` with its small builds collected. `grouping` tells what an aggregation above `plan`
/// groups its rows by.
fn collect(
    plan: Arc<dyn ExecutionPlan>,
    grouping: Option<&Grouping>,
    shared: SharedBuilds,
    statistics: &SessionStatistics<'_>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let groupings = Grouping::of_children(&plan, grouping);
    let collected = plan
        .children()
        .into_iter()
        .zip(&groupings)
        .map(|(child, below)| collect(Arc::clone(child), below.as_ref(), shared, statistics))
        .collect::<Result<Vec<_>>>()?;
    let plan = replace_children_if_necessary(plan, collected)?;
    let Some(join) = plan.downcast_ref::<HashJoinExec>() else {
        return Ok(plan);
    };
    if *join.partition_mode() != PartitionMode::Partitioned
        || !shares_build_of(*join.join_type(), join.null_aware)
    {
        return Ok(plan);
    }
    let build = statistics.compute(join.left().as_ref())?;
    let probe = statistics.compute(join.right().as_ref())?;
    let Some(&probe_rows) = probe.num_rows.get_value() else {
        return Ok(plan);
    };
    let build_grouping = match groupings.as_slice() {
        [build, probe] => Grouping::of_build(join, build.as_ref(), probe.as_ref()),
        _ => None,
    };
    if !shared.shares(&InputSize::of(join.left().as_ref(), &build), probe_rows)
        || build_grouping.as_ref().map_or(Ok(false), |grouping| {
            clusters_groups_of(join, grouping, &build, shared.partitions, statistics)
        })?
    {
        return Ok(plan);
    }
    Ok(Arc::new(
        join.builder()
            .with_partition_mode(PartitionMode::CollectLeft)
            .build()?,
    ))
}

/// Whether partitioning `join` by its keys clusters the groups of the aggregation of `grouping`
/// above it (see [`clusters_groups`]), where its build side has `build` statistics.
fn clusters_groups_of(
    join: &HashJoinExec,
    grouping: &Grouping,
    build: &Statistics,
    partitions: usize,
    statistics: &SessionStatistics<'_>,
) -> Result<bool> {
    let Some(aggregate) = grouping.aggregate.downcast_ref::<AggregateExec>() else {
        return Ok(false);
    };
    if grouping.columns.iter().all(Option::is_none) {
        return Ok(false);
    }
    let Some(keys) = join
        .on()
        .iter()
        .map(|(key, _)| key.downcast_ref::<Column>().map(Column::index))
        .collect::<Option<Vec<_>>>()
    else {
        return Ok(false);
    };
    let Some(&rows) = statistics
        .compute(join as &dyn ExecutionPlan)?
        .num_rows
        .get_value()
    else {
        return Ok(false);
    };
    let build_rows = build.num_rows.get_value().copied().unwrap_or(rows);
    let input = statistics.compute(aggregate.input().as_ref())?;
    let group_by = aggregate.group_expr();
    // The distinct values of each expression that is not a column of the build side.
    let distinct = group_by
        .expr()
        .iter()
        .map(|(expr, _)| {
            let column = expr.downcast_ref::<Column>()?;
            input
                .column_statistics
                .get(column.index())?
                .distinct_count
                .get_value()
                .copied()
        })
        .collect::<Vec<_>>();
    let sets = GroupingSet::of_sets(group_by.groups(), &grouping.columns, &distinct);
    clusters_groups(rows, build_rows, &keys, &sets, partitions, |columns| {
        combinations(join.left(), build, columns)
    })
}

/// The distinct combinations of output columns `columns` of `plan`, whose rows have
/// `statistics`: a single column's distinct values, and the estimate of an aggregation's groups
/// of several.
fn combinations(
    plan: &Arc<dyn ExecutionPlan>,
    statistics: &Statistics,
    columns: &[usize],
) -> Result<Option<usize>> {
    match columns {
        [index] => Ok(statistics
            .column_statistics
            .get(*index)
            .and_then(|column| column.distinct_count.get_value().copied())),
        _ => grouped_columns_estimate(plan, statistics, columns, false),
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::common::{JoinType, NullEquality};
    use datafusion::physical_plan::aggregates::{AggregateMode, PhysicalGroupBy};

    use super::*;
    use crate::statistics::tests::table;

    fn join(build_rows: usize, probe_rows: usize) -> Arc<dyn ExecutionPlan> {
        let build = table("d", build_rows, &[build_rows, 50]);
        let probe = table("f", probe_rows, &[build_rows, 1000]);
        Arc::new(
            HashJoinExec::try_new(
                build,
                probe,
                vec![(
                    Arc::new(Column::new("d0", 0)) as _,
                    Arc::new(Column::new("f0", 0)) as _,
                )],
                None,
                &JoinType::Inner,
                None,
                PartitionMode::Partitioned,
                NullEquality::NullEqualsNothing,
                false,
            )
            .unwrap(),
        )
    }

    fn mode(plan: Arc<dyn ExecutionPlan>, threshold: usize) -> PartitionMode {
        let mut config = ConfigOptions::default();
        config.execution.target_partitions = 16;
        config.optimizer.hash_join_single_partition_threshold = threshold;
        let plan = CollectSmallBuilds.optimize(plan, &config).unwrap();
        *plan
            .downcast_ref::<HashJoinExec>()
            .unwrap()
            .partition_mode()
    }

    #[test]
    fn builds_with_fewer_rows_than_a_probe_partition_are_collected() {
        // 20,000 rows of 16 bytes and their entries take 960 KB, past nothing but the threshold.
        assert_eq!(
            mode(join(20_000, 10_000_000), 1 << 19),
            PartitionMode::CollectLeft
        );
    }

    #[test]
    fn builds_with_more_rows_than_a_probe_partition_stay_partitioned() {
        assert_eq!(
            mode(join(20_000, 100_000), 1 << 19),
            PartitionMode::Partitioned
        );
    }

    #[test]
    fn builds_past_the_cap_stay_partitioned() {
        // 2,000,000 rows of 16 bytes and their entries take 96 MB.
        assert_eq!(
            mode(join(2_000_000, 100_000_000), 1 << 19),
            PartitionMode::Partitioned
        );
    }

    /// An aggregation by a build's key above its join: partitioned by the key, the join holds each
    /// of the 20,000 groups in one partition, where each of 16 probe partitions would hold them all.
    #[test]
    fn builds_whose_keys_cluster_the_groups_above_stay_partitioned() {
        let aggregated = |plan: Arc<dyn ExecutionPlan>, columns: Vec<(&str, usize)>| {
            let group = PhysicalGroupBy::new_single(
                columns
                    .into_iter()
                    .map(|(column, index)| {
                        (
                            Arc::new(Column::new(column, index)) as _,
                            column.to_string(),
                        )
                    })
                    .collect(),
            );
            let schema = plan.schema();
            Arc::new(
                AggregateExec::try_new(AggregateMode::Single, group, vec![], vec![], plan, schema)
                    .unwrap(),
            ) as Arc<dyn ExecutionPlan>
        };
        let mode_below = |plan: Arc<dyn ExecutionPlan>| {
            let mut config = ConfigOptions::default();
            config.execution.target_partitions = 16;
            config.optimizer.hash_join_single_partition_threshold = 1 << 19;
            let plan = CollectSmallBuilds.optimize(plan, &config).unwrap();
            *plan.children()[0]
                .downcast_ref::<HashJoinExec>()
                .unwrap()
                .partition_mode()
        };
        // Grouped by the build's key, or by the probe's column equal to it.
        assert_eq!(
            mode_below(aggregated(join(20_000, 10_000_000), vec![("d0", 0)])),
            PartitionMode::Partitioned
        );
        assert_eq!(
            mode_below(aggregated(join(20_000, 10_000_000), vec![("f0", 2)])),
            PartitionMode::Partitioned
        );
        // Grouped by a probe column of its own.
        assert_eq!(
            mode_below(aggregated(join(20_000, 10_000_000), vec![("f1", 3)])),
            PartitionMode::CollectLeft
        );
        // Grouped by the key and by a probe column whose values make as many groups as rows.
        assert_eq!(
            mode_below(aggregated(
                join(20_000, 10_000_000),
                vec![("d0", 0), ("f1", 3)]
            )),
            PartitionMode::CollectLeft
        );
    }

    #[test]
    fn sessions_that_never_collect_keep_their_partitioned_joins() {
        assert_eq!(
            mode(join(20_000, 10_000_000), 0),
            PartitionMode::Partitioned
        );
    }
}
