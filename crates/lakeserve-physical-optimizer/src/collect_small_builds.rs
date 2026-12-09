use std::sync::Arc;

use datafusion::common::{JoinType, Statistics};
use datafusion::config::ConfigOptions;
use datafusion::error::Result;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_optimizer::{
    ConfigOnlyContext, PhysicalOptimizerContext, PhysicalOptimizerRule,
};
use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::{ExecutionPlan, replace_children_if_necessary};

use crate::statistics::column_groups::{grouped_columns_estimate, repeated_groups};
use crate::statistics::{SessionStatistics, session_statistics, source_column};

/// The bytes a hash table takes for each build row beyond the row's own, as join selection counts
/// them.
const HASH_TABLE_ROW_BYTES: usize = 32;

/// The largest hash table a shared build takes in place of a partitioned one, half the threshold
/// below which a coordinator with workers proposes collecting a build, which this rule leaves to
/// it. Trino replicates a build of up to 100 MB (`join_max_broadcast_table_size`); a shared table
/// is built once, on several threads when it is large, where a replicated one is built on each
/// node.
const MAX_SHARED_TABLE_BYTES: usize = 64 << 20;

/// Collects the build side of an inner, semi or anti hash join that join selection partitioned when
/// the build is small beside its probe: estimated at fewer rows than the probe has in each of its
/// partitions, and with a hash table of at most [`MAX_SHARED_TABLE_BYTES`].
///
/// Join selection collects a build by its size alone. A partitioned join hashes both inputs into
/// partitions; a collected one builds one table that every probe partition shares, and leaves the
/// probe in its scan partitions. Where the build has fewer rows than one probe partition, the build
/// costs less than moving the probe, so the probe decides as much as the build does, as in Trino's
/// choice between a replicated and a partitioned join and as single-node engines with one shared
/// hash table (DuckDB, Umbra) always build. Blanas, Li and Patel ("Design and evaluation of main
/// memory hash join algorithms for multi-core CPUs", SIGMOD 2011) found the shared table at least
/// as fast as partitioning both inputs for builds far smaller than their probes.
///
/// A partitioned join stays where an aggregation above it groups its rows by columns of the build
/// side that its keys cluster (see [`clusters_groups`]): partitioned by the keys, its output holds
/// each group in few partitions, so that the partial aggregation keeps a few rows of each group,
/// where it would keep one in each probe partition. A collected join whose probe its scan's
/// partitions would leave to few threads gains an exchange (see
/// [`crate::scan_partitions::OptimizeScanPartitions`]).
///
/// A session whose thresholds are zero never collects, and this rule then does nothing; on a
/// cluster the thresholds exceed the cap and the coordinator prices each join itself.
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
        let config = context.config_options();
        let partitions = config.execution.target_partitions;
        let optimizer = &config.optimizer;
        if optimizer.hash_join_single_partition_threshold == 0
            || optimizer.hash_join_single_partition_threshold_rows == 0
            || optimizer.hash_join_single_partition_threshold >= MAX_SHARED_TABLE_BYTES
            || partitions < 2
        {
            return Ok(plan);
        }
        let statistics = session_statistics(context);
        collect(plan, None, partitions, &statistics)
    }

    fn name(&self) -> &str {
        "CollectSmallBuilds"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// What an aggregation above a plan groups the plan's rows by.
#[derive(Debug, Clone)]
struct Grouping {
    /// For each expression the aggregation groups by, the output column of the plan whose values
    /// it takes, where it is a column that the plan passes on.
    columns: Vec<Option<usize>>,
    /// The aggregation.
    aggregate: Arc<dyn ExecutionPlan>,
}

impl Grouping {
    /// `self` for the input `child` of `plan`, to which `self` belongs.
    fn below(&self, plan: &dyn ExecutionPlan, child: &Arc<dyn ExecutionPlan>) -> Self {
        let columns = self
            .columns
            .iter()
            .map(|index| {
                source_column(plan, (*index)?)
                    .filter(|(input, _)| Arc::ptr_eq(input, child))
                    .map(|(_, column)| column)
            })
            .collect();
        Self {
            columns,
            aggregate: Arc::clone(&self.aggregate),
        }
    }
}

/// `plan` with its small builds collected. `grouping` tells what an aggregation above `plan`
/// groups its rows by.
fn collect(
    plan: Arc<dyn ExecutionPlan>,
    grouping: Option<&Grouping>,
    partitions: usize,
    statistics: &SessionStatistics<'_>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let own = plan
        .downcast_ref::<AggregateExec>()
        .map(|aggregate| Grouping {
            columns: aggregate
                .group_expr()
                .expr()
                .iter()
                .map(|(expr, _)| expr.downcast_ref::<Column>().map(Column::index))
                .collect(),
            aggregate: Arc::clone(&plan),
        });
    let children = plan.children();
    let mut collected = Vec::with_capacity(children.len());
    let mut build_grouping = None;
    for (position, child) in children.iter().enumerate() {
        // The nearest aggregation decides: below one, its own columns; else those above.
        let below = match (&own, grouping) {
            (Some(own), _) => (position == 0).then(|| own.clone()),
            (None, Some(grouping)) => Some(grouping.below(plan.as_ref(), child)),
            (None, None) => None,
        };
        if position == 0 {
            build_grouping.clone_from(&below);
        } else if let (Some(join), Some(build), Some(probe)) = (
            plan.downcast_ref::<HashJoinExec>(),
            build_grouping.as_mut(),
            below.as_ref(),
        ) {
            // A probe column the join equates with a build key groups like the key.
            for (build_key, probe_key) in join.on() {
                let (Some(build_key), Some(probe_key)) = (
                    build_key.downcast_ref::<Column>(),
                    probe_key.downcast_ref::<Column>(),
                ) else {
                    continue;
                };
                for (column, probe_column) in build.columns.iter_mut().zip(&probe.columns) {
                    if *probe_column == Some(probe_key.index()) {
                        *column = Some(build_key.index());
                    }
                }
            }
        }
        collected.push(collect(
            Arc::clone(child),
            below.as_ref(),
            partitions,
            statistics,
        )?);
    }
    let plan = replace_children_if_necessary(plan, collected)?;
    let Some(join) = plan.downcast_ref::<HashJoinExec>() else {
        return Ok(plan);
    };
    if *join.partition_mode() != PartitionMode::Partitioned
        || !matches!(
            join.join_type(),
            JoinType::Inner
                | JoinType::LeftSemi
                | JoinType::LeftAnti
                | JoinType::RightSemi
                | JoinType::RightAnti
        )
        || join.null_aware
    {
        return Ok(plan);
    }
    let build = statistics.compute(join.left().as_ref())?;
    let probe = statistics.compute(join.right().as_ref())?;
    let (Some(&build_rows), Some(&probe_rows)) =
        (build.num_rows.get_value(), probe.num_rows.get_value())
    else {
        return Ok(plan);
    };
    let Some(bytes) = table_bytes(join.left().as_ref(), &build, build_rows) else {
        return Ok(plan);
    };
    if build_rows.saturating_mul(partitions) > probe_rows
        || bytes > MAX_SHARED_TABLE_BYTES
        || build_grouping.as_ref().map_or(Ok(false), |grouping| {
            clusters_groups(join, grouping, &build, partitions, statistics)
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

/// Whether the partitions of `join`, by its keys, would hold the groups that an aggregation
/// above it makes of its rows in fewer partitions each than the query has, so much that its
/// partial aggregation then keeps at most half the rows it keeps of the probe's partitions, where
/// every group may reach every partition.
///
/// Each grouping set of the aggregation is taken by itself, as a rollup keeps the rows of each.
/// Its groups are the combinations of its columns of the build side that the join's rows reach
/// (Cardenas), times the distinct values of its other expressions, and at most the rows. A group
/// holds the keys of its combination of the build's columns: one where those columns hold the
/// keys, and otherwise its share of the combinations of those columns and the keys among the
/// build's rows, whose statistics are `build`, after the build's filters, which can leave few
/// combinations of the columns they test, each with many keys. A join on an item's key clusters
/// the groups of item names, not the groups of item categories, nor those of the items of the
/// sales of a customer, which hold a key for each row. Sets whose groups are unknown, or no
/// fewer than the rows, gain nothing.
fn clusters_groups(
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
    let rows = rows.max(1);
    let build_rows = build.num_rows.get_value().copied().unwrap_or(rows).max(1);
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
    let build_keys = combinations(join.left(), build, &keys)?.map(|keys| keys.clamp(1, build_rows));
    let (mut shared, mut partitioned) = (0usize, 0usize);
    for set in group_by.groups() {
        let mut columns = vec![];
        let mut others = Some(1usize);
        for (index, null) in set.iter().enumerate() {
            if *null {
                continue;
            }
            match grouping.columns[index] {
                Some(column) => columns.push(column),
                None => {
                    others = others
                        .zip(distinct[index])
                        .map(|(others, distinct)| others.saturating_mul(distinct.max(1)));
                }
            }
        }
        columns.sort_unstable();
        columns.dedup();
        let estimate = match (columns.is_empty(), others) {
            (false, Some(others)) => {
                combinations(join.left(), build, &columns)?.map(|combinations| {
                    let reached = repeated_groups(combinations.clamp(1, build_rows), rows);
                    (reached, others)
                })
            }
            _ => None,
        };
        let Some((reached, others)) = estimate else {
            // The set's groups take as many rows either way.
            let kept = others.map_or(rows, |others| rows.min(others.saturating_mul(partitions)));
            shared = shared.saturating_add(kept);
            partitioned = partitioned.saturating_add(kept);
            continue;
        };
        let groups = reached.saturating_mul(others).clamp(1, rows);
        let keys_per_combination = if keys.iter().all(|key| columns.contains(key)) {
            Some(1)
        } else {
            let mut both = columns.clone();
            both.extend(&keys);
            both.sort_unstable();
            both.dedup();
            match (build_keys, combinations(join.left(), build, &both)?) {
                (Some(build_keys), Some(pairs)) => {
                    let reached_keys = repeated_groups(build_keys, rows) as f64;
                    let pairs = reached_keys * pairs.max(build_keys) as f64 / build_keys as f64;
                    Some((pairs / reached as f64).ceil().max(1.0) as usize)
                }
                _ => None,
            }
        };
        // A group holds no more keys than rows.
        let keys_per_group = keys_per_combination
            .unwrap_or(partitions)
            .min(rows.div_ceil(groups));
        shared = shared.saturating_add(rows.min(groups.saturating_mul(partitions)));
        partitioned = partitioned
            .saturating_add(rows.min(groups.saturating_mul(keys_per_group.min(partitions))));
    }
    Ok(shared >= partitioned.saturating_mul(2))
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

/// The bytes of the hash table of `rows` rows of `plan`: its rows' bytes, or those of its
/// fixed-width columns where the estimate is smaller (a compressed size, such as a file's), and
/// the table's entries; `None` without an estimate of bytes for columns of variable width.
fn table_bytes(plan: &dyn ExecutionPlan, statistics: &Statistics, rows: usize) -> Option<usize> {
    let schema = plan.schema();
    let widths = schema
        .fields()
        .iter()
        .map(|field| field.data_type().primitive_width());
    let fixed = widths.clone().flatten().sum::<usize>().saturating_mul(rows);
    let bytes = match statistics.total_byte_size.get_value() {
        Some(&bytes) => bytes.max(fixed),
        None if widths.clone().all(|width| width.is_some()) => fixed,
        None => return None,
    };
    Some(bytes.saturating_add(rows.saturating_mul(HASH_TABLE_ROW_BYTES)))
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::common::NullEquality;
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
