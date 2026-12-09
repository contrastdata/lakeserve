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

use crate::statistics::column_groups::{repeated_groups, table_combinations};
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
        collect(plan, &Grouping::default(), partitions, &statistics)
    }

    fn name(&self) -> &str {
        "CollectSmallBuilds"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// What an aggregation above a plan groups the plan's rows by: output columns of the plan, and
/// the aggregation, whose estimate tells its groups.
#[derive(Debug, Clone, Default)]
struct Grouping {
    columns: Vec<usize>,
    /// Whether `columns` are all the aggregation groups by.
    complete: bool,
    aggregate: Option<Arc<dyn ExecutionPlan>>,
}

/// `plan` with its small builds collected. `grouping` tells what an aggregation above `plan`
/// groups its rows by.
fn collect(
    plan: Arc<dyn ExecutionPlan>,
    grouping: &Grouping,
    partitions: usize,
    statistics: &SessionStatistics<'_>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let own = match plan.downcast_ref::<AggregateExec>() {
        Some(aggregate) => {
            let exprs = aggregate.group_expr().expr();
            let columns: Vec<usize> = exprs
                .iter()
                .filter_map(|(expr, _)| expr.downcast_ref::<Column>().map(Column::index))
                .collect();
            Some(Grouping {
                complete: columns.len() == exprs.len(),
                columns,
                aggregate: Some(Arc::clone(&plan)),
            })
        }
        None => None,
    };
    let children = plan.children();
    let mut collected = Vec::with_capacity(children.len());
    let mut build_grouping = Grouping::default();
    for (position, child) in children.iter().enumerate() {
        // The nearest aggregation decides: below one, its own columns; else those above.
        let below = match &own {
            Some(own) if position == 0 => own.clone(),
            Some(_) => Grouping::default(),
            None => {
                let columns: Vec<usize> = grouping
                    .columns
                    .iter()
                    .filter_map(|&index| {
                        source_column(plan.as_ref(), index)
                            .filter(|(input, _)| Arc::ptr_eq(input, child))
                            .map(|(_, column)| column)
                    })
                    .collect();
                Grouping {
                    complete: grouping.complete && columns.len() == grouping.columns.len(),
                    columns,
                    aggregate: grouping.aggregate.clone(),
                }
            }
        };
        if position == 0 {
            build_grouping = below.clone();
        } else if let Some(join) = plan.downcast_ref::<HashJoinExec>() {
            // A probe column the join equates with a build key groups like the key.
            for (build_key, probe_key) in join.on() {
                if let (Some(build_key), Some(probe_key)) = (
                    build_key.downcast_ref::<Column>(),
                    probe_key.downcast_ref::<Column>(),
                ) && below.columns.contains(&probe_key.index())
                {
                    build_grouping.columns.push(build_key.index());
                    build_grouping.aggregate = below.aggregate.clone();
                }
            }
            build_grouping.complete = build_grouping.complete && below.columns.is_empty();
        }
        collected.push(collect(Arc::clone(child), &below, partitions, statistics)?);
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
        || clusters_groups(join, &build_grouping, build_rows, partitions, statistics)?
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
/// above it makes of its rows by `grouping`'s columns of its build side in fewer partitions each
/// than the query has, so much that its partial aggregation then keeps at most half the rows it
/// keeps of the probe's partitions, where every group may reach every partition.
///
/// A group holds one key where its columns hold the keys. Otherwise, where the columns and the
/// keys are all of one table, the join's rows reach the keys that as many rows of the table
/// would (Cardenas), each with as many groups as the table holds for each key, and a group holds
/// its share of those pairs: a join on an item's key clusters the groups of item names, not the
/// groups of item categories, nor those of the items of the sales of a customer, which hold a
/// key for each row.
fn clusters_groups(
    join: &HashJoinExec,
    grouping: &Grouping,
    build_rows: usize,
    partitions: usize,
    statistics: &SessionStatistics<'_>,
) -> Result<bool> {
    let mut columns = grouping.columns.clone();
    columns.sort_unstable();
    columns.dedup();
    let (Some(aggregate), false) = (&grouping.aggregate, columns.is_empty()) else {
        return Ok(false);
    };
    let Some(&groups) = statistics.compute(aggregate.as_ref())?.num_rows.get_value() else {
        return Ok(false);
    };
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
    // The combinations of the build's grouped columns that the join's rows reach, which their
    // table counts, are the aggregation's groups where it groups by them alone, and the fewest it
    // makes where it groups by other columns too.
    let reached = table_combinations(join.left(), &columns)?
        .map(|combinations| repeated_groups(combinations.max(1), rows));
    let holds_keys = keys.iter().all(|key| columns.contains(key));
    let groups = match reached {
        Some(reached) if grouping.complete => reached.min(groups),
        Some(reached) => reached,
        // Without the combinations its table counts, only the aggregation's estimate tells the
        // groups, which is no bound on the keys each holds.
        None if holds_keys => groups,
        None => return Ok(false),
    }
    .clamp(1, rows.max(1));
    let keys_per_group = if holds_keys {
        1
    } else {
        let mut both = columns.clone();
        both.extend(&keys);
        both.sort_unstable();
        both.dedup();
        let (Some(table_keys), Some(table_pairs)) = (
            table_combinations(join.left(), &keys)?,
            table_combinations(join.left(), &both)?,
        ) else {
            return Ok(false);
        };
        // The join's rows reach no more keys than its build side has rows.
        let reached = repeated_groups(table_keys.max(1), rows).min(build_rows.max(1)) as f64;
        let pairs = (reached * table_pairs as f64 / table_keys.max(1) as f64).min(rows as f64);
        (pairs / groups as f64).ceil().max(1.0) as usize
    };
    let shared = rows.min(groups.saturating_mul(partitions));
    let partitioned = rows.min(groups.saturating_mul(keys_per_group.min(partitions)));
    Ok(shared >= partitioned.saturating_mul(2))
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
        let aggregated = |plan: Arc<dyn ExecutionPlan>, column: &str, index: usize| {
            let group = PhysicalGroupBy::new_single(vec![(
                Arc::new(Column::new(column, index)) as _,
                column.to_string(),
            )]);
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
            mode_below(aggregated(join(20_000, 10_000_000), "d0", 0)),
            PartitionMode::Partitioned
        );
        assert_eq!(
            mode_below(aggregated(join(20_000, 10_000_000), "f0", 2)),
            PartitionMode::Partitioned
        );
        // Grouped by a probe column of its own.
        assert_eq!(
            mode_below(aggregated(join(20_000, 10_000_000), "f1", 3)),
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
