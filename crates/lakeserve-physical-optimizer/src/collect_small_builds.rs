use std::sync::Arc;

use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{JoinType, Statistics};
use datafusion::config::ConfigOptions;
use datafusion::error::Result;
use datafusion::physical_optimizer::{
    ConfigOnlyContext, PhysicalOptimizerContext, PhysicalOptimizerRule,
};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};

use crate::statistics::session_statistics;

/// The bytes a hash table takes for each build row beyond the row's own, as join selection counts
/// them.
const HASH_TABLE_ROW_BYTES: usize = 32;

/// The largest hash table a shared build takes in place of a partitioned one: DataFusion's default
/// threshold for collecting a build. A partitioned join sends each key's rows to one partition, so
/// an aggregation above it on the build's columns meets each group in one partition; past a few
/// MiB, a build holds enough keys that meeting every group in every partition, and probing a table
/// beyond the cores' caches, cost more than moving the probe.
const MAX_SHARED_TABLE_BYTES: usize = 4 << 20;

/// Collects the build side of an inner, semi or anti hash join that join selection partitioned when
/// the build is small beside its probe: estimated at fewer rows than the probe has in each of its
/// partitions, and with a hash table of at most [`MAX_SHARED_TABLE_BYTES`].
///
/// Join selection collects a build by its size alone. A partitioned join hashes both inputs into
/// partitions; a collected one builds one table, on several threads when it is large, that every
/// probe partition shares, and leaves the probe in its scan partitions. Where the build has fewer
/// rows than one probe partition, the build costs less than moving the probe, so the probe decides
/// as much as the build does, as in Trino's choice between a replicated and a partitioned join and
/// as single-node engines with one shared hash table (DuckDB, Umbra) always build.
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
        plan.transform_up(|node| {
            let Some(join) = node.downcast_ref::<HashJoinExec>() else {
                return Ok(Transformed::no(node));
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
                return Ok(Transformed::no(node));
            }
            let build = statistics.compute(join.left().as_ref())?;
            let probe = statistics.compute(join.right().as_ref())?;
            let (Some(&build_rows), Some(&probe_rows)) =
                (build.num_rows.get_value(), probe.num_rows.get_value())
            else {
                return Ok(Transformed::no(node));
            };
            let small = build_rows.saturating_mul(partitions) <= probe_rows
                && table_bytes(join.left().as_ref(), &build, build_rows)
                    .is_some_and(|bytes| bytes <= MAX_SHARED_TABLE_BYTES);
            if !small {
                return Ok(Transformed::no(node));
            }
            Ok(Transformed::yes(Arc::new(
                join.builder()
                    .with_partition_mode(PartitionMode::CollectLeft)
                    .build()?,
            )))
        })
        .map(|result| result.data)
    }

    fn name(&self) -> &str {
        "CollectSmallBuilds"
    }

    fn schema_check(&self) -> bool {
        true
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
    use datafusion::physical_expr::expressions::Column;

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
        // 200,000 rows of 16 bytes and their entries take 9.6 MB.
        assert_eq!(
            mode(join(200_000, 100_000_000), 1 << 19),
            PartitionMode::Partitioned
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
