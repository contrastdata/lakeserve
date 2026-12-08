//! Whether to plan a query in one partition so that its semi join can use a dense integer map,
//! for queries such as:
//!
//! ```sql
//! SELECT COUNT(*) FROM (
//!   SELECT ROW_NUMBER() OVER (ORDER BY f.ts) FROM f WHERE f.id IN (SELECT id FROM d))
//! ```
//!
//! This is a sizing decision, not a rewrite: the query plans again with one target partition,
//! so results are the same. It applies to one window over one join of scans (optionally under
//! a scalar aggregate), when the window reads a partitioned right semi join on one integer key
//! whose build side is dense (its key range is at most its row count). With a small memory
//! share per partition, the generic hash table of the build does not fit in the pool, while
//! a dense map of the whole key range, the build batches and the probe's one sort do; see the
//! constants below. A session whose parallelism is set explicitly keeps it.
//!
//! EXPLAIN plans the same way, so it shows the one-partition plan, and its physical optimizer
//! trace is that of the second planning.

use std::sync::Arc;

use datafusion::common::tree_node::TreeNode;
use datafusion::execution::SessionState;
use datafusion::execution::memory_pool::MemoryLimit;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::windows::BoundedWindowAggExec;
use datafusion_common::{JoinType, Result};
use datafusion_expr::LogicalPlan;
use lakeserve_common_datafusion::session::parallelism::Parallelism;
use lakeserve_common_datafusion::statistics::Estimates;

/// The most memory per target partition for which one partition is considered. A cost
/// threshold.
const MAX_PARTITION_SHARE: usize = 32 * 1024 * 1024;
/// The estimated bytes per build row of the generic hash join table.
const HASH_TABLE_ROW_BYTES: usize = 32;
/// The bytes per entry of the dense map: one `u32` per key of the range and one per row.
const DENSE_ENTRY_BYTES: usize = size_of::<u32>();
/// The key width assumed when the key type has no fixed width.
const DEFAULT_KEY_BYTES: usize = 8;

#[expect(
    clippy::disallowed_methods,
    reason = "sized by this process's memory pool; on a cluster the workers' (Topology::least_memory) applies"
)]
pub(super) fn use_one_partition(
    state: &SessionState,
    logical: &LogicalPlan,
    physical: &Arc<dyn ExecutionPlan>,
) -> Result<bool> {
    let config = state.config();
    let MemoryLimit::Finite(pool) = state.runtime_env().memory_pool.memory_limit() else {
        return Ok(false);
    };
    let parts = config.target_partitions();
    if parts <= 1
        || pool / parts > MAX_PARTITION_SHARE
        || config
            .get_extension::<Parallelism>()
            .is_some_and(|p| p.is_set())
    {
        return Ok(false);
    }
    if !simple_window(logical) {
        return Ok(false);
    }
    let estimates = Estimates::of_state(state);
    physical.exists(|node| {
        let Some(join) = node
            .downcast_ref::<BoundedWindowAggExec>()
            .and_then(|window| window.input().downcast_ref::<HashJoinExec>())
        else {
            return Ok(false);
        };
        Ok(dense_build_fits(
            join,
            pool,
            config.options().execution.sort_spill_reservation_bytes,
            &estimates,
        ))
    })
}

// Replanning changes the partition count of the whole query. Limit it to one window
// over one join of scans, optionally summarized by a scalar aggregate.
fn simple_window(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Projection(p) => simple_window(&p.input),
        LogicalPlan::SubqueryAlias(p) => simple_window(&p.input),
        LogicalPlan::Aggregate(p) if p.group_expr.is_empty() => simple_window(&p.input),
        LogicalPlan::Window(window) => match window.input.as_ref() {
            LogicalPlan::Join(join) => scan_input(&join.left) && scan_input(&join.right),
            _ => false,
        },
        _ => false,
    }
}

fn scan_input(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::TableScan(_) => true,
        LogicalPlan::Projection(p) => scan_input(&p.input),
        LogicalPlan::SubqueryAlias(p) => scan_input(&p.input),
        LogicalPlan::Filter(p) => scan_input(&p.input),
        _ => false,
    }
}

fn dense_build_fits(
    join: &HashJoinExec,
    pool: usize,
    sort: usize,
    estimates: &Estimates<'_>,
) -> bool {
    if *join.join_type() != JoinType::RightSemi
        || *join.partition_mode() != PartitionMode::Partitioned
        || join.on().len() != 1
        || join.on()[0]
            .0
            .downcast_ref::<Column>()
            .is_none_or(|key| key.index() != 0)
        || join.filter().is_some()
        || join.left().schema().fields().len() != 1
        || !join.left().schema().field(0).data_type().is_integer()
    {
        return false;
    }
    let Ok(stats) = estimates.statistics(join.left()) else {
        return false;
    };
    let Some(rows) = stats.num_rows.get_value().copied() else {
        return false;
    };
    let Some(key) = stats.column_statistics.first() else {
        return false;
    };
    let range = key
        .min_value
        .get_value()
        .zip(key.max_value.get_value())
        .and_then(|(min, max)| min.distance(max))
        .and_then(|n| n.checked_add(1));
    let Some(range) = range else {
        return false;
    };
    // The generic hash table is priced at 32 bytes/row. The dense integer map stores
    // one u32 per key in its range and one per row. Leave room for both the collected
    // build batches and their concatenation, and for the single probe sort.
    let bytes = rows.saturating_mul(
        join.left()
            .schema()
            .field(0)
            .data_type()
            .primitive_width()
            .unwrap_or(DEFAULT_KEY_BYTES),
    );
    range <= rows
        && rows < u32::MAX as usize
        && bytes.saturating_add(rows.saturating_mul(HASH_TABLE_ROW_BYTES)) > pool
        && bytes
            .saturating_mul(2)
            .saturating_add(range.saturating_add(rows).saturating_mul(DENSE_ENTRY_BYTES))
            .saturating_add(sort)
            <= pool
}
