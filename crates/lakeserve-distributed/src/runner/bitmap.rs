use std::sync::Arc;

use datafusion::arrow::datatypes::DataType;
use datafusion::common::{JoinType, Statistics};
use datafusion::config::ConfigOptions;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_optimizer::ConfigOnlyContext;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::prelude::SessionConfig;
use lakeserve_common_datafusion::scan::{parquet_scan, position};
use lakeserve_physical_optimizer::statistics::session_statistics;

/// When a local query has just one join, choose the membership filter for
/// that join in its task's options. No other join shares the change.
pub(super) fn prefer_bitmap(plan: &Arc<dyn ExecutionPlan>, config: &mut SessionConfig) {
    let options = config.options();
    if options
        .optimizer
        .hash_join_inlist_pushdown_max_distinct_values
        == DEFAULT_KEYS
        && options.optimizer.hash_join_inlist_pushdown_max_size != 0
        && options.optimizer.enable_join_dynamic_filter_pushdown
        && let Some(limit) = bitmap_limit(plan, options)
    {
        config
            .options_mut()
            .optimizer
            .hash_join_inlist_pushdown_max_distinct_values = limit;
    }
}

// A large list also makes each file opening walk more expressions. Limit
// this to small builds and let DataFusion enforce both the actual number of
// keys and the configured byte budget. Keep non-default limits as set.
const DEFAULT_KEYS: usize = 150;
const MAX_KEYS: usize = 8192;

/// Walking a long list for every Parquet range can outweigh the saving per
/// probe row. Amortize each listed key over at least 64 rows of each range
/// on average. The same query over many tiny ranges keeps its Bloom filter.
fn range_budget(rows: usize, ranges: usize) -> Option<usize> {
    let keys = rows.checked_div(ranges)? / 64;
    (keys > DEFAULT_KEYS).then_some(keys.min(MAX_KEYS))
}

fn bitmap_limit(mut plan: &Arc<dyn ExecutionPlan>, options: &ConfigOptions) -> Option<usize> {
    let join = loop {
        if let Some(join) = plan.downcast_ref::<HashJoinExec>() {
            break join;
        }
        let children = plan.children();
        let [child] = children.as_slice() else {
            return None;
        };
        plan = child;
    };
    if *join.partition_mode() != PartitionMode::CollectLeft || *join.join_type() != JoinType::Inner
    {
        return None;
    }
    join.filter()?;
    let [(build, probe)] = join.on() else {
        return None;
    };
    let build = build.downcast_ref::<Column>()?;
    let probe = probe.downcast_ref::<Column>()?;
    let left = join.left();
    let input = left
        .downcast_ref::<CoalescePartitionsExec>()
        .map_or(left, |c| c.input());
    parquet_scan(input)?;
    let (scan, source) = parquet_scan(join.right())?;
    let data_type = build.data_type(&left.schema()).ok()?;
    if !source.adaptive_row_filters()
        || !matches!(
            data_type,
            DataType::Int32 | DataType::Int64 | DataType::UInt32 | DataType::UInt64
        )
        || data_type != probe.data_type(&join.right().schema()).ok()?
    {
        return None;
    }
    let ranges = scan.file_groups.iter().map(|group| group.len()).sum();
    let limit = range_budget(*scan.statistics().num_rows.get_value()?, ranges)?;
    let context = ConfigOnlyContext::new(options);
    let statistics = session_statistics(&context);
    let stats = statistics.compute(left.as_ref()).ok()?;
    fits(&stats, build.index(), limit).then_some(limit)
}

/// DataFusion's RangeBitmapFilter uses an exact bitmap for an integer
/// span of up to 2^21 values. Its single bit test avoids hashing every
/// probe key and reading payloads for false positives of a Bloom filter.
fn fits(stats: &Statistics, index: usize, limit: usize) -> bool {
    let Some(&rows) = stats.num_rows.get_value() else {
        return false;
    };
    let Some(key) = stats.column_statistics.get(index) else {
        return false;
    };
    let lower = key.min_value.get_value().and_then(position);
    let upper = key.max_value.get_value().and_then(position);
    let (Some(min), Some(max)) = (lower, upper) else {
        return false;
    };
    let span = max - min + 1.0;
    (DEFAULT_KEYS + 1..=limit).contains(&rows)
        && span >= (rows * 64) as f64
        && span <= (1 << 21) as f64
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::datatypes::{Field, Schema};
    use datafusion::common::ScalarValue;
    use datafusion::common::stats::Precision;

    use super::*;

    #[test]
    fn list_work_is_bounded_per_range() {
        assert_eq!(range_budget(1000, 0), None);
        assert_eq!(range_budget(64 * DEFAULT_KEYS, 1), None);
        assert_eq!(range_budget(1 << 20, 1), Some(MAX_KEYS));
        assert_eq!(range_budget(1 << 20, 16), Some(1024));
        assert_eq!(range_budget(1 << 20, 128), None);
    }

    #[test]
    fn only_sparse_builds_inside_the_bitmap_budget() {
        let schema = Schema::new(vec![Field::new("key", DataType::Int64, true)]);
        let mut stats = Statistics::new_unknown(&schema);
        stats.num_rows = Precision::Inexact(512);
        assert!(!fits(&stats, 0, MAX_KEYS));
        stats.column_statistics[0].min_value = Precision::Exact(ScalarValue::Int64(Some(-1)));
        let upper = |x| Precision::Exact(ScalarValue::Int64(Some(x)));
        stats.column_statistics[0].max_value = upper(512 * 64 - 2);
        assert!(fits(&stats, 0, MAX_KEYS));
        assert!(!fits(&stats, 0, 511));
        stats.column_statistics[0].max_value = upper(512 * 64 - 3);
        assert!(!fits(&stats, 0, MAX_KEYS));
        stats.column_statistics[0].max_value = upper((1 << 21) - 1);
        assert!(!fits(&stats, 0, MAX_KEYS));
        stats.column_statistics[0].max_value = upper((1 << 21) - 2);
        assert!(fits(&stats, 0, MAX_KEYS));
        for rows in [0, 150, MAX_KEYS + 1] {
            stats.num_rows = Precision::Exact(rows);
            assert!(!fits(&stats, 0, MAX_KEYS));
        }
        stats.num_rows = Precision::Absent;
        assert!(!fits(&stats, 0, MAX_KEYS));
    }
}
