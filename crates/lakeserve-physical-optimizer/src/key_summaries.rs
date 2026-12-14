//! Keeps the summaries of a hash join's build keys
//! (`datafusion.optimizer.hash_join_key_summary_pushdown`) only for joins whose probe side can
//! prune by them, as fine as its pages can tell.
//!
//! A summary costs the join a pass over its build keys and a union of its partitions' summaries
//! before its dynamic filter is complete, and the scans its dynamic filter reaches the page
//! indexes they load to test it. It pays only where those scans hold their key's values apart:
//! units (files, or parts of them) whose key bounds are narrower than the key's whole range, as
//! when a table is sorted, clustered or partitioned by it. Units that each span the whole range
//! hold any key that a build within it may have, as Databricks' dynamic file pruning applies
//! only to tables whose files' statistics on the join key are selective. A join whose filter
//! reaches only such scans has its summaries turned off. A probe side that may read files it
//! lists as it reads them, or from a source this rule cannot see into, keeps them: their bounds
//! are unknown at planning.
//!
//! A kept summary leaves out only gaps between keys that a page of the scans it reaches could
//! fit in: the probe side's pages are the finest units its statistics prune, and a gap narrower
//! than any of them prunes nothing. A build of keys spread more densely than the pages hold
//! them, as a filtered fact table joined on a key the probe side is written in the order of,
//! then has a summary of one interval, which its filter does not carry: the join neither
//! unites the summaries of its partitions nor has the scans load page indexes to test it.
//! Nor does it carry a summary whose gaps, less a page each, hold less than a tenth of its range,
//! as a build of keys spread thinly over the probe side's whole range: such a summary rules out
//! few pages beyond the bounds of the keys, and testing it costs the scans more than it saves.
//!
//! A scan whose dynamic filters all come from joins whose summaries go also stops testing its
//! files' bounds as it opens them (`without_statistics_bounds`): their bounds do not tell them
//! apart on those keys, so no file is ruled out, and testing each file against a filter of many
//! keys took 6% of a query's CPU (TPC-DS q82 over 136 files of `inventory`).

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use datafusion::common::Result;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::config::ConfigOptions;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfig, FileSource};
use datafusion::datasource::source::DataSourceExec;
use datafusion::physical_expr::expressions::{Column, DynamicFilterPhysicalExpr};
use datafusion::physical_expr::utils::split_conjunction;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::joins::HashJoinExec;
use lakeserve_common_datafusion::scan::{
    bounds_tell_units_apart, narrowest_page_span, parquet_scan, without_statistics_bounds,
};

/// `plan` with the summaries of the build keys of each hash join turned off unless a scan that
/// its dynamic filter reaches can prune by them, and those kept leaving out only gaps that a
/// page of such a scan fits in. `plan` has the dynamic filters pushed down.
pub(crate) fn keep_pruning_summaries(
    plan: Arc<dyn ExecutionPlan>,
    config: &ConfigOptions,
) -> Result<Arc<dyn ExecutionPlan>> {
    if !config.optimizer.hash_join_key_summary_pushdown {
        return Ok(plan);
    }
    // The dynamic filters, by id, of the joins whose summaries go and of those that keep them,
    // with the least gap of each key: ids survive the rebuilding of the plan, which nodes do
    // not.
    let (mut off, mut kept) = (HashSet::new(), HashMap::new());
    let mut scans = ScanKeys::default();
    plan.apply(|node| {
        if let Some(join) = node.downcast_ref::<HashJoinExec>()
            && join.key_summaries
            && let Some(id) = dynamic_filter_id(join)
        {
            match summary_min_gaps(join, id, &mut scans)? {
                Some(min_gaps) => {
                    kept.insert(id, min_gaps);
                }
                None => {
                    off.insert(id);
                }
            }
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    if off.is_empty() && kept.values().all(|gaps| gaps.iter().all(|gap| *gap <= 1)) {
        return Ok(plan);
    }
    plan.transform_up(|node| {
        if let Some(scan) = without_unused_bounds(&node, &off) {
            return Ok(Transformed::yes(scan));
        }
        let Some(join) = node.downcast_ref::<HashJoinExec>() else {
            return Ok(Transformed::no(node));
        };
        let Some(id) = dynamic_filter_id(join) else {
            return Ok(Transformed::no(node));
        };
        let builder = if off.contains(&id) {
            join.builder().with_key_summaries(false)
        } else if let Some(gaps) = kept.get(&id).filter(|gaps| gaps.iter().any(|gap| *gap > 1)) {
            join.builder().with_key_summary_min_gaps(gaps.clone())
        } else {
            return Ok(Transformed::no(node));
        };
        Ok(Transformed::yes(
            Arc::new(builder.build()?) as Arc<dyn ExecutionPlan>
        ))
    })
    .map(|transformed| transformed.data)
}

/// `node`, a scan that tests its files' bounds as it opens them, as one that does not, if every
/// dynamic filter it reads comes from a join whose summaries go (`off`): those bounds do not
/// tell its files apart on the joins' keys. A scan that reads another dynamic filter, as a
/// top-N's or that of a join that keeps its summaries, or none, keeps them.
fn without_unused_bounds(
    node: &Arc<dyn ExecutionPlan>,
    off: &HashSet<u64>,
) -> Option<Arc<dyn ExecutionPlan>> {
    let (_, source) = parquet_scan(node)?;
    if !source.statistics_bounds() {
        return None;
    }
    let predicate = source.filter()?;
    let mut dynamic = split_conjunction(&predicate)
        .into_iter()
        .filter(|conjunct| conjunct.is::<DynamicFilterPhysicalExpr>())
        .peekable();
    dynamic.peek()?;
    dynamic
        .all(|conjunct| conjunct.expression_id().is_some_and(|id| off.contains(&id)))
        .then(|| without_statistics_bounds(node))
        .flatten()
}

/// The id of the dynamic filter that `join` produces, if any.
pub(crate) fn dynamic_filter_id(join: &HashJoinExec) -> Option<u64> {
    join.dynamic_expressions_produced()
        .iter()
        .find(|filter| filter.is::<DynamicFilterPhysicalExpr>())
        .and_then(|filter| filter.expression_id())
}

/// What the units of each scan, by node and column, tell about its keys, found once for all
/// the joins whose filters reach the scan: whether their bounds tell units apart, and the
/// fewest values a page spans (see [`narrowest_page_span`]).
#[derive(Default)]
struct ScanKeys(HashMap<(usize, usize), (bool, Option<u64>)>);

impl ScanKeys {
    fn of(
        &mut self,
        node: &Arc<dyn ExecutionPlan>,
        config: &FileScanConfig,
        column: usize,
    ) -> (bool, Option<u64>) {
        let key = (Arc::as_ptr(node) as *const () as usize, column);
        *self.0.entry(key).or_insert_with(|| {
            let units: Vec<&PartitionedFile> = config
                .file_groups
                .iter()
                .flat_map(FileGroup::iter)
                .collect();
            let apart = bounds_tell_units_apart(&units, column);
            (
                apart,
                apart.then(|| narrowest_page_span(&units, column)).flatten(),
            )
        })
    }
}

/// For each key of `join`, the fewest values that a page of a scan that `join`'s dynamic filter
/// reaches spans, if such a scan may prune by the summaries of its keys: one whose units a key's
/// bounds tell apart, or whose units planning does not know. The least over such scans: 0 for
/// the keys of a scan whose units are unknown, and for keys that are no column or whose pages
/// have no known span; `u64::MAX` for a key whose units' bounds do not tell them apart. `None`
/// if no scan may prune.
fn summary_min_gaps(
    join: &HashJoinExec,
    id: u64,
    scans: &mut ScanKeys,
) -> Result<Option<Vec<u64>>> {
    let keys = join.on().len();
    // The least span so far of each key over the scans that may prune.
    let mut min_gaps: Option<Vec<u64>> = None;
    let mut narrow = |spans: &[u64]| {
        let gaps = min_gaps.get_or_insert_with(|| vec![u64::MAX; keys]);
        for (gap, span) in gaps.iter_mut().zip(spans) {
            *gap = (*gap).min(*span);
        }
    };
    join.right().apply(|node| {
        // A leaf that is no data source of DataFusion's, as a listing of the files that a scan
        // reads as they are listed, reads what this rule cannot see.
        if node.children().is_empty() && !node.is::<DataSourceExec>() {
            narrow(&vec![0; keys]);
            return Ok(TreeNodeRecursion::Continue);
        }
        let Some((config, source)) = parquet_scan(node) else {
            return Ok(TreeNodeRecursion::Continue);
        };
        let Some(predicate) = source.filter() else {
            return Ok(TreeNodeRecursion::Continue);
        };
        let Some(conjunct) = split_conjunction(&predicate).into_iter().find(|conjunct| {
            conjunct.is::<DynamicFilterPhysicalExpr>() && conjunct.expression_id() == Some(id)
        }) else {
            return Ok(TreeNodeRecursion::Continue);
        };
        let children = conjunct.children();
        if children.len() != keys {
            return Ok(TreeNodeRecursion::Continue);
        }
        if config.file_groups.iter().all(|group| group.is_empty()) {
            narrow(&vec![0; keys]);
            return Ok(TreeNodeRecursion::Continue);
        }
        let schema = config.file_source.table_schema().table_schema();
        let found: Vec<Option<(bool, Option<u64>)>> = children
            .iter()
            .map(|child| {
                let column = child.downcast_ref::<Column>()?;
                schema
                    .fields()
                    .get(column.index())
                    .is_some_and(|field| field.name() == column.name())
                    .then(|| scans.of(node, config, column.index()))
            })
            .collect();
        if found.iter().flatten().any(|(apart, _)| *apart) {
            // A key whose bounds do not tell units apart prunes no page either: its summary
            // keeps no gap.
            let spans: Vec<u64> = found
                .iter()
                .map(|found| match found {
                    Some((true, span)) => span.unwrap_or(0),
                    Some((false, _)) => u64::MAX,
                    None => 0,
                })
                .collect();
            narrow(&spans);
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(min_gaps)
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use datafusion::common::stats::Precision;
    use datafusion::common::{ColumnStatistics, JoinType, NullEquality, ScalarValue, Statistics};
    use datafusion::datasource::physical_plan::{FileScanConfigBuilder, ParquetSource};
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion::physical_optimizer::PhysicalOptimizerRule;
    use datafusion::physical_optimizer::filter_pushdown::FilterPushdown;
    use datafusion::physical_plan::joins::PartitionMode;
    use lakeserve_common_datafusion::scan::{FileBounds, StatisticsForBounds};

    use super::*;

    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Int64, false),
        ]))
    }

    /// A file of `rows` rows whose columns lie within `bounds`, by Iceberg's bounds.
    fn file(name: &str, rows: usize, bounds: [(i64, i64); 2]) -> PartitionedFile {
        let statistics = Arc::new(Statistics {
            num_rows: Precision::Inexact(rows),
            total_byte_size: Precision::Absent,
            column_statistics: bounds
                .iter()
                .map(|&(lo, hi)| {
                    ColumnStatistics::new_unknown()
                        .with_min_value(Precision::Inexact(ScalarValue::Int64(Some(lo))))
                        .with_max_value(Precision::Inexact(ScalarValue::Int64(Some(hi))))
                })
                .collect(),
        });
        let mut file = PartitionedFile::new(name, 1 << 20).with_statistics(Arc::clone(&statistics));
        file.extensions.insert(FileBounds(statistics));
        file
    }

    fn scan(files: Vec<PartitionedFile>) -> Arc<dyn ExecutionPlan> {
        scan_testing_bounds(files, false)
    }

    /// A scan of `files` that tests their bounds as it opens them if `bounds`, as Iceberg's scans
    /// do with summaries on.
    fn scan_testing_bounds(files: Vec<PartitionedFile>, bounds: bool) -> Arc<dyn ExecutionPlan> {
        let files = files
            .into_iter()
            .map(|mut file| {
                if bounds {
                    file.extensions.insert(StatisticsForBounds);
                }
                file
            })
            .collect::<Vec<_>>();
        let source = Arc::new(ParquetSource::new(schema()).with_statistics_bounds(bounds));
        let mut config = FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), source);
        if !files.is_empty() {
            config = config.with_file_group(FileGroup::new(files));
        }
        DataSourceExec::from_data_source(config.build())
    }

    /// Whether the join of `probe` with a build on `keys` columns keeps its summaries after
    /// filter pushdown and this rule, and their least gaps.
    fn planned(probe: Vec<PartitionedFile>, keys: usize) -> Result<(bool, Vec<u64>)> {
        let plan = planned_join(scan(probe), keys)?;
        let join = plan.downcast_ref::<HashJoinExec>().unwrap();
        Ok((join.key_summaries, join.key_summary_min_gaps.clone()))
    }

    /// The join of `probe` with a build on `keys` columns after filter pushdown and this rule.
    fn planned_join(probe: Arc<dyn ExecutionPlan>, keys: usize) -> Result<Arc<dyn ExecutionPlan>> {
        let on = (0..keys)
            .map(|key| {
                let name = ["a", "b"][key];
                (
                    Arc::new(Column::new(name, key)) as _,
                    Arc::new(Column::new(name, key)) as _,
                )
            })
            .collect();
        let join = Arc::new(HashJoinExec::try_new(
            scan(vec![file("build", 10, [(0, 9), (0, 9)])]),
            probe,
            on,
            None,
            &JoinType::Inner,
            None,
            PartitionMode::CollectLeft,
            NullEquality::NullEqualsNothing,
            false,
        )?) as Arc<dyn ExecutionPlan>;
        let mut config = ConfigOptions::new();
        config.optimizer.hash_join_key_summary_pushdown = true;
        let plan = FilterPushdown::new_post_optimization().optimize(join, &config)?;
        keep_pruning_summaries(plan, &config)
    }

    /// Ten files of 100,000 rows, each of a tenth of `a`'s range and all of `b`'s.
    fn sorted_by_a() -> Vec<PartitionedFile> {
        (0..10)
            .map(|i| {
                file(
                    &format!("f{i}"),
                    100_000,
                    [(i * 1000, i * 1000 + 999), (0, 9999)],
                )
            })
            .collect()
    }

    /// Files whose bounds tell them apart keep the summaries, which leave out only gaps a page
    /// fits in: a file's 1,000 values over its five pages of 20,000 rows.
    #[test]
    fn files_apart_keep_summaries_as_fine_as_their_pages() -> Result<()> {
        assert_eq!(planned(sorted_by_a(), 1)?, (true, vec![200]));
        Ok(())
    }

    /// Files that each span the key's whole range prune nothing by it: the join has no
    /// summaries.
    #[test]
    fn files_spanning_the_range_turn_summaries_off() -> Result<()> {
        let wide = (0..10)
            .map(|i| file(&format!("f{i}"), 100_000, [(0, 9999), (0, 9999)]))
            .collect();
        assert!(!planned(wide, 1)?.0);
        Ok(())
    }

    /// Of two keys, the one whose bounds do not tell files apart keeps no gap.
    #[test]
    fn keys_whose_files_span_the_range_keep_no_gap() -> Result<()> {
        assert_eq!(planned(sorted_by_a(), 2)?, (true, vec![200, u64::MAX]));
        Ok(())
    }

    /// A scan that tests its files' bounds as it opens them keeps testing them where they tell
    /// its files apart on the join's key, and stops where each file spans the key's whole range:
    /// no file would be ruled out, and each test costs.
    #[test]
    fn scans_stop_testing_bounds_that_tell_no_file_apart() -> Result<()> {
        let probe_after = |files: Vec<PartitionedFile>| -> Result<(bool, bool, bool)> {
            let plan = planned_join(scan_testing_bounds(files, true), 1)?;
            let join = plan.downcast_ref::<HashJoinExec>().unwrap();
            let (config, source) = parquet_scan(join.right()).unwrap();
            let unit_statistics = config
                .file_groups
                .iter()
                .flat_map(FileGroup::iter)
                .all(|unit| unit.statistics.is_some());
            Ok((
                join.key_summaries,
                source.statistics_bounds(),
                unit_statistics,
            ))
        };
        assert_eq!(probe_after(sorted_by_a())?, (true, true, true));
        let wide = (0..10)
            .map(|i| file(&format!("f{i}"), 100_000, [(0, 9999), (0, 9999)]))
            .collect();
        assert_eq!(probe_after(wide)?, (false, false, false));
        Ok(())
    }

    /// A probe side whose files planning does not know keeps whole summaries.
    #[test]
    fn unknown_files_keep_whole_summaries() -> Result<()> {
        assert_eq!(planned(vec![], 1)?, (true, vec![]));
        Ok(())
    }
}
