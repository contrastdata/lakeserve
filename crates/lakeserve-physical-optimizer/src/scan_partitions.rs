use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashSet};
use std::sync::Arc;

use datafusion::common::stats::Precision;
use datafusion::common::{ColumnStatistics, Result, Statistics};
use datafusion::config::ConfigOptions;
use datafusion::datasource::physical_plan::ParquetSource;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{
    ExecutionPlan, ExecutionPlanProperties, Partitioning, replace_children_if_necessary,
};
use datafusion_datasource::file_groups::FileGroup;
use datafusion_datasource::file_scan_config::{FileScanConfig, FileScanConfigBuilder};
use datafusion_datasource::source::DataSourceExec;
use datafusion_datasource::{FileRange, PartitionedFile, ScanCost};
use lakeserve_common_datafusion::scan::{
    ParquetScanMetadata, RowGroupStatistics, StatisticsForBounds, read_columns,
};

/// Correct automatic parallelism using Parquet's actual units of scan work.
/// Runs after EnsureRequirements, which otherwise splits files by byte size and
/// treats filtered (inexact) row counts as a reason to add round-robin exchanges.
#[derive(Debug)]
pub struct OptimizeScanPartitions;

impl PhysicalOptimizerRule for OptimizeScanPartitions {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        rewrite(plan, config)
    }

    fn name(&self) -> &str {
        "OptimizeScanPartitions"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

fn rewrite(plan: Arc<dyn ExecutionPlan>, config: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
    let children = plan.children();
    // Unknown scan partition counts may shrink through unary operators and
    // union/collect-left joins. Keep partition alignment for other multi-input
    // operators (e.g. InterleaveExec). Explicit exchanges retain their outputs.
    let allow_count_change = children.len() <= 1
        || plan.is::<UnionExec>()
        || plan
            .downcast_ref::<HashJoinExec>()
            .is_some_and(|join| join.mode == PartitionMode::CollectLeft);
    let children = children
        .into_iter()
        .map(|child| {
            let rewritten = rewrite(Arc::clone(child), config)?;
            if !allow_count_change
                && rewritten.output_partitioning().partition_count()
                    != child.output_partitioning().partition_count()
            {
                Ok(Arc::clone(child))
            } else {
                Ok(rewritten)
            }
        })
        .collect::<Result<Vec<_>>>()?;
    let plan = replace_children_if_necessary(plan, children)?;
    if config.optimizer.repartition_file_scans
        && let Some(source) = plan.downcast_ref::<DataSourceExec>()
        && let Some(scan) = source.data_source().downcast_ref::<FileScanConfig>()
        && scan.file_source.is::<ParquetSource>()
        // A scan whose streams take its files from one queue as they run, of enough files for
        // each and none too large, is balanced by them: regrouping its row groups would copy
        // every file and balance it little better.
        && !scan.balanced_as_it_runs(config.execution.target_partitions, config)
        && let Some(groups) =
            repartition_row_groups(scan, config.optimizer.repartition_file_min_size)
    {
        let scan = FileScanConfigBuilder::from(scan.clone())
            .with_file_groups(groups)
            .build();
        return Ok(DataSourceExec::from_data_source(scan));
    }
    if plan.is::<UnionExec>()
        && let Some(union) = without_branch_exchanges(&plan, config.execution.target_partitions)?
    {
        return Ok(union);
    }
    if let Some(exchange) = plan.downcast_ref::<RepartitionExec>()
        && matches!(exchange.partitioning(), Partitioning::RoundRobinBatch(_))
        && !exchange.preserve_order()
        && scan_partition_count(exchange.input())
            .is_some_and(|count| count <= exchange.partitioning().partition_count())
    {
        // ExplicitRepartitionExec is intentionally not matched. Preserve the
        // scan's row-group parallelism even when it produces multiple batches,
        // without making filtered statistics exact.
        return Ok(Arc::clone(exchange.input()));
    }
    Ok(plan)
}

/// `union` without the round-robin exchanges on its branches, if its branches give at least
/// `target_partitions` partitions without them: EnsureRequirements spreads each branch of fewer
/// partitions over `target_partitions`, so a union of many single-file branches, as a row-level
/// scan of files with deletes is, runs each branch's stream into `target_partitions` more and
/// holds the batches of all of them at once.
fn without_branch_exchanges(
    union: &Arc<dyn ExecutionPlan>,
    target_partitions: usize,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let mut changed = false;
    let mut partitions = 0;
    let mut branches = Vec::new();
    for branch in union.children() {
        let branch = match without_round_robin(branch)? {
            Some(branch) => {
                changed = true;
                branch
            }
            None => Arc::clone(branch),
        };
        partitions += branch.output_partitioning().partition_count();
        branches.push(branch);
    }
    if !changed || partitions < target_partitions {
        return Ok(None);
    }
    Ok(Some(replace_children_if_necessary(
        Arc::clone(union),
        branches,
    )?))
}

/// `plan` without the round-robin exchange at its top, or below the projections and filters
/// at its top, if it has one.
fn without_round_robin(plan: &Arc<dyn ExecutionPlan>) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    if let Some(exchange) = plan.downcast_ref::<RepartitionExec>()
        && matches!(exchange.partitioning(), Partitioning::RoundRobinBatch(_))
        && !exchange.preserve_order()
    {
        return Ok(Some(Arc::clone(exchange.input())));
    }
    if plan.is::<FilterExec>() || plan.is::<ProjectionExec>() || plan.is::<CooperativeExec>() {
        let children = plan.children();
        let [child] = children.as_slice() else {
            return Ok(None);
        };
        if let Some(child) = without_round_robin(child)? {
            return Ok(Some(replace_children_if_necessary(
                Arc::clone(plan),
                vec![child],
            )?));
        }
    }
    Ok(None)
}

fn scan_partition_count(plan: &Arc<dyn ExecutionPlan>) -> Option<usize> {
    if plan.is::<FilterExec>() || plan.is::<ProjectionExec>() || plan.is::<CooperativeExec>() {
        let children = plan.children();
        let [child] = children.as_slice() else {
            return None;
        };
        return scan_partition_count(child);
    }
    let source = plan.downcast_ref::<DataSourceExec>()?;
    let scan = source.data_source().downcast_ref::<FileScanConfig>()?;
    if !scan.file_source.is::<ParquetSource>() {
        return None;
    }
    // Only apply this to scans with row-group planning metadata.
    scan.file_groups
        .iter()
        .flat_map(FileGroup::iter)
        .all(|file| file.extensions.get::<ParquetScanMetadata>().is_some())
        .then_some(plan.output_partitioning().partition_count())
}

/// The statistics of a row group of `rows` rows of a file of `file` statistics: its rows, and
/// the file's bounds as inexact bounds of its columns.
fn row_group_statistics(file: &Statistics, rows: u64) -> Statistics {
    let rows = usize::try_from(rows).unwrap_or(usize::MAX);
    Statistics {
        num_rows: match file.num_rows {
            Precision::Exact(_) => Precision::Exact(rows),
            _ => Precision::Inexact(rows),
        },
        total_byte_size: Precision::Absent,
        column_statistics: file
            .column_statistics
            .iter()
            .map(|column| ColumnStatistics {
                min_value: column.min_value.clone().to_inexact(),
                max_value: column.max_value.clone().to_inexact(),
                ..ColumnStatistics::new_unknown()
            })
            .collect(),
    }
}

fn repartition_row_groups(scan: &FileScanConfig, min_size: usize) -> Option<Vec<FileGroup>> {
    // Retain file-group partitioning and ordering contracts. Limit pushdown can
    // also make the identity/order of a file group observable.
    if scan.file_groups.len() <= 1
        || scan.output_partitioning.is_some()
        || !scan.output_ordering.is_empty()
        || scan.preserve_order
        || scan.limit.is_some()
    {
        return None;
    }

    let bounds = scan
        .file_source
        .downcast_ref::<ParquetSource>()
        .is_some_and(ParquetSource::statistics_bounds);
    let read = read_columns(scan);
    let read: Option<Vec<&str>> = read
        .as_ref()
        .map(|columns| columns.iter().map(String::as_str).collect());
    // Each row group with its size, which decides how many groups there are, and its cost.
    let mut units: Vec<(u64, u64, PartitionedFile)> = Vec::new();
    for file in scan.file_groups.iter().flat_map(FileGroup::iter) {
        let metadata = file.extensions.get::<ParquetScanMetadata>()?;
        let file_end = i64::try_from(file.object_meta.size).ok()?;
        // Parquet range pruning uses the first column's first page, not the
        // row group's metadata offset or the projected column's offset.
        if metadata
            .row_groups
            .iter()
            .any(|group| group.offset < 0 || group.offset >= file_end)
            || metadata
                .row_groups
                .windows(2)
                .any(|groups| groups[0].offset >= groups[1].offset)
        {
            return None;
        }
        for (index, group) in metadata.row_groups.iter().enumerate() {
            if file
                .range
                .as_ref()
                .is_some_and(|range| !range.contains(group.offset))
            {
                continue;
            }
            let mut unit = file.clone();
            unit.range = Some(FileRange {
                start: group.offset,
                end: metadata
                    .row_groups
                    .get(index + 1)
                    .map_or(file_end, |group| group.offset),
            });
            // Whole-file statistics are not valid for an individual row group, but the file's
            // bounds bound its rows: a scan that prunes files by bounds as they open (Iceberg's,
            // see `ParquetSource::with_statistics_bounds`) has each unit carry them, so that its
            // join filters skip units without opening them. Other scans' units carry none, with
            // which the reader would prune them again by the bounds planning pruned the file by.
            // The scan's aggregate statistics remain unchanged.
            unit.statistics = None;
            if let Some(statistics) = file.statistics.as_deref() {
                let statistics = Arc::new(row_group_statistics(statistics, group.num_rows));
                if bounds {
                    unit.statistics = Some(Arc::clone(&statistics));
                    unit.extensions.insert(StatisticsForBounds);
                }
                unit.extensions.insert(RowGroupStatistics(statistics));
            }
            let cost = metadata.read_bytes(index, read.as_deref()).max(1);
            unit.extensions.insert(ScanCost(cost));
            units.push((group.compressed_size.max(1), cost, unit));
        }
    }
    if units.is_empty() {
        return None;
    }
    let total_size = units
        .iter()
        .try_fold(0u64, |total, (size, _, _)| total.checked_add(*size))?;
    let by_size = total_size.div_ceil(min_size.max(1) as u64).max(1);
    // Each file costs its streams a request however few bytes it holds, which remote stores
    // answer in milliseconds: a scan of many small files keeps a group per file, up to the groups
    // it was planned in, for its streams to open them together. Spark packs small files alike,
    // each weighing at least `spark.sql.files.openCostInBytes`.
    let files = units
        .iter()
        .map(|(_, _, unit)| unit.object_meta.location.as_ref())
        .collect::<HashSet<_>>()
        .len();
    let count = scan
        .file_groups
        .len()
        .min(units.len())
        .min(usize::try_from(by_size).unwrap_or(usize::MAX).max(files));
    // Even when the count does not decrease, align byte ranges to row groups to
    // eliminate empty ranges caused by unevenly sized row groups.
    units.sort_by_key(|(_, cost, _)| Reverse(*cost));
    let mut groups = vec![vec![]; count];
    let mut costs: BinaryHeap<_> = (0..count).map(|index| Reverse((0u64, index))).collect();
    for (_, cost, file) in units {
        let Reverse((used, index)) = costs.pop()?;
        groups[index].push(file);
        costs.push(Reverse((used.saturating_add(cost), index)));
    }
    Some(groups.into_iter().map(FileGroup::new).collect())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::common::Result;
    use datafusion::datasource::physical_plan::ParquetSource;
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::expressions::{BinaryExpr, col, lit};
    use datafusion_datasource::file_groups::FileGroup;
    use datafusion_datasource::file_scan_config::FileScanConfigBuilder;
    use datafusion_datasource::{PartitionedFile, ScanCost};
    use lakeserve_common_datafusion::scan::{ParquetRowGroup, ParquetScanMetadata};

    use super::{ExecutionPlan, repartition_row_groups, rewrite};

    /// A union of single-partition branches, each spread over 16 partitions by an exchange
    /// below a projection, as EnsureRequirements plans a row-level scan of files with deletes.
    fn union_of_spread_branches(branches: usize) -> Result<Arc<dyn ExecutionPlan>> {
        use datafusion::physical_plan::Partitioning;
        use datafusion::physical_plan::empty::EmptyExec;
        use datafusion::physical_plan::projection::ProjectionExec;
        use datafusion::physical_plan::repartition::RepartitionExec;
        use datafusion::physical_plan::union::UnionExec;

        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]));
        let branches = (0..branches)
            .map(|_| {
                let exchange = Arc::new(RepartitionExec::try_new(
                    Arc::new(EmptyExec::new(Arc::clone(&schema))),
                    Partitioning::RoundRobinBatch(16),
                )?);
                let projection =
                    ProjectionExec::try_new(vec![(col("a", &schema)?, "a".to_string())], exchange)?;
                Ok(Arc::new(projection) as Arc<dyn ExecutionPlan>)
            })
            .collect::<Result<Vec<_>>>()?;
        UnionExec::try_new(branches)
    }

    fn exchanges(plan: &Arc<dyn ExecutionPlan>) -> Result<usize> {
        use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
        use datafusion::physical_plan::repartition::RepartitionExec;

        let mut found = 0;
        plan.apply(|node| {
            found += usize::from(node.is::<RepartitionExec>());
            Ok(TreeNodeRecursion::Continue)
        })?;
        Ok(found)
    }

    /// A union whose branches give the plan's partitions without their exchanges runs each
    /// branch as it is; a union of fewer branches keeps them.
    #[test]
    fn a_union_of_enough_branches_drops_their_exchanges() -> Result<()> {
        use datafusion::common::config::ConfigOptions;
        use datafusion::physical_plan::ExecutionPlanProperties;

        let mut config = ConfigOptions::default();
        config.execution.target_partitions = 16;
        let many = rewrite(union_of_spread_branches(20)?, &config)?;
        assert_eq!(exchanges(&many)?, 0);
        assert_eq!(many.output_partitioning().partition_count(), 20);
        let few = rewrite(union_of_spread_branches(4)?, &config)?;
        assert_eq!(exchanges(&few)?, 4);
        assert_eq!(few.output_partitioning().partition_count(), 64);
        Ok(())
    }

    /// A file of two row groups of 100 bytes each: column `a` takes `a` bytes of each, `b` the
    /// rest.
    fn file(name: &str, a: [u64; 2]) -> PartitionedFile {
        let row_groups = a
            .iter()
            .enumerate()
            .map(|(index, &a)| ParquetRowGroup {
                offset: 4 + 100 * index as i64,
                compressed_size: 100,
                num_rows: 10,
                column_sizes: vec![a, 100 - a],
            })
            .collect();
        PartitionedFile::new(name, 300).with_extension(ParquetScanMetadata {
            row_groups,
            columns: vec!["a".to_string(), "b".to_string()].into(),
        })
    }

    #[test]
    fn row_groups_cost_the_columns_the_scan_reads() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Int64, false),
        ]));
        // The scan outputs nothing but filters on `a`.
        let predicate = Arc::new(BinaryExpr::new(col("a", &schema)?, Operator::Gt, lit(1i64)));
        let source = ParquetSource::new(Arc::clone(&schema)).with_predicate(predicate);
        let scan = FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), Arc::new(source))
            .with_file_groups(vec![
                FileGroup::new(vec![file("x", [10, 60])]),
                FileGroup::new(vec![file("y", [90, 30])]),
            ])
            .with_projection_indices(Some(vec![]))?
            .build();
        let costs = repartition_row_groups(&scan, 1).map(|groups| {
            groups
                .iter()
                .map(|group| {
                    group
                        .iter()
                        .map(|unit| unit.extensions.get::<ScanCost>().map(|cost| cost.0))
                        .collect::<Vec<_>>()
                })
                .collect::<Vec<_>>()
        });
        // The costliest row groups by the bytes of `a` come first, one to each group.
        assert_eq!(
            costs,
            Some(vec![vec![Some(90), Some(10)], vec![Some(60), Some(30)]])
        );
        Ok(())
    }

    /// A scan whose streams take its files as they run, and of enough files for each, keeps
    /// its groups: they share its files with the groups it was planned in.
    #[test]
    fn scans_balanced_as_they_run_keep_their_groups() -> Result<()> {
        use datafusion::common::config::ConfigOptions;
        use datafusion::physical_plan::ExecutionPlan;
        use datafusion_datasource::file_scan_config::FileScanConfig;
        use datafusion_datasource::source::DataSourceExec;

        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Int64, false),
        ]));
        let groups = (0..4)
            .map(|group| {
                FileGroup::new(
                    (0..8)
                        .map(|index| file(&format!("{group}/{index}"), [50, 50]))
                        .collect(),
                )
            })
            .collect::<Vec<_>>();
        let plan: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(
            FileScanConfigBuilder::new(
                ObjectStoreUrl::local_filesystem(),
                Arc::new(ParquetSource::new(Arc::clone(&schema))),
            )
            .with_file_groups(groups.clone())
            .build(),
        );
        let shares = |plan: &Arc<dyn ExecutionPlan>| {
            let Some(scan) = plan
                .downcast_ref::<DataSourceExec>()
                .and_then(|source| source.data_source().downcast_ref::<FileScanConfig>())
            else {
                return false;
            };
            scan.file_groups.len() == groups.len()
                && scan
                    .file_groups
                    .iter()
                    .zip(&groups)
                    .all(|(group, planned)| {
                        Arc::ptr_eq(group.shared_files(), planned.shared_files())
                    })
        };
        let mut config = ConfigOptions::default();
        config.execution.target_partitions = 4;
        config.optimizer.repartition_file_min_size = 1;
        assert!(shares(&rewrite(Arc::clone(&plan), &config)?));
        // Streams that read only their own groups are balanced by their row groups.
        config.execution.enable_file_stream_work_stealing = false;
        assert!(!shares(&rewrite(Arc::clone(&plan), &config)?));
        Ok(())
    }

    /// A scan of small files keeps a group for each, up to the groups it was planned in, however
    /// few bytes they hold: each costs its stream a request. A file's row groups alone fold into
    /// as many groups as their bytes fill.
    #[test]
    fn small_files_keep_a_group_each() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Int64, false),
        ]));
        let scan = |groups: Vec<FileGroup>| {
            FileScanConfigBuilder::new(
                ObjectStoreUrl::local_filesystem(),
                Arc::new(ParquetSource::new(Arc::clone(&schema))),
            )
            .with_file_groups(groups)
            .build()
        };
        let files: Vec<_> = (0..6).map(|i| file(&format!("f{i}"), [50, 50])).collect();
        let planned = scan(vec![
            FileGroup::new(files[..5].to_vec()),
            FileGroup::new(files[5..].to_vec()),
            FileGroup::new(vec![]),
            FileGroup::new(vec![]),
        ]);
        // 1,200 bytes fill a fraction of one group of 10 MiB, but they are six files.
        let groups = repartition_row_groups(&planned, 10 << 20).unwrap_or_default();
        assert_eq!(groups.len(), 4);
        let mut units: Vec<(String, i64)> = groups
            .iter()
            .flat_map(FileGroup::iter)
            .filter_map(|unit| Some((unit.path().to_string(), unit.range.as_ref()?.start)))
            .collect();
        units.sort();
        units.dedup();
        assert_eq!(units.len(), 12);
        assert!(groups.iter().all(|group| !group.is_empty()));

        // Two files fill two groups of four.
        let two = scan(vec![
            FileGroup::new(files[..2].to_vec()),
            FileGroup::new(vec![]),
            FileGroup::new(vec![]),
            FileGroup::new(vec![]),
        ]);
        assert_eq!(
            repartition_row_groups(&two, 10 << 20).map(|groups| groups.len()),
            Some(2)
        );
        // One file's two row groups stay together.
        let one = scan(vec![
            FileGroup::new(files[..1].to_vec()),
            FileGroup::new(vec![]),
        ]);
        assert_eq!(
            repartition_row_groups(&one, 10 << 20).map(|groups| groups.len()),
            Some(1)
        );
        Ok(())
    }
}
