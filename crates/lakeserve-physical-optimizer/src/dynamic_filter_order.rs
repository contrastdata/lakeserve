//! Moves the dynamic filters that a Parquet scan reads and that compare their column with a short
//! list of values ahead of those whose columns take several times as many bytes to decode.
//!
//! A scan with adaptive row filters measures each dynamic filter on the decoded batches, in the
//! order of its predicate, before it evaluates the ones that pay while decoding, in the order of
//! what a row they reject costs. A batch that a filter rejects whole is not checked by the
//! filters after it, so the first filter of a scan whose filters are selective completes its
//! sample first and is evaluated while decoding first; the others are then measured on the
//! rows it keeps, few and correlated with it, and seldom pay there. The order of the predicate
//! is that in which the joins above the scan pushed their filters, nearest first: the join
//! order's, which puts the filters it expects to keep fewest rows first, whatever their columns
//! cost. TPC-DS q25 evaluated a Bloom filter of three keys of `store_sales` (2.9 compressed bytes
//! a row) while decoding, and dropped the date filter (0.5 bytes), which then checked rows at
//! 39 ns a row behind it (scan CPU +28%); q37 evaluated the item filter of `inventory` (0.011
//! bytes) before the date filter, whose column of sorted dates decodes for almost nothing
//! (0.002 bytes, scan CPU +55%).
//!
//! Compressed bytes rank what decoding columns costs only where they differ widely: a row's
//! evaluation and the runs a filter keeps weigh as much where they do not, and there the join
//! order's estimate of the rows each filter keeps is the better guide (q96 is faster with its time
//! filter, 0.47 bytes, before its store filter, 0.2 bytes, which keeps 13% of the rows). Nor do
//! they tell what a filter keeps: a column takes few bytes where it has few distinct values, or
//! runs of them, and a join's filter that holds many of its values keeps a large share of its rows.
//! So only a filter that compares its column with a short list of values, as a join's does for a
//! single key of at most `hash_join_inlist_pushdown_max_distinct_values` values, moves, not one
//! that looks keys up in a Bloom filter or hash table, nor one whose values are estimated to be
//! more than [`MAX_KEPT`] of its column's, as a list of all ten warehouses (q21); and it goes ahead
//! of those before it whose columns take at least [`MIN_BYTES_RATIO`] times its bytes, as the scan
//! evaluates static filters while decoding before it has measured them only where the columns they
//! may spare take that many times theirs. q26 spent 22% more CPU in its `catalog_sales` scan with a
//! lookup of a year of dates (0.02 bytes, a fifth of the rows, most of the others pruned by its
//! bounds) ahead of a Bloom filter of customer demographics (0.87 bytes, under 2% of the rows), and
//! q3 3% more in all with a lookup of a month of each year (0.5 bytes, a twelfth of the rows) ahead
//! of a list of items (2.3 bytes, a thousandth). Static filters keep their places, which the scan
//! orders on its own. A scan whose files' column sizes planning does not know keeps its order.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{Result, Statistics};
use datafusion::config::ConfigOptions;
use datafusion::datasource::physical_plan::{
    FileGroup, FileScanConfig, FileScanConfigBuilder, FileSource,
};
use datafusion::datasource::source::DataSourceExec;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{Column, DynamicFilterPhysicalExpr};
use datafusion::physical_expr::utils::{collect_columns, conjunction, split_conjunction};
use datafusion::physical_plan::joins::HashJoinExec;
use datafusion::physical_plan::{ChildrenPropertiesMode, ExecutionPlan, ReplaceChildrenOptions};
use lakeserve_common_datafusion::scan::{ParquetScanMetadata, parquet_scan, position};

use crate::key_summaries::dynamic_filter_id;
use crate::statistics::SessionStatistics;

/// How many times the compressed bytes of a filter's columns those of a filter before it must take
/// for it to go ahead of that one (the Parquet scan's `PROMISING_RATIO`).
const MIN_BYTES_RATIO: f64 = 4.0;

/// The share of the probe side's rows at most that a join's filter is estimated to keep for it to
/// move: a filter that keeps more saves less decoding than reading in two passes costs, as the
/// Parquet scan judges a static filter (`MAX_STATIC_KEPT`).
const MAX_KEPT: f64 = 0.5;

/// `plan` with each dynamic filter of a Parquet scan that lists few of its column's values ahead
/// of those whose columns take [`MIN_BYTES_RATIO`] times its bytes. `plan` has the dynamic
/// filters pushed down; `statistics` estimate the inputs of its joins.
pub(crate) fn order_dynamic_filters(
    plan: Arc<dyn ExecutionPlan>,
    statistics: &SessionStatistics<'_>,
    config: &ConfigOptions,
) -> Result<Arc<dyn ExecutionPlan>> {
    // Estimating a join's inputs can mean estimating the entire tree below it. Wait
    // until the scan would actually move its filter ahead of a more costly one.
    let mut producers = HashMap::<_, Vec<_>>::new();
    plan.apply(|node| {
        if let Some(join) = node.downcast_ref::<HashJoinExec>()
            && let Some(id) = dynamic_filter_id(join)
        {
            producers.entry(id).or_default().push(Arc::clone(node));
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    // One filter can reach several scans. Check its producers only once, retaining
    // the filter's place if any producer would keep it there.
    let mut staying = HashSet::new();
    let mut stays = |id| {
        if let Some(joins) = producers.remove(&id)
            && joins.iter().any(|node| {
                node.downcast_ref::<HashJoinExec>()
                    .is_some_and(|join| !lists_few_keys(join, statistics, config))
            })
        {
            staying.insert(id);
        }
        staying.contains(&id)
    };
    plan.transform_up(|node| {
        if let Some(join) = node.downcast_ref::<HashJoinExec>()
            && let Some(probe) = sparse_probe(join, statistics)
        {
            let children = vec![Arc::clone(join.left()), probe];
            return Ok(Transformed::yes(node.replace_children(
                children,
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )?));
        }
        Ok(match ordered(&node, &mut stays) {
            Some(scan) => Transformed::yes(scan),
            None => Transformed::no(node),
        })
    })
    .map(|transformed| transformed.data)
}

/// A sparse dynamic filter can leave just a few probe keys per batch. Caching
/// the columns also read by the residual then rounds those sparse reads up to
/// whole batches. Let the decoder read the selected rows again in that case.
/// Keep the cache for scans with several dynamic filters, where decoding a key
/// once can also spare work evaluating another filter.
fn sparse_probe(
    join: &HashJoinExec,
    statistics: &SessionStatistics<'_>,
) -> Option<Arc<dyn ExecutionPlan>> {
    join.filter()?;
    let [(_, key)] = join.on() else { return None };
    let column = key.downcast_ref::<Column>()?;
    let (config, source) = parquet_scan(join.right())?;
    if !source.adaptive_row_filters()
        || source.max_predicate_cache_size() == Some(0)
        || !join
            .right()
            .schema()
            .field(column.index())
            .data_type()
            .is_integer()
    {
        return None;
    }
    let predicate = source.filter()?;
    let terms = split_conjunction(&predicate);
    let mut dynamic = terms
        .iter()
        .filter(|term| term.is::<DynamicFilterPhysicalExpr>());
    if terms.len() < 2
        || dynamic.next()?.expression_id()? != dynamic_filter_id(join)?
        || dynamic.next().is_some()
    {
        return None;
    }
    let build = *statistics
        .compute(join.left().as_ref())
        .ok()?
        .num_rows
        .get_value()?;
    let probe = statistics.compute(join.right().as_ref()).ok()?;
    if !sparse_keys(build, &probe, column.index()) {
        return None;
    }
    let mut options = source.table_parquet_options().clone();
    options.global.max_predicate_cache_size = Some(0);
    let source = source.clone().with_table_parquet_options(options);
    let config = FileScanConfigBuilder::from(config.clone())
        .with_source(Arc::new(source))
        .build();
    Some(DataSourceExec::from_data_source(config))
}

/// At most one build row per 64 possible probe keys. Scattered matches
/// then leave runs of about 32 rows, the shortest runs the adaptive reader
/// tries to skip. A large scan can have very few keys. In the absence of
/// a distinct count, bound the estimate by both its rows and integer range.
fn sparse_keys(build: usize, probe: &Statistics, index: usize) -> bool {
    let Some(key) = probe.column_statistics.get(index) else {
        return false;
    };
    let Some(&rows) = probe.num_rows.get_value() else {
        return false;
    };
    let keys = key.distinct_count.get_value().copied().or_else(|| {
        let min = position(key.min_value.get_value()?)?;
        let max = position(key.max_value.get_value()?)?;
        Some((max - min + 1.0) as usize)
    });
    build > 0 && keys.is_some_and(|n| build <= n.min(rows) / 64)
}

/// `node`, a Parquet scan with more than one dynamic filter, with each that does not stay ahead
/// of those whose columns take [`MIN_BYTES_RATIO`] times its bytes; `None` if it is no such scan,
/// no filter moves, or the sizes of its columns are unknown.
fn ordered(
    node: &Arc<dyn ExecutionPlan>,
    mut stays: impl FnMut(u64) -> bool,
) -> Option<Arc<dyn ExecutionPlan>> {
    let (config, source) = parquet_scan(node)?;
    let predicate = source.filter()?;
    let conjuncts = split_conjunction(&predicate);
    let dynamic: Vec<usize> = conjuncts
        .iter()
        .enumerate()
        .filter(|(_, conjunct)| conjunct.is::<DynamicFilterPhysicalExpr>())
        .map(|(position, _)| position)
        .collect();
    if dynamic.len() < 2 {
        return None;
    }
    let read: Vec<Vec<String>> = dynamic
        .iter()
        .map(|&position| {
            let mut names: Vec<String> = collect_columns(conjuncts[position])
                .iter()
                .map(|column| column.name().to_owned())
                .collect();
            names.sort_unstable();
            names
        })
        .collect();
    let mut wanted: Vec<&str> = read.iter().flatten().map(String::as_str).collect();
    wanted.sort_unstable();
    wanted.dedup();
    let sizes = ColumnSizes::of(config, &wanted);
    let costs = read
        .iter()
        .map(|names| sizes.bytes_per_row(names))
        .collect::<Option<Vec<_>>>()?;
    let order = cheap_first(&costs, |index| {
        conjuncts[dynamic[index]]
            .expression_id()
            .is_some_and(&mut stays)
    });
    if order.iter().enumerate().all(|(rank, &index)| rank == index) {
        return None;
    }
    let mut reordered: Vec<Arc<dyn PhysicalExpr>> = conjuncts.iter().copied().cloned().collect();
    for (&position, &index) in dynamic.iter().zip(&order) {
        reordered[position] = Arc::clone(conjuncts[dynamic[index]]);
    }
    let source = source.with_predicate(conjunction(reordered));
    let config = FileScanConfigBuilder::from(config.clone())
        .with_source(Arc::new(source))
        .build();
    Some(DataSourceExec::from_data_source(config) as Arc<dyn ExecutionPlan>)
}

/// Move each filter ahead of those before it that cost at least [`MIN_BYTES_RATIO`]
/// times as much, nearest first. Ask whether it must stay only when it could move.
fn cheap_first(costs: &[f64], mut stays: impl FnMut(usize) -> bool) -> Vec<usize> {
    let mut order: Vec<usize> = Vec::with_capacity(costs.len());
    for (index, &bytes) in costs.iter().enumerate() {
        let mut position = order.len();
        while position > 0 {
            let before = costs[order[position - 1]];
            if before <= 0.0 || before < bytes * MIN_BYTES_RATIO {
                break;
            }
            if position == order.len() && stays(index) {
                break;
            }
            position -= 1;
        }
        order.insert(position, index);
    }
    order
}

/// Whether `join`'s dynamic filter is estimated to compare its key with a list of the build's
/// values, as it does for a single key of at most `hash_join_inlist_pushdown_max_distinct_values`
/// values, rather than to look keys up in a Bloom filter or hash table, and to keep at most
/// [`MAX_KEPT`] of the probe side's rows: the build's values over the probe key's, where both are
/// estimated.
fn lists_few_keys(
    join: &HashJoinExec,
    statistics: &SessionStatistics<'_>,
    config: &ConfigOptions,
) -> bool {
    let [(build_key, probe_key)] = join.on() else {
        return false;
    };
    let distinct = |plan: &Arc<dyn ExecutionPlan>, key: &Arc<dyn PhysicalExpr>| {
        let statistics = statistics.compute(plan.as_ref()).ok()?;
        key.downcast_ref::<Column>()
            .and_then(|column| statistics.column_statistics.get(column.index()))
            .and_then(|column| column.distinct_count.get_value().copied())
            .or_else(|| statistics.num_rows.get_value().copied())
    };
    let Some(values) = distinct(join.left(), build_key) else {
        return false;
    };
    values
        <= config
            .optimizer
            .hash_join_inlist_pushdown_max_distinct_values
        && distinct(join.right(), probe_key)
            .is_none_or(|probed| values as f64 <= probed as f64 * MAX_KEPT)
}

/// The compressed bytes and rows of some top-level columns of the row groups that a scan reads,
/// as planning read them from its files' footers.
struct ColumnSizes<'a> {
    /// Compressed bytes of each column, by name, in the order of the names; `None` for a column
    /// that no row group read holds.
    bytes: Vec<(&'a str, Option<u64>)>,
    rows: u64,
    /// Whether every unit of the scan had its row groups planned.
    complete: bool,
}

impl<'a> ColumnSizes<'a> {
    /// The sizes of the columns named `wanted`, sorted: a table can have hundreds of columns, of
    /// which the filters read a few.
    fn of(config: &FileScanConfig, wanted: &[&'a str]) -> Self {
        let mut sizes = Self {
            bytes: wanted.iter().map(|&name| (name, None)).collect(),
            rows: 0,
            complete: true,
        };
        for unit in config.file_groups.iter().flat_map(FileGroup::iter) {
            let Some(metadata) = unit.extensions.get::<ParquetScanMetadata>() else {
                sizes.complete = false;
                continue;
            };
            let positions: Vec<Option<usize>> = wanted
                .iter()
                .map(|name| metadata.columns.iter().position(|column| column == name))
                .collect();
            // A unit cut from a file reads the row groups that start within its range.
            for group in metadata.row_groups.iter().filter(|group| {
                unit.range
                    .as_ref()
                    .is_none_or(|range| range.contains(group.offset))
            }) {
                sizes.rows += group.num_rows;
                for ((_, bytes), position) in sizes.bytes.iter_mut().zip(&positions) {
                    if let Some(size) = position.and_then(|p| group.column_sizes.get(p)) {
                        *bytes = Some(bytes.unwrap_or(0) + size);
                    }
                }
            }
        }
        sizes
    }

    /// The compressed bytes a row of the columns `names` takes; `None` if unknown.
    fn bytes_per_row(&self, names: &[String]) -> Option<f64> {
        if !self.complete || self.rows == 0 || names.is_empty() {
            return None;
        }
        let bytes = names
            .iter()
            .map(|name| {
                let found = self
                    .bytes
                    .binary_search_by(|(column, _)| (*column).cmp(name.as_str()))
                    .ok()?;
                self.bytes[found].1
            })
            .sum::<Option<u64>>()?;
        Some(bytes as f64 / self.rows as f64)
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::arrow::array::Int64Array;
    use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::common::stats::Precision;
    use datafusion::common::{JoinType, NullEquality};
    use datafusion::datasource::listing::PartitionedFile;
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::datasource::physical_plan::ParquetSource;
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::expressions::{BinaryExpr, col, lit};
    use datafusion::physical_optimizer::PhysicalOptimizerRule;
    use datafusion::physical_plan::joins::PartitionMode;
    use lakeserve_common_datafusion::scan::ParquetRowGroup;

    use super::*;

    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("date", DataType::Int64, true),
            Field::new("item", DataType::Int64, true),
            Field::new("customer", DataType::Int64, true),
            Field::new("quantity", DataType::Int64, true),
        ]))
    }

    /// A dynamic filter on `columns`, of which the join has yet to publish keys.
    fn dynamic(schema: &SchemaRef, columns: &[&str]) -> Arc<dyn PhysicalExpr> {
        let columns = columns
            .iter()
            .map(|name| col(name, schema).unwrap())
            .collect();
        Arc::new(DynamicFilterPhysicalExpr::new(columns, lit(true)))
    }

    fn compare(schema: &SchemaRef, column: &str, value: i64) -> Arc<dyn PhysicalExpr> {
        Arc::new(BinaryExpr::new(
            col(column, schema).unwrap(),
            Operator::GtEq,
            lit(value),
        ))
    }

    /// A unit of one row group of 1000 rows, whose columns take `sizes` compressed bytes.
    fn unit(sizes: &[u64]) -> PartitionedFile {
        PartitionedFile::new("f.parquet".to_string(), 1 << 20).with_extension(ParquetScanMetadata {
            row_groups: vec![ParquetRowGroup {
                offset: 4,
                compressed_size: sizes.iter().sum(),
                num_rows: 1000,
                column_sizes: sizes.to_vec(),
            }],
            dictionaries: None,
            columns: ["date", "item", "customer", "quantity"]
                .map(String::from)
                .into(),
        })
    }

    fn scan(
        schema: &SchemaRef,
        predicate: Vec<Arc<dyn PhysicalExpr>>,
        units: Vec<PartitionedFile>,
    ) -> Arc<dyn ExecutionPlan> {
        let mut source = ParquetSource::new(Arc::clone(schema));
        if !predicate.is_empty() {
            source = source.with_predicate(conjunction(predicate));
        }
        let config =
            FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), Arc::new(source))
                .with_file_groups(vec![FileGroup::new(units)])
                .build();
        DataSourceExec::from_data_source(config) as Arc<dyn ExecutionPlan>
    }

    /// `plan` ordered without joins: none of its filters looks keys up.
    fn order(plan: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
        order_dynamic_filters(
            plan,
            &SessionStatistics::default(),
            &ConfigOptions::default(),
        )
    }

    fn predicate(plan: &Arc<dyn ExecutionPlan>) -> Vec<Arc<dyn PhysicalExpr>> {
        let (_, source) = parquet_scan(plan).unwrap();
        split_conjunction(&source.filter().unwrap())
            .into_iter()
            .cloned()
            .collect()
    }

    fn same(actual: &[Arc<dyn PhysicalExpr>], expected: &[&Arc<dyn PhysicalExpr>]) -> bool {
        actual.len() == expected.len()
            && actual
                .iter()
                .zip(expected)
                .all(|(actual, expected)| Arc::ptr_eq(actual, expected))
    }

    #[test]
    fn cheap_filters_move_ahead_of_costly_ones() -> Result<()> {
        let schema = schema();
        let static_filter = compare(&schema, "quantity", 100);
        let keys = dynamic(&schema, &["item", "customer"]);
        let item = dynamic(&schema, &["item"]);
        let date = dynamic(&schema, &["date"]);
        let plan = scan(
            &schema,
            vec![
                Arc::clone(&static_filter),
                Arc::clone(&keys),
                Arc::clone(&item),
                Arc::clone(&date),
            ],
            vec![unit(&[100, 2000, 3000, 500])],
        );
        let ordered = order(plan)?;
        assert!(same(
            &predicate(&ordered),
            &[&static_filter, &date, &keys, &item]
        ));
        Ok(())
    }

    #[test]
    fn static_filters_keep_their_places() -> Result<()> {
        let schema = schema();
        let item = dynamic(&schema, &["item"]);
        let static_filter = compare(&schema, "quantity", 100);
        let date = dynamic(&schema, &["date"]);
        let plan = scan(
            &schema,
            vec![
                Arc::clone(&item),
                Arc::clone(&static_filter),
                Arc::clone(&date),
            ],
            vec![unit(&[100, 2000, 3000, 500])],
        );
        let ordered = order(plan)?;
        assert!(same(&predicate(&ordered), &[&date, &static_filter, &item]));
        Ok(())
    }

    #[test]
    fn order_kept_where_sizes_are_unknown_or_alike() -> Result<()> {
        let schema = schema();
        let item = dynamic(&schema, &["item"]);
        let date = dynamic(&schema, &["date"]);
        let filters = || vec![Arc::clone(&item), Arc::clone(&date)];
        // A unit that planning did not read the footer of.
        let unknown = PartitionedFile::new("g.parquet".to_string(), 1 << 20);
        let plan = scan(&schema, filters(), vec![unit(&[100, 2000, 0, 0]), unknown]);
        assert!(same(&predicate(&order(plan)?), &[&item, &date]));
        let plan = scan(&schema, filters(), vec![unit(&[700, 700, 0, 0])]);
        assert!(same(&predicate(&order(plan)?), &[&item, &date]));
        // Dates take less than a quarter of the bytes of items only in the second scan.
        let plan = scan(&schema, filters(), vec![unit(&[600, 2000, 0, 0])]);
        assert!(same(&predicate(&order(plan)?), &[&item, &date]));
        let plan = scan(&schema, filters(), vec![unit(&[500, 2000, 0, 0])]);
        assert!(same(&predicate(&order(plan)?), &[&date, &item]));
        Ok(())
    }

    #[test]
    fn filters_pass_only_those_several_times_as_costly() {
        let lists = |costs: &[f64]| cheap_first(costs, |_| false);
        assert_eq!(lists(&[2.9, 0.5, 0.2]), vec![1, 2, 0]);
        assert_eq!(lists(&[0.47, 0.56, 0.2]), vec![0, 1, 2]);
        assert_eq!(lists(&[0.011, 0.002]), vec![1, 0]);
        assert_eq!(lists(&[0.0, 0.0, 1.0, 0.0]), vec![0, 1, 3, 2]);
    }

    #[test]
    fn only_lists_move() {
        // A list of dates passes a lookup of three keys. A lookup of dates passes neither
        // a list of items nor a lookup of customers.
        assert_eq!(cheap_first(&[2.9, 0.5], |i| i == 0), vec![1, 0]);
        assert_eq!(cheap_first(&[2.3, 0.5], |i| i == 1), vec![0, 1]);
        assert_eq!(cheap_first(&[0.87, 0.02], |_| true), vec![0, 1]);
    }

    #[test]
    fn only_estimate_filters_that_could_move() {
        let mut estimated = vec![];
        let order = cheap_first(&[2.0, 1.0, 0.25, 0.24], |i| {
            estimated.push(i);
            i == 3
        });
        assert_eq!(order, vec![2, 0, 1, 3]);
        assert_eq!(estimated, vec![2, 3]);
    }

    #[test]
    fn units_count_the_row_groups_of_their_ranges() -> Result<()> {
        let schema = schema();
        let item = dynamic(&schema, &["item"]);
        let date = dynamic(&schema, &["date"]);
        // Two row groups: dates are large in the first, items in the second, which alone the
        // scan reads.
        let metadata = ParquetScanMetadata {
            row_groups: vec![
                ParquetRowGroup {
                    offset: 4,
                    compressed_size: 0,
                    num_rows: 1000,
                    column_sizes: vec![9000, 100, 0, 0],
                },
                ParquetRowGroup {
                    offset: 10_000,
                    compressed_size: 0,
                    num_rows: 1000,
                    column_sizes: vec![100, 2000, 0, 0],
                },
            ],
            dictionaries: None,
            columns: ["date", "item", "customer", "quantity"]
                .map(String::from)
                .into(),
        };
        let unit = PartitionedFile::new_with_range("f.parquet".to_string(), 1 << 20, 9_000, 20_000)
            .with_extension(metadata);
        let plan = scan(
            &schema,
            vec![Arc::clone(&item), Arc::clone(&date)],
            vec![unit],
        );
        assert!(same(&predicate(&order(plan)?), &[&date, &item]));
        Ok(())
    }

    #[test]
    fn sparse_probes_need_enough_rows_and_keys() {
        use datafusion::common::ScalarValue;

        let mut probe = Statistics::new_unknown(&schema());
        probe.num_rows = Precision::Inexact(64_000);
        assert!(!sparse_keys(10, &probe, 0));
        probe.column_statistics[0].min_value = Precision::Exact(ScalarValue::Int64(Some(-320)));
        probe.column_statistics[0].max_value = Precision::Exact(ScalarValue::Int64(Some(319)));
        assert!(sparse_keys(10, &probe, 0));
        assert!(!sparse_keys(11, &probe, 0));
        assert!(!sparse_keys(0, &probe, 0));
        probe.column_statistics[0].distinct_count = Precision::Inexact(32);
        assert!(!sparse_keys(10, &probe, 0));
        probe.column_statistics[0].distinct_count = Precision::Inexact(640);
        probe.num_rows = Precision::Inexact(639);
        assert!(!sparse_keys(10, &probe, 0));
        probe.num_rows = Precision::Absent;
        assert!(!sparse_keys(10, &probe, 0));
    }

    #[test]
    fn only_sparse_filtered_probes_bypass_the_cache() -> Result<()> {
        use datafusion::common::JoinSide;
        use datafusion::physical_plan::joins::utils::{ColumnIndex, JoinFilter};

        let cache = |keys: i64, adaptive: bool, residual: bool| -> Result<Option<usize>> {
            let schema = schema();
            let source = ParquetSource::new(Arc::clone(&schema));
            let mut options = source.table_parquet_options().clone();
            options.global.adaptive_row_filters = adaptive;
            options.global.max_predicate_cache_size = Some(1 << 20);
            let source = source
                .with_table_parquet_options(options)
                .with_predicate(compare(&schema, "quantity", 10));
            let mut stats = Statistics::new_unknown(&schema);
            stats.num_rows = Precision::Exact(100_000);
            stats.column_statistics[0].distinct_count = Precision::Exact(10_000);
            let scan =
                FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), Arc::new(source))
                    .with_file_groups(vec![FileGroup::new(vec![unit(&[100, 2000, 3000, 500])])])
                    .with_statistics(stats)
                    .build();
            let left = build("k", keys)?;
            let filter = residual.then(|| {
                JoinFilter::new(
                    Arc::new(BinaryExpr::new(
                        Arc::new(Column::new("k", 0)),
                        Operator::Lt,
                        Arc::new(Column::new("quantity", 1)),
                    )),
                    vec![
                        ColumnIndex {
                            index: 0,
                            side: JoinSide::Left,
                        },
                        ColumnIndex {
                            index: 3,
                            side: JoinSide::Right,
                        },
                    ],
                    Arc::new(Schema::new(vec![
                        left.schema().field(0).clone(),
                        schema.field(3).clone(),
                    ])),
                )
            });
            let join = HashJoinExec::try_new(
                left,
                DataSourceExec::from_data_source(scan),
                vec![(Arc::new(Column::new("k", 0)), col("date", &schema)?)],
                filter,
                &JoinType::Inner,
                None,
                PartitionMode::CollectLeft,
                NullEquality::NullEqualsNothing,
                false,
            )?;
            let plan = crate::filter_pushdown::PostFilterPushdown::default()
                .optimize(Arc::new(join), &ConfigOptions::default())?;
            let probe = plan.downcast_ref::<HashJoinExec>().unwrap().right();
            let (_, source) = parquet_scan(probe).unwrap();
            Ok(source.max_predicate_cache_size())
        };
        assert_eq!(cache(2, true, true)?, Some(0));
        assert_eq!(cache(1000, true, true)?, Some(1 << 20));
        assert_eq!(cache(2, false, true)?, Some(1 << 20));
        assert_eq!(cache(2, true, false)?, Some(1 << 20));
        Ok(())
    }

    /// A build of `rows` distinct keys.
    fn build(name: &str, rows: i64) -> Result<Arc<dyn ExecutionPlan>> {
        let schema = Arc::new(Schema::new(vec![Field::new(name, DataType::Int64, true)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from_iter_values(0..rows))],
        )?;
        Ok(MemorySourceConfig::try_new_exec(&[vec![batch]], schema, None)? as _)
    }

    /// The join of a build of `rows` keys with `probe` on its column `key`.
    fn join(rows: i64, probe: Arc<dyn ExecutionPlan>, key: &str) -> Result<Arc<dyn ExecutionPlan>> {
        let on = vec![(
            Arc::new(Column::new("k", 0)) as Arc<dyn PhysicalExpr>,
            col(key, &probe.schema())?,
        )];
        Ok(Arc::new(HashJoinExec::try_new(
            build("k", rows)?,
            probe,
            on,
            None,
            &JoinType::Inner,
            None,
            PartitionMode::CollectLeft,
            NullEquality::NullEqualsNothing,
            false,
        )?))
    }

    /// A scan of 1000 rows whose dates have `dates` distinct values, if known.
    fn counted_scan(dates: Option<usize>) -> Arc<dyn ExecutionPlan> {
        let schema = schema();
        let source = ParquetSource::new(Arc::clone(&schema));
        let mut statistics = Statistics::new_unknown(&schema);
        statistics.num_rows = Precision::Exact(1000);
        if let Some(dates) = dates {
            statistics.column_statistics[0].distinct_count = Precision::Inexact(dates);
        }
        let config =
            FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), Arc::new(source))
                .with_file_groups(vec![FileGroup::new(vec![unit(&[100, 2000, 3000, 500])])])
                .with_statistics(statistics)
                .build();
        DataSourceExec::from_data_source(config) as Arc<dyn ExecutionPlan>
    }

    #[test]
    fn lists_of_most_values_stay() -> Result<()> {
        let lists = |keys: i64, dates: Option<usize>| -> Result<bool> {
            let plan = join(keys, counted_scan(dates), "date")?;
            let join = plan.downcast_ref::<HashJoinExec>().unwrap();
            Ok(lists_few_keys(
                join,
                &SessionStatistics::default(),
                &ConfigOptions::default(),
            ))
        };
        // Ten dates of a hundred keep a tenth of the rows.
        assert!(lists(10, Some(100))?);
        // Ten of fifteen keep two thirds, ten of ten all.
        assert!(!lists(10, Some(15))?);
        assert!(!lists(10, Some(10))?);
        // Ten of a number unknown may keep few.
        assert!(lists(10, None)?);
        // A thousand dates are looked up.
        assert!(!lists(1000, Some(100_000))?);
        Ok(())
    }

    /// The predicate of the probe scan of joins of builds of `rows` keys with its columns `keys`,
    /// the first nearest, after the filter pushdown that orders them.
    fn pushed(keys: [(&str, i64); 2]) -> Result<Vec<Arc<dyn PhysicalExpr>>> {
        let schema = schema();
        let probe = scan(&schema, vec![], vec![unit(&[100, 2000, 3000, 500])]);
        let [(inner, inner_rows), (outer, outer_rows)] = keys;
        let plan = join(outer_rows, join(inner_rows, probe, inner)?, outer)?;
        let plan = crate::filter_pushdown::PostFilterPushdown::default()
            .optimize(plan, &ConfigOptions::default())?;
        let mut scans = vec![];
        plan.apply(|node| {
            if parquet_scan(node).is_some() {
                scans.push(predicate(node));
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        Ok(scans.pop().unwrap())
    }

    /// The columns of `filters`, each one's.
    fn columns_of(filters: &[Arc<dyn PhysicalExpr>]) -> Vec<String> {
        filters
            .iter()
            .map(|filter| {
                let mut names: Vec<String> = collect_columns(filter)
                    .iter()
                    .map(|column| column.name().to_string())
                    .collect();
                names.sort();
                names.join(",")
            })
            .collect()
    }

    #[test]
    fn only_listed_keys_move() -> Result<()> {
        // The join on dates lists its ten keys; the one on items looks up its thousand.
        let filters = pushed([("item", 1000), ("date", 10)])?;
        assert_eq!(columns_of(&filters), ["date", "item"]);
        // A lookup of dates does not pass a list of items, however cheap its column.
        let filters = pushed([("item", 10), ("date", 1000)])?;
        assert_eq!(columns_of(&filters), ["item", "date"]);
        // Nor a lookup of items.
        let filters = pushed([("item", 1000), ("date", 1000)])?;
        assert_eq!(columns_of(&filters), ["item", "date"]);
        Ok(())
    }
}
