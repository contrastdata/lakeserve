//! Estimates of the distinct combinations of several columns of one table from the counts that
//! its statistics keep of groups of its columns ([`ColumnGroupStatistics`]), where estimates of
//! single columns take the columns as independent. A count of exactly the columns is their
//! estimate. Otherwise counts bound it: a group's count is at most the product of the counts of
//! the parts it divides into, at most the count of any group of more of the table's columns, and
//! at least the count of any group of fewer of them, as PostgreSQL's
//! `estimate_multivariate_ndistinct` combines its extended statistics.

use std::sync::Arc;

use datafusion::common::{JoinType, Result, Statistics};
use datafusion::datasource::physical_plan::FileScanConfig;
use datafusion::datasource::source::DataSourceExec;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::HashJoinExec;
use datafusion::physical_plan::operator_statistics::ndv_after_selectivity;
use lakeserve_common_datafusion::scan::{ColumnGroupCount, ColumnGroupStatistics};

use super::comparison::column_of;
use super::domain::{base_column, table_statistics};

/// The most distinct columns whose divisions into counted groups are searched; beyond them the
/// columns' parts are the counted groups' only bounds.
const MAX_DIVIDED_COLUMNS: usize = 12;

/// The share of a table's rows that the distinct values of a column reach for planning to take it
/// as a key of the table: theta sketches of 4096 entries, as Iceberg's, estimate a count within
/// about 1.6%.
const KEY_DISTINCT_SHARE: f64 = 0.95;

/// How a group of columns is estimated, for the wanted groups that planning notes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum GroupUse {
    Join,
    Aggregate,
}

impl GroupUse {
    fn name(self) -> &'static str {
        match self {
            Self::Join => "join",
            Self::Aggregate => "aggregate",
        }
    }
}

/// The counts of groups of columns of the table that `leaf` scans, which planning attaches to the
/// scans of tables, with none if the session does not estimate with them.
pub(crate) fn leaf_group_statistics(
    leaf: &Arc<dyn ExecutionPlan>,
) -> Option<(&FileScanConfig, Arc<ColumnGroupStatistics>)> {
    let config = leaf
        .downcast_ref::<DataSourceExec>()?
        .data_source()
        .downcast_ref::<FileScanConfig>()?;
    let statistics = config
        .file_groups
        .iter()
        .flat_map(|group| group.iter())
        .next()?
        .extensions
        .get_arc::<ColumnGroupStatistics>()?;
    Some((config, statistics))
}

/// The name in the table's schema of the column that output column `index` of a scan reads.
pub(crate) fn table_column(config: &FileScanConfig, index: usize) -> Option<String> {
    let index = table_index(config, index)?;
    let schema = config.file_source.table_schema().table_schema();
    (index < schema.fields().len()).then(|| schema.field(index).name().clone())
}

/// The table schema index of the scan's output column `index`.
pub(crate) fn table_index(config: &FileScanConfig, index: usize) -> Option<usize> {
    match config.file_source.projection() {
        Some(projection) => Some(column_of(&projection.iter().nth(index)?.expr)?.index()),
        None => Some(index),
    }
}

/// A table's columns, sorted and distinct, with their distinct values.
pub(crate) struct TableColumns {
    pub statistics: Arc<ColumnGroupStatistics>,
    pub columns: Vec<(String, usize)>,
}

impl TableColumns {
    /// `columns` of the table that `statistics` describes, with their distinct values: sorted, and
    /// each once, with its first count.
    pub(crate) fn new(
        statistics: Arc<ColumnGroupStatistics>,
        columns: impl IntoIterator<Item = (String, usize)>,
    ) -> Self {
        let mut columns = columns.into_iter().collect::<Vec<_>>();
        // A stable sort keeps the first count of a column first.
        columns.sort_by(|a, b| a.0.cmp(&b.0));
        columns.dedup_by(|a, b| a.0 == b.0);
        Self {
            statistics,
            columns,
        }
    }

    fn names(&self) -> Vec<String> {
        self.columns.iter().map(|(name, _)| name.clone()).collect()
    }

    /// The distinct combinations of the columns, of at most `rows`, if the table counts a group
    /// that bounds them; notes them as wanted if it counts none of exactly them.
    pub(crate) fn estimate(&self, rows: usize, usage: GroupUse) -> Option<usize> {
        if self.columns.len() < 2 {
            return None;
        }
        let names = self.names();
        self.statistics.want(&names, usage.name());
        let singles = self
            .columns
            .iter()
            .map(|(_, distinct)| *distinct)
            .collect::<Vec<_>>();
        group_estimate(&names, &singles, &self.statistics.groups, rows)
    }
}

/// The distinct combinations of `columns`, sorted and distinct, whose single distinct counts are
/// `singles`, of at most `rows`, from the groups of `groups` that bound them, if any does: a
/// group of exactly the columns, or else the least of the products of the counts of the columns'
/// divisions into groups and single columns and of the counts of groups of more columns, at least
/// the most of the counts of groups of fewer columns and of single columns.
pub(crate) fn group_estimate(
    columns: &[String],
    singles: &[usize],
    groups: &[ColumnGroupCount],
    rows: usize,
) -> Option<usize> {
    let count = |group: &ColumnGroupCount| usize::try_from(group.distinct).unwrap_or(usize::MAX);
    let singles_product = || {
        singles.iter().fold(1usize, |product, &distinct| {
            product.saturating_mul(distinct.max(1))
        })
    };
    let mut upper = rows;
    let mut lower = singles.iter().copied().max().unwrap_or(1);
    let mut parts = vec![];
    let mut bounded = false;
    for group in groups {
        let within = group
            .columns
            .iter()
            .all(|column| columns.binary_search(column).is_ok());
        let covers = columns
            .iter()
            .all(|column| group.columns.binary_search(column).is_ok());
        match (within, covers) {
            // A group's count holds combinations with nulls, which single counts leave out, and a
            // sketch's error: never more than the product of the single counts, which estimates
            // without the group take.
            (true, true) => {
                return Some(count(group).min(singles_product()).min(rows).max(1));
            }
            (false, true) => {
                upper = upper.min(count(group));
                bounded = true;
            }
            (true, false) if group.columns.len() > 1 => {
                lower = lower.max(count(group));
                let mask = group.columns.iter().fold(0u64, |mask, column| {
                    let index = columns.binary_search(column).unwrap_or_default();
                    mask | (1 << index.min(63))
                });
                parts.push((mask, count(group)));
                bounded = true;
            }
            _ => {}
        }
    }
    if !bounded {
        return None;
    }
    let product = if columns.len() <= MAX_DIVIDED_COLUMNS {
        least_division(singles, &parts)
    } else {
        singles_product()
    };
    Some(product.min(upper).max(lower).min(rows).max(1))
}

/// The least product of the counts of the parts that the columns of `singles` divide into: single
/// columns, and the groups of `parts` (masks of the columns, with their counts).
fn least_division(singles: &[usize], parts: &[(u64, usize)]) -> usize {
    let full = (1usize << singles.len()) - 1;
    let mut least = vec![usize::MAX; full + 1];
    least[0] = 1;
    for mask in 1..=full {
        let first = mask.isolate_lowest_one();
        let column = first.trailing_zeros() as usize;
        let mut best = singles[column].max(1).saturating_mul(least[mask & !first]);
        for &(part, count) in parts {
            let part = part as usize;
            if part & first != 0 && part & !mask == 0 {
                best = best.min(count.max(1).saturating_mul(least[mask & !part]));
            }
        }
        least[mask] = best;
    }
    least[full]
}

/// A table that grouped columns were read from: its scan, the counts of groups of its columns if
/// the scan has them, and the product of its grouped columns' distinct values.
type ReadTable<'a> = (&'a Arc<dyn ExecutionPlan>, Option<Table<'a>>, usize);

/// A join of a table on a key of its own with a column of another table read with it.
struct KeyJoin {
    /// The position of the table joined on its key.
    dimension: usize,
    /// The position of the other table, whose scan counts groups of its columns.
    fact: usize,
    /// The other table's column, with its distinct values.
    column: (String, usize),
}

/// A table that columns were read from, with the counts of groups of its columns.
#[derive(Clone)]
struct Table<'a> {
    leaf: &'a Arc<dyn ExecutionPlan>,
    statistics: Arc<ColumnGroupStatistics>,
    /// The rows of the table, and its columns' distinct values, before filters.
    table: Statistics,
    /// The columns read, with their distinct values in the table.
    columns: Vec<(String, usize)>,
}

impl<'a> Table<'a> {
    /// The table that output column `index` of `plan` was read from, if its scan has counts of
    /// groups of its columns, and the column's name and distinct values in it.
    fn of(plan: &'a Arc<dyn ExecutionPlan>, index: usize) -> Result<Option<(Self, String, usize)>> {
        let Some((leaf, index)) = base_column(plan, index) else {
            return Ok(None);
        };
        let Some((config, statistics)) = leaf_group_statistics(leaf) else {
            return Ok(None);
        };
        let Some(name) = table_column(config, index) else {
            return Ok(None);
        };
        let table = table_statistics(leaf)?;
        let Some(&rows) = table.num_rows.get_value() else {
            return Ok(None);
        };
        let distinct = table
            .column_statistics
            .get(index)
            .and_then(|column| column.distinct_count.get_value().copied())
            .unwrap_or(rows)
            .max(1);
        Ok(Some((
            Self {
                leaf,
                statistics,
                table,
                columns: vec![],
            },
            name,
            distinct,
        )))
    }

    fn rows(&self) -> usize {
        self.table
            .num_rows
            .get_value()
            .copied()
            .unwrap_or(usize::MAX)
    }
}

/// The distinct combinations of output columns `columns` of a join's input `plan`, if they were
/// all read from one table whose counts of groups of columns bound them, of at most the table's
/// rows, for the join reorder's estimates of joins on several keys.
pub(crate) fn relation_group_domain(
    plan: &Arc<dyn ExecutionPlan>,
    columns: &[usize],
) -> Result<Option<usize>> {
    let mut table: Option<Table> = None;
    for &index in columns {
        let Some((mut found, name, distinct)) = Table::of(plan, index)? else {
            return Ok(None);
        };
        match &mut table {
            Some(table) if Arc::ptr_eq(table.leaf, found.leaf) => {
                table.columns.push((name, distinct));
            }
            Some(_) => return Ok(None),
            None => {
                found.columns.push((name, distinct));
                table = Some(found);
            }
        }
    }
    let Some(table) = table else {
        return Ok(None);
    };
    let rows = table.rows();
    Ok(TableColumns::new(table.statistics, table.columns).estimate(rows, GroupUse::Join))
}

/// The groups of an aggregation of `input`, whose rows have `statistics`, by its input columns
/// `columns`, if the tables that some of them were read from bound them: the product of the
/// columns' distinct values, as DataFusion takes it, with each table's columns taking instead at
/// most as many combinations as the table has rows, as PostgreSQL's `estimate_num_groups` clamps
/// the product of each relation's columns, or the estimate of their combinations from counts of
/// groups of its columns. Fewer rows than the table's thin the combinations as a filter of the
/// table's rows thins a column's distinct values, over the combinations of the grouped columns
/// with the columns that kept the rows, where counts bound them (see [`kept_combinations`]), and
/// more, which can only repeat the table's rows, reach those that the rows of a join referencing
/// them draw (see [`repeated_groups`]). `nulls` counts a null of a column as one more value, as
/// DataFusion's estimate of keys that are columns counts it.
pub(crate) fn grouped_columns_estimate(
    input: &Arc<dyn ExecutionPlan>,
    statistics: &Statistics,
    columns: &[usize],
    nulls: bool,
) -> Result<Option<usize>> {
    let factor = |index: usize| {
        let column = statistics.column_statistics.get(index)?;
        let distinct = *column.distinct_count.get_value()?;
        let null = nulls && column.null_count.get_value().is_some_and(|&n| n > 0);
        Some(distinct.saturating_add(usize::from(null)).max(1))
    };
    let mut product = 1usize;
    let mut tables: Vec<ReadTable> = vec![];
    for &index in columns {
        let Some(own) = factor(index) else {
            return Ok(None);
        };
        let Some((leaf, _)) = base_column(input, index) else {
            product = product.saturating_mul(own);
            continue;
        };
        let position = match tables.iter().position(|(read, ..)| Arc::ptr_eq(read, leaf)) {
            Some(position) => position,
            None => {
                tables.push((leaf, None, 1));
                tables.len() - 1
            }
        };
        let (_, counted, factors) = &mut tables[position];
        *factors = factors.saturating_mul(own);
        if let Some((found, name, distinct)) = Table::of(input, index)? {
            counted.get_or_insert(found).columns.push((name, distinct));
        }
    }
    let rows = statistics.num_rows.get_value().copied();
    // A table joined on a key of its own holds no more combinations of its columns than the
    // column of the other table it is joined with: a store's city is its sales' store's.
    let keyed = key_joins(input, &tables)?;
    let alternative = (!keyed.is_empty()).then(|| {
        let mut alternative = tables.clone();
        for KeyJoin { fact, column, .. } in &keyed {
            let (_, counted, factors) = &mut alternative[*fact];
            if let Some(table) = counted {
                table.columns.push(column.clone());
                *factors = factors.saturating_mul(column.1);
            }
        }
        alternative
            .into_iter()
            .enumerate()
            .filter(|(index, _)| !keyed.iter().any(|join| join.dimension == *index))
            .map(|(_, table)| table)
            .collect::<Vec<_>>()
    });
    let Some(groups) = tables_groups(input, tables, rows)? else {
        return Ok(None);
    };
    let groups = match alternative {
        Some(alternative) => match tables_groups(input, alternative, rows)? {
            Some(keyed) => groups.min(keyed),
            None => groups,
        },
        None => groups,
    };
    Ok(Some(product.saturating_mul(groups)))
}

/// The combinations of values that the output `columns` of `input` hold, of output `statistics`:
/// [`grouped_columns_estimate`], or the product of their distinct values where that cannot tell;
/// `None` if a column's are unknown.
pub(crate) fn column_combinations(
    input: &Arc<dyn ExecutionPlan>,
    statistics: &Statistics,
    columns: &[usize],
) -> Result<Option<usize>> {
    if let Some(estimate) = grouped_columns_estimate(input, statistics, columns, false)? {
        return Ok(Some(estimate));
    }
    Ok(columns.iter().try_fold(1usize, |product, &column| {
        let column = statistics.column_statistics.get(column)?;
        let distinct = *column.distinct_count.get_value()?;
        Some(product.saturating_mul(distinct.max(1)))
    }))
}

/// The tables of `tables`, by their positions, that `input` joins on a key of theirs, a column
/// with a distinct value in each row, with a column of another of them whose scan counts groups of
/// its columns.
fn key_joins(input: &Arc<dyn ExecutionPlan>, tables: &[ReadTable]) -> Result<Vec<KeyJoin>> {
    let mut found: Vec<KeyJoin> = vec![];
    let mut plans = vec![input];
    while let Some(plan) = plans.pop() {
        plans.extend(plan.children());
        let Some(join) = plan.downcast_ref::<HashJoinExec>() else {
            continue;
        };
        if *join.join_type() != JoinType::Inner {
            continue;
        }
        for (l, r) in join.on() {
            let (Some(l), Some(r)) = (l.downcast_ref::<Column>(), r.downcast_ref::<Column>())
            else {
                continue;
            };
            let sides = [
                ((join.left(), l), (join.right(), r)),
                ((join.right(), r), (join.left(), l)),
            ];
            for ((key_side, key), (other_side, other)) in sides {
                let Some((leaf, index)) = base_column(key_side, key.index()) else {
                    continue;
                };
                let Some(dimension) = tables.iter().position(|(read, ..)| Arc::ptr_eq(read, leaf))
                else {
                    continue;
                };
                if found.iter().any(|join| join.dimension == dimension) || !is_key(leaf, index)? {
                    continue;
                }
                let Some((table, name, distinct)) = Table::of(other_side, other.index())? else {
                    continue;
                };
                let fact = tables.iter().position(|(read, counted, _)| {
                    counted.is_some() && Arc::ptr_eq(read, table.leaf)
                });
                if let Some(fact) = fact.filter(|&fact| fact != dimension) {
                    found.push(KeyJoin {
                        dimension,
                        fact,
                        column: (name, distinct),
                    });
                }
            }
        }
    }
    Ok(found)
}

/// Whether output column `index` of the scan `leaf` holds a distinct value in each of its table's
/// rows, as its statistics count them (see [`KEY_DISTINCT_SHARE`]).
fn is_key(leaf: &Arc<dyn ExecutionPlan>, index: usize) -> Result<bool> {
    let statistics = table_statistics(leaf)?;
    let distinct = statistics
        .column_statistics
        .get(index)
        .and_then(|column| column.distinct_count.get_value().copied());
    Ok(match (statistics.num_rows.get_value(), distinct) {
        (Some(&rows), Some(distinct)) if rows > 0 => {
            distinct as f64 >= rows as f64 * KEY_DISTINCT_SHARE
        }
        _ => false,
    })
}

/// The groups of the columns of `tables` that an aggregation of `input`, of `rows` rows, groups
/// by: the product of each table's (see [`grouped_columns_estimate`]), if some table bounds them.
fn tables_groups(
    input: &Arc<dyn ExecutionPlan>,
    tables: Vec<ReadTable>,
    rows: Option<usize>,
) -> Result<Option<usize>> {
    let mut product = 1usize;
    let mut estimated = false;
    for (leaf, counted, factors) in tables {
        let table_rows = match &counted {
            Some(table) => Some(table.rows()),
            None => table_statistics(leaf)?.num_rows.get_value().copied(),
        };
        let Some(table_rows) = table_rows.filter(|&table_rows| table_rows > 0) else {
            product = product.saturating_mul(factors);
            continue;
        };
        let thinned = matches!(rows, Some(rows) if rows < table_rows);
        let (counted, combinations) = match counted {
            Some(table) => {
                let combinations = if thinned {
                    kept_combinations(input, leaf, &table, table_rows)?
                } else {
                    None
                };
                let groups = TableColumns::new(table.statistics, table.columns)
                    .estimate(table_rows, GroupUse::Aggregate);
                (groups, combinations)
            }
            None => (None, None),
        };
        let groups = match counted {
            Some(groups) => groups,
            None if factors > table_rows => table_rows,
            None => {
                product = product.saturating_mul(factors);
                continue;
            }
        };
        let groups = match rows {
            Some(rows) if rows < table_rows => {
                // A group is kept with any of the combinations of its columns and the columns that
                // kept the rows, each kept with the rows' share (Yao, "Approximating block
                // accesses in database organizations", CACM 1977), which are its rows when
                // nothing counts them.
                let combinations = combinations
                    .unwrap_or(table_rows)
                    .min(table_rows)
                    .max(groups);
                ndv_after_selectivity(groups, combinations, rows as f64 / table_rows as f64)
            }
            Some(rows) if rows > table_rows => repeated_groups(groups, rows),
            _ => groups,
        };
        product = product.saturating_mul(groups.min(factors).max(1));
        estimated = true;
    }
    Ok(estimated.then_some(product))
}

/// The combinations of the grouped columns of `table` and of its columns that kept the rows of
/// `input` read from its scan `leaf` (see [`keeping_columns`]), of at most `table_rows`, if
/// the table's counts of groups bound them: a filter on the date of a ticket keeps or leaves all
/// of its lines, and the tickets that a year of them reach are a year's share of the tickets, not
/// the tickets that as many lines taken at random reach.
fn kept_combinations(
    input: &Arc<dyn ExecutionPlan>,
    leaf: &Arc<dyn ExecutionPlan>,
    table: &Table,
    table_rows: usize,
) -> Result<Option<usize>> {
    let mut keeping = vec![];
    keeping_columns(input, leaf, &mut keeping)?;
    keeping.retain(|(name, _)| !table.columns.iter().any(|(grouped, _)| grouped == name));
    if keeping.is_empty() {
        return Ok(None);
    }
    let columns = table.columns.iter().cloned().chain(keeping);
    Ok(TableColumns::new(Arc::clone(&table.statistics), columns)
        .estimate(table_rows, GroupUse::Aggregate))
}

/// Adds to `columns` the columns, with their distinct values, of the table that `leaf` scans that
/// keep the rows of it that `plan` passes on: those its scan and the filters above it test, and
/// the keys it is joined on.
fn keeping_columns(
    plan: &Arc<dyn ExecutionPlan>,
    leaf: &Arc<dyn ExecutionPlan>,
    columns: &mut Vec<(String, usize)>,
) -> Result<()> {
    let mut read = vec![];
    if let Some(filter) = plan.downcast_ref::<FilterExec>() {
        for column in collect_columns(filter.predicate()) {
            read.push((filter.input(), column.index()));
        }
    } else if let Some(join) = plan.downcast_ref::<HashJoinExec>() {
        for (l, r) in join.on() {
            for (side, key) in [(join.left(), l), (join.right(), r)] {
                if let Some(column) = key.downcast_ref::<Column>() {
                    read.push((side, column.index()));
                }
            }
        }
    } else if Arc::ptr_eq(plan, leaf)
        && let Some((config, _)) = leaf_group_statistics(leaf)
        && let Some(predicate) = config.file_source.filter()
    {
        let schema = config.file_source.table_schema().table_schema();
        let statistics = config.statistics();
        for column in collect_columns(&predicate) {
            let Ok(index) = schema.index_of(column.name()) else {
                continue;
            };
            let distinct = statistics
                .column_statistics
                .get(index)
                .and_then(|column| column.distinct_count.get_value().copied());
            if let Some(distinct) = distinct {
                columns.push((column.name().to_string(), distinct.max(1)));
            }
        }
    }
    for (input, index) in read {
        if let Some((table, name, distinct)) = Table::of(input, index)?
            && Arc::ptr_eq(table.leaf, leaf)
        {
            columns.push((name, distinct));
        }
    }
    for child in plan.children() {
        keeping_columns(child, leaf, columns)?;
    }
    Ok(())
}

/// The combinations, of `groups`, that `rows` rows of a join reach when each row takes one of
/// them at random, as the rows of a larger table referencing a table's rows do: a combination is
/// missed with probability `(1 - 1/groups)^rows` (Cardenas, "Analysis and performance of inverted
/// data base structures", CACM 1975). The rows of one year of sales of a few lines per customer
/// reach fewer of the customers than those of a year of many.
pub(crate) fn repeated_groups(groups: usize, rows: usize) -> usize {
    if groups <= 1 {
        return groups;
    }
    let missed = (rows as f64 * (-1.0 / groups as f64).ln_1p()).exp();
    ((groups as f64 * (1.0 - missed)).round() as usize).clamp(1, groups)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn group(columns: &[&str], distinct: u64) -> ColumnGroupCount {
        ColumnGroupCount {
            columns: columns.iter().map(|c| c.to_string()).collect(),
            distinct,
        }
    }

    fn names(columns: &[&str]) -> Vec<String> {
        columns.iter().map(|c| c.to_string()).collect()
    }

    #[test]
    fn a_group_of_exactly_the_columns_is_their_estimate() {
        let groups = [group(&["a", "b"], 120)];
        assert_eq!(
            group_estimate(&names(&["a", "b"]), &[100, 50], &groups, 1000),
            Some(120)
        );
        // Never more than the rows.
        assert_eq!(
            group_estimate(&names(&["a", "b"]), &[100, 50], &groups, 100),
            Some(100)
        );
        // Unrelated groups bound nothing.
        assert_eq!(
            group_estimate(&names(&["a", "c"]), &[100, 50], &groups, 1000),
            None
        );
    }

    #[test]
    fn a_group_of_exactly_the_columns_counts_at_most_the_product_of_their_counts() {
        // Combinations with nulls, or a sketch's error, count more than the product: the estimate
        // is the product, as without the group.
        let groups = [group(&["a", "b"], 130)];
        assert_eq!(
            group_estimate(&names(&["a", "b"]), &[12, 10], &groups, 1000),
            Some(120)
        );
        assert_eq!(
            group_estimate(&names(&["a", "b"]), &[12, 10], &groups, 100),
            Some(100)
        );
        let huge = [group(&["a", "b"], u64::MAX)];
        assert_eq!(
            group_estimate(&names(&["a", "b"]), &[usize::MAX, 2], &huge, 1000),
            Some(1000)
        );
    }

    #[test]
    fn groups_of_more_columns_bound_from_above_and_of_fewer_from_below() {
        // A superset: at most 300 combinations, though the columns' product is 5000.
        let groups = [group(&["a", "b", "c"], 300)];
        assert_eq!(
            group_estimate(&names(&["a", "b"]), &[100, 50], &groups, 10_000),
            Some(300)
        );
        // A subset: (a, b) has 400 combinations, c 3 values; at most 400 * 3, at least 400.
        let groups = [group(&["a", "b"], 400)];
        assert_eq!(
            group_estimate(&names(&["a", "b", "c"]), &[100, 50, 3], &groups, 10_000),
            Some(1200)
        );
        // At least the subset's count even if the rows cap the product below it.
        assert_eq!(
            group_estimate(&names(&["a", "b", "c"]), &[100, 50, 3], &groups, 1000),
            Some(1000)
        );
        // A superset below the subset's product.
        let groups = [group(&["a", "b"], 400), group(&["a", "b", "c", "d"], 500)];
        assert_eq!(
            group_estimate(&names(&["a", "b", "c"]), &[100, 50, 3], &groups, 10_000),
            Some(500)
        );
    }

    #[test]
    fn divisions_into_groups_take_the_least_product() {
        // (a, b) 20 and (c, d) 30 divide (a, b, c, d); (b, c) 1000 divides it worse.
        let groups = [
            group(&["a", "b"], 20),
            group(&["c", "d"], 30),
            group(&["b", "c"], 90),
        ];
        assert_eq!(
            group_estimate(
                &names(&["a", "b", "c", "d"]),
                &[10, 10, 10, 10],
                &groups,
                1_000_000
            ),
            Some(600)
        );
    }
}

#[cfg(test)]
pub(crate) mod plan_tests {
    use std::sync::Arc;

    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::common::stats::Precision;
    use datafusion::common::{ColumnStatistics, JoinType, NullEquality, Result, ScalarValue};
    use datafusion::datasource::listing::PartitionedFile;
    use datafusion::datasource::physical_plan::{FileScanConfigBuilder, ParquetSource};
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::PhysicalExprRef;
    use datafusion::physical_expr::expressions::{BinaryExpr, Column, lit};
    use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
    use datafusion::physical_plan::filter::FilterExec;
    use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
    use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};

    use super::*;
    use crate::statistics::statistics_registry;
    use crate::statistics::tests::table;

    /// A scan of a table of `rows` rows whose integer columns `{name}0`, `{name}1`... have the
    /// given distinct counts, each from 1 to its count, with `groups` counted if any.
    pub(crate) fn scan(
        name: &str,
        rows: usize,
        distinct: &[usize],
        groups: Option<Vec<(&[usize], u64)>>,
    ) -> Arc<dyn ExecutionPlan> {
        let column = |index: usize| format!("{name}{index}");
        let schema = Arc::new(Schema::new(
            (0..distinct.len())
                .map(|index| Field::new(column(index), DataType::Int64, false))
                .collect::<Vec<_>>(),
        ));
        let statistics = Statistics {
            num_rows: Precision::Inexact(rows),
            total_byte_size: Precision::Inexact(rows * 8 * distinct.len()),
            column_statistics: distinct
                .iter()
                .map(|&distinct| ColumnStatistics {
                    distinct_count: Precision::Inexact(distinct),
                    null_count: Precision::Inexact(0),
                    min_value: Precision::Inexact(ScalarValue::Int64(Some(1))),
                    max_value: Precision::Inexact(ScalarValue::Int64(Some(distinct as i64))),
                    byte_size: Precision::Inexact(rows * 8),
                    ..ColumnStatistics::new_unknown()
                })
                .collect(),
        };
        let mut file = PartitionedFile::new(format!("{name}.parquet"), 100);
        if let Some(groups) = groups {
            let groups = groups
                .into_iter()
                .map(|(columns, distinct)| {
                    let mut columns = columns.iter().map(|&i| column(i)).collect::<Vec<_>>();
                    columns.sort();
                    ColumnGroupCount { columns, distinct }
                })
                .collect();
            file.extensions
                .insert_arc(Arc::new(ColumnGroupStatistics::new(
                    name.to_string(),
                    groups,
                    true,
                )));
        }
        let config = FileScanConfigBuilder::new(
            ObjectStoreUrl::local_filesystem(),
            Arc::new(ParquetSource::new(schema)),
        )
        .with_statistics(statistics)
        .with_file(file)
        .build();
        DataSourceExec::from_data_source(config)
    }

    fn column(plan: &Arc<dyn ExecutionPlan>, index: usize) -> PhysicalExprRef {
        Arc::new(Column::new(plan.schema().field(index).name(), index))
    }

    fn rows(plan: &Arc<dyn ExecutionPlan>) -> Result<Option<usize>> {
        Ok(StatisticsContext::new_with_registry(statistics_registry())
            .compute(plan.as_ref(), &StatisticsArgs::new())?
            .num_rows
            .get_value()
            .copied())
    }

    /// 60,000 line items of 2000 parts and 100 suppliers, in 4000 pairs if `groups`.
    fn lineitem(groups: Option<Vec<(&[usize], u64)>>) -> Arc<dyn ExecutionPlan> {
        scan("l", 60_000, &[2000, 100, 10], groups)
    }

    fn join_partsupp(lineitem: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
        // 8000 part suppliers of the same parts and suppliers, without group counts.
        let partsupp = table("ps", 8000, &[2000, 100]);
        let on = vec![
            (column(&lineitem, 0), column(&partsupp, 0)),
            (column(&lineitem, 1), column(&partsupp, 1)),
        ];
        Ok(Arc::new(HashJoinExec::try_new(
            lineitem,
            partsupp,
            on,
            None,
            &JoinType::Inner,
            None,
            PartitionMode::Partitioned,
            NullEquality::NullEqualsNothing,
            false,
        )?))
    }

    #[test]
    fn joins_on_a_counted_group_divide_by_its_count() -> Result<()> {
        // Without the count, the keys' combinations on the line items' side are as many as
        // its rows, and partsupp's 8000 the domain: 60,000 * 8000 / 8000.
        assert_eq!(rows(&join_partsupp(lineitem(None))?)?, Some(60_000));
        // With it, the line items hold 4000 combinations: 60,000 * 8000 / 4000.
        let counted = lineitem(Some(vec![(&[0, 1], 4000)]));
        assert_eq!(rows(&join_partsupp(counted)?)?, Some(120_000));
        // A count of more columns bounds them from above.
        let superset = lineitem(Some(vec![(&[0, 1, 2], 5000)]));
        assert_eq!(rows(&join_partsupp(superset)?)?, Some(96_000));
        Ok(())
    }

    #[test]
    fn estimates_without_group_counts_are_unchanged() -> Result<()> {
        // A scan that reports wanted groups but counts none estimates as one without counts.
        let reporting = lineitem(Some(vec![]));
        assert_eq!(rows(&join_partsupp(Arc::clone(&reporting))?)?, Some(60_000));
        let plain = lineitem(None);
        assert_eq!(
            StatisticsContext::new_with_registry(statistics_registry())
                .compute(aggregate(reporting)?.as_ref(), &StatisticsArgs::new())?,
            StatisticsContext::new_with_registry(statistics_registry())
                .compute(aggregate(plain)?.as_ref(), &StatisticsArgs::new())?
        );
        // A count of other columns bounds nothing.
        let other = lineitem(Some(vec![(&[1, 2], 300)]));
        assert_eq!(rows(&join_partsupp(other)?)?, Some(60_000));
        Ok(())
    }

    /// `SELECT l0, l1 FROM input GROUP BY l0, l1`.
    fn aggregate(input: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
        let schema = input.schema();
        let group = PhysicalGroupBy::new_single(vec![
            (column(&input, 0), "l0".to_string()),
            (column(&input, 1), "l1".to_string()),
        ]);
        Ok(Arc::new(AggregateExec::try_new(
            AggregateMode::Single,
            group,
            vec![],
            vec![],
            input,
            schema,
        )?))
    }

    #[test]
    fn aggregations_by_a_counted_group_have_its_count() -> Result<()> {
        assert_eq!(rows(&aggregate(lineitem(None))?)?, Some(60_000));
        let counted = lineitem(Some(vec![(&[0, 1], 4000)]));
        assert_eq!(rows(&aggregate(Arc::clone(&counted))?)?, Some(4000));
        // A filter thins the group's combinations as it thins a column's values, over the
        // combinations of the pairs with the filtered column, of at most 4000 times its 10 values.
        let filter: Arc<dyn ExecutionPlan> = Arc::new(FilterExec::try_new(
            Arc::new(BinaryExpr::new(
                column(&counted, 2),
                Operator::Eq,
                lit(1i64),
            )),
            counted,
        )?);
        let kept = rows(&filter)?.unwrap_or_default();
        assert!(kept < 60_000, "{kept}");
        let thinned = ndv_after_selectivity(4000, 40_000, kept as f64 / 60_000.0);
        assert!(thinned < kept, "{thinned} {kept}");
        assert_eq!(rows(&aggregate(filter)?)?, Some(thinned));
        Ok(())
    }

    #[test]
    fn filters_on_columns_a_group_determines_keep_whole_groups() -> Result<()> {
        // Each of the 4000 pairs of part and supplier has one value of the third column.
        let counted = lineitem(Some(vec![(&[0, 1], 4000), (&[0, 1, 2], 4000)]));
        let filter: Arc<dyn ExecutionPlan> = Arc::new(FilterExec::try_new(
            Arc::new(BinaryExpr::new(
                column(&counted, 2),
                Operator::Eq,
                lit(1i64),
            )),
            counted,
        )?);
        let kept = rows(&filter)?.unwrap_or_default();
        // The filter keeps or leaves all the rows of a pair: it keeps its share of the pairs.
        let share = (4000.0 * kept as f64 / 60_000.0).round() as usize;
        assert_eq!(rows(&aggregate(filter)?)?, Some(share));
        Ok(())
    }

    #[test]
    fn tables_joined_on_their_keys_group_as_the_joined_columns() -> Result<()> {
        // 60,000 lines of 4000 tickets, each of one of 1000 customers at one of 10 stores; the
        // stores are in 3 cities.
        let sales = scan(
            "s",
            60_000,
            &[1000, 4000, 10],
            Some(vec![(&[0, 1], 4000), (&[0, 1, 2], 4000)]),
        );
        let store = scan("t", 10, &[10, 3], None);
        let join: Arc<dyn ExecutionPlan> = Arc::new(HashJoinExec::try_new(
            Arc::clone(&store),
            Arc::clone(&sales),
            vec![(column(&store, 0), column(&sales, 2))],
            None,
            &JoinType::Inner,
            None,
            PartitionMode::CollectLeft,
            NullEquality::NullEqualsNothing,
            false,
        )?);
        let group = PhysicalGroupBy::new_single(
            [(3, "ticket"), (2, "customer"), (1, "city")]
                .into_iter()
                .map(|(index, name)| (column(&join, index), name.to_string()))
                .collect(),
        );
        let schema = join.schema();
        let aggregate: Arc<dyn ExecutionPlan> = Arc::new(AggregateExec::try_new(
            AggregateMode::Single,
            group,
            vec![],
            vec![],
            join,
            schema,
        )?);
        // A ticket's store has one city: the tickets, not three cities each.
        assert_eq!(rows(&aggregate)?, Some(4000));
        Ok(())
    }

    /// The groups of `sales` rows of sales of 1000 customers joined with the customers, by the
    /// input columns `columns`: a customer's key and two names are 0 to 2, the sale's year 4.
    fn customer_groups(sales: usize, columns: &[usize]) -> Result<Option<usize>> {
        let customer = table("c", 1000, &[1000, 300, 400]);
        let sales = table("s", sales, &[1000, 5]);
        let join: Arc<dyn ExecutionPlan> = Arc::new(HashJoinExec::try_new(
            Arc::clone(&customer),
            Arc::clone(&sales),
            vec![(column(&customer, 0), column(&sales, 0))],
            None,
            &JoinType::Inner,
            None,
            PartitionMode::Partitioned,
            NullEquality::NullEqualsNothing,
            false,
        )?);
        let schema = join.schema();
        let group = PhysicalGroupBy::new_single(
            columns
                .iter()
                .map(|&index| (column(&join, index), schema.field(index).name().clone()))
                .collect(),
        );
        let aggregate: Arc<dyn ExecutionPlan> = Arc::new(AggregateExec::try_new(
            AggregateMode::Single,
            group,
            vec![],
            vec![],
            join,
            schema,
        )?);
        rows(&aggregate)
    }

    #[test]
    fn aggregations_by_columns_of_a_table_have_at_most_its_rows() -> Result<()> {
        // The customer's columns hold at most its 1000 rows of combinations, not the product of
        // their distinct values, and the year multiplies them.
        assert_eq!(customer_groups(100_000, &[0, 1, 2, 4])?, Some(5000));
        Ok(())
    }

    #[test]
    fn rows_repeating_a_table_reach_fewer_of_its_rows_the_fewer_they_are() -> Result<()> {
        // 2000 sales miss a customer with probability (1 - 1/1000)^2000, 100,000 almost never.
        assert_eq!(customer_groups(2000, &[0, 1, 2])?, Some(865));
        assert_eq!(customer_groups(100_000, &[0, 1, 2])?, Some(1000));
        Ok(())
    }

    #[test]
    fn relations_of_join_reorder_take_their_group_counts() -> Result<()> {
        let counted = lineitem(Some(vec![(&[0, 1], 4000)]));
        assert_eq!(relation_group_domain(&counted, &[0, 1])?, Some(4000));
        assert_eq!(relation_group_domain(&counted, &[0])?, None);
        assert_eq!(relation_group_domain(&lineitem(None), &[0, 1])?, None);
        Ok(())
    }
}
