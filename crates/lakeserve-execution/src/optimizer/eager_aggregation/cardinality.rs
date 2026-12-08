//! Rows and distinct values of a logical plan's output, from the statistics of the tables it reads.
//!
//! Where a table's statistics count the values its columns hold most often, a join on such a
//! column takes the rows of each of those values on both sides, as PostgreSQL estimates joins from
//! columns' most common values: a few keys that each hold many rows on both sides make a join far
//! larger than its keys' distinct counts tell, which uniform estimates do not show. Equalities and
//! `IN` lists in filters keep the rows of their values by the same counts.

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::common::{Column, JoinType, ScalarValue};
use datafusion::logical_expr::utils::split_conjunction;
use datafusion::logical_expr::{BinaryExpr, Expr, LogicalPlan, Operator};

use super::{FILTERED_SHARE, kept_rows, source_frequent_values, source_statistics};

/// The most frequent values a column's estimate keeps through joins.
const MAX_FREQUENT_VALUES: usize = 256;

/// Values of a column with the rows of a plan's output that hold each.
type Frequent = Arc<[(ScalarValue, f64)]>;

/// What a column's statistics tell of its values: their distinct count and the rows of its most
/// frequent ones, if they are known.
type ColumnValues = (Option<u64>, Option<Frequent>);

/// The rows a plan makes and the distinct values of its columns that come from table columns.
#[derive(Debug, Clone)]
pub(super) struct Cardinality {
    pub(super) rows: u64,
    distinct: HashMap<Column, u64>,
    /// The values that columns hold most often, with the rows of the output that hold each, of
    /// the columns whose tables' statistics count them.
    frequent: HashMap<Column, Frequent>,
    /// The rows of the output for each distinct value of a column as its table holds them, of
    /// filters regardless, multiplied by the joins that copy its rows: see
    /// [`Self::rows_per_value`].
    per_value: HashMap<Column, f64>,
}

impl Cardinality {
    /// The cardinality of `plan`, if it reads tables with row counts through scans, filters,
    /// projections, aliases, sorts, inner and outer equi-joins, semi and anti joins, and
    /// aggregates.
    pub(super) fn of(plan: &LogicalPlan) -> Option<Self> {
        match plan {
            LogicalPlan::TableScan(scan) => {
                let statistics = source_statistics(&scan.source)?;
                let table_rows = *statistics.num_rows.get_value()? as u64;
                let schema = scan.source.schema();
                // The filters of a scan may read columns it does not output.
                let rows = filtered_rows(table_rows, &scan.filters, &|column: &Column| {
                    let index = schema.index_of(&column.name).ok()?;
                    let ndv = statistics
                        .column_statistics
                        .get(index)
                        .and_then(|column| column.distinct_count.get_value())
                        .map(|&ndv| ndv as u64);
                    Some((ndv, source_frequent_values(&scan.source, &column.name)))
                });
                let mut distinct = HashMap::new();
                let mut frequent = HashMap::new();
                let mut per_value = HashMap::new();
                for (qualifier, field) in scan.projected_schema.iter() {
                    let Ok(index) = schema.index_of(field.name()) else {
                        continue;
                    };
                    let column = Column::new(qualifier.cloned(), field.name());
                    if let Some(&ndv) = statistics
                        .column_statistics
                        .get(index)
                        .and_then(|column| column.distinct_count.get_value())
                    {
                        distinct.insert(column.clone(), ndv as u64);
                        let ndv = (ndv as u64).clamp(1, table_rows.max(1));
                        per_value.insert(column.clone(), table_rows as f64 / ndv as f64);
                    }
                    if let Some(values) = source_frequent_values(&scan.source, field.name()) {
                        frequent.insert(column, values);
                    }
                }
                Some(
                    Self {
                        rows: table_rows,
                        distinct,
                        frequent,
                        per_value,
                    }
                    .filtered(rows),
                )
            }
            LogicalPlan::Filter(filter) => {
                let input = Self::of(&filter.input)?;
                // A condition the scan below already holds, as pushed down, counts once.
                let held: &[Expr] = match filter.input.as_ref() {
                    LogicalPlan::TableScan(scan) => &scan.filters,
                    _ => &[],
                };
                let conditions: Vec<Expr> = split_conjunction(&filter.predicate)
                    .into_iter()
                    .filter(|condition| {
                        !held
                            .iter()
                            .flat_map(|filter| split_conjunction(filter))
                            .any(|held| held == *condition)
                    })
                    .cloned()
                    .collect();
                if conditions.is_empty() {
                    return Some(input);
                }
                let rows = filtered_rows(input.rows, &conditions, &|column: &Column| {
                    Some((
                        input.distinct.get(column).copied(),
                        input.frequent.get(column).cloned(),
                    ))
                });
                Some(input.filtered(rows))
            }
            LogicalPlan::Projection(projection) => {
                let input = Self::of(&projection.input)?;
                let mut distinct = HashMap::new();
                let mut frequent = HashMap::new();
                let mut per_value = HashMap::new();
                for (expr, (qualifier, field)) in
                    projection.expr.iter().zip(projection.schema.iter())
                {
                    let source = match expr {
                        Expr::Column(column) => column,
                        Expr::Alias(alias) => match alias.expr.as_ref() {
                            Expr::Column(column) => column,
                            _ => continue,
                        },
                        _ => continue,
                    };
                    let output = Column::new(qualifier.cloned(), field.name());
                    if let Some(&ndv) = input.distinct.get(source) {
                        distinct.insert(output.clone(), ndv);
                    }
                    if let Some(&rows) = input.per_value.get(source) {
                        per_value.insert(output.clone(), rows);
                    }
                    if let Some(values) = input.frequent.get(source) {
                        frequent.insert(output, Arc::clone(values));
                    }
                }
                Some(Self {
                    rows: input.rows,
                    distinct,
                    frequent,
                    per_value,
                })
            }
            LogicalPlan::SubqueryAlias(alias) => {
                let input = Self::of(&alias.input)?;
                let columns = alias
                    .input
                    .schema()
                    .columns()
                    .into_iter()
                    .zip(alias.schema.columns())
                    .collect::<Vec<_>>();
                let distinct = columns
                    .iter()
                    .filter_map(|(inner, outer)| Some((outer.clone(), *input.distinct.get(inner)?)))
                    .collect();
                let frequent = columns
                    .iter()
                    .filter_map(|(inner, outer)| {
                        Some((outer.clone(), Arc::clone(input.frequent.get(inner)?)))
                    })
                    .collect();
                let per_value = columns
                    .iter()
                    .filter_map(|(inner, outer)| {
                        Some((outer.clone(), *input.per_value.get(inner)?))
                    })
                    .collect();
                Some(Self {
                    rows: input.rows,
                    distinct,
                    frequent,
                    per_value,
                })
            }
            LogicalPlan::Sort(sort) => Self::of(&sort.input),
            LogicalPlan::Join(join) => {
                let left = Self::of(&join.left)?;
                let right = Self::of(&join.right)?;
                // An outer join makes a row for each row of a side it preserves that matches none.
                let preserved = match join.join_type {
                    JoinType::Inner => 0,
                    JoinType::Left => left.rows,
                    JoinType::Right => right.rows,
                    JoinType::Full => left.rows.saturating_add(right.rows),
                    JoinType::LeftSemi | JoinType::LeftAnti => return Some(left),
                    JoinType::RightSemi | JoinType::RightAnti => return Some(right),
                    _ => return None,
                };
                let mut keys = Vec::with_capacity(join.on.len());
                for (l, r) in &join.on {
                    let (Expr::Column(l), Expr::Column(r)) = (l, r) else {
                        return None;
                    };
                    keys.push((l, r));
                }
                // The first key whose values either side counts joins by them; each other key
                // keeps a row of the product for each of the values of the side with more of them.
                let counted = keys.iter().position(|(l, r)| {
                    left.frequent.contains_key(*l) || right.frequent.contains_key(*r)
                });
                let (matched, key_values) = match counted {
                    Some(index) => {
                        let (l, r) = keys[index];
                        matched_rows(&left, l, &right, r)?
                    }
                    None => ((left.rows as f64) * (right.rows as f64), None),
                };
                let mut joined = matched;
                for (index, (l, r)) in keys.iter().enumerate() {
                    if Some(index) == counted {
                        continue;
                    }
                    let domain = left.distinct.get(*l)?.max(right.distinct.get(*r)?).max(&1);
                    joined /= *domain as f64;
                }
                let joined = joined.min(u64::MAX as f64).round() as u64;
                let joined = match &join.filter {
                    Some(filter) => kept_rows(joined, std::slice::from_ref(filter)),
                    None => joined,
                };
                let rows = joined.max(preserved);
                // The values of the other columns are taken to be as frequent among the rows the
                // join makes as among the rows of their side.
                let mut frequent = HashMap::new();
                for side in [&left, &right] {
                    let scale = rows as f64 / side.rows.max(1) as f64;
                    for (column, values) in &side.frequent {
                        frequent.insert(column.clone(), scaled(values, scale));
                    }
                }
                // The rows of each value of the counted key, which the other keys and the join's
                // filter keep as they keep the rows of all.
                if let (Some(index), Some(values)) = (counted, key_values) {
                    let (l, r) = keys[index];
                    let values = scaled(&values, joined as f64 / matched.max(1.0));
                    frequent.insert(l.clone(), Arc::clone(&values));
                    frequent.insert(r.clone(), values);
                }
                // A join on one key copies each row of a side once for each row of the other side
                // that holds its key; the keys' values as their tables hold them tell how often.
                let copies = |side: &Cardinality, key: Option<&Column>| match (keys.as_slice(), key)
                {
                    ([_], Some(key)) if join.filter.is_none() => {
                        side.per_value.get(key).copied().unwrap_or(1.0)
                    }
                    _ => 1.0,
                };
                let (left_copies, right_copies) = (
                    copies(&right, keys.first().map(|(_, r)| *r)),
                    copies(&left, keys.first().map(|(l, _)| *l)),
                );
                let mut per_value = HashMap::new();
                for (side, copies) in [(&left, left_copies), (&right, right_copies)] {
                    for (column, rows) in &side.per_value {
                        per_value.insert(column.clone(), rows * copies);
                    }
                }
                let mut distinct = left.distinct;
                distinct.extend(right.distinct);
                Some(
                    Self {
                        rows,
                        distinct,
                        frequent,
                        per_value,
                    }
                    .capped(),
                )
            }
            LogicalPlan::Aggregate(aggregate) => {
                let input = Self::of(&aggregate.input)?;
                let groups = aggregate
                    .group_expr
                    .iter()
                    .map(|expr| match expr {
                        Expr::Column(column) => Some(column.clone()),
                        _ => None,
                    })
                    .collect::<Option<Vec<_>>>()?;
                let rows = input.distinct(&groups)?;
                let distinct = groups
                    .iter()
                    .zip(aggregate.schema.columns())
                    .filter_map(|(group, output)| Some((output, *input.distinct.get(group)?)))
                    .collect();
                // A group's values are as frequent as the groups that hold them, which statistics
                // do not tell, but for the only column of a grouping: once each.
                let per_value = match groups.as_slice() {
                    [_] => aggregate
                        .schema
                        .columns()
                        .into_iter()
                        .take(1)
                        .map(|output| (output, 1.0))
                        .collect(),
                    _ => groups
                        .iter()
                        .zip(aggregate.schema.columns())
                        .filter_map(|(group, output)| Some((output, *input.per_value.get(group)?)))
                        .collect(),
                };
                Some(Self {
                    rows,
                    distinct,
                    frequent: HashMap::new(),
                    per_value,
                })
            }
            _ => None,
        }
    }

    /// The rows of the output for each distinct value of `column` as its table holds them, if its
    /// table counts them: filters keep some rows of a value, as they keep some of its others, and
    /// so do not tell whether a column repeats its values, while a key a table holds once is held
    /// once by any of its rows that a filter keeps. A join on one key multiplies the rows of each
    /// value of a side's column by the rows of the other side for each value of its key.
    pub(super) fn rows_per_value(&self, column: &Column) -> Option<f64> {
        self.per_value.get(column).copied()
    }

    /// The distinct combinations of `columns`, if each has a distinct count, at most the rows.
    pub(super) fn distinct(&self, columns: &[Column]) -> Option<u64> {
        let product = columns.iter().try_fold(1u64, |product, column| {
            Some(product.saturating_mul((*self.distinct.get(column)?).max(1)))
        })?;
        Some(product.min(self.rows))
    }

    /// The output with `rows` of its rows kept, each value of a column as frequent among them as
    /// among all its rows.
    fn filtered(mut self, rows: u64) -> Self {
        if rows != self.rows {
            let scale = rows as f64 / self.rows.max(1) as f64;
            for values in self.frequent.values_mut() {
                *values = scaled(values, scale);
            }
            self.rows = rows;
        }
        self.capped()
    }

    /// No column with more distinct values than rows, nor frequent values in more rows than
    /// there are.
    fn capped(mut self) -> Self {
        for ndv in self.distinct.values_mut() {
            *ndv = (*ndv).min(self.rows);
        }
        let rows = self.rows as f64;
        for values in self.frequent.values_mut() {
            let counted = values.iter().map(|(_, count)| count).sum::<f64>();
            if counted > rows {
                *values = scaled(values, rows / counted);
            }
        }
        self
    }
}

/// The rows of `rows` that `filters` keep, by the statistics of the columns they compare that
/// `column` finds: an equality or `IN` list keeps the rows of its values, as frequent as the
/// column's statistics count them, or else as the average of its other values; the comparisons
/// of one column with bounds keep a third of the rows together, however many bounds they set; a
/// condition that rejects what another matches, such as `<>` or `NOT LIKE`, all but a tenth; any
/// other condition a tenth, as [`kept_rows`] takes each.
fn filtered_rows(
    rows: u64,
    filters: &[Expr],
    column: &dyn Fn(&Column) -> Option<ColumnValues>,
) -> u64 {
    let mut conditions = Vec::new();
    for condition in filters.iter().flat_map(|filter| split_conjunction(filter)) {
        if !conditions.contains(&condition) {
            conditions.push(condition);
        }
    }
    let matched = 1.0 / FILTERED_SHARE as f64;
    let mut ranged: Vec<&Column> = vec![];
    let mut share = 1.0;
    for condition in conditions {
        share *= match condition {
            Expr::Not(_) | Expr::IsNotNull(_) => 1.0 - matched,
            Expr::Like(like) | Expr::SimilarTo(like) if like.negated => 1.0 - matched,
            Expr::BinaryExpr(BinaryExpr { left, op, right }) => {
                match (compared_column(left, right), op) {
                    (Some((compared, value)), Operator::Eq) => {
                        equal_share(rows, column(compared), std::slice::from_ref(value))
                            .unwrap_or(matched)
                    }
                    (
                        Some((compared, _)),
                        Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq,
                    ) => {
                        if ranged.contains(&compared) {
                            1.0
                        } else {
                            ranged.push(compared);
                            1.0 / 3.0
                        }
                    }
                    (_, Operator::NotEq) => 1.0 - matched,
                    _ => matched,
                }
            }
            Expr::InList(list) if !list.negated => match strip_cast(&list.expr) {
                Some(compared) => list
                    .list
                    .iter()
                    .map(|value| match value {
                        Expr::Literal(value, _) => Some(value.clone()),
                        _ => None,
                    })
                    .collect::<Option<Vec<_>>>()
                    .and_then(|values| equal_share(rows, column(compared), &values))
                    .unwrap_or(matched),
                None => matched,
            },
            _ => matched,
        };
    }
    (rows as f64 * share) as u64
}

/// The column and the literal that `left` and `right` compare, in either order.
fn compared_column<'a>(left: &'a Expr, right: &'a Expr) -> Option<(&'a Column, &'a ScalarValue)> {
    match (strip_cast(left), strip_cast(right), left, right) {
        (Some(column), _, _, Expr::Literal(value, _)) => Some((column, value)),
        (_, Some(column), Expr::Literal(value, _), _) => Some((column, value)),
        _ => None,
    }
}

/// The column of `expr`, through casts.
fn strip_cast(expr: &Expr) -> Option<&Column> {
    match expr {
        Expr::Column(column) => Some(column),
        Expr::Cast(cast) => strip_cast(&cast.expr),
        Expr::TryCast(cast) => strip_cast(&cast.expr),
        _ => None,
    }
}

/// The share of `rows` rows that hold one of `values` in a column of `statistics`: the rows of
/// each that its frequent values count, or the average of its other distinct values.
fn equal_share(rows: u64, statistics: Option<ColumnValues>, values: &[ScalarValue]) -> Option<f64> {
    let (ndv, frequent) = statistics?;
    let rows = rows.max(1) as f64;
    let frequent = lookup(frequent.as_ref());
    let counted = frequent.values().sum::<f64>().min(rows);
    let average = ndv.map(|ndv| {
        let others = (ndv as f64 - frequent.len() as f64).max(1.0);
        (rows - counted) / others
    });
    let mut kept = 0.0;
    for value in values {
        // A value of another type than the column's is compared after a cast.
        let held = frequent
            .iter()
            .find(|(frequent, _)| {
                let frequent: &ScalarValue = frequent;
                frequent == value
                    || value
                        .cast_to(&frequent.data_type())
                        .is_ok_and(|cast| *frequent == cast)
            })
            .map(|(_, &count)| count);
        kept += match held {
            Some(count) => count,
            None => average?,
        };
    }
    Some((kept / rows).min(1.0))
}

/// The rows of each of `values`, by value.
fn lookup(values: Option<&Frequent>) -> HashMap<&ScalarValue, f64> {
    values
        .map(|values| {
            values
                .iter()
                .map(|(value, count)| (value, *count))
                .collect()
        })
        .unwrap_or_default()
}

/// `values` with their rows multiplied by `scale`.
fn scaled(values: &Frequent, scale: f64) -> Frequent {
    values
        .iter()
        .map(|(value, count)| (value.clone(), count * scale))
        .collect()
}

/// The rows of joining `left` and `right` on `l = r` alone, and the rows of the output that hold
/// each of the values either side counts among its most frequent, if both columns have distinct
/// counts.
///
/// Each value that a side counts joins its rows of it with the other side's: a value only one
/// side counts is held by the other side as often as its values that it does not count, on
/// average, if the other side holds it at all, as it does if the side with fewer distinct values
/// holds only values of the other's. The rows of the other values join as uniform keys do, each
/// row of one side with a row of the other for each of the distinct values of the side with more.
/// Without counted values, this is the uniform estimate: the product of the rows over the larger
/// distinct count.
fn matched_rows(
    left: &Cardinality,
    l: &Column,
    right: &Cardinality,
    r: &Column,
) -> Option<(f64, Option<Frequent>)> {
    let left_ndv = (*left.distinct.get(l)?).max(1) as f64;
    let right_ndv = (*right.distinct.get(r)?).max(1) as f64;
    let (left_rows, right_rows) = (left.rows as f64, right.rows as f64);
    let domain = left_ndv.max(right_ndv);
    let (left_counted, right_counted) = (left.frequent.get(l), right.frequent.get(r));
    if left_counted.is_none() && right_counted.is_none() {
        return Some((left_rows * right_rows / domain, None));
    }
    let (left_values, right_values) = (lookup(left_counted), lookup(right_counted));
    // The average rows of each side's values beyond those it counts.
    let average = |values: &HashMap<&ScalarValue, f64>, rows: f64, ndv: f64| {
        let counted = values.values().sum::<f64>().min(rows);
        let rest_ndv = (ndv - values.len() as f64).max(1.0);
        (rows - counted) / rest_ndv
    };
    let left_average = average(&left_values, left_rows, left_ndv);
    let right_average = average(&right_values, right_rows, right_ndv);
    // The chance that a side holds a value of the larger domain.
    let (left_holds, right_holds) = (left_ndv / domain, right_ndv / domain);
    let mut values = left_values
        .keys()
        .chain(
            right_values
                .keys()
                .filter(|value| !left_values.contains_key(*value)),
        )
        .copied()
        .collect::<Vec<_>>();
    // In a fixed order, so that equal plans estimate alike.
    values.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    // The rows and distinct values of each side that the counted values take.
    let (mut left_used, mut right_used) = ((0.0, 0.0), (0.0, 0.0));
    let mut matched = 0.0;
    let mut joined = Vec::with_capacity(values.len());
    for value in values {
        let take = |counted: &HashMap<&ScalarValue, f64>,
                    average: f64,
                    holds: f64,
                    used: &mut (f64, f64)| match counted.get(value) {
            Some(&count) => {
                used.0 += count;
                used.1 += 1.0;
                count
            }
            None => {
                used.0 += average * holds;
                used.1 += holds;
                average * holds
            }
        };
        let left_count = take(&left_values, left_average, left_holds, &mut left_used);
        let right_count = take(&right_values, right_average, right_holds, &mut right_used);
        let rows = left_count * right_count;
        matched += rows;
        joined.push((value.clone(), rows));
    }
    let rest_domain = (left_ndv - left_used.1)
        .max(right_ndv - right_used.1)
        .max(1.0);
    let rest =
        (left_rows - left_used.0).max(0.0) * (right_rows - right_used.0).max(0.0) / rest_domain;
    joined.sort_by(|a, b| b.1.total_cmp(&a.1));
    joined.truncate(MAX_FREQUENT_VALUES);
    Some((matched + rest, Some(joined.into())))
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use super::*;

    fn side(column: &str, rows: u64, ndv: u64, frequent: &[(i32, f64)]) -> (Cardinality, Column) {
        let column = Column::from_name(column);
        let mut cardinality = Cardinality {
            rows,
            distinct: HashMap::from([(column.clone(), ndv)]),
            frequent: HashMap::new(),
            per_value: HashMap::new(),
        };
        if !frequent.is_empty() {
            cardinality.frequent.insert(
                column.clone(),
                frequent
                    .iter()
                    .map(|&(value, count)| (ScalarValue::Int32(Some(value)), count))
                    .collect(),
            );
        }
        (cardinality, column)
    }

    #[test]
    fn without_frequent_values_a_join_is_estimated_uniformly() {
        let (left, l) = side("l", 300_000, 20_000, &[]);
        let (right, r) = side("r", 50_000, 6_000, &[]);
        let (rows, values) = matched_rows(&left, &l, &right, &r).unwrap();
        assert_eq!(rows, 300_000.0 * 50_000.0 / 20_000.0);
        assert!(values.is_none());
    }

    #[test]
    fn keys_frequent_on_both_sides_multiply_their_rows() {
        // A few keys hold thousands of rows on each side: they alone make tens of millions of
        // rows, where the uniform estimate is under a million.
        let (left, l) = side(
            "l",
            300_000,
            20_000,
            &[(805, 6_900.0), (919, 7_000.0), (7290, 7_300.0)],
        );
        let (right, r) = side("r", 50_000, 6_000, &[(805, 1_600.0), (919, 1_100.0)]);
        let (rows, values) = matched_rows(&left, &l, &right, &r).unwrap();
        let uniform = 300_000.0 * 50_000.0 / 20_000.0;
        assert!(rows > 6_900.0 * 1_600.0 + 7_000.0 * 1_100.0, "{rows}");
        assert!(rows > 20.0 * uniform, "{rows}");
        let values = values.unwrap();
        assert_eq!(values[0].0, ScalarValue::Int32(Some(805)));
        assert_eq!(values[0].1, 6_900.0 * 1_600.0);
    }

    #[test]
    fn a_frequent_foreign_key_joined_to_a_primary_key_keeps_its_rows() {
        // Each key once on the right: the rows of the left, however skewed.
        let (left, l) = side("l", 300_000, 20_000, &[(805, 6_900.0), (919, 7_000.0)]);
        let (right, r) = side("r", 40_000, 40_000, &[]);
        let (rows, _) = matched_rows(&left, &l, &right, &r).unwrap();
        assert!((rows - 300_000.0).abs() < 1.0, "{rows}");
    }

    #[test]
    fn a_frequent_key_joined_on_with_another_key_keeps_its_share_of_the_rows() {
        // Facts joined to a dimension on a frequent key of 25 values and a key of each row: the
        // key's values hold the joined rows, not the rows its values would make alone.
        let key = |name: &str| Column::from_name(name);
        let frequent = (0..25)
            .map(|value| (ScalarValue::Int32(Some(value)), 40_000.0))
            .collect::<Frequent>();
        let mut left = side("l", 1_000_000, 25, &[]).0;
        left.frequent.insert(key("l"), Arc::clone(&frequent));
        left.distinct.insert(key("l2"), 100_000);
        let mut right = side("r", 100_000, 25, &[]).0;
        right.frequent.insert(
            key("r"),
            frequent
                .iter()
                .map(|(value, _)| (value.clone(), 4_000.0))
                .collect(),
        );
        right.distinct.insert(key("r2"), 100_000);
        let joined = |left: Cardinality, right: Cardinality| {
            let (matched, values) = matched_rows(&left, &key("l"), &right, &key("r")).unwrap();
            let joined = matched / 100_000.0;
            let values = scaled(&values.unwrap(), joined / matched);
            (joined, values.iter().map(|(_, count)| count).sum::<f64>())
        };
        // The keys taken as independent, the second divides the rows the first makes.
        let (rows, counted) = joined(left, right);
        assert!((rows - 40_000.0).abs() < 1.0, "{rows}");
        assert!((counted - rows).abs() < 1.0, "{counted}");
    }

    #[test]
    fn filters_keep_the_rows_of_the_values_they_compare_with() {
        let (cardinality, column) = side("c", 100_000, 10, &[(1, 52_000.0), (2, 40_000.0)]);
        let values = |column: &Column| {
            Some((
                cardinality.distinct.get(column).copied(),
                cardinality.frequent.get(column).cloned(),
            ))
        };
        let c = Expr::Column(column.clone());
        let lit = |v: i32| Expr::Literal(ScalarValue::Int32(Some(v)), None);
        // A frequent value, the average of the eight others, and both.
        assert_eq!(
            filtered_rows(100_000, &[c.clone().eq(lit(1))], &values),
            52_000
        );
        assert_eq!(
            filtered_rows(100_000, &[c.clone().eq(lit(7))], &values),
            1_000
        );
        assert_eq!(
            filtered_rows(
                100_000,
                &[c.clone().in_list(vec![lit(2), lit(7)], false)],
                &values
            ),
            41_000
        );
        // Two bounds of one column keep a third of the rows together.
        assert_eq!(
            filtered_rows(
                90_000,
                &[c.clone().gt_eq(lit(1)).and(c.clone().lt_eq(lit(5)))],
                &values
            ),
            30_000
        );
    }
}
