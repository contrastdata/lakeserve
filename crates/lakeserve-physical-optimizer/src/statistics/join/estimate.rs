//! The estimate of an equi-join from the statistics of its two sides and the lineage of its keys:
//! one function that the statistics registry estimates a join of a plan with, and that the join
//! reorder estimates each join it considers with, as Trino's join reordering asks the
//! `StatsCalculator` every other rule asks, and Spark's `JoinReorderDP` the `JoinEstimation` that
//! estimates every join, so that the reorder plans by the estimates every later rule reads.

use std::cmp::Ordering;
use std::sync::Arc;

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::stats::Precision;
use datafusion::common::{
    ColumnStatistics, JoinSide, JoinType, NullEquality, Result, ScalarValue, Statistics,
};
use datafusion::logical_expr::Operator;
use datafusion::logical_expr::interval_arithmetic::Interval;
use datafusion::physical_expr::expressions::{BinaryExpr, Column};
use datafusion::physical_expr::utils::{collect_columns, split_disjunction};
use datafusion::physical_expr::{PhysicalExpr, split_conjunction};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::AggregateExec;
use lakeserve_common_datafusion::scan::{ColumnGroupStatistics, position};

use crate::statistics::column_groups::{
    GroupUse, TableColumns, leaf_group_statistics, table_column,
};
use crate::statistics::domain::{
    ColumnDomain, Origin, base_column, column_domain, column_origins, source_column,
};
use crate::statistics::filter::{conjunction_of, join_filter_selectivity};
use crate::statistics::sample::sampled_values;

/// The fraction of its rows an anti join keeps at least when a key has no domain, as in Trino's
/// `SemiJoinStatsCalculator`: distinct counts of filtered inputs tell how many values the two
/// sides have, not how many of them match.
const MIN_ANTI_JOIN_SELECTIVITY: f64 = 0.5;

/// The distinct values taken to lie in a column whose values nothing counts, of a join of two
/// relations that read it in the same table: as PostgreSQL's `get_variable_numdistinct` takes a
/// column without statistics to hold `DEFAULT_NUM_DISTINCT` values. A key whose values are not
/// counted is otherwise taken to be unique, which a join of a table with another reading one of
/// its keys may well be, but a join of a table with itself on a column, as of two rows of
/// customer demographics on their marital status, is not: taken as unique, it keeps as many rows
/// as its smaller side, where it keeps a large fraction of the product of its sides.
const UNCOUNTED_SELF_JOIN_DISTINCT: usize = 200;

/// How far apart, as a fraction, two counts of the same distinct values can be: three times the
/// relative standard error of a theta sketch of 4096 entries, the size Iceberg and Trino write.
const DISTINCT_COUNT_ERROR: f64 = 0.05;

/// Where the values of an output column of a plan come from, beyond what its statistics say: the
/// domain of the table column it reads, the leaves whose values it holds, the table whose
/// statistics count groups of its columns, and the values of a filter that planning ran.
#[derive(Debug, Clone, Default)]
pub(crate) struct KeyLineage {
    domain: Option<ColumnDomain>,
    origins: Vec<Origin>,
    table: Option<KeyTable>,
    /// Whether an aggregation grouped by the column on its way from its table: its values may be
    /// one a row, as of a key grouped on.
    grouped: bool,
    sample: Sample,
}

/// Whether output column `index` of `plan` passes an aggregation that groups by it on its way
/// from the leaf it is read from.
fn grouped(plan: &Arc<dyn ExecutionPlan>, index: usize) -> bool {
    let (mut plan, mut index) = (plan, index);
    loop {
        if plan.downcast_ref::<AggregateExec>().is_some() {
            return true;
        }
        match source_column(plan.as_ref(), index) {
            Some((input, input_index)) => (plan, index) = (input, input_index),
            None => return false,
        }
    }
}

/// The values that planning sampled of a column, from the filter directly below it.
#[derive(Debug, Clone, Default)]
enum Sample {
    /// No filter that planning ran passes the column on.
    #[default]
    None,
    /// Where the sampled values lie, in order.
    Positions(Arc<[f64]>),
    /// Planning sampled the column, but its values have no positions.
    Unplaced,
}

impl KeyLineage {
    /// The lineage of output column `index` of `plan`.
    pub(crate) fn of(plan: &Arc<dyn ExecutionPlan>, index: usize) -> Result<Self> {
        let table = base_column(plan, index).and_then(|(leaf, index)| {
            let (config, statistics) = leaf_group_statistics(leaf)?;
            Some(KeyTable {
                leaf: Arc::clone(leaf),
                statistics,
                column: table_column(config, index)?,
            })
        });
        let sample = match sampled_values(plan, index)? {
            Some(column) => match &column.positions {
                Some(sampled) if !sampled.is_empty() => Sample::Positions(Arc::clone(sampled)),
                _ => Sample::Unplaced,
            },
            None => Sample::None,
        };
        Ok(Self {
            domain: column_domain(plan, index)?,
            origins: column_origins(plan, index)?,
            table,
            grouped: grouped(plan, index),
            sample,
        })
    }

    /// This lineage above a join: the values of a filter below a join no longer tell where the
    /// join's rows lie.
    pub(crate) fn above_join(&self) -> Self {
        Self {
            sample: Sample::None,
            ..self.clone()
        }
    }

    /// Adds the leaves of `other`, a column that an inner join holds equal to this one: above
    /// `a JOIN b ON a.k = b.k`, `a.k` holds the values of `b.k` too.
    pub(crate) fn equate(&mut self, other: &Self) {
        for origin in &other.origins {
            if !self
                .origins
                .iter()
                .any(|known| Arc::ptr_eq(&known.leaf, &origin.leaf))
            {
                self.origins.push(origin.clone());
            }
        }
    }
}

/// A key of one side of a join: its column on that side, if it is a column, and its lineage.
pub(crate) struct SideKey<'a> {
    pub index: Option<usize>,
    pub lineage: &'a KeyLineage,
}

/// The estimate of a join: its rows, the rows it is expected to keep before they are counted, and
/// the statistics of its columns.
pub(crate) struct Joined {
    /// The rows, at least one where keys can match, as PostgreSQL clamps an estimate of rows.
    pub rows: usize,
    /// The rows the estimate expects, of which `rows` is the count: neither rounded nor clamped,
    /// so that a join that keeps a fraction of a row in expectation tells how far below one row
    /// it is. A join above it keeps that fraction of the rows its count gives it.
    pub expected: f64,
    /// The pairs of rows that the join's equalities are expected to match, which its filter
    /// reads: more than `expected` where the filter drops some, and `expected` without one.
    pub pairs: f64,
    /// The statistics of the columns of both sides (of the outer side for a semi or anti join).
    pub columns: Vec<ColumnStatistics>,
}

/// The condition of a join besides its equalities: `predicate`, over `schema`, whose columns are
/// those of the join's sides that `columns` names, by side and index, of the relations that
/// `relations` identifies (see [`column_relation`]).
pub(crate) struct ResidualFilter<'a> {
    pub predicate: &'a Arc<dyn PhysicalExpr>,
    pub schema: &'a SchemaRef,
    pub columns: &'a [(JoinSide, usize)],
    pub relations: &'a [usize],
}

/// An identity of the relation that output column `index` of `plan` comes from: the operator
/// where following the column through those that pass it on (see [`source_column`]) ends, its
/// scan or the operator that computes it. Columns of a relation end in the same operator above
/// any joins it is a side of.
pub(crate) fn column_relation(plan: &Arc<dyn ExecutionPlan>, index: usize) -> usize {
    let (mut plan, mut index) = (plan, index);
    while let Some((input, column)) = source_column(plan.as_ref(), index) {
        (plan, index) = (input, column);
    }
    Arc::as_ptr(plan).cast::<()>() as usize
}

/// The fraction of the pairs of rows of an inner join, of `pairs`, that the conjuncts of
/// `filter` keep beyond what the relations' own filters keep of them.
///
/// The planner pushes to a relation the disjunction of the parts of each term of a disjunctive
/// condition that read that relation alone, as DataFusion's `extract_or_clauses_for_join` and
/// PostgreSQL's `extract_restriction_or_clauses` derive them, and the relation's estimate counts
/// it. As PostgreSQL's `consider_new_or_clause` adjusts the selectivity of the condition it
/// derives them from, such a condition keeps its selectivity over that of each disjunction a
/// relation holds of it, at most all pairs.
fn residual_selectivity(
    filter: &ResidualFilter<'_>,
    pairs: &Statistics,
    join_type: JoinType,
) -> Result<f64> {
    let selectivity = |predicate: &Arc<dyn PhysicalExpr>| {
        join_filter_selectivity(predicate, filter.schema, pairs)
    };
    if join_type != JoinType::Inner {
        return selectivity(filter.predicate);
    }
    let relation = |column: &Column| filter.relations.get(column.index()).copied();
    let mut kept = 1.0;
    let mut others = vec![];
    for conjunct in split_conjunction(filter.predicate) {
        let terms = split_disjunction(conjunct);
        if terms.len() < 2 {
            others.push(Arc::clone(conjunct));
            continue;
        }
        let mut relations = vec![];
        for column in collect_columns(conjunct) {
            if let Some(relation) = relation(&column)
                && !relations.contains(&relation)
            {
                relations.push(relation);
            }
        }
        let mut conjunct_kept = selectivity(conjunct)?;
        for relation_id in relations {
            let of_relation = |term: &&Arc<dyn PhysicalExpr>| {
                let parts = split_conjunction(term)
                    .into_iter()
                    .filter(|part| {
                        collect_columns(part)
                            .iter()
                            .all(|column| relation(column) == Some(relation_id))
                    })
                    .cloned()
                    .collect();
                conjunction_of(parts)
            };
            let Some(held) = terms.iter().map(of_relation).collect::<Option<Vec<_>>>() else {
                continue;
            };
            let held = held
                .into_iter()
                .reduce(|a, b| Arc::new(BinaryExpr::new(a, Operator::Or, b)) as _);
            let Some(held) = held else {
                continue;
            };
            let held_kept = selectivity(&held)?;
            if held_kept > 0.0 {
                conjunct_kept /= held_kept;
            }
        }
        kept *= conjunct_kept.min(1.0);
    }
    if let Some(others) = conjunction_of(others) {
        kept *= selectivity(&others)?;
    }
    Ok(kept)
}

/// The rows of a join of type `join_type` of `left` and `right` on `on` and `filter`, and the
/// statistics of the columns of both sides (of the outer side for a semi or anti join) in them;
/// `None` where a side's rows are unknown or the join is on no key.
///
/// The filter keeps the fraction of the pairs of rows that the equalities match that a filter of
/// those pairs keeps, as Trino's join estimate applies the `FilterStatsCalculator` to a join's
/// filter and PostgreSQL multiplies a join's other clauses into its selectivity: of the rows of an
/// inner or semi join, of the matched rows of an outer join, and of the rows an anti join drops;
/// a mark join keeps its rows.
pub(crate) fn join_statistics(
    join_type: JoinType,
    null_equality: NullEquality,
    left: &Statistics,
    right: &Statistics,
    on: &[(SideKey<'_>, SideKey<'_>)],
    filter: Option<&ResidualFilter<'_>>,
) -> Option<Joined> {
    let joined = equi_join_statistics(join_type, null_equality, left, right, on)?;
    let Some(filter) = filter else {
        return Some(joined);
    };
    let Joined {
        rows,
        expected,
        columns,
        ..
    } = joined;
    let (matched_rows, matched_expected, matched) = match join_type {
        JoinType::Inner => (rows, expected, columns.clone()),
        _ => {
            let inner = equi_join_statistics(JoinType::Inner, null_equality, left, right, on)?;
            (inner.rows, inner.expected, inner.columns)
        }
    };
    let width = left.column_statistics.len();
    let pairs = Statistics {
        num_rows: Precision::Inexact(matched_rows),
        total_byte_size: Precision::Absent,
        column_statistics: filter
            .columns
            .iter()
            .map(|&(side, index)| {
                match side {
                    JoinSide::Left => matched.get(index),
                    JoinSide::Right => matched.get(width + index),
                    JoinSide::None => None,
                }
                .cloned()
                .unwrap_or_else(ColumnStatistics::new_unknown)
            })
            .collect(),
    };
    // An estimate that fails leaves the join as its equalities match it.
    let Ok(kept) = residual_selectivity(filter, &pairs, join_type) else {
        return Some(Joined {
            rows,
            expected,
            pairs: matched_expected,
            columns,
        });
    };
    let kept = kept.clamp(0.0, 1.0);
    let side_rows = |side: &Statistics| side.num_rows.get_value().map_or(0.0, |&r| r as f64);
    let (left_rows, right_rows) = (side_rows(left), side_rows(right));
    // The filter keeps of the rows the equalities count, and of the rows they expect, alike.
    let filtered = |rows: f64, pairs: f64| {
        let pairs_kept = pairs * kept;
        match join_type {
            JoinType::Left => pairs_kept.max(left_rows),
            JoinType::Right => pairs_kept.max(right_rows),
            JoinType::Full => pairs_kept.max(left_rows) + pairs_kept.max(right_rows) - pairs_kept,
            JoinType::LeftAnti => rows + (left_rows - rows).max(0.0) * (1.0 - kept),
            JoinType::RightAnti => rows + (right_rows - rows).max(0.0) * (1.0 - kept),
            JoinType::Inner => pairs_kept,
            JoinType::LeftSemi | JoinType::RightSemi => rows * kept,
            // A mark join keeps every row of its side.
            JoinType::LeftMark | JoinType::RightMark => rows,
        }
    };
    let expected = filtered(expected, matched_expected);
    let filtered = filtered(rows as f64, matched_rows as f64);
    // A join that keeps rows keeps at least one, as `inner_join_rows` does.
    let filtered = if rows == 0 && filtered < 0.5 {
        0
    } else {
        (filtered.round() as usize).max(1)
    };
    // An anti join keeps rows of its side that its equalities drop.
    let statistics = match join_type {
        JoinType::LeftAnti => left.clone(),
        JoinType::RightAnti => right.clone(),
        _ => Statistics {
            num_rows: Precision::Inexact(rows),
            total_byte_size: Precision::Absent,
            column_statistics: columns,
        },
    };
    Some(Joined {
        rows: filtered,
        expected,
        pairs: matched_expected,
        columns: scale_columns(&statistics, filtered, false).collect(),
    })
}

/// The rows and column statistics of a join of type `join_type` of `left` and `right` on the
/// equalities `on` alone (see [`join_statistics`]).
///
/// An inner join of `l` and `r` rows keeps `l * r / d` rows, where `d` is the largest domain of
/// the joined keys, as in PostgreSQL's `eqjoinsel_inner` and DuckDB's join order optimizer. A
/// semi join keeps the fraction of the domain the other side's key values cover, as in
/// PostgreSQL's `eqjoinsel_semi`. Keys without a domain count their distinct values, as
/// DataFusion's own estimate does, and then an anti join keeps at least
/// [`MIN_ANTI_JOIN_SELECTIVITY`] of its rows. A key whose values lie in part of its table's
/// range joins as [`range_domain`] estimates it.
fn equi_join_statistics(
    join_type: JoinType,
    null_equality: NullEquality,
    left: &Statistics,
    right: &Statistics,
    on: &[(SideKey<'_>, SideKey<'_>)],
) -> Option<Joined> {
    let (Some(&left_rows), Some(&right_rows)) =
        (left.num_rows.get_value(), right.num_rows.get_value())
    else {
        return None;
    };
    if on.is_empty() || matches!(join_type, JoinType::LeftMark | JoinType::RightMark) {
        return None;
    }
    let mut keys = on
        .iter()
        .map(|(l, r)| {
            (
                JoinKey::new(l.index, left, left_rows, l.lineage),
                JoinKey::new(r.index, right, right_rows, r.lineage),
            )
        })
        .collect::<Vec<_>>();
    Some(match join_type {
        JoinType::Inner | JoinType::Left | JoinType::Right | JoinType::Full => {
            for (l, r) in &mut keys {
                bound_uncounted_self_join(l, r);
            }
            let (inner, expected) = inner_join_rows(left_rows, right_rows, &keys, null_equality);
            let rows = match join_type {
                JoinType::Left => inner.max(left_rows),
                JoinType::Right => inner.max(right_rows),
                JoinType::Full => inner.max(left_rows) + inner.max(right_rows) - inner,
                _ => inner,
            };
            let (l, r) = (left_rows as f64, right_rows as f64);
            let expected = match join_type {
                JoinType::Left => expected.max(l),
                JoinType::Right => expected.max(r),
                JoinType::Full => expected.max(l) + expected.max(r) - expected,
                _ => expected,
            };
            let left_padded = matches!(join_type, JoinType::Right | JoinType::Full);
            let right_padded = matches!(join_type, JoinType::Left | JoinType::Full);
            let mut columns = scale_columns(left, rows, left_padded)
                .chain(scale_columns(right, rows, right_padded))
                .collect::<Vec<_>>();
            if join_type == JoinType::Inner {
                let width = left.column_statistics.len();
                for (l, r) in &keys {
                    let (Some(li), Some(ri)) = (l.index, r.index) else {
                        continue;
                    };
                    if let Some(range) = shared_range(&l.statistics, &r.statistics) {
                        for index in [li, width + ri] {
                            with_range(&mut columns[index], &range);
                        }
                    }
                }
            }
            Joined {
                rows,
                expected,
                pairs: expected,
                columns,
            }
        }
        _ => {
            let is_left = matches!(join_type, JoinType::LeftSemi | JoinType::LeftAnti);
            let is_anti = matches!(join_type, JoinType::LeftAnti | JoinType::RightAnti);
            let (outer, outer_rows, keys) = if is_left {
                (left, left_rows, keys)
            } else {
                let keys = keys.into_iter().map(|(l, r)| (r, l)).collect();
                (right, right_rows, keys)
            };
            let semi_expected = semi_join_expected(outer_rows, &keys, null_equality);
            let semi = (semi_expected.ceil() as usize).min(outer_rows);
            let (rows, expected) = if is_anti {
                let has_domains = keys
                    .iter()
                    .all(|(outer, inner)| outer.domain.is_some() && inner.domain.is_some());
                let floor = if has_domains {
                    0
                } else {
                    (outer_rows as f64 * MIN_ANTI_JOIN_SELECTIVITY).ceil() as usize
                };
                (
                    (outer_rows - semi).max(floor),
                    (outer_rows as f64 - semi_expected).max(floor as f64),
                )
            } else {
                (semi, semi_expected)
            };
            let mut columns = scale_columns(outer, rows, false).collect::<Vec<_>>();
            for (key, other) in &keys {
                let Some(index) = key.index else {
                    continue;
                };
                columns[index].null_count = key_null_count(
                    &outer.column_statistics[index],
                    outer_rows,
                    rows,
                    is_anti,
                    null_equality,
                );
                if !is_anti && let Some(range) = shared_range(&key.statistics, &other.statistics) {
                    with_range(&mut columns[index], &range);
                }
            }
            Joined {
                rows,
                expected,
                pairs: expected,
                columns,
            }
        }
    })
}

/// The rows and column statistics of a join of `left` and `right` on no key, whose conditions the
/// estimate cannot read: the product of their rows, as DataFusion estimates a cross join, and of
/// a semi or anti join, the rows of the side it keeps.
pub(crate) fn cross_statistics(
    join_type: JoinType,
    left: &Statistics,
    right: &Statistics,
) -> (usize, Vec<ColumnStatistics>) {
    let rows = |side: &Statistics| side.num_rows.get_value().copied().unwrap_or(0);
    let (left_rows, right_rows) = (rows(left), rows(right));
    match join_type {
        JoinType::LeftSemi | JoinType::LeftAnti | JoinType::LeftMark => {
            (left_rows, scale_columns(left, left_rows, false).collect())
        }
        JoinType::RightSemi | JoinType::RightAnti | JoinType::RightMark => (
            right_rows,
            scale_columns(right, right_rows, false).collect(),
        ),
        JoinType::Inner | JoinType::Left | JoinType::Right | JoinType::Full => {
            let product = left_rows.saturating_mul(right_rows);
            let rows = match join_type {
                JoinType::Left => product.max(left_rows),
                JoinType::Right => product.max(right_rows),
                JoinType::Full => product.max(left_rows).max(right_rows),
                _ => product,
            };
            let left_padded = matches!(join_type, JoinType::Right | JoinType::Full);
            let right_padded = matches!(join_type, JoinType::Left | JoinType::Full);
            let columns = scale_columns(left, rows, left_padded)
                .chain(scale_columns(right, rows, right_padded))
                .collect();
            (rows, columns)
        }
    }
}

/// `statistics` of `rows` rows, as an operator that keeps `rows` of the rows they describe has
/// them (see [`scale_columns`]).
pub(crate) fn scaled_statistics(statistics: &Statistics, rows: usize) -> Statistics {
    Statistics {
        num_rows: Precision::Inexact(rows),
        total_byte_size: Precision::Absent,
        column_statistics: scale_columns(statistics, rows, false).collect(),
    }
}

/// What one side of a join knows about one of its keys.
struct JoinKey {
    /// The key's column on its side, if the key is a column.
    index: Option<usize>,
    statistics: ColumnStatistics,
    /// The distinct values on this side.
    distinct: usize,
    /// Whether the statistics count the key's distinct values, or bound them: else `distinct` is
    /// the side's rows.
    counted: bool,
    domain: Option<ColumnDomain>,
    /// The leaves the key's values come from: see [`column_origins`]; none if unknown.
    origins: Vec<Origin>,
    /// The rows of this side.
    rows: usize,
    /// The table column the key reads, if its table's statistics count groups of its columns.
    table: Option<KeyTable>,
    /// Whether an aggregation grouped by the key on its way from its table.
    grouped: bool,
    /// Where the key's values lie, if they are integers, dates, times or decimals.
    positions: Option<KeyPositions>,
}

/// Where the values of a join key lie, as positions on a line its type's values map to in order
/// a step apart (see [`position`]).
struct KeyPositions {
    /// The least and greatest value on this side.
    low: f64,
    high: f64,
    /// The least and greatest value of the column in the table the key reads.
    table_low: f64,
    table_high: f64,
    /// The values on this side in a sample of its rows, in order, if planning ran its filter.
    sampled: Option<Arc<[f64]>>,
}

impl KeyPositions {
    /// Where the key's values lie: by the values of a filter that planning ran, if the key passes
    /// them on, and else by the bounds of `statistics`, within the `table` bounds of the column
    /// it reads.
    fn new(
        sample: &Sample,
        statistics: &ColumnStatistics,
        table: Option<(f64, f64)>,
    ) -> Option<Self> {
        let sampled = match sample {
            Sample::Positions(sampled) => Some(Arc::clone(sampled)),
            Sample::Unplaced => return None,
            Sample::None => None,
        };
        let (low, high) = match &sampled {
            Some(sampled) => (sampled[0], sampled[sampled.len() - 1]),
            None => (
                statistics.min_value.get_value().and_then(position)?,
                statistics.max_value.get_value().and_then(position)?,
            ),
        };
        let (table_low, table_high) = table.unwrap_or((low, high));
        Some(Self {
            low,
            high,
            table_low: table_low.min(low),
            table_high: table_high.max(high),
            sampled,
        })
    }

    /// Whether this side's values lie in part of its table's range: planning sampled them, or its
    /// statistics bound them more narrowly than the table's.
    fn is_narrowed(&self) -> bool {
        self.sampled.is_some() || self.low > self.table_low || self.high < self.table_high
    }

    /// The fraction of this side's rows whose key lies from `low` to `high`: of the sampled ones,
    /// or else of a range of values spread evenly over its bounds.
    fn kept(&self, low: f64, high: f64) -> f64 {
        match &self.sampled {
            Some(sampled) => {
                let start = sampled.partition_point(|&value| value < low);
                let end = sampled.partition_point(|&value| value <= high);
                (end - start) as f64 / sampled.len() as f64
            }
            None => ((high - low + 1.0) / (self.high - self.low + 1.0)).min(1.0),
        }
    }

    /// The fraction of the values of the key's table column from `low` to `high`, spread evenly
    /// over its bounds.
    fn held(&self, low: f64, high: f64) -> f64 {
        ((high - low + 1.0) / (self.table_high - self.table_low + 1.0)).min(1.0)
    }
}

/// The table column that a key reads, of a scan with counts of groups of the table's columns.
#[derive(Debug, Clone)]
struct KeyTable {
    leaf: Arc<dyn ExecutionPlan>,
    statistics: Arc<ColumnGroupStatistics>,
    column: String,
}

impl JoinKey {
    /// The key `index` of a side of `rows` rows whose columns `statistics` describe, whose values
    /// come from `lineage`.
    fn new(index: Option<usize>, side: &Statistics, rows: usize, lineage: &KeyLineage) -> Self {
        let statistics = index
            .and_then(|index| side.column_statistics.get(index).cloned())
            .unwrap_or_else(ColumnStatistics::new_unknown);
        let positions = index.and_then(|_| {
            KeyPositions::new(
                &lineage.sample,
                &statistics,
                lineage.domain.and_then(|domain| domain.bounds),
            )
        });
        let counted = counted_distinct(rows, &statistics);
        Self {
            index,
            distinct: counted.unwrap_or_else(|| non_null(rows, &statistics)),
            counted: counted.is_some() || lineage.domain.is_some(),
            statistics,
            domain: lineage.domain,
            origins: lineage.origins.clone(),
            rows,
            table: lineage.table.clone(),
            grouped: lineage.grouped,
            positions,
        }
    }

    /// Whether this key's values come from a relation that `other`'s come from too, or the
    /// relations of either are unknown.
    fn may_share_origin(&self, other: &Self) -> bool {
        self.origins.is_empty()
            || other.origins.is_empty()
            || self
                .origins
                .iter()
                .any(|a| other.origins.iter().any(|b| Arc::ptr_eq(&a.leaf, &b.leaf)))
    }

    /// The distinct values the key can hold.
    fn domain(&self) -> usize {
        self.domain.map_or(self.distinct, |domain| domain.distinct)
    }

    /// The rows the key's values were read from.
    fn domain_rows(&self) -> usize {
        self.domain.map_or(self.rows, |domain| domain.rows)
    }

    fn null_fraction(&self) -> f64 {
        match self.statistics.null_count.get_value() {
            Some(&nulls) if self.rows > 0 && nulls <= self.rows => nulls as f64 / self.rows as f64,
            _ => 0.0,
        }
    }

    /// Whether this key's values and `other`'s cannot meet, by their bounds.
    fn is_disjoint(&self, other: &Self) -> bool {
        let below = |a: &ColumnStatistics, b: &ColumnStatistics| {
            matches!(
                (a.max_value.get_value(), b.min_value.get_value()),
                (Some(max), Some(min)) if max < min
            )
        };
        below(&self.statistics, &other.statistics) || below(&other.statistics, &self.statistics)
    }
}

/// The distinct values of a column in `rows` rows that its statistics count, or the most its
/// bounds hold, at most its non-null rows, as DataFusion's join estimate counts them; `None` if
/// they do neither, where DataFusion counts the non-null rows.
fn counted_distinct(rows: usize, statistics: &ColumnStatistics) -> Option<usize> {
    if let Some(&distinct) = statistics.distinct_count.get_value() {
        return Some(distinct.min(rows));
    }
    let range = match (
        statistics.min_value.get_value(),
        statistics.max_value.get_value(),
    ) {
        (Some(min), Some(max)) => Interval::try_new(min.clone(), max.clone())
            .ok()
            .and_then(|interval| interval.cardinality()),
        _ => None,
    };
    range.map(|range| non_null(rows, statistics).min(range as usize))
}

/// The rows of `rows` whose column `statistics` describe is not null.
fn non_null(rows: usize, statistics: &ColumnStatistics) -> usize {
    rows.saturating_sub(*statistics.null_count.get_value().unwrap_or(&0))
}

/// Takes each of a pair of join keys that read the same column of the same table, and whose
/// values nothing counts, to hold [`UNCOUNTED_SELF_JOIN_DISTINCT`] values rather than one a row;
/// but not where an aggregation grouped by either, as a table's totals by customer joined with
/// its totals of another year by customer, whose keys are one a row.
fn bound_uncounted_self_join(left: &mut JoinKey, right: &mut JoinKey) {
    let same_column = match (&left.table, &right.table) {
        (Some(l), Some(r)) => l.statistics.table == r.statistics.table && l.column == r.column,
        _ => false,
    };
    let uncounted = |key: &JoinKey| !key.counted && !key.grouped;
    if same_column && uncounted(left) && uncounted(right) {
        for key in [left, right] {
            key.distinct = key.distinct.min(UNCOUNTED_SELF_JOIN_DISTINCT);
        }
    }
}

/// The estimated row count and the unrounded expectation, both from the same key domain.
fn inner_join_rows(
    left_rows: usize,
    right_rows: usize,
    keys: &[(JoinKey, JoinKey)],
    null_equality: NullEquality,
) -> (usize, f64) {
    if left_rows == 0 || right_rows == 0 {
        return (0, 0.0);
    }
    let Some(domain) = inner_join_domain(keys, null_equality) else {
        return (0, 0.0);
    };
    // Keys that can match keep at least a row, as PostgreSQL clamps an estimate of rows to one.
    // The expectation used to cost the join keeps fractions of a row.
    let rows = left_rows as u128 * right_rows as u128 / domain;
    let count = usize::try_from(rows).unwrap_or(usize::MAX).max(1);
    (count, left_rows as f64 * right_rows as f64 / domain as f64)
}

/// The domain that an inner join on `keys` divides the product of its sides' rows by, at least
/// one; `None` where the keys' values cannot meet.
fn inner_join_domain(keys: &[(JoinKey, JoinKey)], null_equality: NullEquality) -> Option<u128> {
    if keys.iter().any(|(l, r)| l.is_disjoint(r)) {
        return None;
    }
    // Keys are taken as correlated when their values on both sides come from a shared relation
    // or they share a column, as `a = x AND a = y` when `x = y` already holds, and keys of
    // different groups as independent, as PostgreSQL multiplies the selectivities of join clauses
    // that are neither in one equivalence class nor related by extended statistics: their domains
    // multiply.
    let mut groups: Vec<Vec<&(JoinKey, JoinKey)>> = vec![];
    for key in keys {
        let (related, mut others): (Vec<_>, Vec<_>) = groups
            .into_iter()
            .partition(|group| group.iter().any(|other| are_correlated(other, key)));
        let mut group = related.into_iter().flatten().collect::<Vec<_>>();
        group.push(key);
        others.push(group);
        groups = others;
    }
    // Match the width of the product of the input row counts. A large product of sparse
    // domains can exceed usize even when the keys can meet. Only a disjoint range rules
    // out all matches.
    groups.iter().try_fold(1u128, |domain, group| {
        let range = match group.as_slice() {
            [(l, r)] => range_domain(l, r),
            _ => None,
        };
        if range == Some(usize::MAX) {
            return None;
        }
        let values = range.unwrap_or_else(|| correlated_domain(group, null_equality));
        Some(domain.saturating_mul(values as u128))
    })
}

/// Whether the values of two keys come from a shared relation on both sides, or the keys share a
/// column.
fn are_correlated((l1, r1): &(JoinKey, JoinKey), (l2, r2): &(JoinKey, JoinKey)) -> bool {
    let same_column = |a: &JoinKey, b: &JoinKey| a.index.is_some() && a.index == b.index;
    same_column(l1, l2)
        || same_column(r1, r2)
        || (l1.may_share_origin(l2) && r1.may_share_origin(r2))
}

/// The domain that an inner join on keys `a` and `b` divides the product of their rows by, when
/// the values of either side lie in part of its table's range, as planning ran its filter or the
/// bounds of its statistics are narrower than its table's: as Spark joins equi-height histograms
/// of two keys and, without them, narrows both keys to the range they share, the rows of each
/// side within that range join as the domain of the range holds, the larger of the two sides'
/// table domains spread evenly over their bounds. A sampled side's rows lie as its sample does,
/// and an unsampled side's spread evenly over its bounds. Where a filter keeps the keys of one
/// year of a table of two hundred, the year's rows of a key that holds five of them join with
/// them, rather than a fraction of them as wide as the table's; where semi joins keep the weeks
/// of one year on both sides, the weeks join as the year holds them.
fn range_domain(a: &JoinKey, b: &JoinKey) -> Option<usize> {
    let (pa, pb) = (a.positions.as_ref()?, b.positions.as_ref()?);
    if !pa.is_narrowed() && !pb.is_narrowed() {
        return None;
    }
    let (ta, tb) = (a.domain.as_ref()?, b.domain.as_ref()?);
    let (low, high) = (pa.low.max(pb.low), pa.high.min(pb.high));
    let kept = if low > high {
        0.0
    } else {
        pa.kept(low, high) * pb.kept(low, high)
    };
    if kept <= 0.0 {
        return Some(usize::MAX);
    }
    let held = (ta.distinct as f64 * pa.held(low, high))
        .max(tb.distinct as f64 * pb.held(low, high))
        .max(1.0);
    let domain = (held / kept).round();
    Some(if domain >= usize::MAX as f64 {
        usize::MAX
    } else {
        (domain as usize).max(1)
    })
}

/// The domain of correlated keys is at least that of the most selective key. For several
/// keys, estimate how many combinations each side holds, then how they overlap (see
/// [`composite_domain`]).
fn correlated_domain(keys: &[&(JoinKey, JoinKey)], null_equality: NullEquality) -> usize {
    let mut domain = keys
        .iter()
        .map(|(l, r)| l.domain().max(r.domain()))
        .max()
        .unwrap_or(1);
    if keys.len() > 1 {
        // A column that several keys share holds its values once.
        let composite = |side: &[&JoinKey]| {
            let mut columns = vec![];
            let (product, rows) = side.iter().fold((1usize, 0usize), |(product, rows), key| {
                if key.index.is_some() && columns.contains(&key.index) {
                    return (product, rows);
                }
                columns.push(key.index);
                (
                    product.saturating_mul(key.domain().max(1)),
                    rows.max(key.domain_rows()),
                )
            });
            let rows = rows.max(shared_rows(side));
            // Only extrapolate beyond the row count when the single counts imply more
            // combinations than the table can hold and no group statistics bound them.
            match group_domain(side, rows) {
                Some(count) => (count, false),
                None => (product.min(rows), product > rows),
            }
        };
        let (left, left_sparse) = composite(&keys.iter().map(|(l, _)| l).collect::<Vec<_>>());
        let (right, right_sparse) = composite(&keys.iter().map(|(_, r)| r).collect::<Vec<_>>());
        let sparse =
            left_sparse && right_sparse && null_equality == NullEquality::NullEqualsNothing;
        domain = domain.max(composite_domain(left, right, keys, sparse));
    }
    domain.max(1)
}

/// The combinations of several keys that a join matches, of the `left` and `right` its two
/// sides' keys can take. As System R takes the values of the side with fewer distinct values of
/// a key to lie among the other's (Selinger et al., "Access path selection in a relational
/// database management system", SIGMOD 1979), a side whose tables hold no fewer values of any key
/// can hold the other's combinations, and the join matches its own: the returns of a sale hold
/// fewer of its tickets than the sales do, and match the sales' combinations of ticket, item and
/// customer. Where both sides can, assume the one with fewer combinations is the referenced
/// table, unless neither side can be the primary key (see [`sparse_domain`]).
fn composite_domain(
    left: usize,
    right: usize,
    keys: &[&(JoinKey, JoinKey)],
    sparse: bool,
) -> usize {
    let (mut left_holds, mut right_holds) = (true, true);
    for (l, r) in keys {
        if let (Some(l), Some(r)) = (l.domain, r.domain) {
            left_holds &= holds_as_many(l.distinct, r.distinct);
            right_holds &= holds_as_many(r.distinct, l.distinct);
        }
    }
    match (left_holds, right_holds) {
        (true, true) if sparse => {
            sparse_domain(keys, left.max(right)).unwrap_or_else(|| left.min(right))
        }
        (true, true) => left.min(right),
        (true, false) => left,
        (false, true) => right,
        (false, false) => left.max(right),
    }
}

/// Two tables may have the same customers and items but few of the same (customer, item)
/// pairs. When both tables have nulls in their keys, neither is a primary key. If neither
/// table fills the space of possible combinations, the rows in either table bound how many
/// combinations it holds, but tell little about how many it shares with the other table.
///
/// With no group statistics, take the geometric mean of the domains for full overlap (the
/// larger set of combinations) and independent draws (the product of the single domains).
/// This puts the estimate equally far from either model in multiplicative error. Require
/// distinct columns of two different tables and evidence from the base tables themselves.
/// A join can introduce nulls, an aggregation can make a key unique and a self join can
/// match each row to itself.
fn sparse_domain(keys: &[&(JoinKey, JoinKey)], larger: usize) -> Option<usize> {
    // A projection can repeat the same base column at different indices.
    fn name(key: &JoinKey) -> Option<&str> {
        key.table.as_ref().map(|t| t.column.as_str())
    }

    let (first_left, first_right) = keys.first()?;
    let left = first_left.table.as_ref()?;
    let right = first_right.table.as_ref()?;
    if left.statistics.table.is_empty()
        || right.statistics.table.is_empty()
        || left.statistics.table == right.statistics.table
    {
        return None;
    }
    let column = |key: &JoinKey, first: &KeyTable| {
        let table = key.table.as_ref()?;
        if key.grouped || key.origins.len() != 1 || !Arc::ptr_eq(&first.leaf, &table.leaf) {
            return None;
        }
        key.domain
    };
    let (mut left_nulls, mut right_nulls) = (false, false);
    let mut product = 1usize;
    for (i, (l, r)) in keys.iter().enumerate() {
        let a = column(l, left)?;
        let b = column(r, right)?;
        if keys[..i]
            .iter()
            .any(|(x, y)| name(x) == name(l) || name(y) == name(r))
        {
            return None;
        }
        left_nulls |= a.has_nulls;
        right_nulls |= b.has_nulls;
        product = product.checked_mul(a.distinct.max(b.distinct))?;
    }
    (left_nulls && right_nulls).then(|| (larger as u128 * product as u128).isqrt() as usize)
}

/// Whether a table that counts `a` distinct values of a key holds as many as one that counts `b`,
/// within the error of the counts: a table's statistics count distinct values with sketches, and
/// Iceberg's theta sketches of the default size count within [`DISTINCT_COUNT_ERROR`] of the
/// true count, so two tables of the same values of a key can count them a few percent apart.
fn holds_as_many(a: usize, b: usize) -> bool {
    a as f64 >= b as f64 * (1.0 - DISTINCT_COUNT_ERROR)
}

/// The combinations of the values of one side's keys, of at most `rows`, if they are columns of
/// one table whose statistics count groups of columns that bound them.
fn group_domain(side: &[&JoinKey], rows: usize) -> Option<usize> {
    let first = side.first()?.table.as_ref()?;
    let columns = side
        .iter()
        .map(|key| {
            let table = key.table.as_ref()?;
            Arc::ptr_eq(&table.leaf, &first.leaf)
                .then(|| (table.column.clone(), key.domain().max(1)))
        })
        .collect::<Option<Vec<_>>>()?;
    TableColumns::new(Arc::clone(&first.statistics), columns).estimate(rows, GroupUse::Join)
}

/// The most rows of a relation that the values of two of `keys` come from: a relation holds at
/// most as many combinations of its columns as it has rows.
fn shared_rows(keys: &[&JoinKey]) -> usize {
    let mut rows = 0;
    for (i, key) in keys.iter().enumerate() {
        for origin in &key.origins {
            let shared = keys[i + 1..].iter().any(|other| {
                other
                    .origins
                    .iter()
                    .any(|o| Arc::ptr_eq(&o.leaf, &origin.leaf))
            });
            if shared {
                rows = rows.max(origin.rows.unwrap_or(0));
            }
        }
    }
    rows
}

/// The rows of the outer side that find a match: each key's values match in the fraction of
/// the domain the inner side's distinct values cover.
/// The rows of `outer_rows` that a semi join on `keys` is expected to keep, which its estimate
/// counts rounded up.
fn semi_join_expected(
    outer_rows: usize,
    keys: &[(JoinKey, JoinKey)],
    null_equality: NullEquality,
) -> f64 {
    if keys
        .iter()
        .any(|(outer, inner)| inner.rows == 0 || outer.is_disjoint(inner))
    {
        return 0.0;
    }
    let selectivity = keys
        .iter()
        .map(|(outer, inner)| {
            let domain = outer.domain().max(inner.domain()).max(1);
            let matched = (inner.distinct as f64 / domain as f64).min(1.0);
            match null_equality {
                NullEquality::NullEqualsNothing => matched * (1.0 - outer.null_fraction()),
                NullEquality::NullEqualsNull => matched,
            }
        })
        .product::<f64>();
    (outer_rows as f64 * selectivity).min(outer_rows as f64)
}

/// One input's column statistics in `rows` output rows, as DataFusion scales them: sizes and
/// null counts follow the rows, distinct counts are at most the rows, and sums are unknown.
/// Columns the join pads with nulls have an unknown null count.
fn scale_columns(
    input: &Statistics,
    rows: usize,
    null_padded: bool,
) -> impl Iterator<Item = ColumnStatistics> + '_ {
    let input_rows = input.num_rows.get_value().copied().unwrap_or(0);
    input.column_statistics.iter().map(move |column| {
        let null_count = if null_padded {
            Precision::Absent
        } else {
            scale(column.null_count, input_rows, rows).min(&Precision::Inexact(rows))
        };
        ColumnStatistics {
            null_count,
            max_value: column.max_value.clone().to_inexact(),
            min_value: column.min_value.clone().to_inexact(),
            sum_value: Precision::Absent,
            distinct_count: column
                .distinct_count
                .to_inexact()
                .min(&Precision::Inexact(rows)),
            byte_size: scale(column.byte_size, input_rows, rows),
        }
    })
}

/// The range of the values of two keys that a join holds equal: the values both sides' bounds
/// allow, as Trino's estimate of an equality of two columns and Spark's join estimation narrow
/// the joined columns to the intersection of their ranges. Where a semi join keeps the dates of
/// the weeks of one year, their week numbers lie in that year's, not across the whole table.
fn shared_range(a: &ColumnStatistics, b: &ColumnStatistics) -> Option<(ScalarValue, ScalarValue)> {
    let bound = |a: &Precision<ScalarValue>, b: &Precision<ScalarValue>, keep: Ordering| match (
        a.get_value(),
        b.get_value(),
    ) {
        (Some(a), Some(b)) if a.data_type() == b.data_type() => {
            Some(if a.partial_cmp(b)? == keep { a } else { b }.clone())
        }
        (Some(_), Some(_)) => None,
        (a, b) => a.or(b).cloned(),
    };
    let min = bound(&a.min_value, &b.min_value, Ordering::Greater)?;
    let max = bound(&a.max_value, &b.max_value, Ordering::Less)?;
    (min.partial_cmp(&max)? != Ordering::Greater).then_some((min, max))
}

/// `column` with its values in `range`, of at most as many distinct values as it holds.
fn with_range(column: &mut ColumnStatistics, (min, max): &(ScalarValue, ScalarValue)) {
    column.min_value = Precision::Inexact(min.clone());
    column.max_value = Precision::Inexact(max.clone());
    if let Some(width) = Interval::try_new(min.clone(), max.clone())
        .ok()
        .and_then(|interval| interval.cardinality())
    {
        column.distinct_count = column.distinct_count.min(&Precision::Inexact(
            usize::try_from(width).unwrap_or(usize::MAX),
        ));
    }
}

/// The null count of a key column of a semi or anti join's output: a semi join drops null keys
/// unless nulls match, and an anti join keeps them.
fn key_null_count(
    input: &ColumnStatistics,
    input_rows: usize,
    rows: usize,
    is_anti: bool,
    null_equality: NullEquality,
) -> Precision<usize> {
    match (is_anti, null_equality) {
        (false, NullEquality::NullEqualsNothing) => Precision::Exact(0),
        (true, NullEquality::NullEqualsNothing) => {
            input.null_count.to_inexact().min(&Precision::Inexact(rows))
        }
        (_, NullEquality::NullEqualsNull) => {
            scale(input.null_count, input_rows, rows).min(&Precision::Inexact(rows))
        }
    }
}

/// `count` of `from` rows, scaled to `to` rows; rounding up keeps a small count from vanishing.
fn scale(count: Precision<usize>, from: usize, to: usize) -> Precision<usize> {
    match count.get_value() {
        Some(_) if from == 0 => Precision::Inexact(0),
        Some(&count) => Precision::Inexact(
            usize::try_from((count as u128 * to as u128).div_ceil(from as u128))
                .unwrap_or(usize::MAX),
        ),
        None => Precision::Absent,
    }
}
