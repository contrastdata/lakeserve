//! Passes the range of a join key that the filter of one small table keeps on to the other small
//! tables that inner joins hold it equal to:
//!
//! ```sql
//! SELECT ... FROM sales
//!   JOIN dates sold ON sale_date = sold.date AND sold.year = 2001
//!   JOIN dates week ON week.week = sold.week
//!   JOIN stock ON stock_date = week.date
//! ```
//!
//! The dates of `week` that join lie in the weeks of 2001, which no filter of the query says. An
//! estimate that takes them from all the dates of the table expects a small fraction of the stock
//! that joins. Planning runs the filters of small tables on their rows (see
//! [`FilterSample`](lakeserve_common_datafusion::scan::FilterSample)), so it knows the weeks that
//! `sold` keeps: `week.week BETWEEN` the first and the last holds for every row of the result, and
//! as a filter of the scan of `week`, planning runs it too, and knows the dates it keeps.
//!
//! This is the transitive closure of the join's equalities and the filters, as PostgreSQL's
//! equivalence classes derive `b.x = 1` from `a.x = b.x AND a.x = 1`, over the values that a filter
//! on another column keeps. Only a table small enough for planning to run its filters takes a
//! range: a large one gets the values themselves from the dynamic filters of its joins.
//!
//! It is a [`LogicalRewriter`] rather than an optimizer rule because it reads rows, and because
//! its filters hold for the snapshots the query reads alone, so that no plan kept for other
//! snapshots may hold them.

use std::collections::{HashMap, HashSet};

use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::common::tree_node::{Transformed, TreeNodeRecursion};
use datafusion::common::{Column, NullEquality, Result, ScalarValue};
use datafusion::logical_expr::expr_rewriter::unnormalize_cols;
use datafusion::logical_expr::{Expr, Join, JoinType, LogicalPlan, TableScan, lit};
use lakeserve_common_datafusion::logical_rewriter::LogicalRewriter;
use lakeserve_common_datafusion::scan::position;

use super::IcebergTableSource;

/// The largest share of the values that a scan reads, from the least to the greatest, that a range
/// passed on to it may span. A range corrects an estimate that is off by at most the inverse of
/// its share: a year of a calendar of two centuries, by a factor of hundreds. A wider one says
/// too little to run another filter for, and the dynamic filter of the join drops the rows anyway.
const MAX_SPAN: f64 = 1.0 / 32.0;

/// How many joins a range passes on through: from the days of a filter to their weeks, and from
/// the days of those weeks to another table of days.
const MAX_ROUNDS: usize = 3;

/// The rewrite described in the module documentation.
#[derive(Debug)]
pub struct JoinedRangesRewriter;

/// A column of a scan: the scan's place among those of the plan, and the column's in its output.
type ScanColumn = (usize, usize);

/// The scans of a plan, in the order in which a walk of the plan down meets them.
#[derive(Default)]
struct Scans {
    /// Those whose tables are small enough for planning to run their filters.
    small: Vec<Option<TableScan>>,
    /// The place of each by its address while the plan is borrowed: none for one that the plan
    /// holds twice, as the copies of a common table expression share their nodes, since what holds
    /// for the rows of one copy need not hold for those of another.
    places: HashMap<usize, Option<usize>>,
}

impl Scans {
    fn of(plan: &LogicalPlan, session: &dyn Session) -> Result<Self> {
        let mut scans = Self::default();
        plan.apply_with_subqueries(|node| {
            if let LogicalPlan::TableScan(scan) = node {
                let place = scans.small.len();
                scans
                    .places
                    .entry(address(scan))
                    .and_modify(|place| *place = None)
                    .or_insert(Some(place));
                scans
                    .small
                    .push(is_small(scan, session).then(|| scan.clone()));
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        Ok(scans)
    }

    /// The scan at `place` and its source, if it is small.
    fn get(&self, place: usize) -> Option<(&TableScan, &IcebergTableSource)> {
        let scan = self.small.get(place)?.as_ref()?;
        Some((scan, scan.source.downcast_ref::<IcebergTableSource>()?))
    }

    fn has_filters(&self, place: usize) -> bool {
        self.get(place)
            .is_some_and(|(scan, _)| !scan.filters.is_empty())
    }
}

fn address<T>(node: &T) -> usize {
    std::ptr::from_ref(node) as usize
}

#[async_trait]
impl LogicalRewriter for JoinedRangesRewriter {
    fn name(&self) -> &str {
        "joined_ranges"
    }

    async fn rewrite(
        &self,
        plan: LogicalPlan,
        session: &dyn Session,
    ) -> Result<Transformed<LogicalPlan>> {
        let scans = Scans::of(&plan, session)?;
        // A range takes a filter to come from and another table to go to.
        if scans.small.iter().flatten().count() < 2
            || !(0..scans.small.len()).any(|place| scans.has_filters(place))
        {
            return Ok(Transformed::no(plan));
        }
        let equal = equal_columns(&plan, &scans)?;
        let filters = joined_ranges(&scans, &equal, session).await?;
        if filters.is_empty() {
            return Ok(Transformed::no(plan));
        }
        let mut place = 0;
        plan.transform_down_with_subqueries(|node| {
            let LogicalPlan::TableScan(mut scan) = node else {
                return Ok(Transformed::no(node));
            };
            let added = filters.get(&place);
            place += 1;
            Ok(match added {
                Some(added) => {
                    scan.filters.extend(added.iter().cloned());
                    Transformed::yes(LogicalPlan::TableScan(scan))
                }
                None => Transformed::no(LogicalPlan::TableScan(scan)),
            })
        })
    }
}

/// Whether planning runs the filters of `scan` on the rows of its table. A scan with a limit takes
/// no other filter, which would change the rows it stops at.
fn is_small(scan: &TableScan, session: &dyn Session) -> bool {
    scan.fetch.is_none()
        && scan
            .source
            .downcast_ref::<IcebergTableSource>()
            .is_some_and(|source| source.scan().samples_filters(session))
}

/// The pairs of columns of the small scans that the inner joins of `plan` hold equal in every row
/// of what an operator above the joins reads, and that reach the joins through operators that
/// keep or drop each row by itself: a row of either scan whose column no row of the other holds is
/// in no row of the result, and leaving it out of the scan changes nothing.
fn equal_columns(plan: &LogicalPlan, scans: &Scans) -> Result<Vec<(ScanColumn, ScanColumn)>> {
    let mut equal = vec![];
    let mut seen = HashSet::new();
    plan.apply_with_subqueries(|node| {
        if let LogicalPlan::Join(join) = node
            && join.join_type == JoinType::Inner
            && !seen.contains(&address(join))
        {
            join_columns(join, scans, &mut seen, &mut equal);
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    equal.retain(|&((a, _), (b, _))| a != b && scans.get(a).is_some() && scans.get(b).is_some());
    Ok(equal)
}

/// The scan's column that each output column of `join` is, and the pairs it holds `equal`.
fn join_columns(
    join: &Join,
    scans: &Scans,
    seen: &mut HashSet<usize>,
    equal: &mut Vec<(ScanColumn, ScanColumn)>,
) -> Vec<Option<ScanColumn>> {
    seen.insert(address(join));
    let mut left = output_columns(&join.left, scans, seen, equal);
    let right = output_columns(&join.right, scans, seen, equal);
    let volatile = join.filter.as_ref().is_some_and(Expr::is_volatile);
    if join.null_equality == NullEquality::NullEqualsNothing && !volatile {
        for (l, r) in &join.on {
            let of = |expr: &Expr, side: &LogicalPlan, columns: &[Option<ScanColumn>]| {
                let index = side.schema().maybe_index_of_column(expr.try_as_col()?)?;
                let data_type = side.schema().field(index).data_type().clone();
                columns
                    .get(index)
                    .copied()
                    .flatten()
                    .map(|c| (c, data_type))
            };
            if let (Some((l, l_type)), Some((r, r_type))) =
                (of(l, &join.left, &left), of(r, &join.right, &right))
                && l_type == r_type
            {
                equal.push((l, r));
            }
        }
    }
    left.extend(right);
    if volatile {
        left.fill(None);
    }
    left
}

/// The scan's column that each output column of `plan` is, through inner joins, filters and
/// projections. An expression that differs from run to run, or numbers its rows, depends on the
/// rows it sees, so no range passes through an operator with one.
fn output_columns(
    plan: &LogicalPlan,
    scans: &Scans,
    seen: &mut HashSet<usize>,
    equal: &mut Vec<(ScanColumn, ScanColumn)>,
) -> Vec<Option<ScanColumn>> {
    match plan {
        LogicalPlan::TableScan(scan) => {
            let place = scans.places.get(&address(scan)).copied().flatten();
            (0..scan.projected_schema.fields().len())
                .map(|column| place.map(|place| (place, column)))
                .collect()
        }
        LogicalPlan::Join(join) if join.join_type == JoinType::Inner => {
            join_columns(join, scans, seen, equal)
        }
        LogicalPlan::Filter(filter) if !filter.predicate.is_volatile() => {
            output_columns(&filter.input, scans, seen, equal)
        }
        LogicalPlan::SubqueryAlias(alias) => output_columns(&alias.input, scans, seen, equal),
        LogicalPlan::Projection(projection) if !projection.expr.iter().any(Expr::is_volatile) => {
            let input = output_columns(&projection.input, scans, seen, equal);
            projection
                .expr
                .iter()
                .map(|expr| {
                    let column = expr.clone().unalias();
                    let index = projection
                        .input
                        .schema()
                        .maybe_index_of_column(column.try_as_col()?)?;
                    input.get(index).copied().flatten()
                })
                .collect()
        }
        _ => vec![None; plan.schema().fields().len()],
    }
}

/// The filters that the ranges of the `equal` columns add to the scans, by the scans' places.
async fn joined_ranges(
    scans: &Scans,
    equal: &[(ScanColumn, ScanColumn)],
    session: &dyn Session,
) -> Result<HashMap<usize, Vec<Expr>>> {
    let mut added = HashMap::<usize, Vec<Expr>>::new();
    // The scans whose filters are news to the scans they join.
    let mut news = (0..scans.small.len())
        .filter(|&place| scans.has_filters(place))
        .collect::<HashSet<_>>();
    // The columns that passed a range on or took one: another would come from the same values.
    let mut settled = HashSet::<ScanColumn>::new();
    for _ in 0..MAX_ROUNDS {
        let mut next = HashSet::new();
        for (from, to) in equal.iter().flat_map(|&(a, b)| [(a, b), (b, a)]) {
            if !news.contains(&from.0) || settled.contains(&to) {
                continue;
            }
            let (Some((scan, source)), Some((target_scan, target))) =
                (scans.get(from.0), scans.get(to.0))
            else {
                continue;
            };
            let bounds = async |scan: &TableScan, source: &IcebergTableSource, place: usize| {
                let mut filters = unnormalize_cols(scan.filters.clone());
                filters.extend(unnormalize_cols(
                    added.get(&place).cloned().unwrap_or_default(),
                ));
                let projection = scan.projection.as_ref();
                source
                    .scan()
                    .read_bounds(session, projection, &filters)
                    .await
            };
            let name = scan.projected_schema.field(from.1).name();
            let Some(range) = bounds(scan, source, from.0).await?.kept(name)? else {
                continue;
            };
            let column = target_scan.projected_schema.field(to.1).name();
            // A target with a filter of its own on the column, as the optimizer passes on
            // constants, may read no more than the range already.
            let target = bounds(target_scan, target, to.0).await?;
            let read = match target.kept(column)? {
                Some(kept) => Some(kept),
                None => target.of_files(column)?,
            };
            if !read.is_some_and(|read| narrows(&range, &read)) {
                continue;
            }
            let (low, high) = range;
            let data_type = target_scan.projected_schema.field(to.1).data_type();
            if low.data_type() != *data_type || high.data_type() != *data_type {
                continue;
            }
            let key = Expr::Column(Column::new(Some(target_scan.table_name.clone()), column));
            added
                .entry(to.0)
                .or_default()
                .extend([key.clone().gt_eq(lit(low)), key.lt_eq(lit(high))]);
            settled.extend([from, to]);
            next.insert(to.0);
        }
        if next.is_empty() {
            break;
        }
        news = next;
    }
    Ok(added)
}

/// Whether `range` is a small enough part of the values that a scan reads (see [`MAX_SPAN`]).
fn narrows(range: &(ScalarValue, ScalarValue), read: &(ScalarValue, ScalarValue)) -> bool {
    let span =
        |(low, high): &(ScalarValue, ScalarValue)| Some(position(high)? - position(low)? + 1.0);
    matches!((span(range), span(read)), (Some(range), Some(read)) if range <= read * MAX_SPAN)
}
