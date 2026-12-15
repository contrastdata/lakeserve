use std::sync::Arc;

use datafusion::common::{JoinType, Result, Statistics};
use datafusion::datasource::physical_plan::FileScanConfig;
use datafusion::datasource::source::DataSourceExec;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::{
    CrossJoinExec, HashJoinExec, NestedLoopJoinExec, SortMergeJoinExec,
};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};
use datafusion::physical_plan::windows::{BoundedWindowAggExec, WindowAggExec};
use lakeserve_common_datafusion::scan::position;

/// The values a column can hold: the distinct values in, and the rows of, the table it was
/// read from. Filters and joins keep a column's domain, as DuckDB's join order optimizer keeps
/// the base table's distinct count for each set of joined columns.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) struct ColumnDomain {
    pub distinct: usize,
    pub rows: usize,
    /// Whether the table's statistics report any nulls in this column, before filters and joins.
    pub has_nulls: bool,
    /// The least and greatest value of the column in the table, as positions (see [`position`]),
    /// if its statistics bound it and its values have positions.
    pub bounds: Option<(f64, f64)>,
}

/// The domain of output column `index` of `plan`, from the statistics of the leaf it was read
/// from.
pub(super) fn column_domain(
    plan: &Arc<dyn ExecutionPlan>,
    index: usize,
) -> Result<Option<ColumnDomain>> {
    let Some((leaf, index)) = base_column(plan, index) else {
        return Ok(None);
    };
    let statistics = table_statistics(leaf)?;
    let Some(column) = statistics.column_statistics.get(index) else {
        return Ok(None);
    };
    let bounds = (|| {
        Some((
            position(column.min_value.get_value()?)?,
            position(column.max_value.get_value()?)?,
        ))
    })();
    Ok(
        match (
            column.distinct_count.get_value(),
            statistics.num_rows.get_value(),
        ) {
            (Some(&distinct), Some(&rows)) if distinct > 0 => Some(ColumnDomain {
                distinct,
                rows,
                has_nulls: column
                    .null_count
                    .get_value()
                    .is_some_and(|&nulls| nulls > 0),
                bounds,
            }),
            _ => None,
        },
    )
}

/// The statistics of the rows `leaf` reads before it filters them: a scan's filter keeps rows,
/// not the values the table holds, as PostgreSQL's join estimates take the distinct values of
/// the relation rather than of the rows its restrictions keep.
pub(super) fn table_statistics(leaf: &Arc<dyn ExecutionPlan>) -> Result<Statistics> {
    if let Some(scan) = leaf.downcast_ref::<DataSourceExec>()
        && let Some(config) = scan.data_source().downcast_ref::<FileScanConfig>()
    {
        let statistics = config.statistics();
        return match config.file_source.projection() {
            Some(projection) => {
                projection.project_statistics(statistics, config.projected_schema()?.as_ref())
            }
            None => Ok(statistics),
        };
    }
    Ok(Arc::unwrap_or_clone(
        StatisticsContext::new().compute(leaf.as_ref(), &StatisticsArgs::new())?,
    ))
}

/// A leaf that a column's values come from, with the rows the leaf reads before it filters them.
#[derive(Debug, Clone)]
pub(super) struct Origin {
    pub leaf: Arc<dyn ExecutionPlan>,
    pub rows: Option<usize>,
}

/// The leaves the values of output column `index` of `plan` come from: the leaf it is read
/// from, and the leaves of the columns that inner equi-joins on the way equate it with.
///
/// Above `a JOIN b ON a.k = b.k`, `a.k` holds the values of `b.k` too, even where `b.k` is
/// projected away.
pub(super) fn column_origins(plan: &Arc<dyn ExecutionPlan>, index: usize) -> Result<Vec<Origin>> {
    let mut origins = vec![];
    add_origins(plan, index, &mut origins)?;
    Ok(origins)
}

fn add_origins(
    plan: &Arc<dyn ExecutionPlan>,
    index: usize,
    origins: &mut Vec<Origin>,
) -> Result<()> {
    for (input, column) in equated_columns(plan.as_ref(), index) {
        add_origins(input, column, origins)?;
    }
    match source_column(plan.as_ref(), index) {
        Some((input, index)) => add_origins(input, index, origins),
        None if plan.children().is_empty() => {
            if !origins.iter().any(|origin| Arc::ptr_eq(&origin.leaf, plan)) {
                origins.push(Origin {
                    leaf: Arc::clone(plan),
                    rows: table_statistics(plan)?.num_rows.get_value().copied(),
                });
            }
            Ok(())
        }
        None => Ok(()),
    }
}

/// The columns of the other input that an inner equi-join `plan` equates its output column
/// `index` with.
fn equated_columns(
    plan: &dyn ExecutionPlan,
    index: usize,
) -> Vec<(&Arc<dyn ExecutionPlan>, usize)> {
    let (on, left, right, index) = if let Some(join) = plan.downcast_ref::<HashJoinExec>()
        && *join.join_type() == JoinType::Inner
    {
        let index = match &join.projection {
            Some(projection) => match projection.get(index) {
                Some(&index) => index,
                None => return vec![],
            },
            None => index,
        };
        (join.on(), join.left(), join.right(), index)
    } else if let Some(join) = plan.downcast_ref::<SortMergeJoinExec>()
        && join.join_type() == JoinType::Inner
    {
        (join.on(), join.left(), join.right(), index)
    } else {
        return vec![];
    };
    let left_columns = left.schema().fields().len();
    let (on_left, index, other) = match index.checked_sub(left_columns) {
        None => (true, index, right),
        Some(index) => (false, index, left),
    };
    on.iter()
        .filter_map(|(left_key, right_key)| {
            let (key, other_key) = if on_left {
                (left_key, right_key)
            } else {
                (right_key, left_key)
            };
            let key = key.downcast_ref::<Column>()?;
            let other_key = other_key.downcast_ref::<Column>()?;
            (key.index() == index).then(|| (other, other_key.index()))
        })
        .collect()
}

/// The leaf and its column that output column `index` of `plan` was read from, found as
/// PostgreSQL's `examine_variable` finds the base relation of a variable: through the operators
/// that pass the column on without changing its values.
pub fn base_column(
    plan: &Arc<dyn ExecutionPlan>,
    index: usize,
) -> Option<(&Arc<dyn ExecutionPlan>, usize)> {
    match source_column(plan.as_ref(), index) {
        Some((input, index)) => base_column(input, index),
        None => plan.children().is_empty().then_some((plan, index)),
    }
}

/// The input column that output column `index` of `plan` passes on without changing its values.
pub(crate) fn source_column(
    plan: &dyn ExecutionPlan,
    index: usize,
) -> Option<(&Arc<dyn ExecutionPlan>, usize)> {
    if let Some(filter) = plan.downcast_ref::<FilterExec>() {
        let index = match filter.projection() {
            Some(projection) => *projection.get(index)?,
            None => index,
        };
        return Some((filter.input(), index));
    }
    if let Some(projection) = plan.downcast_ref::<ProjectionExec>() {
        let column = projection
            .expr()
            .get(index)?
            .expr
            .downcast_ref::<Column>()?;
        return Some((projection.input(), column.index()));
    }
    if let Some(join) = plan.downcast_ref::<HashJoinExec>() {
        let index = match &join.projection {
            Some(projection) => *projection.get(index)?,
            None => index,
        };
        return join_source(join.join_type(), join.left(), join.right(), index);
    }
    if let Some(join) = plan.downcast_ref::<SortMergeJoinExec>() {
        return join_source(&join.join_type(), join.left(), join.right(), index);
    }
    if let Some(join) = plan.downcast_ref::<NestedLoopJoinExec>() {
        let index = match join.projection() {
            Some(projection) => *projection.get(index)?,
            None => index,
        };
        return join_source(join.join_type(), join.left(), join.right(), index);
    }
    if let Some(join) = plan.downcast_ref::<CrossJoinExec>() {
        return join_source(&JoinType::Inner, join.left(), join.right(), index);
    }
    if let Some(aggregate) = plan.downcast_ref::<AggregateExec>() {
        let (expr, _) = aggregate.group_expr().expr().get(index)?;
        let column = expr.downcast_ref::<Column>()?;
        return Some((aggregate.input(), column.index()));
    }
    let input = if let Some(window) = plan.downcast_ref::<BoundedWindowAggExec>() {
        window.input()
    } else if let Some(window) = plan.downcast_ref::<WindowAggExec>() {
        window.input()
    } else {
        // Sorts, limits, exchanges and the like keep their input's columns as they are.
        match plan.children().as_slice() {
            [input] if input.schema().fields() == plan.schema().fields() => *input,
            _ => return None,
        }
    };
    (index < input.schema().fields().len()).then_some((input, index))
}

fn join_source<'a>(
    join_type: &JoinType,
    left: &'a Arc<dyn ExecutionPlan>,
    right: &'a Arc<dyn ExecutionPlan>,
    index: usize,
) -> Option<(&'a Arc<dyn ExecutionPlan>, usize)> {
    let left_columns = left.schema().fields().len();
    match join_type {
        JoinType::Inner | JoinType::Left | JoinType::Right | JoinType::Full => {
            if index < left_columns {
                Some((left, index))
            } else {
                Some((right, index - left_columns))
            }
        }
        JoinType::LeftSemi | JoinType::LeftAnti | JoinType::LeftMark => {
            (index < left_columns).then_some((left, index))
        }
        JoinType::RightSemi | JoinType::RightAnti | JoinType::RightMark => {
            (index < right.schema().fields().len()).then_some((right, index))
        }
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::common::{JoinType, NullEquality, Result, Statistics};
    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::expressions::{BinaryExpr, Column, lit};
    use datafusion::physical_plan::ExecutionPlan;
    use datafusion::physical_plan::filter::FilterExec;
    use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
    use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
    use datafusion::physical_plan::test::exec::StatisticsExec;

    use super::column_domain;
    use crate::statistics::tests::table;

    #[test]
    fn domains_pass_through_filters_projections_and_joins() -> Result<()> {
        let orders = table("o", 1000, &[1000, 3]);
        let filtered: Arc<dyn ExecutionPlan> = Arc::new(FilterExec::try_new(
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("o1", 1)),
                Operator::Eq,
                lit(1i64),
            )),
            orders,
        )?);
        let lineitem = table("l", 4000, &[1000, 50]);
        let join: Arc<dyn ExecutionPlan> = Arc::new(HashJoinExec::try_new(
            filtered,
            lineitem,
            vec![(
                Arc::new(Column::new("o0", 0)),
                Arc::new(Column::new("l0", 0)),
            )],
            None,
            &JoinType::Inner,
            None,
            PartitionMode::Partitioned,
            NullEquality::NullEqualsNothing,
            false,
        )?);
        let projection: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(
            vec![
                ProjectionExpr::new(Arc::new(Column::new("l1", 3)), "supplier"),
                ProjectionExpr::new(
                    Arc::new(BinaryExpr::new(
                        Arc::new(Column::new("o0", 0)),
                        Operator::Plus,
                        lit(1i64),
                    )),
                    "next",
                ),
                ProjectionExpr::new(Arc::new(Column::new("o0", 0)), "order"),
            ],
            join,
        )?);
        assert_eq!(
            column_domain(&projection, 0)?.map(|domain| (domain.distinct, domain.rows)),
            Some((50, 4000))
        );
        assert_eq!(column_domain(&projection, 1)?, None);
        assert_eq!(
            column_domain(&projection, 2)?.map(|domain| (domain.distinct, domain.rows)),
            Some((1000, 1000))
        );
        Ok(())
    }

    #[test]
    fn columns_without_distinct_counts_have_no_domain() {
        let schema = Schema::new(vec![Field::new("a", DataType::Int64, false)]);
        let plan: Arc<dyn ExecutionPlan> = Arc::new(StatisticsExec::new(
            Statistics::new_unknown(&schema),
            schema,
        ));
        assert_eq!(column_domain(&plan, 0).unwrap(), None);
    }
}
