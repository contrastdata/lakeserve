use std::sync::Arc;

use datafusion::common::stats::Precision;
use datafusion::common::{ColumnStatistics, JoinSide, JoinType, Result, Statistics};
use datafusion::physical_expr::PhysicalExprRef;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::joins::{HashJoinExec, SortMergeJoinExec};
use datafusion::physical_plan::operator_statistics::{
    ExtendedStatistics, StatisticsProvider, StatisticsResult,
};

pub(crate) use self::estimate::{
    Joined, KeyLineage, ResidualFilter, SideKey, column_relation, cross_statistics,
    join_statistics, scaled_statistics,
};

mod estimate;
#[cfg(test)]
mod tests;

/// Estimates hash and sort-merge equi-joins by [`join_statistics`], from the statistics of their
/// inputs and the lineage of their keys in them.
#[derive(Debug, Default)]
pub struct EquiJoinStatisticsProvider;

impl StatisticsProvider for EquiJoinStatisticsProvider {
    fn compute_statistics(
        &self,
        plan: &dyn ExecutionPlan,
        child_stats: &[ExtendedStatistics],
    ) -> Result<StatisticsResult> {
        let (on, join_type, null_equality, projection, filter) =
            if let Some(join) = plan.downcast_ref::<HashJoinExec>() {
                (
                    join.on(),
                    *join.join_type(),
                    join.null_equality(),
                    join.projection.as_deref(),
                    join.filter(),
                )
            } else if let Some(join) = plan.downcast_ref::<SortMergeJoinExec>() {
                (
                    join.on(),
                    join.join_type(),
                    join.null_equality(),
                    None,
                    join.filter.as_ref(),
                )
            } else {
                return Ok(StatisticsResult::Delegate);
            };
        let children = plan.children();
        let ([left, right], [left_input, right_input]) = (child_stats, children.as_slice()) else {
            return Ok(StatisticsResult::Delegate);
        };
        let (left, right) = (left.base(), right.base());
        let rows_known =
            left.num_rows.get_value().is_some() && right.num_rows.get_value().is_some();
        if !rows_known
            || on.is_empty()
            || matches!(join_type, JoinType::LeftMark | JoinType::RightMark)
        {
            return Ok(StatisticsResult::Delegate);
        }
        let lineage = |input: &Arc<dyn ExecutionPlan>,
                       key: &PhysicalExprRef|
         -> Result<(Option<usize>, KeyLineage)> {
            Ok(match key.downcast_ref::<Column>() {
                Some(column) => (Some(column.index()), KeyLineage::of(input, column.index())?),
                None => (None, KeyLineage::default()),
            })
        };
        let lineages = on
            .iter()
            .map(|(l, r)| Ok((lineage(left_input, l)?, lineage(right_input, r)?)))
            .collect::<Result<Vec<_>>>()?;
        let keys = lineages
            .iter()
            .map(|((li, ll), (ri, rl))| {
                (
                    SideKey {
                        index: *li,
                        lineage: ll,
                    },
                    SideKey {
                        index: *ri,
                        lineage: rl,
                    },
                )
            })
            .collect::<Vec<_>>();
        let columns = filter.map(|filter| {
            filter
                .column_indices()
                .iter()
                .map(|column| (column.side, column.index))
                .collect::<Vec<_>>()
        });
        let children = plan.children();
        let relations = columns.as_ref().map(|columns| {
            columns
                .iter()
                .map(|&(side, index)| match (side, children.as_slice()) {
                    (JoinSide::Left, [left, _]) => column_relation(left, index),
                    (JoinSide::Right, [_, right]) => column_relation(right, index),
                    _ => usize::MAX,
                })
                .collect::<Vec<_>>()
        });
        let residual = filter
            .zip(columns.as_deref())
            .zip(relations.as_deref())
            .map(|((filter, columns), relations)| ResidualFilter {
                predicate: filter.expression(),
                schema: filter.schema(),
                columns,
                relations,
            });
        let Some(Joined {
            rows,
            columns: column_statistics,
            ..
        }) = join_statistics(
            join_type,
            null_equality,
            left,
            right,
            &keys,
            residual.as_ref(),
        )
        else {
            return Ok(StatisticsResult::Delegate);
        };
        let statistics = Statistics {
            num_rows: Precision::Inexact(rows),
            total_byte_size: Precision::Absent,
            column_statistics,
        }
        .project(projection.as_ref());
        let statistics = Statistics {
            total_byte_size: total_byte_size(&statistics.column_statistics),
            ..statistics
        }
        .with_fetch(plan.fetch(), 0, 1)?;
        Ok(StatisticsResult::Computed(ExtendedStatistics::new(
            statistics,
        )))
    }
}

fn total_byte_size(columns: &[ColumnStatistics]) -> Precision<usize> {
    columns
        .iter()
        .try_fold(0usize, |total, column| {
            Some(total.saturating_add(*column.byte_size.get_value()?))
        })
        .map_or(Precision::Absent, Precision::Inexact)
}
