//! The rows that earlier queries observed of scans and inner joins, in place of the estimates of
//! the other providers: as Firebolt's history-based statistics source comes before its others.
//! A semi or anti join that the history does not know keeps the share of its kept side's rows
//! that it kept of others.

use std::sync::Arc;

use datafusion::common::stats::Precision;
use datafusion::common::{JoinType, Result, Statistics};
use datafusion::datasource::source::DataSourceExec;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::HashJoinExec;
use datafusion::physical_plan::operator_statistics::{
    ExtendedStatistics, StatisticsProvider, StatisticsResult,
};
use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};
use lakeserve_common_datafusion::history::{
    CardinalityHistory, Feedback, describe, history_hidden, semi_fraction,
};

/// The statistics `rest` estimate, the providers after it, except for a leaf or an inner join of
/// leaves that the history knows (see `lakeserve_common_datafusion::history::describe`): the rows
/// it knows, and the bytes scaled to them.
#[derive(Debug)]
pub struct HistoryStatisticsProvider {
    history: Arc<CardinalityHistory>,
    rest: Vec<Arc<dyn StatisticsProvider>>,
}

impl HistoryStatisticsProvider {
    pub fn new(history: Arc<CardinalityHistory>, rest: Vec<Arc<dyn StatisticsProvider>>) -> Self {
        Self { history, rest }
    }

    /// The statistics of `plan` from the other providers, or its own.
    fn estimate(
        &self,
        plan: &dyn ExecutionPlan,
        child_stats: &[ExtendedStatistics],
    ) -> Result<ExtendedStatistics> {
        for provider in &self.rest {
            if let StatisticsResult::Computed(statistics) =
                provider.compute_statistics(plan, child_stats)?
            {
                return Ok(statistics);
            }
        }
        let base = StatisticsContext::new().compute(plan, &StatisticsArgs::new())?;
        Ok(ExtendedStatistics::new_arc(base))
    }

    /// The rows of a semi or anti join that the share it kept of other rows, which the history
    /// knows (see `lakeserve_common_datafusion::history::semi_fraction`), makes of its kept side's
    /// estimated rows; at least one of them if any.
    fn semi_join_rows(
        &self,
        join: &HashJoinExec,
        child_stats: &[ExtendedStatistics],
    ) -> Option<f64> {
        let fraction = semi_fraction(join, None)?;
        let Feedback::Exact(input) = self.history.lookup(fraction.input, &fraction.tables)? else {
            return None;
        };
        let Feedback::Exact(output) = self.history.lookup(fraction.output, &fraction.tables)?
        else {
            return None;
        };
        if input <= 0.0 {
            return None;
        }
        let kept = match join.join_type() {
            JoinType::LeftSemi | JoinType::LeftAnti => child_stats.first(),
            _ => child_stats.get(1),
        }?;
        let rows = *kept.base().num_rows.get_value()? as f64;
        let share = (output / input).min(1.0);
        log::debug!(
            "history: semi join keeps {share:.4} of its kept side's {rows} rows ({output} of {input})"
        );
        Some((rows * share).max(rows.min(1.0)))
    }
}

impl StatisticsProvider for HistoryStatisticsProvider {
    fn compute_statistics(
        &self,
        plan: &dyn ExecutionPlan,
        child_stats: &[ExtendedStatistics],
    ) -> Result<StatisticsResult> {
        let estimated = self.estimate(plan, child_stats)?;
        // Only scans, their filters and joins have keys; each operator between them takes its
        // input's statistics.
        let keyed = !history_hidden()
            && (plan.is::<HashJoinExec>()
                || plan.is::<FilterExec>()
                || plan.is::<DataSourceExec>()
                || plan.is::<AggregateExec>());
        let feedback = keyed
            .then(|| describe(plan))
            .flatten()
            .and_then(|description| {
                self.history
                    .lookup(description.key(), &description.tables())
            });
        let kept = keyed
            .then(|| plan.downcast_ref::<HashJoinExec>())
            .flatten()
            .filter(|_| !matches!(feedback, Some(Feedback::Exact(_))))
            .and_then(|join| self.semi_join_rows(join, child_stats));
        let statistics = match (feedback, kept) {
            (None, None) => return Ok(StatisticsResult::Computed(estimated)),
            (Some(feedback), None) => {
                with_rows(estimated.base(), |estimate| feedback.apply(estimate))
            }
            (feedback, Some(kept)) => with_rows(estimated.base(), |_| {
                feedback.map_or(kept, |feedback| feedback.apply(kept))
            }),
        };
        let mut result = ExtendedStatistics::new(statistics);
        result.merge_extensions(&estimated);
        Ok(StatisticsResult::Computed(result))
    }
}

/// `statistics` with the rows `rows` makes of its estimate, and its bytes scaled alike.
fn with_rows(statistics: &Statistics, rows: impl FnOnce(f64) -> f64) -> Statistics {
    let estimate = statistics.num_rows.get_value().copied();
    let observed = rows(estimate.map_or(0.0, |rows| rows as f64)).max(0.0);
    let mut statistics = statistics.clone().to_inexact();
    statistics.total_byte_size = match (estimate, statistics.total_byte_size.get_value()) {
        (Some(estimate), Some(&bytes)) if estimate > 0 => {
            Precision::Inexact((bytes as f64 * observed / estimate as f64) as usize)
        }
        _ => Precision::Absent,
    };
    statistics.num_rows = Precision::Inexact(observed as usize);
    statistics
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::common::ColumnStatistics;

    use super::*;

    #[test]
    fn rows_scale_the_bytes_with_them() {
        let schema = Schema::new(vec![Field::new("a", DataType::Int64, false)]);
        let statistics = Statistics {
            num_rows: Precision::Exact(100),
            total_byte_size: Precision::Inexact(800),
            column_statistics: vec![ColumnStatistics::new_unknown(); schema.fields().len()],
        };
        let observed = with_rows(&statistics, |_| 1000.0);
        assert_eq!(observed.num_rows, Precision::Inexact(1000));
        assert_eq!(observed.total_byte_size, Precision::Inexact(8000));
        let unknown = with_rows(&Statistics::new_unknown(&schema), |_| 5.0);
        assert_eq!(unknown.num_rows, Precision::Inexact(5));
        assert_eq!(unknown.total_byte_size, Precision::Absent);
    }
}
