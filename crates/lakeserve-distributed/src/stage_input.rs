use std::fmt;
use std::fmt::Formatter;
use std::sync::Arc;

use datafusion::arrow::datatypes::Schema;
use datafusion::common::stats::Precision;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{ColumnStatistics, Result, Statistics, internal_err};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::interval_arithmetic::Interval;
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::statistics::StatisticsArgs;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};

use crate::proto::r#gen::StageInputEstimates;

/// What still holds of the rows of `properties` once an exchange has moved them between
/// processes: the columns that are constant in every partition and the columns that are equal,
/// though not the order of the rows, which a reader of several producers interleaves, nor what is
/// constant only within a partition. A node above the exchange relies on these as it did on the
/// exchange's: a window partitioned by a column that a filter fixed reads its rows unsorted by it.
pub(crate) fn exchanged(properties: &EquivalenceProperties) -> EquivalenceProperties {
    let mut properties = properties.clone();
    properties.clear_orderings();
    properties.clear_per_partition_constants();
    properties
}

/// The estimates that a worker plans its stage with, of the `owned` of an exchange's `partitions`
/// that it reads: the rows and bytes of its share, and as many values of each column as the whole
/// exchange has, if its rows are as many. The bounds of the values stay behind, but for the number
/// of values between them where nothing else tells it: without either, a join is taken to match
/// each of its keys once.
pub(crate) fn share_of(statistics: &Statistics, owned: usize, partitions: usize) -> Statistics {
    let share = |count: &Precision<usize>| match count.get_value() {
        Some(&count) => {
            let share = (count as u128 * owned as u128).div_ceil(partitions.max(1) as u128);
            Precision::Inexact(usize::try_from(share).unwrap_or(usize::MAX))
        }
        None => Precision::Absent,
    };
    let num_rows = share(&statistics.num_rows);
    let column_statistics = statistics.column_statistics.iter().map(|column| {
        let distinct = column.distinct_count.get_value().copied();
        let distinct = distinct.or_else(|| between_bounds(column)).map(|distinct| {
            let rows = num_rows.get_value().copied().unwrap_or(usize::MAX);
            Precision::Inexact(distinct.min(rows))
        });
        ColumnStatistics {
            distinct_count: distinct.unwrap_or(Precision::Absent),
            ..ColumnStatistics::new_unknown()
        }
    });
    Statistics {
        num_rows,
        total_byte_size: share(&statistics.total_byte_size),
        column_statistics: column_statistics.collect(),
    }
}

/// How many values there are from the least to the greatest of `column`.
fn between_bounds(column: &ColumnStatistics) -> Option<usize> {
    let least = column.min_value.get_value()?.clone();
    let greatest = column.max_value.get_value()?.clone();
    let values = Interval::try_new(least, greatest).ok()?.cardinality()?;
    Some(usize::try_from(values).unwrap_or(usize::MAX))
}

impl From<&Statistics> for StageInputEstimates {
    fn from(statistics: &Statistics) -> Self {
        let count = |count: &Precision<usize>| count.get_value().map(|&count| count as u64);
        let columns = statistics.column_statistics.iter();
        Self {
            rows: count(&statistics.num_rows),
            bytes: count(&statistics.total_byte_size),
            distinct: columns
                .map(|column| count(&column.distinct_count).map_or(0, |n| n.saturating_add(1)))
                .collect(),
        }
    }
}

impl StageInputEstimates {
    /// The estimates as the statistics of a node of `columns` columns.
    pub(crate) fn statistics(&self, columns: usize) -> Statistics {
        let count = |count: Option<u64>| {
            count.map_or(Precision::Absent, |count| {
                Precision::Inexact(usize::try_from(count).unwrap_or(usize::MAX))
            })
        };
        let column = |index: usize| ColumnStatistics {
            distinct_count: count(self.distinct.get(index).and_then(|n| n.checked_sub(1))),
            ..ColumnStatistics::new_unknown()
        };
        Statistics {
            num_rows: count(self.rows),
            total_byte_size: count(self.bytes),
            column_statistics: (0..columns).map(column).collect(),
        }
    }
}

/// `statistics`, of all the partitions of a node of `schema`, as `args` asks for them.
pub(crate) fn of_whole(
    statistics: &Arc<Statistics>,
    schema: &Schema,
    args: &StatisticsArgs,
) -> Arc<Statistics> {
    match args.partition() {
        None => Arc::clone(statistics),
        Some(_) => Arc::new(Statistics::new_unknown(schema)),
    }
}

/// A placeholder execution plan for stage inputs.
#[derive(Debug, Clone)]
pub struct StageInputExec<I> {
    input: I,
    properties: Arc<PlanProperties>,
    statistics: Arc<Statistics>,
}

impl<I> StageInputExec<I> {
    pub fn new(input: I, properties: Arc<PlanProperties>) -> Self {
        let schema = properties.equivalence_properties().schema();
        Self {
            input,
            statistics: Arc::new(Statistics::new_unknown(schema)),
            properties,
        }
    }

    /// The input with estimates of the rows that its stage reads of it.
    pub fn with_statistics(mut self, statistics: Arc<Statistics>) -> Self {
        self.statistics = statistics;
        self
    }

    pub fn estimates(&self) -> &Arc<Statistics> {
        &self.statistics
    }

    pub fn input(&self) -> &I {
        &self.input
    }
}

impl<I> DisplayAs for StageInputExec<I>
where
    I: fmt::Display,
{
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        write!(
            f,
            "StageInputExec: input={}, partitioning={}",
            self.input,
            self.properties.output_partitioning()
        )
    }
}

impl<I> ExecutionPlan for StageInputExec<I>
where
    I: fmt::Display + fmt::Debug + Send + Sync + 'static,
{
    fn name(&self) -> &str {
        "StageInputExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    #[expect(deprecated)]
    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        _options: datafusion::physical_plan::ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.with_new_children(children)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return internal_err!("{} does not accept children", self.name());
        }
        Ok(self)
    }

    fn statistics_from_inputs(
        &self,
        _input_stats: &[Arc<Statistics>],
        args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        Ok(of_whole(&self.statistics, &self.schema(), args))
    }

    fn execute(
        &self,
        _partition: usize,
        _context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        internal_err!("{} should be resolved before execution", self.name())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_worker_estimates_its_share_of_an_exchange() {
        let column = |distinct_count| ColumnStatistics {
            distinct_count,
            null_count: Precision::Exact(7),
            ..ColumnStatistics::new_unknown()
        };
        let bounded = |least: i64, greatest: i64| ColumnStatistics {
            min_value: Precision::Inexact(least.into()),
            max_value: Precision::Inexact(greatest.into()),
            ..ColumnStatistics::new_unknown()
        };
        let whole = Statistics {
            num_rows: Precision::Exact(1000),
            total_byte_size: Precision::Absent,
            column_statistics: vec![
                column(Precision::Exact(0)),
                column(Precision::Inexact(10)),
                column(Precision::Inexact(900)),
                column(Precision::Absent),
                bounded(1, 40),
                bounded(-500, 500),
                bounded(i64::MIN, i64::MAX),
            ],
        };
        let share = share_of(&whole, 3, 8);
        assert_eq!(share.num_rows, Precision::Inexact(375));
        assert_eq!(share.total_byte_size, Precision::Absent);
        let distinct = |statistics: &Statistics| {
            let columns = statistics.column_statistics.iter();
            columns
                .map(|column| column.distinct_count)
                .collect::<Vec<_>>()
        };
        // A column has at most as many values as the rows read of it.
        let expected = vec![
            Precision::Inexact(0),
            Precision::Inexact(10),
            Precision::Inexact(375),
            Precision::Absent,
            Precision::Inexact(40),
            Precision::Inexact(375),
            Precision::Absent,
        ];
        assert_eq!(distinct(&share), expected);
        // Sent to the worker and back, down to a column that holds no value but NULL.
        assert_eq!(StageInputEstimates::from(&share).statistics(7), share);
        // A worker that reads no partition reads no rows.
        assert_eq!(share_of(&whole, 0, 8).num_rows, Precision::Inexact(0));
    }
}
