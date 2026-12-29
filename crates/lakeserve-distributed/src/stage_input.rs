use std::fmt;
use std::fmt::Formatter;
use std::sync::Arc;

use datafusion::arrow::datatypes::Schema;
use datafusion::common::stats::Precision;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{ColumnStatistics, Result, Statistics, internal_err};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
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
/// that it reads: the rows and bytes of its share. What is known of the values stays behind: no
/// worker plans by it.
pub(crate) fn share_of(statistics: &Statistics, owned: usize, partitions: usize) -> Statistics {
    let share = |count: &Precision<usize>| match count.get_value() {
        Some(&count) => {
            let share = (count as u128 * owned as u128).div_ceil(partitions.max(1) as u128);
            Precision::Inexact(usize::try_from(share).unwrap_or(usize::MAX))
        }
        None => Precision::Absent,
    };
    Statistics {
        num_rows: share(&statistics.num_rows),
        total_byte_size: share(&statistics.total_byte_size),
        column_statistics: vec![
            ColumnStatistics::new_unknown();
            statistics.column_statistics.len()
        ],
    }
}

impl From<&Statistics> for StageInputEstimates {
    fn from(statistics: &Statistics) -> Self {
        let count = |count: &Precision<usize>| count.get_value().map(|&count| count as u64);
        Self {
            rows: count(&statistics.num_rows),
            bytes: count(&statistics.total_byte_size),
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
        Statistics {
            num_rows: count(self.rows),
            total_byte_size: count(self.bytes),
            column_statistics: vec![ColumnStatistics::new_unknown(); columns],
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
        let whole = Statistics {
            num_rows: Precision::Exact(1000),
            total_byte_size: Precision::Absent,
            column_statistics: vec![ColumnStatistics {
                null_count: Precision::Exact(7),
                distinct_count: Precision::Exact(10),
                ..ColumnStatistics::new_unknown()
            }],
        };
        let share = share_of(&whole, 3, 8);
        assert_eq!(share.num_rows, Precision::Inexact(375));
        assert_eq!(share.total_byte_size, Precision::Absent);
        let unknown = vec![ColumnStatistics::new_unknown()];
        assert_eq!(share.column_statistics, unknown);
        // Sent to the worker and back.
        assert_eq!(StageInputEstimates::from(&share).statistics(1), share);
        // A worker that reads no partition reads no rows.
        assert_eq!(share_of(&whole, 0, 8).num_rows, Precision::Inexact(0));
    }
}
