use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Schema};
use datafusion::execution::SessionState;
use datafusion::physical_optimizer::PhysicalOptimizerContext;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::operator_statistics::{ExtendedStatistics, StatisticsRegistry};
use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};
use datafusion::prelude::SessionConfig;
use datafusion_common::stats::{ColumnStatistics, Precision, Statistics};
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_common::{Result, ScalarValue};
use datafusion_expr::{Expr, LogicalPlan};

/// The statistics registry that a session's optimizer rules plan with, if they use one:
/// `datafusion.optimizer.use_statistics_registry` is set and the session has a registry.
pub fn planning_statistics_registry(
    context: &dyn PhysicalOptimizerContext,
) -> Option<&StatisticsRegistry> {
    if context.config_options().optimizer.use_statistics_registry {
        context.statistics_registry()
    } else {
        None
    }
}

tokio::task_local! {
    static UNREAD: bool;
}

/// `planning` of the logical `plan`, or of what reads its files, run where [`estimates_unread`]
/// tells whether any decision about the plan reads estimates of its rows.
pub async fn estimating_for<F: Future>(plan: &LogicalPlan, planning: F) -> F::Output {
    UNREAD.scope(!reads_estimates(plan), planning).await
}

/// Whether nothing reads the estimates of the plan in progress, so that a scan need not look at
/// data for them: not at the rows that a filter keeps, the values a column has, nor how often it
/// has one. What rules files and rows out does not count as estimates.
pub fn estimates_unread() -> bool {
    UNREAD.try_with(|unread| *unread).unwrap_or(false)
}

/// Whether a decision about `plan` may read estimates of its rows. There is nothing to decide
/// about the rows of one table that are filtered, projected, limited or reduced to one row:
/// no order of joins, no partitions of groups, and no state that grows with the rows but that of
/// distinct aggregates and of those that sort their input.
fn reads_estimates(plan: &LogicalPlan) -> bool {
    let mut node = plan;
    loop {
        let mut reads = false;
        // The closure does not fail.
        let _ = node.apply_expressions(|expr| {
            reads = reads || expr.exists(|expr| Ok(is_estimated(expr)))?;
            Ok(TreeNodeRecursion::Continue)
        });
        if reads {
            return true;
        }
        node = match node {
            LogicalPlan::TableScan(_) => return false,
            LogicalPlan::Projection(projection) => &projection.input,
            LogicalPlan::Filter(filter) => &filter.input,
            LogicalPlan::SubqueryAlias(alias) => &alias.input,
            LogicalPlan::Limit(limit) => &limit.input,
            LogicalPlan::Aggregate(aggregate) if aggregate.group_expr.is_empty() => {
                &aggregate.input
            }
            _ => return true,
        };
    }
}

/// Whether how `expr` is computed may depend on estimates: a plan of its own, or an aggregate
/// that keeps many of its values.
fn is_estimated(expr: &Expr) -> bool {
    match expr {
        Expr::ScalarSubquery(_)
        | Expr::Exists(_)
        | Expr::InSubquery(_)
        | Expr::SetComparison(_) => true,
        Expr::AggregateFunction(function) => {
            function.params.distinct || !function.params.order_by.is_empty()
        }
        _ => false,
    }
}

/// The statistics registry of a session, kept in its configuration as well as its state, so that
/// what holds only the configuration (the distributed planner, the preparation of a plan to run)
/// estimates with the same providers as the optimizer rules. A session without one estimates
/// with each operator's own statistics.
#[derive(Debug, Clone)]
pub struct SessionRegistry(pub StatisticsRegistry);

/// The estimates that the decisions about one query size its plan's nodes by: the optimizer rules
/// that order, distribute and partition its joins, the distributed planner that cuts and places
/// it, and the runner that evaluates parts of it first, prunes its scans and spills its joins.
///
/// Every such decision estimates through one of these, built from the session, so that they all
/// see the same rows and bytes of a node: the session's statistics registry with the rows that
/// earlier queries observed, as much of them as the query plans with (see
/// [`crate::history::HistoryScope`]); or each operator's own statistics if the session turns the
/// registry off (`datafusion.optimizer.use_statistics_registry`). A decision that sized nodes
/// otherwise would disagree with the others about the same plan, as a broadcast that the join
/// selection chose by corrected rows and that the distributed planner priced by uncorrected ones.
///
/// The estimates are kept as they are computed, by node, for the life of the value: one value
/// for a pass over a plan computes each node once. Within an optimizer run they are those of the
/// run, which DataFusion's rules share (see [`Self::of_optimizer`]).
pub struct Estimates<'a> {
    context: EstimatesContext<'a>,
}

enum EstimatesContext<'a> {
    Shared(&'a StatisticsContext),
    Owned(StatisticsContext),
}

impl Estimates<'static> {
    /// Estimates with `registry`'s providers, or each operator's own statistics without one.
    pub fn with_registry(registry: Option<StatisticsRegistry>) -> Self {
        Self {
            context: EstimatesContext::Owned(StatisticsContext::new_with_registry(
                registry.unwrap_or_default(),
            )),
        }
    }

    /// Estimates by each operator's own statistics: what a process that keeps no registry, such
    /// as a worker, estimates with.
    pub fn unregistered() -> Self {
        Self::with_registry(None)
    }

    /// The estimates of a session with configuration `config` (see [`SessionRegistry`]).
    pub fn of_session(config: &SessionConfig) -> Self {
        let registry = config
            .options()
            .optimizer
            .use_statistics_registry
            .then(|| config.get_extension::<SessionRegistry>())
            .flatten()
            .map(|registry| registry.0.clone());
        Self::with_registry(registry)
    }

    /// The estimates of a session with state `state`.
    pub fn of_state(state: &SessionState) -> Self {
        Self::with_registry(planning_statistics_registry(state).cloned())
    }
}

impl<'a> Estimates<'a> {
    /// The estimates of an optimizer run: the statistics that its rules share, if it shares them,
    /// so that what one rule estimated the next reuses; else those of its registry.
    pub fn of_optimizer(context: &'a dyn PhysicalOptimizerContext) -> Self {
        match context.statistics_context() {
            Some(shared) => Self {
                context: EstimatesContext::Shared(shared),
            },
            None => Estimates::with_registry(planning_statistics_registry(context).cloned()),
        }
    }

    /// The context the estimates are computed and kept in.
    pub fn context(&self) -> &StatisticsContext {
        match &self.context {
            EstimatesContext::Shared(context) => context,
            EstimatesContext::Owned(context) => context,
        }
    }

    /// The statistics of `plan`'s output.
    pub fn statistics(&self, plan: &Arc<dyn ExecutionPlan>) -> Result<Arc<Statistics>> {
        self.context().compute_arc(plan, &StatisticsArgs::new())
    }

    /// The statistics of `plan`'s output with what the providers add to them.
    pub fn extended(&self, plan: &Arc<dyn ExecutionPlan>) -> Result<Arc<ExtendedStatistics>> {
        self.context()
            .compute_extended_arc(plan, &StatisticsArgs::new())
    }

    /// The statistics of `plan`, a node that no `Arc` holds, such as one borrowed from its
    /// parent: what it computes below `plan` is kept, `plan`'s own is not.
    pub fn statistics_of(&self, plan: &dyn ExecutionPlan) -> Result<Arc<Statistics>> {
        self.context().compute(plan, &StatisticsArgs::new())
    }

    /// The estimated rows of `plan`'s output, if the estimates have them.
    pub fn rows(&self, plan: &Arc<dyn ExecutionPlan>) -> Option<usize> {
        self.statistics(plan)
            .ok()
            .and_then(|statistics| statistics.num_rows.get_value().copied())
    }

    /// The estimated bytes of `plan`'s output, if the estimates have them.
    pub fn bytes(&self, plan: &Arc<dyn ExecutionPlan>) -> Option<usize> {
        self.statistics(plan)
            .ok()
            .and_then(|statistics| statistics.total_byte_size.get_value().copied())
    }
}

/// Merge files' statistics: bounds only from files that may contribute non-null values, and
/// sizes as DataFusion's file statistics merge sums them.
pub fn aggregate_statistics<'a>(
    schema: &Schema,
    files: impl IntoIterator<Item = &'a Statistics>,
) -> Statistics {
    let files = files.into_iter().collect::<Vec<_>>();
    let sum = |value: fn(&Statistics) -> &Precision<usize>| {
        files
            .iter()
            .try_fold(0usize, |sum, file| match value(file) {
                Precision::Exact(value) => sum.checked_add(*value),
                _ => None,
            })
            .map(Precision::Exact)
            .unwrap_or(Precision::Absent)
    };
    let column_statistics = schema
        .fields()
        .iter()
        .enumerate()
        .map(|(index, field)| {
            let mut stats = ColumnStatistics::new_unknown();
            stats.null_count = files
                .iter()
                .try_fold(0usize, |sum, file| {
                    let Precision::Exact(nulls) = file.column_statistics.get(index)?.null_count
                    else {
                        return None;
                    };
                    sum.checked_add(nulls)
                })
                .map(Precision::Exact)
                .unwrap_or(Precision::Absent);
            let bound = |minimum: bool| {
                let mut result: Option<ScalarValue> = None;
                let mut exact = true;
                for file in &files {
                    let Some(column) = file.column_statistics.get(index) else {
                        return Precision::Absent;
                    };
                    if let (Precision::Exact(rows), Precision::Exact(nulls)) =
                        (&file.num_rows, &column.null_count)
                        && rows == nulls
                    {
                        continue;
                    }
                    let value = if minimum {
                        &column.min_value
                    } else {
                        &column.max_value
                    };
                    let value = match value {
                        Precision::Exact(value) => value,
                        Precision::Inexact(value) => {
                            exact = false;
                            value
                        }
                        Precision::Absent => return Precision::Absent,
                    };
                    if value.is_null() {
                        return Precision::Absent;
                    }
                    if result.as_ref().is_none_or(|current| {
                        if minimum {
                            value < current
                        } else {
                            value > current
                        }
                    }) {
                        result = Some(value.clone());
                    }
                }
                let Some(value) =
                    result.or_else(|| ScalarValue::try_new_null(field.data_type()).ok())
                else {
                    return Precision::Absent;
                };
                if exact {
                    Precision::Exact(value)
                } else {
                    Precision::Inexact(value)
                }
            };
            stats.byte_size = files
                .iter()
                .try_fold(Precision::Exact(0), |size, file| {
                    Some(size.add(&file.column_statistics.get(index)?.byte_size))
                })
                .unwrap_or(Precision::Absent);
            stats.min_value = bound(true);
            stats.max_value = bound(false);
            stats
        })
        .collect();
    Statistics {
        num_rows: sum(|stats| &stats.num_rows),
        total_byte_size: sum(|stats| &stats.total_byte_size),
        column_statistics,
    }
}

/// The bytes that `rows` values of a column decode to, DataFusion's `byte_size` statistic;
/// variable-width columns are estimated from `compressed`, their size in the file.
pub fn decoded_size_estimate(
    data_type: &DataType,
    rows: u64,
    compressed: Option<u64>,
) -> Precision<usize> {
    /// Typical decoded-to-compressed ratio of strings and binaries in Parquet.
    const VARIABLE_WIDTH_EXPANSION: u64 = 3;
    match data_type.primitive_width() {
        Some(width) => Precision::Inexact(rows as usize * width),
        None if data_type == &DataType::Boolean => Precision::Inexact(rows.div_ceil(8) as usize),
        None => compressed
            .map(|size| Precision::Inexact((size * VARIABLE_WIDTH_EXPANSION) as usize))
            .unwrap_or(Precision::Absent),
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::datatypes::Field;

    use super::*;

    /// A session's optimizer context: its options and its statistics registry.
    struct Session {
        options: datafusion::config::ConfigOptions,
        registry: StatisticsRegistry,
    }

    impl PhysicalOptimizerContext for Session {
        fn config_options(&self) -> &datafusion::config::ConfigOptions {
            &self.options
        }

        fn statistics_registry(&self) -> Option<&StatisticsRegistry> {
            Some(&self.registry)
        }
    }

    #[test]
    fn sessions_plan_with_their_registry_if_they_use_one() {
        let mut session = Session {
            options: Default::default(),
            registry: StatisticsRegistry::new(),
        };
        session.options.optimizer.use_statistics_registry = true;
        assert!(planning_statistics_registry(&session).is_some());
        session.options.optimizer.use_statistics_registry = false;
        assert!(planning_statistics_registry(&session).is_none());
    }

    fn file(byte_size: Precision<usize>) -> Statistics {
        let mut statistics = Statistics::new_unknown(&schema());
        statistics.column_statistics[0].byte_size = byte_size;
        statistics
    }

    fn schema() -> Schema {
        Schema::new(vec![Field::new("a", DataType::Int64, true)])
    }

    #[test]
    fn column_sizes_add_up_over_files() {
        let size = |files: &[Statistics]| {
            aggregate_statistics(&schema(), files).column_statistics[0].byte_size
        };
        let (exact, inexact) = (file(Precision::Exact(10)), file(Precision::Inexact(20)));
        assert_eq!(size(&[exact.clone(), exact.clone()]), Precision::Exact(20));
        assert_eq!(size(&[exact.clone(), inexact]), Precision::Inexact(30));
        assert_eq!(size(&[exact, file(Precision::Absent)]), Precision::Absent);
    }

    #[test]
    fn decoded_sizes_use_widths_and_expand_variable_width_columns() {
        assert_eq!(
            decoded_size_estimate(&DataType::Int64, 1000, Some(100)),
            Precision::Inexact(8000)
        );
        assert_eq!(
            decoded_size_estimate(&DataType::Decimal128(15, 2), 10, None),
            Precision::Inexact(160)
        );
        assert_eq!(
            decoded_size_estimate(&DataType::Boolean, 9, None),
            Precision::Inexact(2)
        );
        assert_eq!(
            decoded_size_estimate(&DataType::Utf8, 1000, Some(500)),
            Precision::Inexact(1500)
        );
        assert_eq!(
            decoded_size_estimate(&DataType::Utf8, 1000, None),
            Precision::Absent
        );
    }
}
