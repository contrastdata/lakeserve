use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::Session;
use datafusion::common::stats::ColumnStatistics;
use datafusion::common::tree_node::{Transformed, TreeNodeRecursion};
use datafusion::common::{Column, Result};
use datafusion::logical_expr::expr_rewriter::unnormalize_cols;
use datafusion::logical_expr::{Aggregate, Expr, LogicalPlan, Operator};
use lakeserve_common_datafusion::logical_rewriter::LogicalRewriter;
use lakeserve_common_datafusion::metadata_aggregate::{
    AggregateInput, ExactAggregateStatistics, distinct_count_column, rewrite_aggregate,
};

use super::IcebergTableSource;
use crate::datasource::scan::{IcebergScan, IcebergScanPlan};

#[derive(Debug)]
pub struct IcebergMetadataAggregateRewriter;

struct AggregateRequest {
    scan: Arc<IcebergScan>,
    filters: Vec<Expr>,
    planned: Option<Arc<IcebergScanPlan>>,
    /// The snapshot summary's row count, for an unfiltered scan whose aggregates only count
    /// rows: the request is answered without planning files.
    summary_rows: Option<usize>,
}

#[async_trait]
impl LogicalRewriter for IcebergMetadataAggregateRewriter {
    fn name(&self) -> &str {
        "iceberg_metadata_aggregate"
    }

    async fn rewrite(
        &self,
        plan: LogicalPlan,
        session: &dyn Session,
    ) -> Result<Transformed<LogicalPlan>> {
        let mut requests: Vec<AggregateRequest> = vec![];
        plan.apply_with_subqueries(|plan| {
            let LogicalPlan::Aggregate(aggregate) = plan else {
                return Ok(TreeNodeRecursion::Continue);
            };
            if !aggregate.group_expr.is_empty()
                && (!aggregate
                    .group_expr
                    .iter()
                    .all(|expr| matches!(expr, Expr::Column(_)))
                    || !aggregate
                        .aggr_expr
                        .iter()
                        .any(|expr| distinct_count_column(expr).is_some()))
            {
                return Ok(TreeNodeRecursion::Continue);
            }
            let Some(input) = AggregateInput::try_new(aggregate.input.as_ref()) else {
                return Ok(TreeNodeRecursion::Continue);
            };
            let scan = input.scan();
            let Some(source) = scan.source.downcast_ref::<IcebergTableSource>() else {
                return Ok(TreeNodeRecursion::Continue);
            };
            if scan.fetch.is_some() || !source.scan().metadata_aggregate_enabled() {
                return Ok(TreeNodeRecursion::Continue);
            }
            if !aggregate.aggr_expr.iter().any(supported_aggregate)
                && aggregate_filter(aggregate, &input).is_none()
            {
                return Ok(TreeNodeRecursion::Continue);
            }
            let filters = unnormalize_cols(scan.filters.clone());
            let summary_rows = (filters.is_empty() && aggregate.aggr_expr.iter().all(counts_rows))
                .then(|| source.scan().summary_row_count())
                .flatten();
            match requests.iter_mut().find(|request| {
                Arc::ptr_eq(&request.scan, source.scan()) && request.filters == filters
            }) {
                // Another aggregate over the same scan needs its files.
                Some(request) if summary_rows.is_none() => request.summary_rows = None,
                Some(_) => {}
                None => requests.push(AggregateRequest {
                    scan: Arc::clone(source.scan()),
                    filters,
                    planned: None,
                    summary_rows,
                }),
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        for request in requests
            .iter_mut()
            .filter(|request| request.summary_rows.is_none())
        {
            request.planned = Some(Arc::new(
                request
                    .scan
                    .plan_files(session, &request.filters, None)
                    .await?,
            ));
        }
        plan.transform_up_with_subqueries(|plan| {
            let LogicalPlan::Aggregate(mut aggregate) = plan else {
                return Ok(Transformed::no(plan));
            };
            let Some(input) = AggregateInput::try_new(aggregate.input.as_ref()) else {
                return Ok(Transformed::no(LogicalPlan::Aggregate(aggregate)));
            };
            let scan = input.scan();
            let Some(source) = scan.source.downcast_ref::<IcebergTableSource>() else {
                return Ok(Transformed::no(LogicalPlan::Aggregate(aggregate)));
            };
            let filters = unnormalize_cols(scan.filters.clone());
            let Some(request) = requests.iter().find(|request| {
                Arc::ptr_eq(&request.scan, source.scan())
                    && request.filters == filters
                    && scan.fetch.is_none()
            }) else {
                return Ok(Transformed::no(LogicalPlan::Aggregate(aggregate)));
            };
            if let Some(rows) = request.summary_rows {
                let statistics = SummaryRows {
                    schema: source.scan().schema(),
                    rows,
                };
                return Ok(match rewrite_aggregate(&aggregate, &statistics)? {
                    Some(rewritten) => Transformed::yes(rewritten),
                    None => Transformed::no(LogicalPlan::Aggregate(aggregate)),
                });
            }
            let Some(planned) = &request.planned else {
                return Ok(Transformed::no(LogicalPlan::Aggregate(aggregate)));
            };
            if let Some(filter) = aggregate_filter(&aggregate, &input)
                && let Some(pruned) = source.scan().prune_aggregate_files(planned, &filter)
            {
                let mut filters = scan.filters.clone();
                filters.push(filter);
                aggregate.input = Arc::new(
                    input.replace_scan(Arc::new(source.prepare(Arc::new(pruned))), filters)?,
                );
                return Ok(Transformed::yes(LogicalPlan::Aggregate(aggregate)));
            }
            let statistics =
                source
                    .scan()
                    .has_exact_statistics(planned)
                    .then(|| AggregateStatistics {
                        scan: Arc::clone(source.scan()),
                        planned: Arc::clone(planned),
                    });
            aggregate.input =
                Arc::new(input.replace_source(Arc::new(source.prepare(Arc::clone(planned))))?);
            if let Some(statistics) = statistics
                && let Some(rewritten) = rewrite_aggregate(&aggregate, &statistics)?
            {
                return Ok(Transformed::yes(rewritten));
            }
            // Even when metrics are incomplete, the residual scan reuses this request's file plan.
            Ok(Transformed::yes(LogicalPlan::Aggregate(aggregate)))
        })
    }
}

/// Rows outside the union of the filters cannot contribute to a global count.
fn aggregate_filter(aggregate: &Aggregate, input: &AggregateInput<'_>) -> Option<Expr> {
    use datafusion::functions_aggregate::count::Count;
    if !aggregate.group_expr.is_empty() || !input.scan().filters.is_empty() {
        return None;
    }
    let schema = input.scan().source.schema();
    let mut key = None;
    let mut values = Vec::new();
    for expr in &aggregate.aggr_expr {
        let Expr::AggregateFunction(call) = expr else {
            return None;
        };
        if !call.func.inner().is::<Count>() || !call.params.order_by.is_empty() {
            return None;
        }
        let Expr::BinaryExpr(eq) = call.params.filter.as_deref()? else {
            return None;
        };
        for arg in &call.params.args {
            match arg {
                Expr::Column(col) => {
                    input.source_column(col, &schema)?;
                }
                Expr::Literal(_, _) => (),
                _ => return None,
            }
        }
        if eq.op != Operator::Eq {
            return None;
        }
        let (col, value) = match (&*eq.left, &*eq.right) {
            (Expr::Column(col), Expr::Literal(value, _))
            | (Expr::Literal(value, _), Expr::Column(col)) => (col, value),
            _ => return None,
        };
        let name = input.source_column(col, &schema)?;
        if schema.field_with_name(&name).ok()?.data_type() != &value.data_type()
            || key.as_ref().is_some_and(|k| *k != name)
        {
            return None;
        }
        key = Some(name);
        values.push(Expr::Literal(value.clone(), None));
    }
    Some(Expr::Column(Column::new_unqualified(key?)).in_list(values, false))
}

/// Whether an aggregate counts rows, as `COUNT(*)` and `COUNT(1)` do.
fn counts_rows(expression: &Expr) -> bool {
    match expression {
        Expr::Alias(alias) => counts_rows(&alias.expr),
        Expr::AggregateFunction(function) => {
            use datafusion::functions_aggregate::count::Count;
            function.func.inner().is::<Count>()
                && function.params.filter.is_none()
                && !function.params.distinct
                && function
                    .params
                    .args
                    .iter()
                    .all(|arg| matches!(arg, Expr::Literal(value, _) if !value.is_null()))
        }
        _ => false,
    }
}

/// The row count of a snapshot from its summary, which knows no column statistics.
struct SummaryRows {
    schema: SchemaRef,
    rows: usize,
}

impl ExactAggregateStatistics for SummaryRows {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
    fn row_count(&self) -> Option<usize> {
        Some(self.rows)
    }
    fn column_statistics(&self, _logical_path: &[String]) -> Option<ColumnStatistics> {
        None
    }
}

fn supported_aggregate(expression: &Expr) -> bool {
    match expression {
        Expr::Alias(alias) => supported_aggregate(&alias.expr),
        Expr::AggregateFunction(function) => {
            use datafusion::functions_aggregate::count::Count;
            use datafusion::functions_aggregate::min_max::{Max, Min};
            if function.params.filter.is_some()
                || !function.params.order_by.is_empty()
                || function.params.null_treatment.is_some()
            {
                return false;
            }
            let function = function.func.inner();
            function.is::<Count>() || function.is::<Min>() || function.is::<Max>()
        }
        _ => false,
    }
}

/// The exact statistics of a scan's planned files, built for the columns the aggregate asks
/// about: a wide table's other columns would cost more than the rest of planning.
struct AggregateStatistics {
    scan: Arc<IcebergScan>,
    planned: Arc<IcebergScanPlan>,
}

impl ExactAggregateStatistics for AggregateStatistics {
    fn schema(&self) -> SchemaRef {
        self.scan.schema()
    }
    fn row_count(&self) -> Option<usize> {
        Some(
            self.planned
                .tasks
                .iter()
                .map(|task| task.data_file.record_count() as usize)
                .sum(),
        )
    }
    fn uniform_value(&self, column: &str) -> Option<datafusion::common::ScalarValue> {
        self.scan.uniform_value(&self.planned, column)
    }
    fn column_statistics(&self, logical_path: &[String]) -> Option<ColumnStatistics> {
        let [name] = logical_path else {
            return None;
        };
        let column = self.scan.schema().index_of(name).ok()?;
        self.scan.exact_column_statistics(&self.planned, column)
    }
}

#[cfg(test)]
mod tests {
    use datafusion::functions_aggregate::expr_fn::{count, count_distinct, max};
    use datafusion::logical_expr::{col, lit};

    use super::counts_rows;

    #[test]
    fn only_row_counts_are_answered_by_the_summary() {
        assert!(counts_rows(&count(lit(1))));
        assert!(counts_rows(&count(lit(1)).alias("n")));
        assert!(!counts_rows(&count(col("a"))));
        assert!(!counts_rows(&count(lit(
            datafusion::common::ScalarValue::Int64(None)
        ))));
        assert!(!counts_rows(&count_distinct(lit(1))));
        assert!(!counts_rows(&max(col("a"))));
    }
}
