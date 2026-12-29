//! Distinct counts of expressions of one column, as `substring(c, 1, 2)` or
//! `date_trunc('month', d)`, which DataFusion leaves unknown: of the columns that projections
//! compute, and of the groups of aggregations grouped by them, which DataFusion estimates only for
//! keys that are columns. The expression is evaluated on values of its column, and its distinct
//! results estimate its distinct values as PostgreSQL's `ANALYZE` estimates a column's from a
//! sample, with Haas and Stokes' Duj1 estimator. The values are the column's samples if planning
//! sampled it, and otherwise evenly spaced values of its range, as range estimates take a column's
//! values as spread evenly over its range.

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, Date32Array, Decimal128Array, Float64Array, Int64Array, RecordBatch,
    UInt64Array, new_null_array,
};
use datafusion::arrow::compute::{CastOptions, cast, cast_with_options};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::stats::Precision;
use datafusion::common::tree_node::TreeNode;
use datafusion::common::{ColumnStatistics, Result, ScalarValue, Statistics};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::operator_statistics::{
    ExtendedStatistics, StatisticsProvider, StatisticsResult,
};
use datafusion::physical_plan::projection::ProjectionExec;

use super::InputStatisticsProvider;
use super::column_groups::grouped_columns_estimate;
use super::comparison::to_f64;
use super::pattern::lineage_samples;

/// How many evenly spaced values of a column's range an expression is evaluated on.
const RANGE_VALUES: usize = 1024;

/// Estimates the distinct values of the expressions of one column that projections compute, and
/// the rest of a projection's statistics as its own estimate does.
#[derive(Debug, Default)]
pub struct ExpressionStatisticsProvider;

impl StatisticsProvider for ExpressionStatisticsProvider {
    fn compute_statistics(
        &self,
        plan: &dyn ExecutionPlan,
        child_stats: &[ExtendedStatistics],
    ) -> Result<StatisticsResult> {
        let (Some(projection), [input]) = (plan.downcast_ref::<ProjectionExec>(), child_stats)
        else {
            return Ok(StatisticsResult::Delegate);
        };
        let StatisticsResult::Computed(statistics) =
            InputStatisticsProvider.compute_statistics(plan, child_stats)?
        else {
            return Ok(StatisticsResult::Delegate);
        };
        let mut statistics = Statistics::from(statistics);
        for (index, expr) in projection.expr().iter().enumerate() {
            let Some(column) = statistics.column_statistics.get(index) else {
                continue;
            };
            if expr.expr.is::<Column>() || column.distinct_count.get_value().is_some() {
                continue;
            }
            if let Some(distinct) =
                expression_distinct(&expr.expr, projection.input(), input.base())?
            {
                statistics.column_statistics[index].distinct_count = Precision::Inexact(distinct);
            }
        }
        Ok(StatisticsResult::Computed(ExtendedStatistics::new(
            statistics,
        )))
    }
}

/// Estimates the groups of aggregations grouped by expressions, which DataFusion leaves at the
/// input's rows: at most the product of the keys' distinct values, as DataFusion takes it for keys
/// that are columns, and the rest of the statistics as the aggregation's own estimate does. Keys
/// that are columns of one table whose statistics count groups of its columns take the estimate of
/// their combinations instead of the product of their distinct values
/// ([`grouped_columns_estimate`]), in the aggregations that group their input's rows.
#[derive(Debug, Default)]
pub struct GroupStatisticsProvider;

/// Lowers the rows of `statistics` to `groups`, its bytes in proportion, if fewer.
fn with_groups(statistics: &mut Statistics, groups: usize) {
    if let Some(&rows) = statistics.num_rows.get_value()
        && groups < rows
    {
        statistics.num_rows = Precision::Inexact(groups);
        statistics.total_byte_size = statistics
            .total_byte_size
            .get_value()
            .map_or(Precision::Absent, |&bytes| {
                Precision::Inexact((bytes as f64 * groups as f64 / rows as f64) as usize)
            });
    }
}

impl StatisticsProvider for GroupStatisticsProvider {
    fn compute_statistics(
        &self,
        plan: &dyn ExecutionPlan,
        child_stats: &[ExtendedStatistics],
    ) -> Result<StatisticsResult> {
        let (Some(aggregate), [input]) = (plan.downcast_ref::<AggregateExec>(), child_stats) else {
            return Ok(StatisticsResult::Delegate);
        };
        let groups = aggregate.group_expr();
        if !groups.is_single() {
            return Ok(StatisticsResult::Delegate);
        }
        // A final aggregation's input is the partial one's groups, estimated already.
        let groups_rows = matches!(
            aggregate.mode(),
            AggregateMode::Partial | AggregateMode::Single | AggregateMode::SinglePartitioned
        );
        let columns = groups
            .expr()
            .iter()
            .filter_map(|(expr, _)| expr.downcast_ref::<Column>().map(Column::index))
            .collect::<Vec<_>>();
        if columns.len() == groups.expr().len() {
            let estimate = if groups_rows && columns.len() > 1 {
                grouped_columns_estimate(aggregate.input(), input.base(), &columns, true)?
            } else {
                None
            };
            let Some(estimate) = estimate else {
                return Ok(StatisticsResult::Delegate);
            };
            let StatisticsResult::Computed(statistics) =
                InputStatisticsProvider.compute_statistics(plan, child_stats)?
            else {
                return Ok(StatisticsResult::Delegate);
            };
            let mut statistics = Statistics::from(statistics);
            with_groups(&mut statistics, estimate);
            return Ok(StatisticsResult::Computed(ExtendedStatistics::new(
                statistics,
            )));
        }
        let StatisticsResult::Computed(statistics) =
            InputStatisticsProvider.compute_statistics(plan, child_stats)?
        else {
            return Ok(StatisticsResult::Delegate);
        };
        let mut statistics = Statistics::from(statistics);
        let mut product = 1usize;
        // The product of the distinct values of the keys that are not columns.
        let mut expressions = 1usize;
        for (index, (expr, _)) in groups.expr().iter().enumerate() {
            let distinct = match expr.downcast_ref::<Column>() {
                Some(column) => input
                    .base()
                    .column_statistics
                    .get(column.index())
                    .and_then(|column| column.distinct_count.get_value().copied()),
                None => expression_distinct(expr, aggregate.input(), input.base())?,
            };
            let Some(distinct) = distinct else {
                return Ok(StatisticsResult::Computed(ExtendedStatistics::new(
                    statistics,
                )));
            };
            if let Some(column) = statistics.column_statistics.get_mut(index) {
                column.distinct_count = Precision::Inexact(distinct);
            }
            product = product.saturating_mul(distinct.max(1));
            if !expr.is::<Column>() {
                expressions = expressions.saturating_mul(distinct.max(1));
            }
        }
        if groups_rows
            && columns.len() > 1
            && let Some(estimate) =
                grouped_columns_estimate(aggregate.input(), input.base(), &columns, false)?
        {
            product = product.min(expressions.saturating_mul(estimate));
        }
        with_groups(&mut statistics, product);
        Ok(StatisticsResult::Computed(ExtendedStatistics::new(
            statistics,
        )))
    }
}

/// The distinct values of `expr`, if it reads one column of `input`, whose rows have `statistics`:
/// from its results on the column's samples or evenly spaced values of its range, at most the
/// column's own distinct values and the rows.
pub(super) fn expression_distinct(
    expr: &Arc<dyn PhysicalExpr>,
    input: &Arc<dyn ExecutionPlan>,
    statistics: &Statistics,
) -> Result<Option<usize>> {
    let columns = collect_columns(expr);
    let [column] = columns.iter().collect::<Vec<_>>()[..] else {
        return Ok(None);
    };
    let Some(&rows) = statistics.num_rows.get_value() else {
        return Ok(None);
    };
    let schema = input.schema();
    let data_type = schema.field(column.index()).data_type();
    let values = match lineage_samples(input, column.index())? {
        Some(samples) => cast(&samples, data_type).ok(),
        None => statistics
            .column_statistics
            .get(column.index())
            .and_then(|column| {
                range_values(
                    column.min_value.get_value()?,
                    column.max_value.get_value()?,
                    data_type,
                )
            }),
    };
    let Some(values) = values.filter(|values| !values.is_empty()) else {
        return Ok(None);
    };
    let Some(results) = evaluate(expr, column, values, &schema) else {
        return Ok(None);
    };
    let mut counts: HashMap<ScalarValue, usize> = HashMap::new();
    for row in 0..results.len() {
        if results.is_null(row) {
            continue;
        }
        let Ok(value) = ScalarValue::try_from_array(&results, row) else {
            return Ok(None);
        };
        *counts.entry(value).or_default() += 1;
    }
    let sampled = counts.values().sum::<usize>();
    if sampled == 0 {
        return Ok(None);
    }
    let once = counts.values().filter(|&&count| count == 1).count();
    let distinct = duj1(sampled, counts.len(), once, rows);
    let column = statistics.column_statistics.get(column.index());
    let volatile = expr.exists(|expr| Ok(expr.is_volatile_node()))?;
    let column_distinct = column
        .and_then(|column| {
            let distinct = column.distinct_count.get_value().copied();
            distinct.or_else(|| whole_values(column, data_type).filter(|_| !volatile))
        })
        .unwrap_or(rows);
    Ok(Some(
        (distinct.round() as usize).clamp(1, column_distinct.min(rows).max(1)),
    ))
}

/// The values from the least to the greatest of a column of whole numbers or days, which its
/// distinct values cannot outnumber. Evenly spaced values of a longer range all differ, and so
/// would tell a column of a year's days and a row of each in millions from none that repeat.
fn whole_values(column: &ColumnStatistics, data_type: &DataType) -> Option<usize> {
    if !data_type.is_integer() && *data_type != DataType::Date32 {
        return None;
    }
    let low = to_f64(column.min_value.get_value()?)?;
    let high = to_f64(column.max_value.get_value()?)?;
    (low <= high).then_some((high - low + 1.0) as usize)
}

/// The results of `expr` on `values` of `column`: a batch of the values, with nulls for the other
/// columns of `schema`, which the expression does not read.
fn evaluate(
    expr: &Arc<dyn PhysicalExpr>,
    column: &Column,
    values: ArrayRef,
    schema: &Schema,
) -> Option<ArrayRef> {
    let length = values.len();
    let nullable = Schema::new(
        schema
            .fields()
            .iter()
            .map(|field| Field::clone(field).with_nullable(true))
            .collect::<Vec<_>>(),
    );
    let columns = schema
        .fields()
        .iter()
        .enumerate()
        .map(|(index, field)| {
            if index == column.index() {
                Arc::clone(&values)
            } else {
                new_null_array(field.data_type(), length)
            }
        })
        .collect();
    let batch = RecordBatch::try_new(Arc::new(nullable), columns).ok()?;
    expr.evaluate(&batch).ok()?.into_array(length).ok()
}

/// [`RANGE_VALUES`] values spread evenly from `min` to `max`, of `data_type`: the types whose
/// order a number keeps.
fn range_values(min: &ScalarValue, max: &ScalarValue, data_type: &DataType) -> Option<ArrayRef> {
    let (low, high) = (to_f64(min)?, to_f64(max)?);
    if low > high {
        return None;
    }
    let step = (high - low) / (RANGE_VALUES - 1) as f64;
    let values = (0..RANGE_VALUES).map(|i| low + step * i as f64);
    let whole = values.clone().map(|value| value.round() as i64);
    let numbers: ArrayRef = match data_type {
        DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64 => Arc::new(
            whole
                .map(|value| u64::try_from(value).ok())
                .collect::<UInt64Array>(),
        ),
        DataType::Float32 | DataType::Float64 => Arc::new(Float64Array::from_iter_values(values)),
        DataType::Date32 => {
            return Some(Arc::new(
                whole
                    .map(|value| i32::try_from(value).ok())
                    .collect::<Date32Array>(),
            ));
        }
        DataType::Decimal128(precision, scale) => {
            let unit = 10f64.powi(i32::from(*scale));
            let unscaled = values.map(|value| (value * unit).round() as i128);
            return Decimal128Array::from_iter_values(unscaled)
                .with_precision_and_scale(*precision, *scale)
                .ok()
                .map(|array| Arc::new(array) as ArrayRef);
        }
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::Date64
        | DataType::Timestamp(_, _) => Arc::new(Int64Array::from_iter_values(whole)),
        _ => return None,
    };
    // A value that the type cannot hold leaves the range unknown.
    let options = CastOptions {
        safe: false,
        ..CastOptions::default()
    };
    cast_with_options(&numbers, data_type, &options).ok()
}

/// The distinct values of `rows` rows of which a sample of `sampled` values holds `distinct`, of
/// which `once` only once: Haas and Stokes' Duj1 estimator, `n d / (n - f1 + f1 n / N)`, as
/// PostgreSQL's `ANALYZE` estimates a column's distinct values.
pub(super) fn duj1(sampled: usize, distinct: usize, once: usize, rows: usize) -> f64 {
    let (n, d, f1, total) = (
        sampled as f64,
        distinct as f64,
        once as f64,
        rows.max(sampled) as f64,
    );
    n * d / (n - f1 + f1 * n / total)
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::StringArray;
    use datafusion::arrow::datatypes::{DataType, TimeUnit};
    use datafusion::common::internal_datafusion_err;
    use datafusion::datasource::listing::PartitionedFile;
    use datafusion::datasource::physical_plan::{
        FileGroup, FileScanConfigBuilder, FileSource, ParquetSource,
    };
    use datafusion::datasource::source::DataSourceExec;
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion::functions::unicode::expr_fn::substring;
    use datafusion::logical_expr::lit;
    use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
    use datafusion::physical_expr::create_physical_expr;
    use datafusion::physical_expr::execution_props::ExecutionProps;
    use datafusion::physical_expr::expressions::CastExpr;
    use datafusion::physical_expr::projection::ProjectionExprs;
    use datafusion::physical_plan::projection::ProjectionExpr;
    use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};
    use datafusion::physical_plan::test::exec::StatisticsExec;
    use datafusion::prelude::col;
    use lakeserve_common_datafusion::scan::ColumnSamples;

    use super::*;
    use crate::statistics::statistics_registry;

    #[test]
    fn range_values_run_from_the_least_to_the_greatest() -> Result<()> {
        let zone: Option<Arc<str>> = Some("UTC".into());
        let whole = [
            (DataType::Int16, -3, 5000),
            (DataType::Int32, 7, 7),
            (DataType::Int64, -1_000_000_000_000, 1_000_000_000_000),
            (DataType::UInt32, 0, 9),
            (DataType::UInt64, 5, 1_000_000_000_000),
            (DataType::Date32, 15_887, 15_917),
            (DataType::Date64, 0, 86_400_000),
            (
                DataType::Timestamp(TimeUnit::Second, None),
                0,
                1_000_000_000,
            ),
            (
                DataType::Timestamp(TimeUnit::Microsecond, zone),
                0,
                1_000_000_000_000,
            ),
        ]
        .map(|(data_type, low, high)| -> Result<_> {
            let value = |value| ScalarValue::Int64(Some(value)).cast_to(&data_type);
            Ok((value(low)?, value(high)?))
        });
        let fractions = [
            (
                ScalarValue::Float32(Some(-0.5)),
                ScalarValue::Float32(Some(0.5)),
            ),
            (
                ScalarValue::Float64(Some(0.0)),
                ScalarValue::Float64(Some(1023.0)),
            ),
            (
                ScalarValue::Decimal128(Some(-150), 10, 2),
                ScalarValue::Decimal128(Some(9999), 10, 2),
            ),
        ];
        for range in whole.into_iter().chain(fractions.map(Ok)) {
            let (min, max) = range?;
            let data_type = min.data_type();
            let values = range_values(&min, &max, &data_type)
                .ok_or_else(|| internal_datafusion_err!("no values of {data_type}"))?;
            assert_eq!(values.data_type(), &data_type);
            assert_eq!((values.len(), values.null_count()), (RANGE_VALUES, 0));
            assert_eq!(ScalarValue::try_from_array(&values, 0)?, min);
            let last = ScalarValue::try_from_array(&values, RANGE_VALUES - 1)?;
            assert_eq!(last, max);
        }
        // A string has no place between two others, and nothing lies in an empty range.
        let text = ScalarValue::from("a");
        assert!(range_values(&text, &text, &DataType::Utf8).is_none());
        let (one, two) = (ScalarValue::Int32(Some(1)), ScalarValue::Int32(Some(2)));
        assert!(range_values(&two, &one, &DataType::Int32).is_none());
        Ok(())
    }

    #[test]
    fn projected_expressions_take_the_distinct_values_of_their_sampled_results() -> Result<()> {
        // 1000 phone numbers with one of 25 country codes, of which 200 are sampled.
        let schema = Arc::new(Schema::new(vec![Field::new(
            "phone",
            DataType::Utf8,
            false,
        )]));
        let phones = (0..200)
            .map(|i| format!("{}-{i:03}", 10 + i % 25))
            .collect::<Vec<_>>();
        let sampled = ColumnSamples(vec![(
            "phone".to_string(),
            Arc::new(StringArray::from(phones)) as ArrayRef,
        )]);
        let mut column = ColumnStatistics::new_unknown();
        column.distinct_count = Precision::Inexact(1000);
        // The scan names its column as Spark's plans do.
        let source = ParquetSource::new(Arc::clone(&schema))
            .try_pushdown_projection(&ProjectionExprs::new([ProjectionExpr::new(
                Arc::new(Column::new("phone", 0)),
                "#4",
            )]))?
            .ok_or_else(|| internal_datafusion_err!("Parquet scans project columns"))?;
        let config = FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), source)
            .with_file_groups(vec![FileGroup::new(vec![
                PartitionedFile::new("a.parquet", 100).with_extension(sampled),
            ])])
            .with_statistics(Statistics {
                num_rows: Precision::Exact(1000),
                total_byte_size: Precision::Absent,
                column_statistics: vec![column],
            })
            .build();
        let scanned = Schema::new(vec![Field::new("#4", DataType::Utf8, false)]);
        let df_schema = datafusion::common::DFSchema::try_from(scanned)?;
        let code = create_physical_expr(
            &substring(col("#4"), lit(1i64), lit(2i64)),
            &df_schema,
            &ExecutionProps::new(),
            &PhysicalPlanningContext::default(),
        )?;
        let plan: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(
            vec![ProjectionExpr::new(code, "code")],
            DataSourceExec::from_data_source(config),
        )?);
        let statistics = StatisticsContext::new_with_registry(statistics_registry())
            .compute(plan.as_ref(), &StatisticsArgs::new())?;
        assert_eq!(
            statistics.column_statistics[0].distinct_count,
            Precision::Inexact(25)
        );
        Ok(())
    }

    #[test]
    fn groups_of_expressions_of_unsampled_columns_spread_the_column_over_its_range() -> Result<()> {
        use datafusion::logical_expr::Operator;
        use datafusion::physical_expr::expressions::{BinaryExpr, lit};
        use datafusion::physical_plan::aggregates::{AggregateMode, PhysicalGroupBy};

        // t0 holds 1 to 1000 in 100,000 rows; its values modulo 10 are 10 groups.
        let input = crate::statistics::tests::table("t", 100_000, &[1000]);
        let key: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("t0", 0)),
            Operator::Modulo,
            lit(10i64),
        ));
        let schema = input.schema();
        let plan: Arc<dyn ExecutionPlan> = Arc::new(AggregateExec::try_new(
            AggregateMode::Single,
            PhysicalGroupBy::new_single(vec![(key, "key".to_string())]),
            vec![],
            vec![],
            input,
            schema,
        )?);
        let statistics = StatisticsContext::new_with_registry(statistics_registry())
            .compute(plan.as_ref(), &StatisticsArgs::new())?;
        assert_eq!(statistics.num_rows, Precision::Inexact(10));
        Ok(())
    }

    #[test]
    fn values_seen_more_than_once_are_all_the_values() {
        // 25 country codes in 2000 sampled phone numbers.
        assert_eq!(duj1(2000, 25, 0, 1_000_000), 25.0);
        // Values each seen once in the sample are as many as the rows.
        assert_eq!(duj1(2000, 2000, 2000, 1_000_000), 1_000_000.0);
    }

    /// The dates of a year's sales, cast to join them with wider ones, repeat many times: no more
    /// than the days of the year are distinct.
    #[test]
    fn expressions_of_whole_numbers_have_no_more_values_than_the_numbers_range() -> Result<()> {
        let schema = Schema::new(vec![Field::new("d", DataType::Int32, true)]);
        let mut statistics = Statistics::new_unknown(&schema);
        statistics.num_rows = Precision::Exact(14_000_000);
        let column = &mut statistics.column_statistics[0];
        column.min_value = Precision::Exact(ScalarValue::Int32(Some(2_450_815)));
        column.max_value = Precision::Exact(ScalarValue::Int32(Some(2_452_653)));
        let input: Arc<dyn ExecutionPlan> =
            Arc::new(StatisticsExec::new(statistics.clone(), schema));
        let cast = CastExpr::new(Arc::new(Column::new("d", 0)), DataType::Int64, None);
        let expr: Arc<dyn PhysicalExpr> = Arc::new(cast);
        assert_eq!(expression_distinct(&expr, &input, &statistics)?, Some(1839));
        Ok(())
    }
}
