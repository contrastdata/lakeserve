//! Estimates of the filters of small tables from the rows that planning ran them on (see
//! [`FilterSample`]).

use std::sync::Arc;

use datafusion::arrow::datatypes::Schema;
use datafusion::common::stats::Precision;
use datafusion::common::{ColumnStatistics, Result, Statistics};
use datafusion::datasource::physical_plan::FileScanConfig;
use datafusion::datasource::source::DataSourceExec;
use datafusion::physical_expr::{PhysicalExpr, split_conjunction};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::operator_statistics::{
    ExtendedStatistics, StatisticsProvider, StatisticsResult,
};
use lakeserve_common_datafusion::scan::{FilterSample, SampledColumn, scan_filter_sample};

use super::domain::source_column;
use super::expression::duj1;
use super::filter::{conjunction_of, is_static, with_selectivity};

/// Estimates a filter that planning ran on its table's rows, and a scan that applies such a
/// filter, from the rows it kept: their number, and the bounds, nulls and distinct values of
/// each column among them.
#[derive(Debug, Default)]
pub struct SampledFilterStatisticsProvider;

impl StatisticsProvider for SampledFilterStatisticsProvider {
    fn compute_statistics(
        &self,
        plan: &dyn ExecutionPlan,
        child_stats: &[ExtendedStatistics],
    ) -> Result<StatisticsResult> {
        if let (Some(filter), [input]) = (plan.downcast_ref::<FilterExec>(), child_stats) {
            let Some(sample) = filter_sample(filter.input(), filter.predicate())? else {
                return Ok(StatisticsResult::Delegate);
            };
            let statistics = sampled_statistics(sample, &filter.input().schema(), input.base())?
                .project(filter.projection().as_ref())
                .with_fetch(filter.fetch(), 0, 1)?;
            return Ok(StatisticsResult::Computed(ExtendedStatistics::new(
                statistics,
            )));
        }
        let Some((config, sample)) = applied_sample(plan)? else {
            return Ok(StatisticsResult::Delegate);
        };
        let source = &config.file_source;
        let statistics = sampled_statistics(
            sample,
            source.table_schema().table_schema(),
            &config.statistics(),
        )?;
        let statistics = match source.projection() {
            Some(projection) => {
                projection.project_statistics(statistics, config.projected_schema()?.as_ref())?
            }
            None => statistics,
        };
        Ok(StatisticsResult::Computed(ExtendedStatistics::new(
            statistics.with_fetch(config.limit, 0, 1)?,
        )))
    }
}

/// The sample of `predicate` that planning ran on the rows of `input`, a scan.
fn filter_sample<'a>(
    input: &'a Arc<dyn ExecutionPlan>,
    predicate: &Arc<dyn PhysicalExpr>,
) -> Result<Option<&'a FilterSample>> {
    let Some(sample) = input
        .downcast_ref::<DataSourceExec>()
        .and_then(|scan| scan.data_source().downcast_ref::<FileScanConfig>())
        .and_then(scan_filter_sample)
    else {
        return Ok(None);
    };
    Ok(sample.is_sample_of(predicate)?.then_some(sample))
}

/// The scan `plan` with the sample of the filter it applies, if planning ran that filter.
fn applied_sample(plan: &dyn ExecutionPlan) -> Result<Option<(&FileScanConfig, &FilterSample)>> {
    let Some(config) = plan
        .downcast_ref::<DataSourceExec>()
        .and_then(|scan| scan.data_source().downcast_ref::<FileScanConfig>())
    else {
        return Ok(None);
    };
    let source = &config.file_source;
    let (Some(filter), Some(sample)) = (
        source.filter().filter(|_| source.applies_filter()),
        scan_filter_sample(config),
    ) else {
        return Ok(None);
    };
    let conjuncts = split_conjunction(&filter)
        .into_iter()
        .filter(|conjunct| is_static(conjunct))
        .cloned()
        .collect();
    let Some(predicate) = conjunction_of(conjuncts) else {
        return Ok(None);
    };
    Ok(sample.is_sample_of(&predicate)?.then_some((config, sample)))
}

/// The sampled values of output column `index` of `plan`: those of a filter that planning ran,
/// if the column passes through no other filter, join or aggregation above it.
pub(super) fn sampled_values(
    plan: &Arc<dyn ExecutionPlan>,
    index: usize,
) -> Result<Option<&SampledColumn>> {
    let schema = plan.schema();
    let name = |schema: &Schema, index: usize| schema.fields().get(index).map(|f| f.name().clone());
    if let Some(filter) = plan.downcast_ref::<FilterExec>() {
        let Some(sample) = filter_sample(filter.input(), filter.predicate())? else {
            return Ok(None);
        };
        let index = match filter.projection() {
            Some(projection) => projection.get(index).copied(),
            None => Some(index),
        };
        let column = index.and_then(|index| name(&filter.input().schema(), index));
        return Ok(column.and_then(|column| sample.column(&column)));
    }
    if let Some((_, sample)) = applied_sample(plan.as_ref())? {
        return Ok(name(&schema, index).and_then(|column| sample.column(&column)));
    }
    if plan.children().len() != 1 || plan.downcast_ref::<AggregateExec>().is_some() {
        return Ok(None);
    }
    match source_column(plan.as_ref(), index) {
        Some((input, index)) => sampled_values(input, index),
        None => Ok(None),
    }
}

/// The statistics of the rows of a scan of `schema`, whose unfiltered statistics are `input`,
/// that the filter of `sample` keeps: those of its columns from the sample, and of the others
/// thinned to the rows kept.
fn sampled_statistics(
    sample: &FilterSample,
    schema: &Schema,
    input: &Statistics,
) -> Result<Statistics> {
    let selectivity = sample.rows as f64 / sample.table_rows.max(1) as f64;
    let mut statistics = with_selectivity(input.clone(), selectivity);
    statistics.num_rows = Precision::Inexact(sample.rows);
    for (field, column) in schema
        .fields()
        .iter()
        .zip(&mut statistics.column_statistics)
    {
        if let Some(sampled) = sample.column(field.name()) {
            *column = sampled_column(sampled, sample, column.byte_size);
        }
    }
    Ok(statistics)
}

/// The statistics of a column of the rows a filter keeps, from what its `sample` holds of it.
fn sampled_column(
    column: &SampledColumn,
    sample: &FilterSample,
    byte_size: Precision<usize>,
) -> ColumnStatistics {
    let scale = |count: usize| {
        ((count as f64) * sample.rows as f64 / sample.sampled.max(1) as f64).round() as usize
    };
    let (min_value, max_value) = match &column.bounds {
        Some((min, max)) => (
            Precision::Inexact(min.clone()),
            Precision::Inexact(max.clone()),
        ),
        None => (Precision::Absent, Precision::Absent),
    };
    ColumnStatistics {
        null_count: Precision::Inexact(scale(column.nulls)),
        max_value,
        min_value,
        sum_value: Precision::Absent,
        distinct_count: Precision::Inexact(distinct_count(column, sample, scale(column.nulls))),
        byte_size,
    }
}

/// The distinct values of a column among the rows a filter keeps, of which `nulls` are null:
/// those of the sample if it holds every kept row, and else Haas and Stokes' estimate from it.
fn distinct_count(column: &SampledColumn, sample: &FilterSample, nulls: usize) -> usize {
    let sampled = sample.sampled - column.nulls;
    if sample.is_complete() || sampled == 0 {
        return column.distinct;
    }
    let non_null = sample.rows.saturating_sub(nulls).max(sampled);
    let distinct = duj1(sampled, column.distinct, column.once, non_null);
    (distinct.round() as usize).clamp(column.distinct, non_null)
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{Int64Array, RecordBatch};
    use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use datafusion::common::stats::Precision;
    use datafusion::common::{
        ColumnStatistics, JoinType, NullEquality, Result, ScalarValue, Statistics,
    };
    use datafusion::datasource::listing::PartitionedFile;
    use datafusion::datasource::physical_plan::{FileScanConfigBuilder, ParquetSource};
    use datafusion::datasource::source::DataSourceExec;
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::PhysicalExpr;
    use datafusion::physical_expr::expressions::{BinaryExpr, Column, lit};
    use datafusion::physical_plan::ExecutionPlan;
    use datafusion::physical_plan::filter::FilterExec;
    use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
    use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};
    use datafusion::physical_plan::test::exec::StatisticsExec;
    use lakeserve_common_datafusion::scan::FilterSampler;

    use crate::statistics::statistics_registry;

    /// Days of 365 a year, keyed from 0, over two hundred years.
    const DAYS: i64 = 73_000;

    fn bounded(min: i64, max: i64, distinct: usize) -> ColumnStatistics {
        ColumnStatistics {
            min_value: Precision::Exact(ScalarValue::Int64(Some(min))),
            max_value: Precision::Exact(ScalarValue::Int64(Some(max))),
            distinct_count: Precision::Inexact(distinct),
            null_count: Precision::Exact(0),
            ..ColumnStatistics::new_unknown()
        }
    }

    fn day_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("day", DataType::Int64, false),
            Field::new("year", DataType::Int64, false),
        ]))
    }

    /// A filter by `predicate` of a scan of the days, whose rows planning ran it on: those
    /// `keeps`.
    fn sampled_days(
        predicate: Arc<dyn PhysicalExpr>,
        keeps: impl Fn(i64) -> bool,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let schema = day_schema();
        let days = (0..DAYS).filter(|&day| keeps(day)).collect::<Vec<_>>();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(days.iter().copied().collect::<Int64Array>()),
                Arc::new(days.iter().map(|day| day / 365).collect::<Int64Array>()),
            ],
        )?;
        let mut sampler = FilterSampler::new(Arc::clone(&schema));
        sampler.push(&batch)?;
        let sample = sampler.finish(&predicate, DAYS as usize)?;
        let mut file = PartitionedFile::new("days", 100);
        file.extensions.insert_arc(Arc::new(sample));
        let config = FileScanConfigBuilder::new(
            ObjectStoreUrl::local_filesystem(),
            Arc::new(ParquetSource::new(schema)),
        )
        .with_file(file)
        .with_statistics(Statistics {
            num_rows: Precision::Exact(DAYS as usize),
            total_byte_size: Precision::Absent,
            column_statistics: vec![bounded(0, DAYS - 1, DAYS as usize), bounded(0, 199, 200)],
        })
        .build();
        Ok(Arc::new(FilterExec::try_new(
            predicate,
            DataSourceExec::from_data_source(config),
        )?))
    }

    /// A million sales over the days of five years, from day 36,000.
    fn sales() -> Arc<dyn ExecutionPlan> {
        let schema = Schema::new(vec![Field::new("sold", DataType::Int64, false)]);
        Arc::new(StatisticsExec::new(
            Statistics {
                num_rows: Precision::Exact(1_000_000),
                total_byte_size: Precision::Absent,
                column_statistics: vec![bounded(36_000, 37_824, 1825)],
            },
            schema,
        ))
    }

    fn year_is(year: i64) -> Arc<dyn PhysicalExpr> {
        Arc::new(BinaryExpr::new(
            Arc::new(Column::new("year", 1)),
            Operator::Eq,
            lit(year),
        ))
    }

    fn rows(plan: &Arc<dyn ExecutionPlan>) -> Result<usize> {
        let statistics = StatisticsContext::new_with_registry(statistics_registry())
            .compute(plan.as_ref(), &StatisticsArgs::new())?;
        Ok(*statistics.num_rows.get_value().unwrap())
    }

    fn sales_of(days: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(HashJoinExec::try_new(
            sales(),
            days,
            vec![(
                Arc::new(Column::new("sold", 0)),
                Arc::new(Column::new("day", 0)),
            )],
            None,
            &JoinType::Inner,
            None,
            PartitionMode::Partitioned,
            NullEquality::NullEqualsNothing,
            false,
        )?))
    }

    #[test]
    fn sampled_filters_keep_the_rows_and_bounds_of_their_sample() -> Result<()> {
        let days = sampled_days(year_is(99), |day| day / 365 == 99)?;
        let statistics = StatisticsContext::new_with_registry(statistics_registry())
            .compute(days.as_ref(), &StatisticsArgs::new())?;
        assert_eq!(statistics.num_rows, Precision::Inexact(365));
        let day = &statistics.column_statistics[0];
        assert_eq!(
            day.min_value,
            Precision::Inexact(ScalarValue::Int64(Some(36_135)))
        );
        assert_eq!(
            day.max_value,
            Precision::Inexact(ScalarValue::Int64(Some(36_499)))
        );
        assert_eq!(day.distinct_count, Precision::Inexact(365));
        // A filter other than the one planning ran is estimated as before.
        let other = Arc::new(FilterExec::try_new(
            year_is(98),
            Arc::clone(days.children()[0]),
        )?) as Arc<dyn ExecutionPlan>;
        assert!(matches!(sampled(&other)?, StatisticsResultIs::Delegated));
        Ok(())
    }

    enum StatisticsResultIs {
        Computed,
        Delegated,
    }

    fn sampled(plan: &Arc<dyn ExecutionPlan>) -> Result<StatisticsResultIs> {
        use datafusion::physical_plan::operator_statistics::{
            ExtendedStatistics, StatisticsProvider, StatisticsResult,
        };
        let input = ExtendedStatistics::new(Statistics::new_unknown(&day_schema()));
        Ok(
            match super::SampledFilterStatisticsProvider
                .compute_statistics(plan.as_ref(), &[input])?
            {
                StatisticsResult::Computed(_) => StatisticsResultIs::Computed,
                StatisticsResult::Delegate => StatisticsResultIs::Delegated,
            },
        )
    }

    #[test]
    fn joins_of_sampled_keys_count_the_rows_where_the_keys_lie() -> Result<()> {
        // A year within the sales' five: a fifth of them.
        let year = sampled_days(year_is(99), |day| day / 365 == 99)?;
        assert!(matches!(sampled(&year)?, StatisticsResultIs::Computed));
        assert_eq!(rows(&sales_of(Arc::clone(&year))?)?, 200_000);
        // Every seventh day of the table: a seventh of the sales.
        let weekday = Arc::new(BinaryExpr::new(
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("day", 0)),
                Operator::Modulo,
                lit(7i64),
            )),
            Operator::Eq,
            lit(0i64),
        ));
        let weekdays = sampled_days(weekday, |day| day % 7 == 0)?;
        let joined = rows(&sales_of(weekdays)?)? as f64;
        assert!((joined - 1_000_000.0 / 7.0).abs() < 2_000.0, "{joined}");
        // A year before any sale: none.
        let early = sampled_days(year_is(10), |day| day / 365 == 10)?;
        assert_eq!(rows(&sales_of(early)?)?, 0);
        Ok(())
    }

    /// A million snapshots of stock taken weekly over the days of five years from day 36,000:
    /// 261 distinct days, as TPC-DS's `inv_date_sk` holds them.
    fn weekly_stock() -> Arc<dyn ExecutionPlan> {
        let schema = Schema::new(vec![Field::new("taken", DataType::Int64, false)]);
        Arc::new(StatisticsExec::new(
            Statistics {
                num_rows: Precision::Exact(1_000_000),
                total_byte_size: Precision::Absent,
                column_statistics: vec![bounded(36_000, 37_824, 261)],
            },
            schema,
        ))
    }

    #[test]
    fn a_sampled_slice_of_days_joins_a_weekly_key_as_the_weeks_in_it() -> Result<()> {
        // 28 days of one month: 4 of the 261 weeks, so about 4/261 of the stock (DSB query039,
        // whose observed 28 days were once estimated to keep every snapshot, or a fiftieth of
        // the right count with the dates' table domain).
        let month = sampled_days(year_is(99), |day| (36_135..36_163).contains(&day))?;
        let join: Arc<dyn ExecutionPlan> = Arc::new(HashJoinExec::try_new(
            weekly_stock(),
            month,
            vec![(
                Arc::new(Column::new("taken", 0)),
                Arc::new(Column::new("day", 0)),
            )],
            None,
            &JoinType::Inner,
            None,
            PartitionMode::Partitioned,
            NullEquality::NullEqualsNothing,
            false,
        )?);
        let joined = rows(&join)? as f64;
        let truth = 1_000_000.0 * 4.0 / 261.0;
        eprintln!("weekly stock joined with a sampled month: {joined} (truth about {truth:.0})");
        assert!(joined > truth / 2.0 && joined < truth * 2.0, "{joined}");
        Ok(())
    }
}
