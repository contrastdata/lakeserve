use datafusion::arrow::datatypes::{DataType, Schema};
use datafusion::physical_optimizer::PhysicalOptimizerContext;
use datafusion::physical_plan::operator_statistics::StatisticsRegistry;
use datafusion_common::ScalarValue;
use datafusion_common::stats::{ColumnStatistics, Precision, Statistics};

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
