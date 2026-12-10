//! [`crate::join_shape`] restates when DataFusion's join selection collects a build, so that the
//! rules which run before or instead of it decide alike. These tests run join selection itself on
//! joins of known sizes and check each of its decisions against the restatement: a DataFusion
//! upgrade that changes join selection fails here rather than leaving the two to disagree.

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::stats::Precision;
use datafusion::common::{ColumnStatistics, JoinType, NullEquality, ScalarValue, Statistics};
use datafusion::config::ConfigOptions;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_optimizer::join_selection::JoinSelection;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::test::exec::StatisticsExec;

use super::{CollectThresholds, InputSize, parallel_probe_is_cheaper};

/// The rows of every probe side: more than any build here, so that join selection never swaps.
const PROBE_ROWS: usize = 1 << 30;

/// A build side of `rows` rows of `bytes`, with `keys` distinct values of its key in a range of
/// `range` values, whose second column is `text` or an integer.
#[derive(Debug, Clone, Copy)]
struct Build {
    rows: usize,
    bytes: Option<usize>,
    keys: Option<usize>,
    range: usize,
    text: bool,
}

impl Build {
    fn schema(&self) -> Schema {
        let value = if self.text {
            DataType::Utf8
        } else {
            DataType::Int64
        };
        Schema::new(vec![
            Field::new("key", DataType::Int64, false),
            Field::new("value", value, true),
        ])
    }

    fn statistics(&self) -> Statistics {
        Statistics {
            num_rows: Precision::Inexact(self.rows),
            total_byte_size: self.bytes.map_or(Precision::Absent, Precision::Inexact),
            column_statistics: vec![
                ColumnStatistics {
                    distinct_count: self.keys.map_or(Precision::Absent, Precision::Inexact),
                    min_value: Precision::Inexact(ScalarValue::Int64(Some(1))),
                    max_value: Precision::Inexact(ScalarValue::Int64(Some(self.range as i64))),
                    ..ColumnStatistics::new_unknown()
                },
                ColumnStatistics::new_unknown(),
            ],
        }
    }

    fn plan(&self) -> Arc<dyn ExecutionPlan> {
        Arc::new(StatisticsExec::new(self.statistics(), self.schema()))
    }

    /// The distinct keys that join selection's exception for a parallel probe counts: the fewer
    /// of the distinct count and the integers in the key's range.
    fn counted_keys(&self) -> usize {
        self.keys.map_or(self.range, |keys| keys.min(self.range))
    }
}

/// A probe side of [`PROBE_ROWS`] rows in `streams` partitions, not partitioned by a hash.
fn probe(streams: usize) -> Arc<dyn ExecutionPlan> {
    let schema = Schema::new(vec![Field::new("key", DataType::Int64, false)]);
    let statistics = |rows| Statistics {
        num_rows: Precision::Inexact(rows),
        total_byte_size: Precision::Inexact(rows * 8),
        column_statistics: vec![ColumnStatistics::new_unknown()],
    };
    Arc::new(
        StatisticsExec::new(statistics(PROBE_ROWS), schema)
            .with_partition_statistics(vec![statistics(PROBE_ROWS / streams); streams]),
    )
}

/// Whether join selection collects `build` joined to a probe of `streams` partitions, keeping it
/// the build side.
fn join_selection_collects(build: &Build, streams: usize, config: &ConfigOptions) -> bool {
    let join = HashJoinExec::try_new(
        build.plan(),
        probe(streams),
        vec![(
            Arc::new(Column::new("key", 0)),
            Arc::new(Column::new("key", 0)),
        )],
        None,
        &JoinType::Inner,
        None,
        PartitionMode::Auto,
        NullEquality::NullEqualsNothing,
        false,
    )
    .unwrap();
    let planned = JoinSelection::new()
        .optimize(Arc::new(join), config)
        .unwrap();
    let join = planned.downcast_ref::<HashJoinExec>().unwrap();
    assert_eq!(
        join.left().schema(),
        Arc::new(build.schema()),
        "join selection swapped {build:?}"
    );
    *join.partition_mode() == PartitionMode::CollectLeft
}

/// Whether the rules of [`crate::join_shape`] collect `build` joined to the same probe.
fn join_shape_collects(build: &Build, streams: usize, config: &ConfigOptions) -> bool {
    let thresholds = CollectThresholds::of(&config.optimizer);
    let size = InputSize::of(build.plan().as_ref(), &build.statistics());
    size.below(&thresholds)
        || (thresholds.are_defaults()
            && parallel_probe_is_cheaper(
                &size,
                build.counted_keys(),
                PROBE_ROWS,
                streams.min(config.execution.target_partitions),
                config.execution.target_partitions,
            ))
}

/// Builds on either side of each threshold and limit that the collect decision of a session of
/// `config` compares with: its thresholds of bytes and rows, and the parallel probe's rows per key
/// and bytes of a table for each probe stream.
fn builds(config: &ConfigOptions) -> Vec<Build> {
    let bytes = config.optimizer.hash_join_single_partition_threshold;
    let rows = config.optimizer.hash_join_single_partition_threshold_rows;
    let mut counts = vec![1_000, rows - 1, rows, rows + 1, 4 * rows, 10_000_000];
    // Rows of two integer columns whose table of 48 bytes a row is just within or past the
    // parallel probe's limit for 8 and for 32 streams.
    for limit in [8 << 20, 32 << 20] {
        counts.extend([limit / 48, limit / 48 + 1]);
    }
    let mut builds = vec![];
    for rows in counts {
        // Bytes in memory, of a compressed file, unknown, and either side of the threshold.
        let sizes = [
            None,
            Some(rows * 16),
            Some(rows * 4),
            Some(bytes - 1),
            Some(bytes),
        ];
        // Keys either side of the parallel probe's 1,024 rows per key, and few or many.
        let keys = [
            None,
            Some(1),
            Some(4),
            Some(16),
            Some(64),
            Some((rows / 1024).max(1)),
            Some(rows / 1024 + 1),
            Some(rows),
        ];
        for size in sizes {
            for keys in keys {
                for text in [false, true] {
                    builds.push(Build {
                        rows,
                        bytes: size,
                        keys,
                        range: 1 << 40,
                        text,
                    });
                }
            }
            // Few keys known from the integers in their range alone.
            builds.push(Build {
                rows,
                bytes: size,
                keys: None,
                range: 8,
                text: false,
            });
        }
    }
    builds
}

fn assert_agrees(config: &ConfigOptions) {
    let mut disagreements = vec![];
    let mut collected = 0;
    let builds = builds(config);
    for build in &builds {
        for streams in [1, 8, 64] {
            let selected = join_selection_collects(build, streams, config);
            collected += usize::from(selected);
            if selected != join_shape_collects(build, streams, config) {
                disagreements.push(format!(
                    "{build:?} with {streams} probe streams: join selection collects: {selected}"
                ));
            }
        }
    }
    assert!(disagreements.is_empty(), "{disagreements:#?}");
    // Both decisions are reached, so that the comparison tells something.
    assert!(collected > 0 && collected < builds.len() * 3, "{collected}");
}

#[test]
fn join_shape_collects_the_builds_join_selection_collects() {
    let mut config = ConfigOptions::new();
    config.execution.target_partitions = 64;
    assert_agrees(&config);
}

#[test]
fn join_shape_collects_alike_under_thresholds_of_its_own() {
    let mut config = ConfigOptions::new();
    config.execution.target_partitions = 64;
    config.optimizer.hash_join_single_partition_threshold = 1 << 20;
    config.optimizer.hash_join_single_partition_threshold_rows = 1 << 16;
    assert_agrees(&config);
}
