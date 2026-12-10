//! The shape of a hash join: which input builds, and whether the build is collected into one
//! table that every partition of the probe shares or both inputs are hash-partitioned by the keys.
//!
//! Join selection, [`CollectSmallBuilds`](crate::collect_small_builds::CollectSmallBuilds), the
//! join reorder and the spreading of probe scans each decide or read that shape. The rules here are
//! its one statement, which each of them applies to the estimates it has. The join reorder runs
//! after the others have decided the joins it does not plan, and decides the joins it plans by
//! these rules on its own estimates, so that each runs in the shape it was costed in: as Trino's
//! join reorder costs each candidate with the distribution that distribution selection would
//! choose (`ReorderJoins` and `DetermineJoinDistributionType` share `canReplicate`) and sets it on
//! the joins it plans, which distribution selection then leaves alone. [`disagreements`] finds the
//! joins of a final plan whose shapes later rules changed.

use datafusion::common::{JoinType, Statistics};
use datafusion::config::{ConfigOptions, OptimizerOptions};
use datafusion::physical_plan::ExecutionPlan;

mod agreement;
mod clustering;
mod grouping;
#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod join_selection_tests;

pub use agreement::{Disagreement, JoinShape, disagreements, join_shapes};
pub(crate) use clustering::{GroupingSet, clusters_groups};
pub(crate) use grouping::Grouping;

/// The bytes a hash table takes for each build row beyond the row's own, as join selection counts
/// them.
pub(crate) const HASH_TABLE_ROW_BYTES: usize = 32;

/// The largest hash table a shared build takes in place of a partitioned one, half the threshold
/// below which a coordinator with workers proposes collecting a build, which
/// [`SharedBuilds`] leaves to it. Trino replicates a build of up to 100 MB
/// (`join_max_broadcast_table_size`); a shared table is built once, on several threads when it is
/// large, where a replicated one is built on each node.
pub(crate) const MAX_SHARED_TABLE_BYTES: usize = 64 << 20;

/// The sizes below which join selection collects a build: the session's
/// `hash_join_single_partition_threshold` and `hash_join_single_partition_threshold_rows`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct CollectThresholds {
    pub bytes: usize,
    pub rows: usize,
}

impl CollectThresholds {
    pub fn of(optimizer: &OptimizerOptions) -> Self {
        Self {
            bytes: optimizer.hash_join_single_partition_threshold,
            rows: optimizer.hash_join_single_partition_threshold_rows,
        }
    }

    /// Whether these are DataFusion's defaults, which join selection's exception for a parallel
    /// probe requires (see [`parallel_probe_is_cheaper`]).
    pub fn are_defaults(&self) -> bool {
        *self == Self::of(&OptimizerOptions::default())
    }
}

/// The estimated size of a join input.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct InputSize {
    pub rows: Option<usize>,
    /// The bytes of its rows, which may be a compressed size, such as a file's.
    pub bytes: Option<usize>,
    /// The bytes of a row in its columns of fixed width.
    pub fixed_width: usize,
    /// Whether every column has a fixed width.
    pub fixed_only: bool,
}

impl InputSize {
    /// The size of `plan`, whose rows have `statistics`.
    pub fn of(plan: &dyn ExecutionPlan, statistics: &Statistics) -> Self {
        let schema = plan.schema();
        let widths = schema
            .fields()
            .iter()
            .map(|field| field.data_type().primitive_width());
        Self {
            rows: statistics.num_rows.get_value().copied(),
            bytes: statistics.total_byte_size.get_value().copied(),
            fixed_width: widths.clone().flatten().sum(),
            fixed_only: widths.clone().all(|width| width.is_some()),
        }
    }

    /// The bytes of the rows in memory: their estimate, unless it is smaller than the rows take
    /// in their columns of fixed width, which makes it a compressed size.
    fn memory_bytes(&self) -> Option<usize> {
        self.bytes.filter(|&bytes| {
            self.rows
                .is_none_or(|rows| bytes >= rows.saturating_mul(self.fixed_width))
        })
    }

    /// Whether join selection collects a build of this size by `thresholds` alone:
    /// by its bytes in memory, and else by its rows, as `supports_collect_by_thresholds` of
    /// DataFusion's join selection decides.
    pub fn below(&self, thresholds: &CollectThresholds) -> bool {
        match (self.memory_bytes(), self.rows) {
            (Some(bytes), _) => bytes < thresholds.bytes,
            (None, Some(rows)) => rows < thresholds.rows,
            (None, None) => false,
        }
    }

    /// The bytes of the hash table of a build of this size: its rows' bytes, or those of its
    /// columns of fixed width where the estimate is smaller, and the table's entries; `None`
    /// without the rows, or without an estimate of bytes for columns of variable width.
    pub fn table_bytes(&self) -> Option<usize> {
        let rows = self.rows?;
        let fixed = self.fixed_width.saturating_mul(rows);
        let bytes = match self.bytes {
            Some(bytes) => bytes.max(fixed),
            None if self.fixed_only => fixed,
            None => return None,
        };
        Some(bytes.saturating_add(rows.saturating_mul(HASH_TABLE_ROW_BYTES)))
    }
}

/// Whether a hash join of `join_type` may share one collected build among the partitions of its
/// probe in place of partitioning both inputs. A null-aware anti join is always collected, and an
/// outer join of the build's rows must see every probe row against the one table.
pub(crate) fn shares_build_of(join_type: JoinType, null_aware: bool) -> bool {
    !null_aware
        && matches!(
            join_type,
            JoinType::Inner
                | JoinType::LeftSemi
                | JoinType::LeftAnti
                | JoinType::RightSemi
                | JoinType::RightAnti
        )
}

/// When a build that join selection partitions is collected instead, because it is small beside
/// its probe: estimated at fewer rows than the probe has in each of its partitions, and with a
/// hash table of at most [`MAX_SHARED_TABLE_BYTES`].
///
/// A partitioned join hashes both inputs into partitions; a collected one builds one table that
/// every probe partition shares, and leaves the probe in its scan partitions. Where the build has
/// fewer rows than one probe partition, the build costs less than moving the probe, so the probe
/// decides as much as the build does, as in Trino's choice between a replicated and a partitioned
/// join and as single-node engines with one shared hash table (DuckDB, Umbra) always build.
/// Blanas, Li and Patel ("Design and evaluation of main memory hash join algorithms for multi-core
/// CPUs", SIGMOD 2011) found the shared table at least as fast as partitioning both inputs for
/// builds far smaller than their probes.
///
/// A session whose thresholds are zero never collects, and has none; on a cluster the thresholds
/// exceed the cap and the coordinator prices each join itself.
#[derive(Debug, Clone, Copy)]
pub(crate) struct SharedBuilds {
    /// The partitions of the query.
    pub partitions: usize,
}

impl SharedBuilds {
    /// The rule of a session with `config`, if it collects small builds.
    pub fn of(config: &ConfigOptions) -> Option<Self> {
        Self::new(
            CollectThresholds::of(&config.optimizer),
            config.execution.target_partitions,
        )
    }

    /// The rule of a session with `thresholds` and `partitions`, if it collects small builds.
    pub fn new(thresholds: CollectThresholds, partitions: usize) -> Option<Self> {
        (thresholds.bytes != 0
            && thresholds.rows != 0
            && thresholds.bytes < MAX_SHARED_TABLE_BYTES
            && partitions >= 2)
            .then_some(Self { partitions })
    }

    /// Whether `build` is small enough beside a probe of `probe_rows` rows to be shared.
    pub fn shares(&self, build: &InputSize, probe_rows: usize) -> bool {
        let (Some(rows), Some(bytes)) = (build.rows, build.table_bytes()) else {
            return false;
        };
        rows.saturating_mul(self.partitions) <= probe_rows && bytes <= MAX_SHARED_TABLE_BYTES
    }
}

/// The table of a shared build may grow by this much for each probe stream that uses it (up to 32
/// streams) and still be cheaper than repartitioning both inputs on a key with few values.
const PARALLEL_PROBE_BYTES_PER_STREAM: usize = 1 << 20;

/// Whether join selection collects a build of `size` with `keys` distinct values of its one key,
/// past the thresholds, because partitioning both inputs by so few values would leave most of the
/// work to a few partitions, as `parallel_probe_is_cheaper` of DataFusion's join selection decides
/// for an inner join without a filter in a session of default thresholds. The probe has
/// `probe_rows` rows in `streams` streams, of `partitions`, and is not partitioned by a hash.
pub(crate) fn parallel_probe_is_cheaper(
    size: &InputSize,
    keys: usize,
    probe_rows: usize,
    streams: usize,
    partitions: usize,
) -> bool {
    let (Some(rows), true) = (size.rows, size.fixed_only) else {
        return false;
    };
    let keys = keys.max(1);
    if rows / keys < 1024 || keys > partitions / 2 || keys > streams / 2 {
        return false;
    }
    let limit = PARALLEL_PROBE_BYTES_PER_STREAM.saturating_mul(streams.min(32));
    rows.checked_mul(size.fixed_width.saturating_add(HASH_TABLE_ROW_BYTES))
        .is_some_and(|bytes| bytes <= limit.min(32 << 20))
        && probe_rows >= rows
}

#[cfg(test)]
mod tests {
    use super::*;

    fn size(rows: usize, bytes: Option<usize>) -> InputSize {
        InputSize {
            rows: Some(rows),
            bytes,
            fixed_width: 16,
            fixed_only: false,
        }
    }

    #[test]
    fn a_compressed_size_leaves_the_rows_to_decide() {
        let optimizer = CollectThresholds {
            bytes: 1 << 20,
            rows: 1 << 17,
        };
        // 200,000 rows of 16 bytes take 3.2 MB: 1 MB is a file's compressed size.
        assert!(!size(200_000, Some(1 << 20)).below(&optimizer));
        assert!(size(100_000, Some(1 << 19)).below(&optimizer));
        assert!(size(10_000, Some(1 << 19)).below(&optimizer));
        assert!(!size(10_000, Some(2 << 20)).below(&optimizer));
        assert!(size(10_000, None).below(&optimizer));
    }

    #[test]
    fn a_table_counts_its_entries_and_at_least_its_fixed_width_columns() {
        assert_eq!(size(1000, Some(1000)).table_bytes(), Some(16_000 + 32_000));
        assert_eq!(
            size(1000, Some(64_000)).table_bytes(),
            Some(64_000 + 32_000)
        );
        assert_eq!(size(1000, None).table_bytes(), None);
    }

    #[test]
    fn builds_with_fewer_rows_than_a_probe_partition_are_shared() {
        let shared = SharedBuilds { partitions: 16 };
        assert!(shared.shares(&size(1000, None).fixed(), 16_000));
        assert!(!shared.shares(&size(1000, None).fixed(), 15_999));
        // 4,000,000 rows of 16 bytes and their entries take 192 MB.
        assert!(!shared.shares(&size(4_000_000, None).fixed(), 1 << 40));
    }

    #[test]
    fn builds_of_few_keys_with_many_rows_each_probe_in_parallel() {
        let build = size(64 * 1024, None).fixed();
        assert!(parallel_probe_is_cheaper(&build, 8, 1 << 30, 64, 64));
        // Too many keys for the partitions, too few rows per key, and a smaller probe.
        assert!(!parallel_probe_is_cheaper(&build, 40, 1 << 30, 64, 64));
        assert!(!parallel_probe_is_cheaper(&build, 128, 1 << 30, 256, 256));
        assert!(!parallel_probe_is_cheaper(&build, 8, 1 << 10, 64, 64));
    }

    impl InputSize {
        fn fixed(mut self) -> Self {
            self.fixed_only = true;
            self
        }
    }
}
