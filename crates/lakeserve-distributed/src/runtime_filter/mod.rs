//! Runtime filters between workers: a hash join's build side sends Bloom filters of its keys to
//! the producers of its probe-side exchange, which drop rows that cannot match before shuffling.
//! A producer applies a filter once every owner's part has arrived, and only for joins that keep
//! no unmatched probe row.

mod bloom;
mod build;
mod key_list;
mod registry;
mod scan;

pub(crate) use bloom::{contains_by_owner, drop_unmatched};
pub(crate) use build::{SUMMARY_ROWS, attach_filter_builds, unread_filter_parts};
use datafusion::arrow::array::RecordBatch;
use datafusion::common::{JoinType, Result};
use datafusion::physical_expr::PhysicalExprRef;
use datafusion::physical_plan::joins::SeededRandomState;
#[cfg(test)]
pub(crate) use registry::READY;
pub(crate) use registry::{RuntimeFilter, RuntimeFilterRegistry};
pub(crate) use scan::{ScanFilter, complete_unfilled, unfilled_scan_filters};

use crate::shuffle::{ExchangeKey, hash_rows};

/// The filters' key hash, seeded apart from the repartitioning hash, whose bits within one
/// partition agree with those that chose it.
const FILTER_RANDOM_STATE: SeededRandomState = SeededRandomState::with_seed(0x6c61_6b65_7365_7276);
/// About 2% false positives with three bits per key in one word, fewer once sizes round up.
pub(crate) const BITS_PER_KEY: usize = 10;

/// The most keys of one owner's filter when `owners` workers each send one to every producer,
/// which holds them all in `max_bytes`.
pub(crate) fn max_filter_keys(owners: usize, max_bytes: usize) -> usize {
    let share = max_bytes.saturating_mul(8) / owners.max(1);
    if share == 0 {
        return 0;
    }
    // Filters are sized in powers of two.
    let bits = (1usize << share.ilog2()).min(1 << bloom::MAX_BITS_LOG2);
    bits / BITS_PER_KEY
}

/// Whether a join keeps no probe-side (right) row without a match, so that a filter may drop
/// such rows.
pub(crate) fn drops_unmatched_probe_rows(join_type: &JoinType) -> bool {
    matches!(
        join_type,
        JoinType::Inner
            | JoinType::Left
            | JoinType::LeftSemi
            | JoinType::LeftAnti
            | JoinType::LeftMark
            | JoinType::RightSemi
    )
}

/// The filters' hash of each row's keys.
pub(crate) fn key_hashes(
    exprs: &[PhysicalExprRef],
    batch: &RecordBatch,
    hashes: &mut Vec<u64>,
) -> Result<()> {
    hash_rows(exprs, batch, FILTER_RANDOM_STATE.random_state(), hashes)
}

/// The id that tells the filter numbered `filter` of `exchange` from the other filters of a
/// query in the fingerprints of its plans, and from what else a plan reads as it does a dynamic
/// filter: the filters of expressions, whose ids count up from zero, and the results of scalar
/// subqueries, whose ids have the highest bit. The reader of the exchange reads the filter, and
/// the join whose build side collects its keys fills it. The exchanges of a query are numbered
/// from one, and far fewer than would reach either of the two highest bits.
pub(crate) fn filter_id(exchange: u32, filter: u32) -> u64 {
    debug_assert!(exchange < 1 << 30, "exchange {exchange} has no filter id");
    1 << 62 | u64::from(exchange) << 32 | u64::from(filter)
}

/// A runtime filter: its exchange, and its number among the exchange's filters.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct FilterKey {
    pub exchange: ExchangeKey,
    pub filter: u32,
}
