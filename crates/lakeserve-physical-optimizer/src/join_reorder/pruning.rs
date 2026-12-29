//! What a join's dynamic filter lets a probe relation's scan skip, by the bounds of its units.
//!
//! A dynamic filter carries the bounds of the build's keys into the probe side's scans, where a
//! Parquet scan skips each file or row group whose bounds of the key lie outside them. When the
//! scan's units are clustered by the key, as fact tables are by a date, a build of a few days
//! keeps a few units of the scan: the rows it does not read are never decoded, which the rows the
//! filter keeps do not tell. Such bounds are small materialized aggregates (Moerkotte, VLDB
//! 1998); a join order that knows which units a build's filter keeps can put the build where
//! its filter skips the most, as bitvector-aware optimization puts filters where they keep the
//! fewest rows (Ding et al., SIGMOD 2020).

use std::sync::Arc;

use datafusion::common::ScalarValue;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::FileGroup;
use datafusion::physical_plan::ExecutionPlan;
use lakeserve_common_datafusion::scan::{
    ParquetScanMetadata, RowGroupBounds, ordinal, parquet_scan, unit_bounds,
};

/// The bounds of one integer or date column over the parts of a relation's Parquet scan (its
/// row groups where planning read them, its units otherwise), sorted so that the bytes of the
/// parts a range of keys may meet are found by two binary searches.
#[derive(Debug)]
pub(crate) struct UnitBounds {
    /// The lower bound of each bounded part, ascending, and the bytes of the parts before each.
    lows: Vec<i64>,
    lows_before: Vec<f64>,
    /// The upper bound of each bounded part, ascending, and the bytes of the parts before each.
    highs: Vec<i64>,
    highs_before: Vec<f64>,
    /// The bytes of all parts, bounded or not.
    total: f64,
}

impl UnitBounds {
    /// The bounds of the column named `column` over the Parquet scan that `plan` reads, through
    /// nodes of one input: of each row group of a unit whose file's row groups planning bounded
    /// (see [`RowGroupBounds`]), and of each other unit by its file's bounds. `None` if the plan
    /// reads no such scan, the scan has no such column, or no part has integer bounds of it.
    pub(crate) fn of(plan: &Arc<dyn ExecutionPlan>, column: &str) -> Option<Self> {
        let mut node = plan;
        let config = loop {
            if let Some((config, _)) = parquet_scan(node) {
                break config;
            }
            match node.children().as_slice() {
                [child] => node = *child,
                _ => return None,
            }
        };
        let index = config
            .file_source
            .table_schema()
            .table_schema()
            .index_of(column)
            .ok()?;
        let mut parts = vec![];
        for unit in config.file_groups.iter().flat_map(FileGroup::iter) {
            if !row_group_parts(unit, column, &mut parts) {
                let bytes = unit
                    .range
                    .as_ref()
                    .map_or(unit.object_meta.size as f64, |range| {
                        range.end.saturating_sub(range.start).max(0) as f64
                    });
                let bounds = unit_bounds(unit, index)
                    .and_then(|(low, high)| Some((ordinal(low)?, ordinal(high)?)));
                parts.push((bounds, bytes));
            }
        }
        Self::new(parts)
    }

    /// The bounds of parts that hold `bytes` each, between their bounds if they have any.
    pub(crate) fn new(parts: impl IntoIterator<Item = (Option<(i64, i64)>, f64)>) -> Option<Self> {
        let mut total = 0.0;
        let mut bounded = vec![];
        for (bounds, bytes) in parts {
            total += bytes;
            if let Some((low, high)) = bounds.filter(|(low, high)| low <= high) {
                bounded.push((low, high, bytes));
            }
        }
        if bounded.is_empty() || total <= 0.0 {
            return None;
        }
        let sorted = |mut parts: Vec<(i64, f64)>| {
            parts.sort_by_key(|part| part.0);
            let mut before = Vec::with_capacity(parts.len() + 1);
            let mut sum = 0.0;
            before.push(sum);
            for (_, bytes) in &parts {
                sum += bytes;
                before.push(sum);
            }
            (parts.into_iter().map(|(value, _)| value).collect(), before)
        };
        let (lows, lows_before) = sorted(bounded.iter().map(|(low, _, b)| (*low, *b)).collect());
        let (highs, highs_before) =
            sorted(bounded.iter().map(|(_, high, b)| (*high, *b)).collect());
        Some(Self {
            lows,
            lows_before,
            highs,
            highs_before,
            total,
        })
    }

    /// The share of the scan's bytes in parts that may hold a key between `low` and `high`:
    /// those whose bounds meet the range, and those without bounds. `None` if the keys are no
    /// integers or dates.
    pub(crate) fn kept(&self, low: &ScalarValue, high: &ScalarValue) -> Option<f64> {
        let (low, high) = (ordinal(low)?, ordinal(high)?);
        if low > high {
            return None;
        }
        // A part misses the range when it starts after it or ends before it, never both.
        let starts_within = self.lows.partition_point(|&part| part <= high);
        let after = self.lows_before[self.lows.len()] - self.lows_before[starts_within];
        let ends_before = self.highs.partition_point(|&part| part < low);
        let before = self.highs_before[ends_before];
        Some(((self.total - after - before) / self.total).clamp(0.0, 1.0))
    }
}

/// Adds to `parts` the row groups of `unit` with their bounds of `column` and their bytes, if
/// planning bounded the row groups of its file by the column; whether it did.
fn row_group_parts(
    unit: &PartitionedFile,
    column: &str,
    parts: &mut Vec<(Option<(i64, i64)>, f64)>,
) -> bool {
    let (Some(metadata), Some(bounds)) = (
        unit.extensions.get::<ParquetScanMetadata>(),
        unit.extensions.get::<RowGroupBounds>(),
    ) else {
        return false;
    };
    let Some(bounds) = bounds
        .column(column)
        .filter(|bounds| bounds.len() == metadata.row_groups.len())
    else {
        return false;
    };
    for (group, bounds) in metadata.row_groups.iter().zip(bounds) {
        // A unit cut from the file reads the row groups that start in its range.
        if unit
            .range
            .as_ref()
            .is_some_and(|range| group.offset < range.start || group.offset >= range.end)
        {
            continue;
        }
        parts.push((*bounds, group.compressed_size as f64));
    }
    true
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use super::*;

    fn day(day: i32) -> ScalarValue {
        ScalarValue::Date32(Some(day))
    }

    /// A year of days in twelve parts of a month each, of 100 bytes, and one part without bounds.
    fn months() -> UnitBounds {
        UnitBounds::new(
            (0..12)
                .map(|month| (Some((month * 30, month * 30 + 29)), 100.0))
                .chain([(None, 100.0)]),
        )
        .unwrap()
    }

    #[test]
    fn a_range_of_days_keeps_the_months_it_meets_and_the_part_without_bounds() {
        let months = months();
        // Days 35 to 40 lie in the second month.
        assert_eq!(months.kept(&day(35), &day(40)), Some(200.0 / 1300.0));
        // Days 29 to 30 meet the first two months, at their edges.
        assert_eq!(months.kept(&day(29), &day(30)), Some(300.0 / 1300.0));
        // The whole year keeps everything; days past it only the part without bounds.
        assert_eq!(months.kept(&day(-10), &day(400)), Some(1.0));
        assert_eq!(months.kept(&day(400), &day(500)), Some(100.0 / 1300.0));
        // Integer keys compare as the days do.
        let (low, high) = (ScalarValue::Int64(Some(35)), ScalarValue::Int64(Some(40)));
        assert_eq!(months.kept(&low, &high), Some(200.0 / 1300.0));
    }

    #[test]
    fn overlapping_parts_keep_what_meets_the_range() {
        // Parts that each span the whole year are all kept, whatever the range.
        let spread = UnitBounds::new((0..4).map(|_| (Some((0, 364)), 50.0))).unwrap();
        assert_eq!(spread.kept(&day(100), &day(101)), Some(1.0));
    }

    #[test]
    fn keys_that_are_no_integers_or_no_bounds_leave_the_scan_unpriced() {
        let months = months();
        let text = |value: &str| ScalarValue::Utf8(Some(value.to_string()));
        assert_eq!(months.kept(&text("a"), &text("b")), None);
        assert_eq!(months.kept(&day(40), &day(35)), None);
        assert!(UnitBounds::new([(None, 100.0)]).is_none());
    }
}
