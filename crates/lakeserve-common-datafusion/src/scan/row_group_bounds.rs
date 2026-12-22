//! The bounds of a file's clustered integer columns in each of its row groups, from its footer.

use std::sync::Arc;

use datafusion::arrow::datatypes::Schema;
use datafusion::parquet::basic::{ConvertedType, LogicalType, Type as PhysicalType};
use datafusion::parquet::file::metadata::ParquetMetaData;
use datafusion::parquet::file::statistics::Statistics as ParquetStatistics;
use datafusion_common::ScalarValue;

use super::physical_columns;

/// The bounds of the integer and date columns of a file whose row groups they tell apart, in
/// each of its row groups, attached by planning: of a fact table written in order of a date, a
/// row group holds a few days, which a join's dynamic filter of other days skips. The planner
/// prices that skip by them, before any key is known (see [`super::ParquetScanMetadata`] for
/// the row groups' offsets and sizes, in the same order).
#[derive(Debug, Clone)]
pub struct RowGroupBounds(pub Arc<[ClusteredColumn]>);

/// A column of [`RowGroupBounds`]: its name in the scan's table schema, and its least and
/// greatest values in each row group, if the row group's statistics hold them.
#[derive(Debug)]
pub struct ClusteredColumn {
    pub name: String,
    pub bounds: RowGroupRanges,
}

/// The columns of a file's footer whose bounds tell its row groups apart, by the index of their
/// top-level column in the file and its name there: found once per footer (see
/// [`super::footer_facts`]), and named for each scan by [`row_group_bounds`].
#[derive(Debug, Clone)]
pub(super) struct FileClusteredColumns(Arc<[(usize, String, RowGroupRanges)]>);

/// The least and greatest values of a column in each row group, if its statistics hold them.
pub type RowGroupRanges = Arc<[Option<(i64, i64)>]>;

impl RowGroupBounds {
    /// The bounds of column `name` in each row group, if they tell the row groups apart.
    pub fn column(&self, name: &str) -> Option<&[Option<(i64, i64)>]> {
        self.0
            .iter()
            .find(|column| column.name == name)
            .map(|column| &*column.bounds)
    }
}

/// The value of `value` as a 64-bit integer, if it is an integer or a date that fits one: the
/// values [`RowGroupBounds`] and [`super::unit_bounds`] compare as.
pub fn ordinal(value: &ScalarValue) -> Option<i64> {
    match value {
        ScalarValue::Int8(Some(v)) => Some(i64::from(*v)),
        ScalarValue::Int16(Some(v)) => Some(i64::from(*v)),
        ScalarValue::Int32(Some(v)) | ScalarValue::Date32(Some(v)) => Some(i64::from(*v)),
        ScalarValue::Int64(Some(v)) => Some(*v),
        ScalarValue::UInt8(Some(v)) => Some(i64::from(*v)),
        ScalarValue::UInt16(Some(v)) => Some(i64::from(*v)),
        ScalarValue::UInt32(Some(v)) => Some(i64::from(*v)),
        ScalarValue::UInt64(Some(v)) => i64::try_from(*v).ok(),
        _ => None,
    }
}

/// The columns of `metadata`, a file's footer, whose bounds tell its row groups apart: flat
/// integer and date columns, of a file of two row groups or more. This walks the statistics of
/// every column chunk, so it runs once per footer.
pub(super) fn clustered_columns(metadata: &ParquetMetaData) -> Option<FileClusteredColumns> {
    let groups = metadata.row_groups();
    if groups.len() < 2 {
        return None;
    }
    let schema = metadata.file_metadata().schema_descr();
    let roots = schema.root_schema().get_fields();
    let mut clustered = vec![];
    for leaf in 0..schema.num_columns() {
        let root = schema.get_column_root_idx(leaf);
        let column = schema.column(leaf);
        // A flat column is its own leaf: its path has one part.
        if column.path().parts().len() != 1 || !is_signed_integer(column.as_ref()) {
            continue;
        }
        let bounds: RowGroupRanges = groups
            .iter()
            .map(|group| integer_bounds(group.column(leaf).statistics()?))
            .collect();
        if tells_apart(&bounds) {
            let name = roots.get(root)?.name().to_owned();
            clustered.push((root, name, bounds));
        }
    }
    (!clustered.is_empty()).then(|| FileClusteredColumns(clustered.into()))
}

/// The bounds of a file's `clustered` columns, named as a scan reads them: by the names of the
/// `logical` schema's columns that its field ids map to them, or else by their names in the
/// file.
pub(super) fn row_group_bounds(
    clustered: &FileClusteredColumns,
    metadata: &ParquetMetaData,
    logical: Option<(&Schema, &Arc<[String]>)>,
) -> Option<RowGroupBounds> {
    let named: Vec<ClusteredColumn> = match logical {
        None => clustered
            .0
            .iter()
            .map(|(_, name, bounds)| ClusteredColumn {
                name: name.clone(),
                bounds: Arc::clone(bounds),
            })
            .collect(),
        Some((logical, columns)) => {
            let mapping = physical_columns(metadata, logical).ok()?;
            clustered
                .0
                .iter()
                .filter_map(|(root, _, bounds)| {
                    let index = mapping
                        .iter()
                        .position(|physical| *physical == Some(*root))?;
                    Some(ClusteredColumn {
                        name: columns.get(index)?.clone(),
                        bounds: Arc::clone(bounds),
                    })
                })
                .collect()
        }
    };
    (!named.is_empty()).then(|| RowGroupBounds(named.into()))
}

fn is_signed_integer(column: &datafusion::parquet::schema::types::ColumnDescriptor) -> bool {
    if !matches!(
        column.physical_type(),
        PhysicalType::INT32 | PhysicalType::INT64
    ) {
        return false;
    }
    match column.logical_type_ref() {
        Some(LogicalType::Integer(int)) => int.is_signed,
        Some(LogicalType::Date) => true,
        Some(_) => false,
        None => matches!(
            column.converted_type(),
            ConvertedType::NONE
                | ConvertedType::INT_8
                | ConvertedType::INT_16
                | ConvertedType::INT_32
                | ConvertedType::INT_64
                | ConvertedType::DATE
        ),
    }
}

fn integer_bounds(statistics: &ParquetStatistics) -> Option<(i64, i64)> {
    match statistics {
        ParquetStatistics::Int32(values) => {
            Some((i64::from(*values.min_opt()?), i64::from(*values.max_opt()?)))
        }
        ParquetStatistics::Int64(values) => Some((*values.min_opt()?, *values.max_opt()?)),
        _ => None,
    }
}

/// Whether some row group's range is narrower than nine tenths of all of theirs.
fn tells_apart(bounds: &[Option<(i64, i64)>]) -> bool {
    let known = bounds.iter().flatten();
    let (Some(low), Some(high)) = (
        known.clone().map(|(low, _)| *low).min(),
        known.clone().map(|(_, high)| *high).max(),
    ) else {
        return false;
    };
    let whole = i128::from(high) - i128::from(low);
    known
        .into_iter()
        .any(|(low, high)| (i128::from(*high) - i128::from(*low)) * 10 < whole * 9)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn row_groups_in_order_of_a_key_tell_each_other_apart() {
        let months: Vec<_> = (0..12).map(|m| Some((m * 30, m * 30 + 29))).collect();
        assert!(tells_apart(&months));
        let spread: Vec<_> = (0..12).map(|_| Some((0, 359))).collect();
        assert!(!tells_apart(&spread));
        assert!(!tells_apart(&[None, None]));
    }

    #[test]
    fn integers_and_dates_compare_as_ordinals() {
        assert_eq!(ordinal(&ScalarValue::Date32(Some(36_135))), Some(36_135));
        assert_eq!(ordinal(&ScalarValue::Int64(Some(-3))), Some(-3));
        assert_eq!(ordinal(&ScalarValue::UInt64(Some(u64::MAX))), None);
        assert_eq!(ordinal(&ScalarValue::Utf8(Some("a".into()))), None);
        assert_eq!(ordinal(&ScalarValue::Int32(None)), None);
    }
}
