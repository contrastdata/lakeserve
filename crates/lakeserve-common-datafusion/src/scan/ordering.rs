//! The order of a Parquet file's rows, as far as its metadata proves it.
//!
//! A writer declares `sorting_columns` for each row group, and only for the rows of that group.
//! DataFusion's `ordering_from_parquet_metadata` reads the first row group's and takes it for the
//! whole file: a file of two sorted groups, `[7, 8]` then `[1, 2]`, would claim an order its rows
//! are not in. [`proven_file_ordering`] keeps only the keys that every row group declares and
//! that the row groups' statistics show hold from each group to the next.
//!
//! Listing tables and Iceberg tables both take their files' orderings from here: a declaration
//! in the footer of the file itself, checked against its row groups, rather than one kept apart
//! from the file (an Iceberg data file's `sort_order_id`, which writers have set for files whose
//! rows are not in that order).

use std::cmp::Ordering;
use std::sync::Arc;

use datafusion::arrow::compute::SortOptions;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::datasource::physical_plan::parquet::metadata::DFParquetMetadata;
use datafusion::parquet::arrow::{PARQUET_FIELD_ID_META_KEY, parquet_to_arrow_schema};
use datafusion::parquet::file::metadata::{
    ParquetMetaData, ParquetMetaDataBuilder, RowGroupMetaData, SortingColumn,
};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr_common::sort_expr::{LexOrdering, PhysicalSortExpr};
use datafusion_common::stats::Precision;
use datafusion_common::{Result, ScalarValue, Statistics};

/// The ordering of the rows of the file of `metadata`, by columns of `schema`, the file schema of
/// the table that reads it; `None` if its metadata proves none.
///
/// The ordering is the longest prefix of the `sorting_columns` that every row group with rows
/// declares, such that:
///
/// - each key is a top-level, non-repeated column of `schema` of a type whose Parquet statistics
///   order its values as a sort does, read from the file as a type of the same order (see
///   [`orderable`] and [`same_order`]). A file column matches the table column of its Parquet
///   field ID where the table's columns have IDs, as an Iceberg table's do, and the one of its
///   name otherwise;
/// - for each pair of consecutive row groups, the statistics bound the last row of the first at
///   or before the first row of the second, NULLs placed as the keys declare.
///
/// A key whose bounds or NULL counts a row group's statistics do not give ends the prefix.
pub fn proven_file_ordering(
    metadata: &ParquetMetaData,
    schema: &SchemaRef,
) -> Result<Option<LexOrdering>> {
    let groups: Vec<&RowGroupMetaData> = metadata
        .row_groups()
        .iter()
        .filter(|group| group.num_rows() > 0)
        .collect();
    let Some(declared) = common_sorting_columns(&groups) else {
        return Ok(None);
    };
    let keys = sort_keys(metadata, declared, schema)?;
    if keys.is_empty() {
        return Ok(None);
    }
    let proven = if groups.len() > 1 {
        proven_across_row_groups(metadata, &groups, &keys)?
    } else {
        keys.len()
    };
    Ok(LexOrdering::new(
        keys.into_iter().take(proven).map(|key| key.expr),
    ))
}

/// The longest prefix of the sorting columns that all `groups` declare; `None` if a group
/// declares none.
fn common_sorting_columns<'a>(groups: &[&'a RowGroupMetaData]) -> Option<&'a [SortingColumn]> {
    let (first, rest) = groups.split_first()?;
    let mut common = first.sorting_columns()?.as_slice();
    for group in rest {
        let columns = group.sorting_columns()?;
        let shared = common
            .iter()
            .zip(columns)
            .take_while(|(a, b)| a == b)
            .count();
        common = &common[..shared];
    }
    (!common.is_empty()).then_some(common)
}

/// A key of a file's ordering, with what its column's statistics are read as.
struct SortKey {
    expr: PhysicalSortExpr,
    /// The key's column in the table schema.
    index: usize,
    field: Field,
}

/// The keys of `declared` that name, in order, columns of `schema` that an ordering can use. The
/// keys stop at the first that names a column of another kind, which ends what the file proves.
fn sort_keys(
    metadata: &ParquetMetaData,
    declared: &[SortingColumn],
    schema: &SchemaRef,
) -> Result<Vec<SortKey>> {
    let file_metadata = metadata.file_metadata();
    let parquet_schema = file_metadata.schema_descr();
    let mut file_schema: Option<Schema> = None;
    let mut keys: Vec<SortKey> = Vec::with_capacity(declared.len());
    for column in declared {
        let Some(descriptor) = usize::try_from(column.column_idx)
            .ok()
            .filter(|index| *index < parquet_schema.num_columns())
            .map(|index| parquet_schema.column(index))
        else {
            break;
        };
        // A leaf of a struct or a list names a value that is not the row's column.
        if descriptor.path().parts().len() != 1 || descriptor.max_rep_level() != 0 {
            break;
        }
        // The scan casts the file's type to the table's: the cast must keep the order.
        let file_schema = match &mut file_schema {
            Some(schema) => schema,
            None => file_schema.insert(parquet_to_arrow_schema(
                parquet_schema,
                file_metadata.key_value_metadata(),
            )?),
        };
        let Ok(file_field) = file_schema.field_with_name(descriptor.name()) else {
            break;
        };
        let Some((index, field)) = table_column(schema, file_field) else {
            break;
        };
        if !orderable(field.data_type())
            || keys.iter().any(|key| key.index == index)
            || !same_order(file_field.data_type(), field.data_type())
        {
            break;
        }
        keys.push(SortKey {
            expr: PhysicalSortExpr::new(
                Arc::new(Column::new(field.name(), index)),
                SortOptions {
                    descending: column.descending,
                    nulls_first: column.nulls_first,
                },
            ),
            index,
            // The file's column by its own name, read as the table's type.
            field: Field::new(
                file_field.name(),
                field.data_type().clone(),
                field.is_nullable(),
            ),
        });
    }
    Ok(keys)
}

/// The column of the table schema `schema` that the file's column `file_field` holds: the one of
/// its Parquet field ID if the table's columns have IDs (a column renamed or dropped and added
/// again keeps or changes its ID, not its name), the one of its name otherwise.
fn table_column<'a>(schema: &'a Schema, file_field: &Field) -> Option<(usize, &'a Field)> {
    let id = |field: &Field| field.metadata().get(PARQUET_FIELD_ID_META_KEY).cloned();
    if schema.fields().iter().any(|field| id(field).is_some()) {
        let file_id = id(file_field)?;
        return schema
            .fields()
            .iter()
            .enumerate()
            .find(|(_, field)| id(field).as_ref() == Some(&file_id))
            .map(|(index, field)| (index, field.as_ref()));
    }
    schema.column_with_name(file_field.name())
}

/// Whether Parquet's statistics of a column of `data_type` bound its values in the order a sort
/// puts them in. Floating-point statistics leave out NaN, which a sort places after every other
/// value, so a group's maximum need not bound its last row.
fn orderable(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Decimal32(_, _)
            | DataType::Decimal64(_, _)
            | DataType::Decimal128(_, _)
            | DataType::Decimal256(_, _)
            | DataType::Date32
            | DataType::Date64
            | DataType::Time32(_)
            | DataType::Time64(_)
            | DataType::Timestamp(_, _)
            | DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
            | DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView
            | DataType::FixedSizeBinary(_)
    )
}

/// Whether casting a file's column of type `file` to the table's type `table` keeps the order of
/// its values: the same type, another layout of the same bytes, a wider integer of the same
/// signedness, or another unit of a timestamp.
fn same_order(file: &DataType, table: &DataType) -> bool {
    use DataType::*;
    fn bytes(data_type: &DataType) -> bool {
        matches!(
            data_type,
            Utf8 | LargeUtf8 | Utf8View | Binary | LargeBinary | BinaryView
        )
    }
    fn signed(data_type: &DataType) -> Option<u8> {
        match data_type {
            Int8 => Some(1),
            Int16 => Some(2),
            Int32 => Some(4),
            Int64 => Some(8),
            _ => None,
        }
    }
    fn unsigned(data_type: &DataType) -> Option<u8> {
        match data_type {
            UInt8 => Some(1),
            UInt16 => Some(2),
            UInt32 => Some(4),
            UInt64 => Some(8),
            _ => None,
        }
    }
    file == table
        || (bytes(file) && bytes(table))
        || signed(file)
            .zip(signed(table))
            .is_some_and(|(file, table)| file <= table)
        || unsigned(file)
            .zip(unsigned(table))
            .is_some_and(|(file, table)| file <= table)
        || matches!((file, table), (Timestamp(_, _), Timestamp(_, _)))
}

/// Where a row group's rows start or end in the order of a key: at a NULL, at a value, or
/// unknown.
#[derive(Debug, Clone, PartialEq)]
enum Bound {
    Null,
    Value(ScalarValue),
    Unknown,
}

/// How many of `keys` the statistics of consecutive `groups` (each with rows) prove the file's
/// rows are ordered by.
fn proven_across_row_groups(
    metadata: &ParquetMetaData,
    groups: &[&RowGroupMetaData],
    keys: &[SortKey],
) -> Result<usize> {
    // Read each group's statistics as the file's are read for the scan, so that the bounds
    // compared are the ones that prune and order its files: the same coercions, and no bounds
    // from statistics written in an order that cannot be trusted.
    let schema = Arc::new(Schema::new(
        keys.iter().map(|key| key.field.clone()).collect::<Vec<_>>(),
    ));
    let mut proven = keys.len();
    let mut previous: Option<Vec<(Bound, Bound)>> = None;
    for group in groups {
        let group_metadata = ParquetMetaDataBuilder::new(metadata.file_metadata().clone())
            .set_row_groups(vec![(*group).clone()])
            .build();
        let statistics =
            DFParquetMetadata::statistics_from_parquet_metadata(&group_metadata, &schema)?;
        let bounds = keys
            .iter()
            .enumerate()
            .map(|(index, key)| group_bounds(&statistics, index, key))
            .collect::<Vec<_>>();
        if let Some(previous) = &previous {
            proven = proven.min(ordered_prefix(previous, &bounds, keys));
            if proven == 0 {
                return Ok(0);
            }
        }
        previous = Some(bounds);
    }
    Ok(proven)
}

/// The first and last place, in the order of the `index`th of the keys, of the rows of a row
/// group of `statistics`.
fn group_bounds(statistics: &Statistics, index: usize, key: &SortKey) -> (Bound, Bound) {
    let Some(column) = statistics.column_statistics.get(index) else {
        return (Bound::Unknown, Bound::Unknown);
    };
    let rows = match statistics.num_rows {
        Precision::Exact(rows) => Some(rows),
        _ => None,
    };
    let nulls = match column.null_count {
        Precision::Exact(nulls) => Some(nulls),
        _ if !key.field.is_nullable() => Some(0),
        _ => None,
    };
    if nulls.is_some() && nulls == rows {
        return (Bound::Null, Bound::Null);
    }
    let value = |bound: &Precision<ScalarValue>| match bound.get_value() {
        Some(value) if !value.is_null() => Bound::Value(value.clone()),
        _ => Bound::Unknown,
    };
    let (low, high) = (value(&column.min_value), value(&column.max_value));
    let options = key.expr.options;
    let (first, last) = if options.descending {
        (high, low)
    } else {
        (low, high)
    };
    // Rows of NULLs, or rows that may be, come first or last.
    let may_have_nulls = nulls != Some(0);
    match (may_have_nulls, options.nulls_first) {
        (true, true) => (Bound::Null, last),
        (true, false) => (first, Bound::Null),
        (false, _) => (first, last),
    }
}

/// How many of `keys` order the last row of a group of `before` bounds at or before the first row
/// of the next group, of `after` bounds.
///
/// The rows compare as their first key, then, where that is equal, their next, and so on. A key
/// whose bounds part the two groups proves the order of all keys; a key whose bounds meet passes
/// the comparison on to the next key; a key whose bounds overlap or are unknown ends the prefix.
fn ordered_prefix(before: &[(Bound, Bound)], after: &[(Bound, Bound)], keys: &[SortKey]) -> usize {
    for (index, ((_, last), (first, _))) in before.iter().zip(after).enumerate() {
        match compare(last, first, keys[index].expr.options) {
            Some(Ordering::Less) => return keys.len(),
            Some(Ordering::Equal) => {}
            Some(Ordering::Greater) | None => return index,
        }
    }
    keys.len()
}

/// The order of bounds `a` and `b` under `options`; `None` if either is unknown or they do not
/// compare.
fn compare(a: &Bound, b: &Bound, options: SortOptions) -> Option<Ordering> {
    let nulls = if options.nulls_first {
        Ordering::Less
    } else {
        Ordering::Greater
    };
    match (a, b) {
        (Bound::Unknown, _) | (_, Bound::Unknown) => None,
        (Bound::Null, Bound::Null) => Some(Ordering::Equal),
        (Bound::Null, Bound::Value(_)) => Some(nulls),
        (Bound::Value(_), Bound::Null) => Some(nulls.reverse()),
        (Bound::Value(a), Bound::Value(b)) => {
            let order = a.partial_cmp(b)?;
            Some(if options.descending {
                order.reverse()
            } else {
                order
            })
        }
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::arrow::array::{
        ArrayRef, Float64Array, Int32Array, Int64Array, RecordBatch, StringArray, StructArray,
    };
    use datafusion::arrow::datatypes::Fields;
    use datafusion::parquet::arrow::ArrowWriter;
    use datafusion::parquet::file::metadata::ParquetMetaDataReader;
    use datafusion::parquet::file::properties::{EnabledStatistics, WriterProperties};

    use super::*;

    fn key(column_idx: i32, descending: bool, nulls_first: bool) -> SortingColumn {
        SortingColumn {
            column_idx,
            descending,
            nulls_first,
        }
    }

    /// The metadata of a file of `groups`, one row group each, that declares `sorting` for
    /// every group (or the group's own, where it has one).
    fn file(
        groups: &[RecordBatch],
        sorting: &[SortingColumn],
        per_group: &[Option<Vec<SortingColumn>>],
        statistics: EnabledStatistics,
    ) -> ParquetMetaData {
        let mut buffer = vec![];
        let schema = groups[0].schema();
        let properties = |group: usize| {
            let sorting = per_group
                .get(group)
                .cloned()
                .unwrap_or_else(|| Some(sorting.to_vec()));
            WriterProperties::builder()
                .set_sorting_columns(sorting)
                .set_statistics_enabled(statistics)
                .build()
        };
        // A writer takes the sorting columns of its properties for each group: write each
        // group with its own and stitch the groups' metadata into one file's.
        let mut row_groups = vec![];
        let mut file_metadata = None;
        for (index, group) in groups.iter().enumerate() {
            buffer.clear();
            let mut writer =
                ArrowWriter::try_new(&mut buffer, Arc::clone(&schema), Some(properties(index)))
                    .unwrap();
            writer.write(group).unwrap();
            writer.close().unwrap();
            let metadata = ParquetMetaDataReader::new()
                .parse_and_finish(&bytes::Bytes::from(buffer.clone()))
                .unwrap();
            row_groups.extend(metadata.row_groups().iter().cloned());
            file_metadata.get_or_insert_with(|| metadata.file_metadata().clone());
        }
        ParquetMetaDataBuilder::new(file_metadata.unwrap())
            .set_row_groups(row_groups)
            .build()
    }

    /// A row group whose columns are nullable whether or not it has nulls, as a writer's are.
    fn batch(columns: Vec<(&str, ArrayRef)>) -> RecordBatch {
        RecordBatch::try_from_iter_with_nullable(
            columns.into_iter().map(|(name, array)| (name, array, true)),
        )
        .unwrap()
    }

    fn ints(values: &[Option<i64>]) -> RecordBatch {
        batch(vec![("k", Arc::new(Int64Array::from(values.to_vec())))])
    }

    fn ordering(metadata: &ParquetMetaData, schema: &RecordBatch) -> Option<String> {
        proven_file_ordering(metadata, &schema.schema())
            .unwrap()
            .map(|ordering| ordering.to_string())
    }

    const ASC: SortingColumn = SortingColumn {
        column_idx: 0,
        descending: false,
        nulls_first: false,
    };

    #[test]
    fn row_groups_in_order_prove_the_files_order() {
        let groups = [ints(&[Some(1), Some(2)]), ints(&[Some(7), Some(8)])];
        let metadata = file(&groups, &[ASC], &[], EnabledStatistics::Chunk);
        assert_eq!(
            ordering(&metadata, &groups[0]).as_deref(),
            Some("k@0 ASC NULLS LAST")
        );
    }

    #[test]
    fn sorted_row_groups_out_of_order_prove_nothing() {
        // Each group is sorted, as its sorting columns declare; the file is not.
        let groups = [ints(&[Some(7), Some(8)]), ints(&[Some(1), Some(2)])];
        let metadata = file(&groups, &[ASC], &[], EnabledStatistics::Chunk);
        assert_eq!(ordering(&metadata, &groups[0]), None);
    }

    #[test]
    fn row_groups_that_meet_at_a_value_stay_ordered() {
        let groups = [ints(&[Some(1), Some(5)]), ints(&[Some(5), Some(9)])];
        let metadata = file(&groups, &[ASC], &[], EnabledStatistics::Chunk);
        assert!(ordering(&metadata, &groups[0]).is_some());
        let groups = [ints(&[Some(1), Some(6)]), ints(&[Some(5), Some(9)])];
        let metadata = file(&groups, &[ASC], &[], EnabledStatistics::Chunk);
        assert_eq!(ordering(&metadata, &groups[0]), None);
    }

    #[test]
    fn a_descending_file_is_ordered_by_its_maxima() {
        let descending = key(0, true, false);
        let groups = [ints(&[Some(9), Some(5)]), ints(&[Some(4), Some(1)])];
        let metadata = file(
            &groups,
            std::slice::from_ref(&descending),
            &[],
            EnabledStatistics::Chunk,
        );
        assert_eq!(
            ordering(&metadata, &groups[0]).as_deref(),
            Some("k@0 DESC NULLS LAST")
        );
        let groups = [ints(&[Some(4), Some(1)]), ints(&[Some(9), Some(5)])];
        let metadata = file(
            &groups,
            std::slice::from_ref(&descending),
            &[],
            EnabledStatistics::Chunk,
        );
        assert_eq!(ordering(&metadata, &groups[0]), None);
    }

    #[test]
    fn nulls_must_sit_where_the_order_places_them() {
        let nulls_last = ASC;
        let nulls_first = key(0, false, true);
        // NULLs last: only the last group may hold them.
        let groups = [ints(&[Some(1), Some(2)]), ints(&[Some(3), None])];
        let metadata = file(
            &groups,
            std::slice::from_ref(&nulls_last),
            &[],
            EnabledStatistics::Chunk,
        );
        assert!(ordering(&metadata, &groups[0]).is_some());
        let groups = [ints(&[Some(1), None]), ints(&[Some(3), Some(4)])];
        let metadata = file(
            &groups,
            std::slice::from_ref(&nulls_last),
            &[],
            EnabledStatistics::Chunk,
        );
        assert_eq!(ordering(&metadata, &groups[0]), None);
        // Groups of only NULLs end a file whose NULLs come last.
        let groups = [ints(&[Some(1), None]), ints(&[None, None])];
        let metadata = file(
            &groups,
            std::slice::from_ref(&nulls_last),
            &[],
            EnabledStatistics::Chunk,
        );
        assert!(ordering(&metadata, &groups[0]).is_some());
        // NULLs first: only the first group may hold them.
        let groups = [ints(&[None, Some(1)]), ints(&[Some(3), Some(4)])];
        let metadata = file(
            &groups,
            std::slice::from_ref(&nulls_first),
            &[],
            EnabledStatistics::Chunk,
        );
        assert_eq!(ordering(&metadata, &groups[0]).as_deref(), Some("k@0 ASC"));
        let groups = [ints(&[Some(1), Some(2)]), ints(&[None, Some(3)])];
        let metadata = file(
            &groups,
            std::slice::from_ref(&nulls_first),
            &[],
            EnabledStatistics::Chunk,
        );
        assert_eq!(ordering(&metadata, &groups[0]), None);
    }

    #[test]
    fn later_keys_hold_only_where_earlier_keys_tie() {
        let pairs = |a: &[i32], b: &[i32]| {
            batch(vec![
                ("a", Arc::new(Int32Array::from(a.to_vec())) as ArrayRef),
                ("b", Arc::new(Int32Array::from(b.to_vec()))),
            ])
        };
        let keys = [key(0, false, false), key(1, false, false)];
        // Parted by `a`: both keys hold.
        let groups = [pairs(&[1, 2], &[5, 9]), pairs(&[3, 3], &[0, 1])];
        let metadata = file(&groups, &keys, &[], EnabledStatistics::Chunk);
        assert_eq!(
            ordering(&metadata, &groups[0]).as_deref(),
            Some("a@0 ASC NULLS LAST, b@1 ASC NULLS LAST")
        );
        // Meeting at `a` = 2, where every `b` of the first group is at most every `b` of the
        // second.
        let groups = [pairs(&[1, 2], &[5, 6]), pairs(&[2, 3], &[7, 8])];
        let metadata = file(&groups, &keys, &[], EnabledStatistics::Chunk);
        assert_eq!(
            ordering(&metadata, &groups[0]).as_deref(),
            Some("a@0 ASC NULLS LAST, b@1 ASC NULLS LAST")
        );
        // Meeting at `a` = 2, not ordered by `b` there: only `a` holds.
        let groups = [pairs(&[1, 2], &[5, 9]), pairs(&[2, 3], &[0, 1])];
        let metadata = file(&groups, &keys, &[], EnabledStatistics::Chunk);
        assert_eq!(
            ordering(&metadata, &groups[0]).as_deref(),
            Some("a@0 ASC NULLS LAST")
        );
        // Ordered by `b` where `a` = 2 (6 then 6), but a group's statistics cannot tell its `b`
        // at `a` = 2 from its `b` elsewhere (0 at `a` = 3): only `a` is proven.
        let groups = [pairs(&[1, 2], &[5, 6]), pairs(&[2, 3], &[6, 0])];
        let metadata = file(&groups, &keys, &[], EnabledStatistics::Chunk);
        assert_eq!(
            ordering(&metadata, &groups[0]).as_deref(),
            Some("a@0 ASC NULLS LAST")
        );
    }

    #[test]
    fn groups_must_declare_the_keys() {
        let groups = [ints(&[Some(1), Some(2)]), ints(&[Some(7), Some(8)])];
        let metadata = file(&groups, &[ASC], &[None, None], EnabledStatistics::Chunk);
        assert_eq!(ordering(&metadata, &groups[0]), None);
        let metadata = file(
            &groups,
            &[ASC],
            &[Some(vec![ASC]), None],
            EnabledStatistics::Chunk,
        );
        assert_eq!(ordering(&metadata, &groups[0]), None);
        let metadata = file(
            &groups,
            &[ASC],
            &[Some(vec![ASC]), Some(vec![key(0, true, false)])],
            EnabledStatistics::Chunk,
        );
        assert_eq!(ordering(&metadata, &groups[0]), None);
    }

    #[test]
    fn a_single_group_needs_no_statistics_but_several_do() {
        let groups = [ints(&[Some(1), Some(2)])];
        let metadata = file(&groups, &[ASC], &[], EnabledStatistics::None);
        assert!(ordering(&metadata, &groups[0]).is_some());
        let groups = [ints(&[Some(1), Some(2)]), ints(&[Some(7), Some(8)])];
        let metadata = file(&groups, &[ASC], &[], EnabledStatistics::None);
        assert_eq!(ordering(&metadata, &groups[0]), None);
    }

    #[test]
    fn floating_point_keys_prove_nothing() {
        // Statistics leave NaN out, and a sort places it last.
        let groups = [
            batch(vec![(
                "k",
                Arc::new(Float64Array::from(vec![1.0, f64::NAN])) as ArrayRef,
            )]),
            batch(vec![("k", Arc::new(Float64Array::from(vec![2.0, 3.0])))]),
        ];
        let metadata = file(&groups, &[ASC], &[], EnabledStatistics::Chunk);
        assert_eq!(ordering(&metadata, &groups[0]), None);
    }

    #[test]
    fn keys_end_at_the_first_column_the_table_cannot_order_by() {
        let groups = [batch(vec![
            ("x", Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef),
            ("k", Arc::new(Int64Array::from(vec![1, 2]))),
        ])];
        let keys = [key(0, false, false), key(1, false, false)];
        let metadata = file(&groups, &keys, &[], EnabledStatistics::Chunk);
        // The table has no `x`: `k` alone is not the file's order.
        let table = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, true)]));
        assert!(proven_file_ordering(&metadata, &table).unwrap().is_none());
        // The table reads `x` as text, which orders "10" before "9".
        let table = Arc::new(Schema::new(vec![
            Field::new("x", DataType::Utf8, true),
            Field::new("k", DataType::Int64, true),
        ]));
        assert!(proven_file_ordering(&metadata, &table).unwrap().is_none());
        // A wider integer keeps the order.
        let table = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, true),
            Field::new("x", DataType::Int64, true),
        ]));
        assert_eq!(
            proven_file_ordering(&metadata, &table)
                .unwrap()
                .map(|ordering| ordering.to_string())
                .as_deref(),
            Some("x@1 ASC NULLS LAST, k@0 ASC NULLS LAST")
        );
    }

    #[test]
    fn a_nested_leaf_is_not_a_column() {
        // The leaf `s.k` shares its name with the table's top-level `k`.
        let inner = Fields::from(vec![Field::new("k", DataType::Int64, true)]);
        let groups = [batch(vec![
            (
                "s",
                Arc::new(StructArray::new(
                    inner,
                    vec![Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef],
                    None,
                )) as ArrayRef,
            ),
            ("k", Arc::new(Int64Array::from(vec![2, 1]))),
        ])];
        let metadata = file(
            &groups,
            &[key(0, false, false)],
            &[],
            EnabledStatistics::Chunk,
        );
        assert_eq!(ordering(&metadata, &groups[0]), None);
    }

    #[test]
    fn text_orders_by_its_bytes() {
        let text = |values: &[&str]| {
            batch(vec![(
                "k",
                Arc::new(StringArray::from(values.to_vec())) as ArrayRef,
            )])
        };
        let groups = [text(&["apple", "banana"]), text(&["cherry", "date"])];
        let metadata = file(&groups, &[ASC], &[], EnabledStatistics::Chunk);
        assert!(ordering(&metadata, &groups[0]).is_some());
        let groups = [text(&["b", "c"]), text(&["a", "d"])];
        let metadata = file(&groups, &[ASC], &[], EnabledStatistics::Chunk);
        assert_eq!(ordering(&metadata, &groups[0]), None);
    }
}
