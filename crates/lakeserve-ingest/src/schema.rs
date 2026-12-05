//! Fitting batches to a table's schema, by column name.
//!
//! An append is fitted when it arrives, so that what the journal holds matched the table at
//! that time. A journaled batch is fitted again when it is published, in case the table changed
//! in between.

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, LargeListArray, ListArray, MapArray, RecordBatch, RecordBatchOptions,
    StructArray, new_null_array,
};
use arrow::compute::{CastOptions, cast_with_options};
use arrow::datatypes::{DataType, Field, Fields, SchemaRef, TimeUnit};

/// What to do with a column that the batch has and the table does not.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Unknown {
    /// An append names a column the table lacks: an error.
    Reject,
    /// The table dropped the column after the batch was journaled: leave it out.
    Drop,
}

/// A batch fitted to a table's schema.
#[derive(Debug)]
pub(crate) struct Fitted {
    pub(crate) batch: RecordBatch,
    /// Columns of the batch that were left out, at any depth.
    pub(crate) dropped: u64,
}

/// Fits `batch` to `target`: columns are matched by exact name at every level of nesting, a
/// column the batch lacks is null when the table allows it, and a type is converted only when
/// no value can change (wider integers and decimals, `float` to `double`, the string and binary
/// encodings, finer timestamps). The error says which column does not fit, and why.
pub(crate) fn fit(
    batch: &RecordBatch,
    target: &SchemaRef,
    unknown: Unknown,
) -> Result<Fitted, String> {
    let source = batch.schema();
    let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    if source.fields() == target.fields() {
        let batch =
            RecordBatch::try_new_with_options(target.clone(), batch.columns().to_vec(), &options)
                .map_err(|e| e.to_string())?;
        return Ok(Fitted { batch, dropped: 0 });
    }
    let mut dropped = 0;
    let columns = fit_children(
        source.fields(),
        batch.columns(),
        target.fields(),
        batch.num_rows(),
        unknown,
        "",
        &mut dropped,
    )?;
    for (column, field) in columns.iter().zip(target.fields()) {
        if !field.is_nullable() && column.null_count() > 0 {
            return Err(format!(
                "column `{}` is required, and {} of its values are null",
                field.name(),
                column.null_count()
            ));
        }
    }
    let batch = RecordBatch::try_new_with_options(target.clone(), columns, &options)
        .map_err(|e| e.to_string())?;
    Ok(Fitted { batch, dropped })
}

fn fit_children(
    source: &Fields,
    columns: &[ArrayRef],
    target: &Fields,
    rows: usize,
    unknown: Unknown,
    parent: &str,
    dropped: &mut u64,
) -> Result<Vec<ArrayRef>, String> {
    for (i, field) in source.iter().enumerate() {
        let path = join(parent, field.name());
        if source[..i].iter().any(|f| f.name() == field.name()) {
            return Err(format!("column `{path}` appears twice"));
        }
        if !target.iter().any(|f| f.name() == field.name()) {
            match unknown {
                Unknown::Reject => {
                    let known: Vec<&str> = target.iter().map(|f| f.name().as_str()).collect();
                    return Err(format!(
                        "the table has no column `{path}`; its columns are {}",
                        known.join(", ")
                    ));
                }
                Unknown::Drop => *dropped += 1,
            }
        }
    }
    target
        .iter()
        .map(|field| {
            let path = join(parent, field.name());
            match source.iter().position(|f| f.name() == field.name()) {
                Some(i) => fit_array(&columns[i], field, unknown, &path, dropped),
                None if field.is_nullable() => Ok(new_null_array(field.data_type(), rows)),
                None => Err(format!("column `{path}` is required and missing")),
            }
        })
        .collect()
}

fn join(parent: &str, name: &str) -> String {
    if parent.is_empty() {
        name.to_string()
    } else {
        format!("{parent}.{name}")
    }
}

fn fit_array(
    array: &ArrayRef,
    field: &Field,
    unknown: Unknown,
    path: &str,
    dropped: &mut u64,
) -> Result<ArrayRef, String> {
    let (from, to) = (array.data_type(), field.data_type());
    if from == to {
        return Ok(array.clone());
    }
    let invalid = |error: arrow::error::ArrowError| format!("column `{path}`: {error}");
    match (from, to) {
        (DataType::Struct(source), DataType::Struct(target)) => {
            let array = array.as_struct();
            let children = fit_children(
                source,
                array.columns(),
                target,
                array.len(),
                unknown,
                path,
                dropped,
            )?;
            let fitted = StructArray::try_new_with_length(
                target.clone(),
                children,
                array.nulls().cloned(),
                array.len(),
            )
            .map_err(invalid)?;
            Ok(Arc::new(fitted))
        }
        (DataType::List(_), DataType::List(element)) => {
            let array = array.as_list::<i32>();
            let values = fit_array(array.values(), element, unknown, path, dropped)?;
            let fitted = ListArray::try_new(
                element.clone(),
                array.offsets().clone(),
                values,
                array.nulls().cloned(),
            )
            .map_err(invalid)?;
            Ok(Arc::new(fitted))
        }
        (DataType::LargeList(_), DataType::LargeList(element)) => {
            let array = array.as_list::<i64>();
            let values = fit_array(array.values(), element, unknown, path, dropped)?;
            let fitted = LargeListArray::try_new(
                element.clone(),
                array.offsets().clone(),
                values,
                array.nulls().cloned(),
            )
            .map_err(invalid)?;
            Ok(Arc::new(fitted))
        }
        (DataType::Map(_, _), DataType::Map(entries, sorted)) => {
            let DataType::Struct(entry_fields) = entries.data_type() else {
                return Err(format!(
                    "column `{path}`: the table's map type has no entries"
                ));
            };
            let [key_field, value_field] = &entry_fields[..] else {
                return Err(format!(
                    "column `{path}`: the table's map type has no key and value"
                ));
            };
            let array = array.as_map();
            let keys = fit_array(array.keys(), key_field, unknown, path, dropped)?;
            let values = fit_array(array.values(), value_field, unknown, path, dropped)?;
            let entry_array = StructArray::try_new(entry_fields.clone(), vec![keys, values], None)
                .map_err(invalid)?;
            let fitted = MapArray::try_new(
                entries.clone(),
                array.offsets().clone(),
                entry_array,
                array.nulls().cloned(),
                *sorted,
            )
            .map_err(invalid)?;
            Ok(Arc::new(fitted))
        }
        _ if widens(from, to) => {
            let options = CastOptions {
                safe: false,
                ..CastOptions::default()
            };
            cast_with_options(array, to, &options).map_err(invalid)
        }
        _ => Err(format!(
            "column `{path}` has type {from}, and the table's column has type {to}"
        )),
    }
}

/// Whether every value of `from` is a value of `to`.
fn widens(from: &DataType, to: &DataType) -> bool {
    use DataType::*;
    match (from, to) {
        (Null, _) => true,
        (Int8, Int16 | Int32 | Int64) | (Int16, Int32 | Int64) | (Int32, Int64) => true,
        (UInt8, UInt16 | UInt32 | UInt64 | Int16 | Int32 | Int64)
        | (UInt16, UInt32 | UInt64 | Int32 | Int64)
        | (UInt32, UInt64 | Int64) => true,
        (Float16, Float32 | Float64) | (Float32, Float64) => true,
        (Utf8 | LargeUtf8 | Utf8View, Utf8 | LargeUtf8 | Utf8View) => true,
        (
            Binary | LargeBinary | BinaryView | FixedSizeBinary(_),
            Binary | LargeBinary | BinaryView,
        ) => true,
        (Decimal128(p1, s1), Decimal128(p2, s2) | Decimal256(p2, s2)) => s1 == s2 && p1 <= p2,
        (Timestamp(from_unit, from_zone), Timestamp(to_unit, to_zone)) => {
            unit_rank(from_unit) <= unit_rank(to_unit) && from_zone.is_some() == to_zone.is_some()
        }
        (Time32(_), Time64(_)) => true,
        (Time32(from_unit), Time32(to_unit)) | (Time64(from_unit), Time64(to_unit)) => {
            unit_rank(from_unit) <= unit_rank(to_unit)
        }
        (Dictionary(_, value), to) => value.as_ref() == to || widens(value, to),
        _ => false,
    }
}

fn unit_rank(unit: &TimeUnit) -> u8 {
    match unit {
        TimeUnit::Second => 0,
        TimeUnit::Millisecond => 1,
        TimeUnit::Microsecond => 2,
        TimeUnit::Nanosecond => 3,
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use arrow::array::{
        DictionaryArray, Int32Array, Int64Array, LargeStringArray, StringArray,
        TimestampMillisecondArray, UInt64Array,
    };
    use arrow::datatypes::{Int32Type, Int64Type, Schema, TimestampMicrosecondType};

    use super::*;

    fn schema(fields: Vec<Field>) -> SchemaRef {
        Arc::new(Schema::new(fields))
    }

    fn batch(columns: Vec<(&str, ArrayRef, bool)>) -> RecordBatch {
        let fields = columns
            .iter()
            .map(|(name, array, nullable)| Field::new(*name, array.data_type().clone(), *nullable))
            .collect::<Vec<_>>();
        let arrays = columns.into_iter().map(|(_, array, _)| array).collect();
        RecordBatch::try_new(schema(fields), arrays).unwrap()
    }

    fn table() -> SchemaRef {
        schema(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
        ])
    }

    fn ids(values: &[i64]) -> ArrayRef {
        Arc::new(Int64Array::from(values.to_vec()))
    }

    fn names(values: &[Option<&str>]) -> ArrayRef {
        Arc::new(StringArray::from(values.to_vec()))
    }

    #[test]
    fn a_batch_of_the_table_schema_passes_unchanged() {
        let input = batch(vec![
            ("id", ids(&[1, 2]), false),
            ("name", names(&[Some("a"), None]), true),
        ]);
        let fitted = fit(&input, &table(), Unknown::Reject).unwrap();
        assert_eq!(fitted.batch, input);
        assert_eq!(fitted.dropped, 0);
    }

    #[test]
    fn columns_are_matched_by_name_and_missing_ones_are_null() {
        let reordered = batch(vec![
            ("name", names(&[Some("a"), None]), true),
            ("id", ids(&[1, 2]), true),
        ]);
        let fitted = fit(&reordered, &table(), Unknown::Reject).unwrap().batch;
        assert_eq!(fitted.schema(), table());
        assert_eq!(
            fitted.column(0).as_primitive::<Int64Type>().values(),
            &[1, 2]
        );

        let without_name = batch(vec![("id", ids(&[1, 2]), false)]);
        let fitted = fit(&without_name, &table(), Unknown::Reject).unwrap().batch;
        assert_eq!(fitted.column(1).null_count(), 2);

        let no_columns = RecordBatch::try_new_with_options(
            schema(vec![]),
            vec![],
            &RecordBatchOptions::new().with_row_count(Some(3)),
        )
        .unwrap();
        let optional = schema(vec![Field::new("name", DataType::Utf8, true)]);
        let fitted = fit(&no_columns, &optional, Unknown::Reject).unwrap().batch;
        assert_eq!((fitted.num_rows(), fitted.column(0).null_count()), (3, 3));
    }

    #[test]
    fn what_does_not_fit_is_named() {
        let cases = [
            (
                batch(vec![("name", names(&[Some("a")]), true)]),
                "column `id` is required and missing",
            ),
            (
                batch(vec![("id", ids(&[1]), false), ("extra", ids(&[1]), false)]),
                "the table has no column `extra`; its columns are id, name",
            ),
            (
                batch(vec![("id", names(&[Some("1")]), false)]),
                "column `id` has type Utf8, and the table's column has type Int64",
            ),
            (
                batch(vec![(
                    "id",
                    Arc::new(Int64Array::from(vec![Some(1), None, None])),
                    true,
                )]),
                "column `id` is required, and 2 of its values are null",
            ),
            (
                batch(vec![("id", Arc::new(UInt64Array::from(vec![1])), false)]),
                "column `id` has type UInt64, and the table's column has type Int64",
            ),
            (
                batch(vec![("ID", ids(&[1]), false)]),
                "the table has no column `ID`; its columns are id, name",
            ),
        ];
        for (input, message) in cases {
            assert_eq!(fit(&input, &table(), Unknown::Reject).unwrap_err(), message);
        }
    }

    #[test]
    fn types_widen_and_never_narrow() {
        let dictionary: DictionaryArray<Int32Type> =
            vec![Some("a"), None, Some("a")].into_iter().collect();
        let input = batch(vec![
            ("id", Arc::new(Int32Array::from(vec![1, 2, 3])), false),
            ("name", Arc::new(dictionary), true),
        ]);
        let fitted = fit(&input, &table(), Unknown::Reject).unwrap().batch;
        assert_eq!(fitted.schema(), table());
        assert_eq!(
            fitted.column(0).as_primitive::<Int64Type>().values(),
            &[1, 2, 3]
        );
        assert_eq!(fitted.column(1).as_string::<i32>().value(2), "a");

        let large = batch(vec![
            ("id", ids(&[1]), false),
            ("name", Arc::new(LargeStringArray::from(vec!["big"])), true),
        ]);
        let fitted = fit(&large, &table(), Unknown::Reject).unwrap().batch;
        assert_eq!(fitted.column(1).as_string::<i32>().value(0), "big");

        let narrow = schema(vec![Field::new("id", DataType::Int32, false)]);
        let wide = batch(vec![("id", ids(&[1]), false)]);
        assert!(fit(&wide, &narrow, Unknown::Reject).is_err());

        assert!(widens(
            &DataType::Decimal128(10, 2),
            &DataType::Decimal128(12, 2)
        ));
        assert!(!widens(
            &DataType::Decimal128(10, 2),
            &DataType::Decimal128(12, 3)
        ));
        assert!(!widens(
            &DataType::Decimal128(12, 2),
            &DataType::Decimal128(10, 2)
        ));
        assert!(!widens(&DataType::Float64, &DataType::Float32));
        assert!(!widens(&DataType::Utf8, &DataType::Int64));
    }

    #[test]
    fn timestamps_widen_within_their_kind() {
        let zoned = |unit| DataType::Timestamp(unit, Some("UTC".into()));
        let target = schema(vec![Field::new("at", zoned(TimeUnit::Microsecond), true)]);
        let millis = TimestampMillisecondArray::from(vec![1_500]).with_timezone("UTC");
        let input = batch(vec![("at", Arc::new(millis), true)]);
        let fitted = fit(&input, &target, Unknown::Reject).unwrap().batch;
        assert_eq!(
            fitted
                .column(0)
                .as_primitive::<TimestampMicrosecondType>()
                .value(0),
            1_500_000
        );

        let naive = batch(vec![(
            "at",
            Arc::new(TimestampMillisecondArray::from(vec![1_500])),
            true,
        )]);
        assert!(fit(&naive, &target, Unknown::Reject).is_err());
        assert!(!widens(
            &zoned(TimeUnit::Nanosecond),
            &zoned(TimeUnit::Microsecond)
        ));
    }

    #[test]
    fn a_dropped_column_is_left_out_only_when_asked() {
        let input = batch(vec![
            ("id", ids(&[1]), false),
            ("gone", ids(&[9]), false),
            ("name", names(&[Some("a")]), true),
        ]);
        assert!(fit(&input, &table(), Unknown::Reject).is_err());
        let fitted = fit(&input, &table(), Unknown::Drop).unwrap();
        assert_eq!(fitted.dropped, 1);
        assert_eq!(fitted.batch.schema(), table());
        assert_eq!(fitted.batch.column(1).as_string::<i32>().value(0), "a");
    }

    #[test]
    fn nested_columns_are_fitted_by_name() {
        let inner = |fields: Vec<Field>| DataType::Struct(Fields::from(fields));
        let target = schema(vec![
            Field::new(
                "attrs",
                inner(vec![
                    Field::new("a", DataType::Int64, true),
                    Field::new("b", DataType::Utf8, true),
                ]),
                true,
            ),
            Field::new(
                "tags",
                DataType::List(Arc::new(Field::new("element", DataType::Int64, true))),
                true,
            ),
        ]);
        let attrs = StructArray::try_new(
            Fields::from(vec![Field::new("a", DataType::Int32, true)]),
            vec![Arc::new(Int32Array::from(vec![Some(1), None]))],
            Some(vec![true, false].into()),
        )
        .unwrap();
        let tags =
            ListArray::from_iter_primitive::<Int32Type, _, _>([Some(vec![Some(1), Some(2)]), None]);
        let input = batch(vec![
            ("attrs", Arc::new(attrs), true),
            ("tags", Arc::new(tags), true),
        ]);
        let fitted = fit(&input, &target, Unknown::Reject).unwrap().batch;
        assert_eq!(fitted.schema(), target);
        let attrs = fitted.column(0).as_struct();
        assert!(attrs.is_null(1));
        assert_eq!(attrs.column(0).as_primitive::<Int64Type>().value(0), 1);
        assert_eq!(attrs.column(1).null_count(), 2);
        let tags = fitted.column(1).as_list::<i32>();
        assert_eq!(tags.value(0).as_primitive::<Int64Type>().values(), &[1, 2]);
        assert!(tags.is_null(1));

        let unknown_child = StructArray::try_new(
            Fields::from(vec![Field::new("c", DataType::Int32, true)]),
            vec![Arc::new(Int32Array::from(vec![1]))],
            None,
        )
        .unwrap();
        let input = batch(vec![("attrs", Arc::new(unknown_child), true)]);
        assert_eq!(
            fit(&input, &target, Unknown::Reject).unwrap_err(),
            "the table has no column `attrs.c`; its columns are a, b"
        );
        assert_eq!(fit(&input, &target, Unknown::Drop).unwrap().dropped, 1);
    }
}
