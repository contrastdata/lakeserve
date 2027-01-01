use std::sync::Arc;

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::{DataType, FieldRef, Fields, Schema};
use datafusion_common::Result;

use crate::array::record_batch::cast_record_batch_positionally;

pub fn record_batch_has_views(batch: &RecordBatch) -> bool {
    batch
        .schema()
        .fields()
        .iter()
        .any(|field| data_type_has_views(field.data_type()))
}

fn data_type_has_views(data_type: &DataType) -> bool {
    match data_type {
        DataType::Utf8View
        | DataType::BinaryView
        | DataType::ListView(_)
        | DataType::LargeListView(_) => true,

        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::FixedSizeList(field, _)
        | DataType::Map(field, _) => data_type_has_views(field.data_type()),

        DataType::Struct(fields) => fields
            .iter()
            .any(|field| data_type_has_views(field.data_type())),

        DataType::Union(fields, _) => fields
            .iter()
            .any(|(_, field)| data_type_has_views(field.data_type())),

        DataType::Dictionary(_, value_type) => data_type_has_views(value_type),

        DataType::RunEndEncoded(_, values) => data_type_has_views(values.data_type()),

        _ => false,
    }
}

pub fn normalize_record_batch(
    batch: &RecordBatch,
    utf8_and_binary_to_large: bool,
    large_to_utf8_and_binary: bool,
) -> Result<RecordBatch> {
    let schema = Arc::new(normalize_schema(
        batch.schema().as_ref(),
        utf8_and_binary_to_large,
        large_to_utf8_and_binary,
    ));
    if schema.as_ref() == batch.schema().as_ref() {
        Ok(batch.clone())
    } else {
        cast_record_batch_positionally(batch.clone(), schema)
    }
}

pub(crate) fn normalize_schema(
    schema: &Schema,
    utf8_and_binary_to_large: bool,
    large_to_utf8_and_binary: bool,
) -> Schema {
    Schema::new_with_metadata(
        schema
            .fields()
            .iter()
            .map(|field| {
                normalize_field_with_options(
                    field,
                    utf8_and_binary_to_large,
                    large_to_utf8_and_binary,
                )
            })
            .collect::<Vec<_>>(),
        schema.metadata().clone(),
    )
}

pub(crate) fn normalize_field_with_options(
    field: &FieldRef,
    utf8_and_binary_to_large: bool,
    large_to_utf8_and_binary: bool,
) -> FieldRef {
    Arc::new(field.as_ref().clone().with_data_type(normalize_data_type(
        field.data_type(),
        utf8_and_binary_to_large,
        large_to_utf8_and_binary,
    )))
}

pub(crate) fn normalize_data_type(
    data_type: &DataType,
    utf8_and_binary_to_large: bool,
    large_to_utf8_and_binary: bool,
) -> DataType {
    match data_type {
        DataType::Binary | DataType::BinaryView if utf8_and_binary_to_large => {
            DataType::LargeBinary
        }
        DataType::Utf8 | DataType::Utf8View if utf8_and_binary_to_large => DataType::LargeUtf8,
        DataType::LargeBinary if large_to_utf8_and_binary => DataType::Binary,
        DataType::LargeUtf8 if large_to_utf8_and_binary => DataType::Utf8,
        DataType::BinaryView => DataType::Binary,
        DataType::Utf8View => DataType::Utf8,
        DataType::List(field) => DataType::List(normalize_field_with_options(
            field,
            utf8_and_binary_to_large,
            large_to_utf8_and_binary,
        )),
        DataType::ListView(field) => DataType::List(normalize_field_with_options(
            field,
            utf8_and_binary_to_large,
            large_to_utf8_and_binary,
        )),
        DataType::FixedSizeList(field, size) => DataType::FixedSizeList(
            normalize_field_with_options(field, utf8_and_binary_to_large, large_to_utf8_and_binary),
            *size,
        ),
        DataType::LargeList(field) => DataType::LargeList(normalize_field_with_options(
            field,
            utf8_and_binary_to_large,
            large_to_utf8_and_binary,
        )),
        DataType::LargeListView(field) => DataType::LargeList(normalize_field_with_options(
            field,
            utf8_and_binary_to_large,
            large_to_utf8_and_binary,
        )),
        DataType::Struct(fields) => DataType::Struct(
            fields
                .iter()
                .map(|field| {
                    normalize_field_with_options(
                        field,
                        utf8_and_binary_to_large,
                        large_to_utf8_and_binary,
                    )
                })
                .collect(),
        ),
        DataType::Dictionary(_, value) => {
            normalize_data_type(value, utf8_and_binary_to_large, large_to_utf8_and_binary)
        }
        DataType::Map(field, sorted) => DataType::Map(
            normalize_field_with_options(field, utf8_and_binary_to_large, large_to_utf8_and_binary),
            *sorted,
        ),
        DataType::RunEndEncoded(_, values) => normalize_data_type(
            values.data_type(),
            utf8_and_binary_to_large,
            large_to_utf8_and_binary,
        ),
        _ => data_type.clone(),
    }
}

/// `data_type` with values that may be null where they may be in it or in `other`, which has the
/// same shape.
pub fn with_nulls_of(data_type: &DataType, other: &DataType) -> DataType {
    let merged = |field: &FieldRef, other: &FieldRef| -> FieldRef {
        let data_type = with_nulls_of(field.data_type(), other.data_type());
        let nullable = field.is_nullable() || other.is_nullable();
        let field = field.as_ref().clone().with_data_type(data_type);
        Arc::new(field.with_nullable(nullable))
    };
    match (data_type, other) {
        (DataType::List(field), DataType::List(other)) => DataType::List(merged(field, other)),
        (DataType::LargeList(field), DataType::LargeList(other)) => {
            DataType::LargeList(merged(field, other))
        }
        (DataType::Struct(fields), DataType::Struct(others)) if fields.len() == others.len() => {
            let fields = fields.iter().zip(others);
            DataType::Struct(fields.map(|(field, other)| merged(field, other)).collect())
        }
        (DataType::Map(entries, sorted), DataType::Map(others, _)) => {
            DataType::Map(merged(entries, others), *sorted)
        }
        _ => data_type.clone(),
    }
}

/// `data_type` with values that may be null wherever it holds any.
pub fn with_nullable_values(data_type: &DataType) -> DataType {
    let values = |field: &FieldRef| -> FieldRef {
        let data_type = with_nullable_values(field.data_type());
        let field = field.as_ref().clone().with_data_type(data_type);
        Arc::new(field.with_nullable(true))
    };
    match data_type {
        DataType::List(field) => DataType::List(values(field)),
        DataType::LargeList(field) => DataType::LargeList(values(field)),
        DataType::ListView(field) => DataType::ListView(values(field)),
        DataType::LargeListView(field) => DataType::LargeListView(values(field)),
        DataType::FixedSizeList(field, size) => DataType::FixedSizeList(values(field), *size),
        DataType::Struct(fields) => DataType::Struct(fields.iter().map(values).collect()),
        DataType::Map(entries, sorted) => match entries.data_type() {
            // The entries and keys of a map are never null.
            DataType::Struct(fields) if fields.len() == 2 => {
                let fields = Fields::from(vec![Arc::clone(&fields[0]), values(&fields[1])]);
                let entries = entries.as_ref().clone();
                DataType::Map(
                    Arc::new(entries.with_data_type(DataType::Struct(fields))),
                    *sorted,
                )
            }
            _ => data_type.clone(),
        },
        _ => data_type.clone(),
    }
}
