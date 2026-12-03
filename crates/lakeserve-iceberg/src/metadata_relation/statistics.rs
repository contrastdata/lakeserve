//! The `statistics` metadata table, one of Lakeserve's own: a row for each statistics file the
//! table's metadata lists for a snapshot, marking the one that the current snapshot's statistics
//! are, with the row changes since that its sketches don't reflect: those that tell when to run
//! `ANALYZE TABLE` again, and the groups of columns whose distinct combinations the file counts.

use std::sync::Arc;

use datafusion::arrow::array::builder::{Int64Builder, MapBuilder, MapFieldNames, StringBuilder};
use datafusion::arrow::array::{
    BooleanArray, Int32Array, Int64Array, MapArray, RecordBatch, StringArray,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
use datafusion::common::Result;

use crate::operations::statistics_file::{
    THETA_SKETCH_BLOB, listed_column_groups, snapshot_statistics_file, unreflected_rows,
};
use crate::spec::{StatisticsFile, TableMetadata};

pub(super) fn schema() -> Arc<ArrowSchema> {
    Arc::new(ArrowSchema::new(vec![
        Field::new("snapshot_id", DataType::Int64, false),
        Field::new("statistics_path", DataType::Utf8, false),
        Field::new("file_size_in_bytes", DataType::Int64, false),
        Field::new("columns", DataType::Int32, false),
        Field::new("current", DataType::Boolean, false),
        Field::new("unreflected_rows", DataType::Int64, true),
        Field::new("column_groups", column_groups_data_type(), false),
    ]))
}

/// The groups of columns that a file counts, as a map from the group's column names, joined by
/// commas in the order of their field IDs, to its count of distinct combinations.
fn column_groups_data_type() -> DataType {
    DataType::Map(
        Arc::new(Field::new(
            "entries",
            DataType::Struct(
                vec![
                    Arc::new(Field::new("key", DataType::Utf8, false)),
                    Arc::new(Field::new("value", DataType::Int64, false)),
                ]
                .into(),
            ),
            false,
        )),
        false,
    )
}

fn column_groups(metadata: &TableMetadata, files: &[&StatisticsFile]) -> Result<MapArray> {
    let field_names = MapFieldNames {
        entry: "entries".to_string(),
        key: "key".to_string(),
        value: "value".to_string(),
    };
    let mut builder = MapBuilder::new(Some(field_names), StringBuilder::new(), Int64Builder::new())
        .with_keys_field(Field::new("key", DataType::Utf8, false))
        .with_values_field(Field::new("value", DataType::Int64, false));
    // A column goes by its name in the current schema, else in the latest schema that has it,
    // else by its field ID.
    let name = |field_id: i32| {
        metadata
            .schemas
            .iter()
            .filter(|schema| schema.schema_id() == metadata.current_schema_id)
            .chain(metadata.schemas.iter().rev())
            .find_map(|schema| schema.field_by_id(field_id))
            .map_or_else(|| field_id.to_string(), |field| field.name.clone())
    };
    for file in files {
        for (fields, ndv) in listed_column_groups(file) {
            let names = fields.into_iter().map(name).collect::<Vec<_>>();
            builder.keys().append_value(names.join(","));
            builder
                .values()
                .append_value(i64::try_from(ndv).unwrap_or(i64::MAX));
        }
        builder.append(true)?;
    }
    Ok(builder.finish())
}

pub(super) fn batch(metadata: &TableMetadata) -> Result<RecordBatch> {
    let current = metadata.current_snapshot().and_then(|snapshot| {
        let id = snapshot.snapshot_id();
        Some((
            snapshot_statistics_file(metadata, id)?.snapshot_id,
            unreflected_rows(metadata, id)?,
        ))
    });
    let mut files = metadata.statistics.iter().collect::<Vec<_>>();
    files.sort_by_key(|file| file.snapshot_id);
    let unreflected = |snapshot_id: i64| match current {
        Some((id, rows)) if id == snapshot_id => Some(i64::try_from(rows).unwrap_or(i64::MAX)),
        _ => None,
    };
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from_iter_values(
                files.iter().map(|file| file.snapshot_id),
            )),
            Arc::new(StringArray::from_iter_values(
                files.iter().map(|file| file.statistics_path.as_str()),
            )),
            Arc::new(Int64Array::from_iter_values(
                files.iter().map(|file| file.file_size_in_bytes),
            )),
            Arc::new(Int32Array::from_iter_values(files.iter().map(|file| {
                file.blob_metadata
                    .iter()
                    .filter(|blob| blob.r#type == THETA_SKETCH_BLOB)
                    .count() as i32
            }))),
            Arc::new(BooleanArray::from_iter(files.iter().map(|file| {
                Some(current.is_some_and(|(id, _)| id == file.snapshot_id))
            }))),
            Arc::new(Int64Array::from_iter(
                files.iter().map(|file| unreflected(file.snapshot_id)),
            )),
            Arc::new(column_groups(metadata, &files)?),
        ],
    )
    .map_err(Into::into)
}
