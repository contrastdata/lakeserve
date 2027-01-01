//! The `entries` and `all_entries` metadata tables: the entries of manifests, with their status
//! and lineage, and the content files they are of.

use std::sync::Arc;

use datafusion::arrow::array::{
    ArrayRef, Int32Array, Int64Array, RecordBatch, RecordBatchOptions, StructArray,
};
use datafusion::arrow::datatypes::{DataType, Field, Fields, Schema as ArrowSchema, SchemaRef};
use datafusion::common::{Result, internal_err};

use super::files::{self, FilesProjection};
use crate::spec::{ManifestEntry, ManifestStatus, TableMetadata};

const READABLE_METRICS: &str = "readable_metrics";

pub(super) fn schema(metadata: &TableMetadata) -> Result<SchemaRef> {
    let files = files::schema(metadata)?;
    // The columns of `files` are fields of `data_file`, other than the last.
    let (metrics, file): (Vec<_>, Vec<_>) = files
        .fields()
        .iter()
        .cloned()
        .partition(|field| field.name() == READABLE_METRICS);
    let mut fields = vec![
        Arc::new(Field::new("status", DataType::Int32, false)),
        Arc::new(Field::new("snapshot_id", DataType::Int64, true)),
        Arc::new(Field::new("sequence_number", DataType::Int64, true)),
        Arc::new(Field::new("file_sequence_number", DataType::Int64, true)),
        Arc::new(Field::new(
            "data_file",
            DataType::Struct(Fields::from(file)),
            false,
        )),
    ];
    fields.extend(metrics);
    Ok(Arc::new(ArrowSchema::new(fields)))
}

/// The columns of a schema that [`schema`] has, for the entries of manifests.
pub(crate) struct EntriesProjection<'a> {
    schema: SchemaRef,
    /// The fields of `data_file`, if that is a column.
    file: Option<FilesProjection<'a>>,
    /// The column `readable_metrics`, if there is one.
    metrics: Option<FilesProjection<'a>>,
}

impl<'a> EntriesProjection<'a> {
    pub(super) fn try_new(metadata: &'a TableMetadata, schema: SchemaRef) -> Result<Self> {
        let files =
            |fields: Fields| FilesProjection::try_new(metadata, Arc::new(ArrowSchema::new(fields)));
        let (mut file, mut metrics) = (None, None);
        for field in schema.fields() {
            if let DataType::Struct(fields) = field.data_type() {
                if field.name() == READABLE_METRICS {
                    metrics = Some(files(Fields::from(vec![Arc::clone(field)]))?);
                } else {
                    file = Some(files(fields.clone())?);
                }
            }
        }
        Ok(Self {
            schema,
            file,
            metrics,
        })
    }

    pub(super) fn batch(&self, entries: &[ManifestEntry]) -> Result<RecordBatch> {
        let files = entries
            .iter()
            .map(|entry| &entry.data_file)
            .collect::<Vec<_>>();
        let longs = |value: fn(&ManifestEntry) -> Option<i64>| -> ArrayRef {
            Arc::new(Int64Array::from_iter(entries.iter().map(value)))
        };
        let columns = self
            .schema
            .fields()
            .iter()
            .map(|field| {
                Ok(match (field.name().as_str(), &self.file, &self.metrics) {
                    ("status", ..) => Arc::new(Int32Array::from_iter_values(
                        entries.iter().map(|entry| status_code(entry.status)),
                    )),
                    ("snapshot_id", ..) => longs(|entry| entry.snapshot_id),
                    ("sequence_number", ..) => longs(|entry| entry.sequence_number),
                    ("file_sequence_number", ..) => longs(|entry| entry.file_sequence_number),
                    ("data_file", Some(file), _) => {
                        Arc::new(StructArray::from(file.batch(&files)?)) as ArrayRef
                    }
                    (READABLE_METRICS, _, Some(metrics)) => {
                        Arc::clone(metrics.batch(&files)?.column(0))
                    }
                    (name, ..) => {
                        return internal_err!("unknown Iceberg manifest entry column {name}");
                    }
                })
            })
            .collect::<Result<Vec<_>>>()?;
        RecordBatch::try_new_with_options(
            Arc::clone(&self.schema),
            columns,
            &RecordBatchOptions::new().with_row_count(Some(entries.len())),
        )
        .map_err(Into::into)
    }
}

/// The number that manifests store for `status`.
fn status_code(status: ManifestStatus) -> i32 {
    match status {
        ManifestStatus::Existing => 0,
        ManifestStatus::Added => 1,
        ManifestStatus::Deleted => 2,
    }
}
