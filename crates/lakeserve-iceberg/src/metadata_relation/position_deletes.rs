//! The `position_deletes` metadata table: the rows that the position delete files and deletion
//! vectors of a snapshot delete.

use std::sync::Arc;

use datafusion::arrow::array::{
    ArrayRef, Int64Array, RecordBatch, RecordBatchOptions, StringArray, new_null_array,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema, SchemaRef};
use datafusion::common::{Result, ScalarValue, internal_err, plan_datafusion_err};
use futures::stream::{self, BoxStream};
use futures::{StreamExt, TryStreamExt};

use super::files::{partition_field, partition_value, unified_partition_type};
use crate::datasource::type_converter::iceberg_type_to_arrow;
use crate::io::StoreContext;
use crate::io::delete_files::{PositionDeletes, position_delete_batches};
use crate::io::deletion_vector::read_deletion_vector;
use crate::spec::delete_index::PositionDeleteFile;
use crate::spec::{DataFile, FormatVersion, StructType, TableMetadata, Type};

pub(super) fn schema(metadata: &TableMetadata) -> Result<SchemaRef> {
    let row = metadata
        .current_schema()
        .ok_or_else(|| plan_datafusion_err!("Iceberg table metadata has no current schema"))?;
    let row = iceberg_type_to_arrow(&Type::Struct(row.as_struct().clone()))?;
    let mut fields = vec![
        Field::new("file_path", DataType::Utf8, false),
        Field::new("pos", DataType::Int64, false),
        Field::new("row", row, true),
    ];
    fields.extend(partition_field(unified_partition_type(metadata)?)?);
    fields.extend([
        Field::new("spec_id", DataType::Int32, false),
        Field::new("delete_file_path", DataType::Utf8, false),
    ]);
    if metadata.format_version >= FormatVersion::V3 {
        fields.extend([
            Field::new("content_offset", DataType::Int64, true),
            Field::new("content_size_in_bytes", DataType::Int64, true),
        ]);
    }
    Ok(Arc::new(ArrowSchema::new(fields)))
}

/// The columns of a schema that [`schema`] has, for the rows of position delete files.
pub(crate) struct PositionDeletesProjection<'a> {
    metadata: &'a TableMetadata,
    schema: SchemaRef,
    partition_type: StructType,
}

impl<'a> PositionDeletesProjection<'a> {
    pub(super) fn try_new(metadata: &'a TableMetadata, schema: SchemaRef) -> Result<Self> {
        Ok(Self {
            metadata,
            schema,
            partition_type: unified_partition_type(metadata)?,
        })
    }

    /// The rows of the position delete file or deletion vector `file`, `batch_size` at a time.
    pub(super) async fn read<'b>(
        &'b self,
        store: &StoreContext,
        file: Arc<DataFile>,
        batch_size: usize,
    ) -> Result<BoxStream<'b, Result<RecordBatch>>> {
        let deletes = match PositionDeleteFile::try_from(file.as_ref())? {
            PositionDeleteFile::Parquet { path, size } => {
                position_delete_batches(store, &path, size, Some(batch_size))
                    .await?
                    .boxed()
            }
            PositionDeleteFile::DeletionVector {
                path,
                range,
                cardinality,
            } => {
                let positions = read_deletion_vector(store, &path, range, cardinality).await?;
                let data_file = file.referenced_data_file.clone().unwrap_or_default();
                // A position is at most `i64::MAX`, which decoding the vector checks.
                stream::iter(positions.into_iter().map(|position| position as i64))
                    .chunks(batch_size)
                    .map(move |positions| {
                        let paths = std::iter::repeat_n(data_file.as_str(), positions.len());
                        Ok(PositionDeletes {
                            file_paths: StringArray::from_iter_values(paths),
                            positions: Int64Array::from(positions),
                        })
                    })
                    .boxed()
            }
        };
        Ok(deletes
            .and_then(move |deletes| {
                let batch = self.batch(&file, deletes);
                async move { batch }
            })
            .boxed())
    }

    fn batch(&self, file: &DataFile, deletes: PositionDeletes) -> Result<RecordBatch> {
        let PositionDeletes {
            file_paths,
            positions,
        } = deletes;
        let rows = positions.len();
        let columns = self
            .schema
            .fields()
            .iter()
            .map(|field| {
                let value = match field.name().as_str() {
                    "file_path" => return Ok(Arc::new(file_paths.clone()) as ArrayRef),
                    "pos" => return Ok(Arc::new(positions.clone()) as ArrayRef),
                    "row" => return Ok(new_null_array(field.data_type(), rows)),
                    "partition" => {
                        partition_value(&self.metadata.partition_specs, file, &self.partition_type)?
                    }
                    "spec_id" => ScalarValue::Int32(Some(file.partition_spec_id)),
                    "delete_file_path" => ScalarValue::from(file.file_path.as_str()),
                    "content_offset" => ScalarValue::Int64(file.content_offset),
                    "content_size_in_bytes" => ScalarValue::Int64(file.content_size_in_bytes),
                    name => return internal_err!("unknown Iceberg position delete column {name}"),
                };
                value.to_array_of_size(rows)
            })
            .collect::<Result<Vec<_>>>()?;
        RecordBatch::try_new_with_options(
            Arc::clone(&self.schema),
            columns,
            &RecordBatchOptions::new().with_row_count(Some(rows)),
        )
        .map_err(Into::into)
    }
}
