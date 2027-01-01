//! Reading the delete files of a table: the positions that position deletes name, and the keys
//! of equality deletes.

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, Int64Array, RecordBatch, StringArray, StructArray, make_array,
};
use datafusion::arrow::buffer::NullBuffer;
use datafusion::arrow::compute::{CastOptions, cast_with_options};
use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion_common::{DataFusionError, Result, internal_err};
use futures::stream::{Stream, TryStreamExt};
use object_store::path::Path as ObjectPath;
use parquet::arrow::ProjectionMask;
use parquet::arrow::async_reader::ParquetRecordBatchStreamBuilder;
use parquet::schema::types::SchemaDescriptor;
use roaring::RoaringTreemap;

use crate::io::StoreContext;
use crate::io::parquet_reader::ObjectStoreParquetReader;
use crate::spec::Schema as IcebergSchema;
use crate::spec::delete_index::PositionDeleteFile;
use crate::utils::external_error;

/// Column name used in Iceberg position-delete files for the target data-file path.
const POS_DELETE_FILE_PATH_COL: &str = "file_path";
/// Column name used in Iceberg position-delete files for the row position.
const POS_DELETE_POS_COL: &str = "pos";

/// Load all applicable position-delete rows for the target data file.
pub(crate) async fn load_deleted_positions(
    store_ctx: &StoreContext,
    delete_files: &[PositionDeleteFile],
    data_file_path: &str,
) -> Result<RoaringTreemap> {
    if delete_files.is_empty() {
        return Ok(RoaringTreemap::new());
    }

    let mut deleted_positions = RoaringTreemap::new();
    for delete_file in delete_files {
        let (file_path, file_size) = match delete_file {
            PositionDeleteFile::DeletionVector {
                path,
                range,
                cardinality,
            } => {
                deleted_positions |= crate::io::deletion_vector::read_deletion_vector(
                    store_ctx,
                    path,
                    range.clone(),
                    *cardinality,
                )
                .await?;
                continue;
            }
            PositionDeleteFile::Parquet { path, size } => (path, *size),
        };
        for_each_position_delete(store_ctx, file_path, file_size, |path, position| {
            if path == data_file_path {
                deleted_positions.insert(position);
            }
        })
        .await?;
    }

    Ok(deleted_positions)
}

/// The positions that the Parquet position-delete file at `file_path` deletes, by the path of
/// each data file it names.
pub(crate) async fn read_position_deletes(
    store_ctx: &StoreContext,
    file_path: &str,
    file_size: u64,
) -> Result<HashMap<String, RoaringTreemap>> {
    let mut deleted_positions = HashMap::<String, RoaringTreemap>::new();
    for_each_position_delete(store_ctx, file_path, file_size, |path, position| {
        match deleted_positions.get_mut(path) {
            Some(positions) => {
                positions.insert(position);
            }
            None => {
                deleted_positions.insert(path.to_string(), RoaringTreemap::from_iter([position]));
            }
        }
    })
    .await?;
    Ok(deleted_positions)
}

/// Calls `delete` with the data-file path and position of each row of the Parquet
/// position-delete file at `file_path`.
async fn for_each_position_delete(
    store_ctx: &StoreContext,
    file_path: &str,
    file_size: u64,
    mut delete: impl FnMut(&str, u64),
) -> Result<()> {
    let batches = position_delete_batches(store_ctx, file_path, file_size, None).await?;
    let mut batches = std::pin::pin!(batches);
    while let Some(deletes) = batches.try_next().await? {
        let PositionDeletes {
            file_paths,
            positions,
        } = deletes;
        for (path, position) in file_paths.iter().zip(&positions) {
            if let (Some(path), Some(position)) = (path, position)
                && position >= 0
            {
                delete(path, position as u64);
            }
        }
    }
    Ok(())
}

/// Rows of a position-delete file.
pub(crate) struct PositionDeletes {
    pub(crate) file_paths: StringArray,
    pub(crate) positions: Int64Array,
}

/// The rows of the Parquet position-delete file at `file_path`, at most `batch_size` at a time if
/// it is given.
pub(crate) async fn position_delete_batches(
    store_ctx: &StoreContext,
    file_path: &str,
    file_size: u64,
    batch_size: Option<usize>,
) -> Result<impl Stream<Item = Result<PositionDeletes>> + Send + 'static> {
    let (store, path) = store_ctx.resolve(file_path)?;
    let reader = ObjectStoreParquetReader::new(Arc::clone(store), path, file_size);
    let mut builder = ParquetRecordBatchStreamBuilder::new(reader)
        .await
        .map_err(external_error)?;
    if let Some(batch_size) = batch_size {
        builder = builder.with_batch_size(batch_size);
    }
    let file_path = file_path.to_string();
    Ok(builder
        .build()
        .map_err(external_error)?
        .map_err(external_error)
        .and_then(move |batch| {
            let deletes = position_deletes_of(&batch, &file_path);
            async move { deletes }
        }))
}

fn position_deletes_of(batch: &RecordBatch, file_path: &str) -> Result<PositionDeletes> {
    Ok(PositionDeletes {
        file_paths: position_delete_column(batch, file_path, POS_DELETE_FILE_PATH_COL, "Utf8")?,
        positions: position_delete_column(batch, file_path, POS_DELETE_POS_COL, "Int64")?,
    })
}

fn position_delete_column<A: Array + Clone + 'static>(
    batch: &RecordBatch,
    file_path: &str,
    name: &str,
    data_type: &str,
) -> Result<A> {
    let Some(column) = batch.column_by_name(name) else {
        return internal_err!("position-delete file {file_path} missing '{name}' column");
    };
    let Some(column) = column.as_any().downcast_ref::<A>() else {
        return internal_err!(
            "position-delete file {file_path} '{name}' column is not {data_type}"
        );
    };
    Ok(column.clone())
}

pub(crate) struct EqualityKeyField {
    field_id: i32,
    data_column_path: Vec<String>,
    pub(crate) data_type: DataType,
    is_uuid: bool,
}

impl EqualityKeyField {
    /// The column that is the key as it is stored, unless a struct holds the key.
    pub(crate) fn column(&self) -> Option<&str> {
        match self.data_column_path.as_slice() {
            [name] if !self.is_uuid => Some(name),
            _ => None,
        }
    }
}

/// Resolve the current data-column name and Arrow type for each equality field id.
pub(crate) fn resolve_equality_key_fields(
    iceberg_schema: &IcebergSchema,
    equality_ids: &[i32],
) -> Result<Vec<EqualityKeyField>> {
    let mut key_fields = Vec::with_capacity(equality_ids.len());
    for field_id in equality_ids {
        let field = iceberg_schema.field_by_id(*field_id).ok_or_else(|| {
            DataFusionError::Plan(format!(
                "equality delete references unknown field id {field_id}"
            ))
        })?;
        if !matches!(field.field_type.as_ref(), crate::spec::Type::Primitive(ty) if !matches!(ty, crate::spec::PrimitiveType::Float | crate::spec::PrimitiveType::Double | crate::spec::PrimitiveType::Variant | crate::spec::PrimitiveType::Unknown | crate::spec::PrimitiveType::Geometry { .. } | crate::spec::PrimitiveType::Geography { .. }))
        {
            return Err(DataFusionError::Plan(format!(
                "Unsupported equality-delete key type {} for field {field_id}",
                field.field_type
            )));
        }
        let arrow_type = crate::datasource::type_converter::iceberg_type_to_arrow(
            &field.field_type,
        )
        .map_err(|error| {
            DataFusionError::External(Box::new(std::io::Error::other(format!(
                "failed to translate equality field '{}' to Arrow: {error}",
                field.name
            ))))
        })?;
        key_fields.push(EqualityKeyField {
            field_id: *field_id,
            data_column_path: crate::equality_schema::equality_field_path(
                iceberg_schema.as_struct().fields(),
                *field_id,
            )
            .ok_or_else(|| {
                DataFusionError::Plan(format!(
                    "Equality field {field_id} must be a primitive field outside lists and maps"
                ))
            })?
            .iter()
            .map(|field| field.name.clone())
            .collect(),
            data_type: arrow_type,
            is_uuid: field.field_type.as_ref()
                == &crate::spec::Type::Primitive(crate::spec::PrimitiveType::Uuid),
        });
    }
    Ok(key_fields)
}

fn equality_key_column(
    batch: &RecordBatch,
    path: &[String],
    expected: &DataType,
    is_uuid: bool,
) -> std::result::Result<ArrayRef, String> {
    let (root, children) = path.split_first().ok_or("Empty equality key path")?;
    let mut column = batch
        .column_by_name(root)
        .cloned()
        .ok_or_else(|| format!("missing equality column {root}"))?;
    for name in children {
        let parent = column
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(|| format!("Equality key parent is not a struct: {name}"))?;
        let child = parent
            .column_by_name(name)
            .ok_or_else(|| format!("missing equality key child {name}"))?;
        let nulls = NullBuffer::union(parent.nulls(), child.nulls());
        column = make_array(
            child
                .to_data()
                .into_builder()
                .nulls(nulls)
                .build()
                .map_err(|error| error.to_string())?,
        );
    }
    if column.data_type() == expected {
        return Ok(column);
    }
    if is_uuid {
        let target = datafusion::arrow::datatypes::Field::new("uuid", expected.clone(), true)
            .with_metadata(std::collections::HashMap::from([(
                lakeserve_common_datafusion::uuid::ICEBERG_TYPE_KEY.to_string(),
                "uuid".to_string(),
            )]));
        if let Some(column) = lakeserve_common_datafusion::uuid::cast_uuid_array(&column, &target)
            .map_err(|error| error.to_string())?
        {
            return Ok(column);
        }
    }
    let compatible = matches!(
        (column.data_type(), expected),
        (DataType::Int32, DataType::Int64)
            // A file older than the promotion of a date to a timestamp keeps its days.
            | (
                DataType::Date32,
                DataType::Timestamp(TimeUnit::Microsecond | TimeUnit::Nanosecond, None)
            )
            | (DataType::Utf8View | DataType::LargeUtf8, DataType::Utf8)
            | (
                DataType::Binary | DataType::BinaryView | DataType::LargeBinary,
                DataType::Binary | DataType::BinaryView | DataType::LargeBinary
            )
    ) || matches!((column.data_type(), expected), (DataType::Decimal128(p, s), DataType::Decimal128(q, t)) if p <= q && s == t);
    if !compatible {
        return Err(format!(
            "equality column {path:?} has type {}, expected {expected}",
            column.data_type()
        ));
    }
    // A day that nanoseconds cannot represent is an error: as NULL it would delete the NULLs.
    let options = CastOptions {
        safe: false,
        ..Default::default()
    };
    cast_with_options(&column, expected, &options).map_err(|error| error.to_string())
}

pub(crate) fn project_equality_key_columns(
    batch: &RecordBatch,
    key_fields: &[EqualityKeyField],
) -> std::result::Result<Vec<ArrayRef>, String> {
    key_fields
        .iter()
        .map(|field| {
            equality_key_column(
                batch,
                &field.data_column_path,
                &field.data_type,
                field.is_uuid,
            )
        })
        .collect()
}

struct EqualityDeleteProjection {
    mask: ProjectionMask,
    key_column_paths: Vec<Vec<String>>,
}

impl EqualityDeleteProjection {
    fn try_new(
        parquet_schema: &SchemaDescriptor,
        key_fields: &[EqualityKeyField],
    ) -> std::result::Result<Self, String> {
        let mut leaf_indices = Vec::with_capacity(key_fields.len());
        let mut key_column_paths = Vec::with_capacity(key_fields.len());
        for key_field in key_fields {
            let mut matching = parquet_schema
                .columns()
                .iter()
                .enumerate()
                .filter(|(_, column)| {
                    let info = column.self_type().get_basic_info();
                    info.has_id() && info.id() == key_field.field_id
                });
            let (index, column) = matching.next().ok_or_else(|| {
                format!(
                    "missing column with Iceberg field id {}",
                    key_field.field_id
                )
            })?;
            if matching.next().is_some() {
                return Err(format!(
                    "multiple columns have Iceberg field id {}",
                    key_field.field_id
                ));
            }
            if column.max_rep_level() != 0 {
                return Err(format!(
                    "Equality key {} cannot be nested in a list or map",
                    key_field.field_id
                ));
            }
            leaf_indices.push(index);
            key_column_paths.push(column.path().parts().to_vec());
        }
        Ok(Self {
            mask: ProjectionMask::leaves(parquet_schema, leaf_indices),
            key_column_paths,
        })
    }

    fn project_key_columns(
        &self,
        batch: &RecordBatch,
        key_fields: &[EqualityKeyField],
    ) -> std::result::Result<Vec<ArrayRef>, String> {
        self.key_column_paths
            .iter()
            .zip(key_fields)
            .map(|(path, field)| equality_key_column(batch, path, &field.data_type, field.is_uuid))
            .collect()
    }
}

pub(crate) async fn read_equality_delete_keys(
    store: Arc<dyn object_store::ObjectStore>,
    path: &ObjectPath,
    size: u64,
    key_fields: &[EqualityKeyField],
    display_path: &str,
) -> Result<Vec<Vec<ArrayRef>>> {
    let reader = ObjectStoreParquetReader::new(store, path.clone(), size);
    let builder = ParquetRecordBatchStreamBuilder::new(reader)
        .await
        .map_err(external_error)?;
    let projection = EqualityDeleteProjection::try_new(builder.parquet_schema(), key_fields)
        .map_err(|error| {
            DataFusionError::Internal(format!("equality delete file {display_path}: {error}"))
        })?;
    let mut stream = builder
        .with_projection(projection.mask.clone())
        .build()
        .map_err(external_error)?;
    let mut key_batches = Vec::new();
    while let Some(batch) = stream.try_next().await.map_err(external_error)? {
        key_batches.push(
            projection
                .project_key_columns(&batch, key_fields)
                .map_err(|error| {
                    DataFusionError::Internal(format!(
                        "equality delete file {display_path}: {error}"
                    ))
                })?,
        );
    }
    Ok(key_batches)
}

#[cfg(test)]
mod tests;
