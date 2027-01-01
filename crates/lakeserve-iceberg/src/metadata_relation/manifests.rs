use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::sync::Arc;

use datafusion::arrow::array::builder::{
    ArrayBuilder, BooleanBuilder, ListBuilder, StringBuilder, StructBuilder,
};
use datafusion::arrow::array::{
    ArrayRef, BinaryArray, Int32Array, Int64Array, RecordBatch, RecordBatchOptions, StringArray,
};
use datafusion::arrow::datatypes::{DataType, Field, Fields, Schema as ArrowSchema, SchemaRef};
use datafusion::common::{DataFusionError, Result};

use crate::cache::IcebergMetadataCache;
use crate::spec::types::values::Literal;
use crate::spec::{
    FieldSummary, ManifestContentType, ManifestFile, PartitionSpec, StructType, TableMetadata, Type,
};
use crate::table::Table;
use crate::table::files::{SnapshotScope, scan_manifest_lists};

pub(super) fn schema() -> SchemaRef {
    Arc::new(ArrowSchema::new(vec![
        Field::new("content", DataType::Int32, false),
        Field::new("path", DataType::Utf8, false),
        Field::new("length", DataType::Int64, false),
        Field::new("partition_spec_id", DataType::Int32, false),
        Field::new("added_snapshot_id", DataType::Int64, false),
        Field::new("added_data_files_count", DataType::Int32, false),
        Field::new("existing_data_files_count", DataType::Int32, false),
        Field::new("deleted_data_files_count", DataType::Int32, false),
        Field::new("added_delete_files_count", DataType::Int32, false),
        Field::new("existing_delete_files_count", DataType::Int32, false),
        Field::new("deleted_delete_files_count", DataType::Int32, false),
        Field::new(
            "partition_summaries",
            DataType::List(Arc::new(Field::new(
                "element",
                DataType::Struct(partition_summary_fields()),
                false,
            ))),
            false,
        ),
    ]))
}

/// The schema of `all_manifests`, which lists a manifest once for each snapshot that refers to it.
pub(super) fn all_schema() -> SchemaRef {
    let fields = schema()
        .fields()
        .iter()
        .cloned()
        .chain([
            Arc::new(Field::new("reference_snapshot_id", DataType::Int64, false)),
            Arc::new(Field::new("key_metadata", DataType::Binary, true)),
        ])
        .collect::<Fields>();
    Arc::new(ArrowSchema::new(fields))
}

/// The manifests of the snapshots in `scope`: the columns `projection` of [`all_schema`], which
/// starts with those of [`schema`].
pub(super) async fn batch(
    table: &Table,
    cache: &IcebergMetadataCache,
    scope: SnapshotScope,
    projection: &[usize],
) -> Result<RecordBatch> {
    let metadata = table.metadata();
    let lists = scan_manifest_lists(
        table.store_context(),
        metadata,
        scope,
        Some((cache, table.table_url())),
    )
    .await?;
    let manifests = lists
        .iter()
        .flat_map(|(snapshot_id, list)| {
            list.entries().iter().map(|manifest| ListedManifest {
                snapshot_id: *snapshot_id,
                manifest,
            })
        })
        .collect::<Vec<_>>();
    batch_from_manifests(
        metadata,
        &manifests,
        Arc::new(all_schema().project(projection)?),
    )
}

/// A manifest in the list of a snapshot.
pub(super) struct ListedManifest<'a> {
    pub(super) snapshot_id: i64,
    pub(super) manifest: &'a ManifestFile,
}

pub(super) fn batch_from_manifests(
    metadata: &TableMetadata,
    listed: &[ListedManifest<'_>],
    schema: SchemaRef,
) -> Result<RecordBatch> {
    let manifests = &listed
        .iter()
        .map(|listed| listed.manifest)
        .collect::<Vec<_>>();
    let counts = |kind, get_count: fn(&ManifestFile) -> Option<i32>| -> ArrayRef {
        Arc::new(Int32Array::from_iter_values(manifests.iter().map(
            |manifest| {
                if manifest.content == kind {
                    get_count(manifest).unwrap_or(0)
                } else {
                    0
                }
            },
        )))
    };
    let mut columns = Vec::with_capacity(schema.fields().len());
    for field in schema.fields() {
        let column: ArrayRef = match field.name().as_str() {
            "content" => Arc::new(Int32Array::from_iter_values(manifests.iter().map(
                |manifest| match manifest.content {
                    ManifestContentType::Data => 0,
                    ManifestContentType::Deletes => 1,
                },
            ))),
            "path" => Arc::new(StringArray::from_iter_values(
                manifests
                    .iter()
                    .map(|manifest| manifest.manifest_path.as_str()),
            )),
            "length" => Arc::new(Int64Array::from_iter_values(
                manifests.iter().map(|manifest| manifest.manifest_length),
            )),
            "partition_spec_id" => Arc::new(Int32Array::from_iter_values(
                manifests.iter().map(|manifest| manifest.partition_spec_id),
            )),
            "added_snapshot_id" => Arc::new(Int64Array::from_iter_values(
                manifests.iter().map(|manifest| manifest.added_snapshot_id),
            )),
            "added_data_files_count" => counts(ManifestContentType::Data, |manifest| {
                manifest.added_files_count
            }),
            "existing_data_files_count" => counts(ManifestContentType::Data, |manifest| {
                manifest.existing_files_count
            }),
            "deleted_data_files_count" => counts(ManifestContentType::Data, |manifest| {
                manifest.deleted_files_count
            }),
            "added_delete_files_count" => counts(ManifestContentType::Deletes, |manifest| {
                manifest.added_files_count
            }),
            "existing_delete_files_count" => counts(ManifestContentType::Deletes, |manifest| {
                manifest.existing_files_count
            }),
            "deleted_delete_files_count" => counts(ManifestContentType::Deletes, |manifest| {
                manifest.deleted_files_count
            }),
            "partition_summaries" => partition_summaries(metadata, manifests)?,
            "reference_snapshot_id" => Arc::new(Int64Array::from_iter_values(
                listed.iter().map(|listed| listed.snapshot_id),
            )),
            "key_metadata" => Arc::new(BinaryArray::from_iter(
                manifests
                    .iter()
                    .map(|manifest| manifest.key_metadata.as_deref()),
            )),
            name => {
                return Err(DataFusionError::Internal(format!(
                    "unknown Iceberg manifest column {name}"
                )));
            }
        };
        columns.push(column);
    }
    RecordBatch::try_new_with_options(
        schema,
        columns,
        &RecordBatchOptions::new().with_row_count(Some(manifests.len())),
    )
    .map_err(Into::into)
}

fn partition_summaries(metadata: &TableMetadata, manifests: &[&ManifestFile]) -> Result<ArrayRef> {
    let summary_fields = partition_summary_fields();
    let mut summaries = ListBuilder::new(StructBuilder::from_fields(
        summary_fields.clone(),
        manifests
            .iter()
            .filter_map(|manifest| manifest.partitions.as_ref())
            .map(Vec::len)
            .sum(),
    ))
    .with_field(Field::new(
        "element",
        DataType::Struct(summary_fields),
        false,
    ));
    let mut specs = HashMap::new();
    for manifest in manifests {
        let (spec, partition_type) = match specs.entry(manifest.partition_spec_id) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => entry.insert(manifest_partition_type(
                metadata,
                manifest.partition_spec_id,
            )?),
        };
        append_partition_summaries(&mut summaries, manifest, spec, partition_type)?;
    }
    Ok(Arc::new(summaries.finish()))
}

fn partition_summary_fields() -> Fields {
    vec![
        Arc::new(Field::new("contains_null", DataType::Boolean, false)),
        Arc::new(Field::new("contains_nan", DataType::Boolean, true)),
        Arc::new(Field::new("lower_bound", DataType::Utf8, true)),
        Arc::new(Field::new("upper_bound", DataType::Utf8, true)),
    ]
    .into()
}

fn append_partition_summaries(
    builder: &mut ListBuilder<StructBuilder>,
    manifest: &ManifestFile,
    spec: &PartitionSpec,
    partition_type: &StructType,
) -> Result<()> {
    let Some(summaries) = manifest.partitions.as_deref() else {
        if spec.fields().is_empty() {
            builder.append(true);
            return Ok(());
        }
        return Err(DataFusionError::Plan(format!(
            "Iceberg manifest '{}' is missing partition summaries for partition spec {}",
            manifest.manifest_path, manifest.partition_spec_id
        )));
    };
    if summaries.len() != spec.fields().len() {
        return Err(DataFusionError::Plan(format!(
            "Iceberg manifest '{}' has {} partition summaries for a spec with {} fields",
            manifest.manifest_path,
            summaries.len(),
            spec.fields().len()
        )));
    }
    for (index, summary) in summaries.iter().enumerate() {
        let field = partition_type.fields().get(index).ok_or_else(|| {
            DataFusionError::Plan(format!(
                "Iceberg partition spec {} is missing field {index}",
                manifest.partition_spec_id
            ))
        })?;
        let transform = spec.fields()[index].transform;
        let lower = human_bound(
            transform,
            field.field_type.as_ref(),
            summary.lower_bound_bytes.as_deref(),
        )?;
        let upper = human_bound(
            transform,
            field.field_type.as_ref(),
            summary.upper_bound_bytes.as_deref(),
        )?;
        append_partition_summary(builder.values(), summary, &lower, &upper)?;
    }
    builder.append(true);
    Ok(())
}

fn manifest_partition_type(
    metadata: &TableMetadata,
    spec_id: i32,
) -> Result<(&PartitionSpec, StructType)> {
    let spec = metadata
        .partition_specs
        .iter()
        .find(|spec| spec.spec_id() == spec_id)
        .ok_or_else(|| {
            DataFusionError::Plan(format!("Unknown Iceberg partition spec {spec_id}"))
        })?;
    let partition_type = metadata
        .current_schema()
        .into_iter()
        .chain(metadata.schemas.iter())
        .find(|schema| {
            spec.fields().iter().all(|field| {
                field.transform == crate::spec::Transform::Void
                    || field
                        .source_id()
                        .is_ok_and(|id| schema.field_by_id(id).is_some())
            })
        })
        .or_else(|| metadata.current_schema())
        .and_then(|schema| spec.partition_type(schema).ok())
        .ok_or_else(|| {
            DataFusionError::Plan(format!(
                "Cannot bind Iceberg partition spec {spec_id} to a retained table schema"
            ))
        })?;
    Ok((spec, partition_type))
}

fn human_bound(
    transform: crate::spec::Transform,
    field_type: &Type,
    bytes: Option<&[u8]>,
) -> Result<String> {
    let Type::Primitive(primitive) = field_type else {
        return Err(DataFusionError::Plan(
            "Iceberg manifest partition bound has a non-primitive type".to_string(),
        ));
    };
    let literal = bytes
        .map(|bytes| primitive.literal_from_bytes(bytes).map(Literal::Primitive))
        .transpose()
        .map_err(DataFusionError::Plan)?;
    Ok(transform.to_human_string(field_type, literal.as_ref()))
}

fn append_partition_summary(
    builder: &mut StructBuilder,
    summary: &FieldSummary,
    lower: &str,
    upper: &str,
) -> Result<()> {
    field_builder::<BooleanBuilder>(builder, 0)?.append_value(summary.contains_null);
    field_builder::<BooleanBuilder>(builder, 1)?.append_option(summary.contains_nan);
    field_builder::<StringBuilder>(builder, 2)?.append_value(lower);
    field_builder::<StringBuilder>(builder, 3)?.append_value(upper);
    builder.append(true);
    Ok(())
}

fn field_builder<T: ArrayBuilder>(builder: &mut StructBuilder, index: usize) -> Result<&mut T> {
    builder.field_builder::<T>(index).ok_or_else(|| {
        DataFusionError::Internal(format!(
            "Iceberg manifests partition summary builder is missing field {index}"
        ))
    })
}
