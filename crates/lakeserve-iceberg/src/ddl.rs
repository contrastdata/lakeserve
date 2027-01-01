use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::datatypes::DataType;
use datafusion::execution::TaskContext;
use datafusion_common::{DataFusionError, Result, not_impl_err, plan_err};
use lakeserve_catalog::manager::CatalogManager;
use lakeserve_catalog::provider::AlterTableOptions;
use lakeserve_common::spec::ColumnChange;
use lakeserve_common_datafusion::catalog::{
    CommitAuthority, LakehouseExecutionContext, PublishDeadline, TableKind,
};
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
use lakeserve_source::lakesource::LakeSourceAlterTableOperation;

use crate::catalog_support::commit::{IcebergCatalogCommitCoordinator, is_catalog_conflict};
use crate::datasource::type_converter::arrow_type_to_iceberg;
use crate::lake_source::{IcebergLakeSource, metadata_location_from_properties};
use crate::operations::commit_retry::{CommitAttempts, CommitRetryPolicy};
use crate::operations::metadata_commit::{
    PreviousMetadataFile, delete_removed_metadata_files, previous_metadata_log_entry,
    push_metadata_log,
};
use crate::operations::write::uncommitted::UncommittedFiles;
use crate::schema_evolution::{promote_field_defaults, validate_type_promotion};
use crate::spec::{MetadataLog, NestedField, PrimitiveType, Schema, TableMetadata, Type};
use crate::table::metadata_loader::{
    encode_metadata_file, load_metadata_file_bytes, metadata_file_extension_from_properties,
    metadata_file_version_from_path, metadata_location_to_object_path_string,
};
use crate::utils::external_error;

pub(crate) async fn alter_catalog_table(
    ctx: &TaskContext,
    path: &str,
    operation: &LakeSourceAlterTableOperation,
    context: &LakehouseExecutionContext,
) -> Result<()> {
    if context.commit != CommitAuthority::IcebergMetadataLocationCas {
        return not_impl_err!(
            "ALTER TABLE is not yet supported for this Iceberg catalog commit protocol"
        );
    }
    let table_url = IcebergLakeSource::parse_table_url(vec![path.to_string()]).await?;
    let store = ctx
        .runtime_env()
        .object_store_registry
        .get_store(&table_url)?;
    let mut attempts: Option<CommitAttempts> = None;
    let mut deadline = context.publish_deadline;
    loop {
        let (previous, properties, mut metadata) =
            committed_metadata(ctx, context.catalog_table(), &store).await?;
        let attempts = attempts.get_or_insert_with(|| {
            CommitRetryPolicy::from_properties(&metadata.properties)
                .unwrap_or_default()
                .start()
        });
        let deadline = *deadline.get_or_insert_with(PublishDeadline::start);
        let mut uploads = UncommittedFiles::default();
        let before = index_properties(&metadata);
        apply_operation(&mut metadata, operation)?;
        let mut changes = catalog_alter_options(operation)?;
        if !matches!(
            operation,
            LakeSourceAlterTableOperation::SetTableProperties { .. }
        ) {
            let (properties, keys) = index_property_changes(&before, &metadata);
            if properties.is_empty()
                && keys.is_empty()
                && matches!(operation, LakeSourceAlterTableOperation::Index(_))
            {
                return Ok(());
            }
            if !properties.is_empty() {
                changes.push(AlterTableOptions::SetTableProperties { properties });
            }
            if !keys.is_empty() {
                changes.push(AlterTableOptions::UnsetTableProperties {
                    keys,
                    if_exists: true,
                });
            }
        }
        let (next, written, removed_metadata_log) =
            write_altered_metadata(&table_url, &store, &previous, metadata, &mut uploads).await?;
        if let Ok(cache) = crate::cache::IcebergMetadataCache::of(ctx.session_config()) {
            cache.insert_written_metadata(&next, &written.json);
        }
        let outcome = IcebergCatalogCommitCoordinator::new(ctx, context.catalog_table())
            .update_metadata_location_with_alter(
                &properties,
                &previous,
                &next,
                changes,
                deadline,
                &mut uploads.submitted,
            )
            .await;
        match outcome {
            Ok(()) => {
                delete_removed_metadata_files(&store, &written.metadata, &removed_metadata_log)
                    .await;
                return Ok(());
            }
            Err(error) if is_catalog_conflict(&error) => {
                uploads.delete().await;
                if !attempts.retry().await {
                    return Err(error);
                }
                log::debug!("retrying ALTER TABLE after a commit conflict: {error}");
            }
            Err(error) if crate::catalog_support::commit::definitely_rejected(&error) => {
                uploads.delete().await;
                return Err(error);
            }
            // Leave the file on any other failure: the catalog may have published it.
            Err(error) => return Err(error),
        }
    }
}

/// The catalog's current metadata pointer of the table, its catalog properties and the
/// metadata it points at: exactly the committed file, since directory listings may contain
/// failed commits.
async fn committed_metadata(
    ctx: &TaskContext,
    catalog_table: &[String],
    store: &Arc<dyn object_store::ObjectStore>,
) -> Result<(String, Vec<(String, String)>, TableMetadata)> {
    let manager = ctx.extension::<CatalogManager>()?;
    let status = manager
        .get_table_for_commit(catalog_table)
        .await
        .map_err(external_error)?;
    let TableKind::Table { properties, .. } = status.kind else {
        return plan_err!("ALTER TABLE requires an Iceberg table");
    };
    let previous = metadata_location_from_properties(&properties).ok_or_else(|| {
        DataFusionError::Plan(
            "catalog-authoritative Iceberg table has no metadata location".to_string(),
        )
    })?;
    let metadata_path = metadata_location_to_object_path_string(&previous)?;
    let bytes = load_metadata_file_bytes(store, &metadata_path).await?;
    let metadata = TableMetadata::from_json(&bytes).map_err(external_error)?;
    Ok((previous, properties, metadata))
}

/// Mirror only changes to the index definitions when a catalog also
/// maintains a copy of table properties.
pub(crate) fn index_properties(metadata: &TableMetadata) -> HashMap<String, String> {
    crate::equality_index::configured_columns(&metadata.properties)
        .map(|(key, value)| (key.to_string(), value.to_string()))
        .collect()
}

pub(crate) fn index_property_changes(
    before: &HashMap<String, String>,
    after: &TableMetadata,
) -> (Vec<(String, String)>, Vec<String>) {
    let mut current = index_properties(after);
    let removed = before
        .keys()
        .filter(|key| !current.contains_key(*key))
        .cloned()
        .collect();
    current.retain(|key, name| before.get(key) != Some(name));
    (current.into_iter().collect(), removed)
}

/// Writes the altered metadata of the table at
/// `previous`, as the next metadata file; returns its location, the metadata, and the metadata
/// log entries it dropped, whose files go once the commit succeeds.
async fn write_altered_metadata(
    table_url: &url::Url,
    store: &Arc<dyn object_store::ObjectStore>,
    previous: &str,
    mut metadata: TableMetadata,
    uploads: &mut UncommittedFiles,
) -> Result<(String, WrittenMetadata, Vec<MetadataLog>)> {
    let previous_entry = previous_metadata_log_entry(
        table_url,
        PreviousMetadataFile::CatalogLocation(previous),
        metadata.last_updated_ms,
    )?;
    let removed_metadata_log = push_metadata_log(&mut metadata, previous_entry);
    metadata.last_updated_ms = crate::utils::timestamp::monotonic_timestamp_ms();
    let version = metadata_file_version_from_path(previous).unwrap_or(0) + 1;
    let extension = metadata_file_extension_from_properties(&metadata.properties)?;
    let next = table_url
        .join(&format!(
            "metadata/{version:05}-{}{extension}",
            uuid::Uuid::new_v4()
        ))
        .map_err(external_error)?
        .to_string();
    let json = metadata.to_json().map_err(external_error)?;
    let bytes = encode_metadata_file(&next, &json).map_err(external_error)?;
    uploads
        .create(
            store,
            object_store::path::Path::from(metadata_location_to_object_path_string(&next)?),
            bytes.into(),
        )
        .await?;
    let written = WrittenMetadata { metadata, json };
    Ok((next, written, removed_metadata_log))
}

/// The metadata an ALTER wrote, and the JSON of its file.
struct WrittenMetadata {
    metadata: TableMetadata,
    json: Vec<u8>,
}

fn catalog_alter_options(
    operation: &LakeSourceAlterTableOperation,
) -> Result<Vec<AlterTableOptions>> {
    Ok(match operation {
        // The property diff is published alongside the new metadata pointer.
        LakeSourceAlterTableOperation::Index(_) => vec![],
        LakeSourceAlterTableOperation::AlterSnapshotReference { operation } => {
            vec![AlterTableOptions::AlterSnapshotReference {
                operation: operation.clone(),
            }]
        }
        LakeSourceAlterTableOperation::AlterIdentifierFields { names, drop } => {
            vec![AlterTableOptions::AlterIdentifierFields {
                names: names.clone(),
                drop: *drop,
            }]
        }
        LakeSourceAlterTableOperation::AlterPartitionSpec { add, drop } => {
            vec![AlterTableOptions::AlterPartitionSpec {
                add: add.clone(),
                drop: drop.clone(),
            }]
        }
        LakeSourceAlterTableOperation::SetPartitioning { partition_by } => {
            vec![AlterTableOptions::SetPartitioning {
                partition_by: partition_by.clone(),
            }]
        }
        LakeSourceAlterTableOperation::SetWriteOrder {
            order,
            distribution,
            case_sensitive,
        } => vec![AlterTableOptions::SetWriteOrder {
            order: order.clone(),
            distribution: distribution.clone(),
            case_sensitive: *case_sensitive,
        }],
        LakeSourceAlterTableOperation::SetLocation { location } => {
            vec![AlterTableOptions::SetLocation {
                location: location.clone(),
            }]
        }
        LakeSourceAlterTableOperation::ReplaceColumns {
            schema,
            case_sensitive,
        } => {
            vec![AlterTableOptions::ReplaceColumns {
                fields: schema.fields().clone(),
                case_sensitive: *case_sensitive,
            }]
        }
        LakeSourceAlterTableOperation::AlterColumns {
            changes,
            case_sensitive,
        } => {
            vec![AlterTableOptions::AlterColumns {
                changes: changes.clone(),
                case_sensitive: *case_sensitive,
            }]
        }
        LakeSourceAlterTableOperation::SetTableProperties { changes, .. } => {
            let mut properties = Vec::new();
            let mut keys = Vec::new();
            for (key, value) in changes {
                match value {
                    Some(value) => properties.push((key.clone(), value.clone())),
                    None => keys.push(key.clone()),
                }
            }
            vec![
                AlterTableOptions::SetTableProperties { properties },
                AlterTableOptions::UnsetTableProperties {
                    keys,
                    // Existence was checked against the committed format metadata.
                    if_exists: true,
                },
            ]
        }
        LakeSourceAlterTableOperation::AlterColumnType {
            column_path,
            data_type,
            case_sensitive,
        } => {
            vec![AlterTableOptions::AlterColumnType {
                name: column_path.clone(),
                data_type: data_type.clone(),
                case_sensitive: *case_sensitive,
            }]
        }
        LakeSourceAlterTableOperation::AlterColumnDefault {
            column_path,
            default,
        } => {
            vec![AlterTableOptions::AlterColumnDefault {
                name: column_path.clone(),
                default: default.clone(),
            }]
        }
    })
}

pub(crate) fn apply_operation(
    metadata: &mut TableMetadata,
    operation: &LakeSourceAlterTableOperation,
) -> Result<()> {
    match operation {
        LakeSourceAlterTableOperation::Index(index) => {
            crate::properties::alter_index(metadata, index)
        }
        LakeSourceAlterTableOperation::AlterSnapshotReference { .. } => {
            datafusion_common::internal_err!("Snapshot references require the snapshot commit path")
        }
        LakeSourceAlterTableOperation::AlterIdentifierFields { names, drop } => {
            alter_identifier_fields(metadata, names, *drop)
        }
        LakeSourceAlterTableOperation::AlterPartitionSpec { add, drop } => {
            alter_partition_spec(metadata, add.as_ref(), drop.as_ref())
        }
        LakeSourceAlterTableOperation::SetPartitioning { partition_by } => {
            let schema = metadata
                .current_schema()
                .ok_or_else(|| DataFusionError::Plan("Missing Iceberg schema".into()))?;
            let spec = crate::lake_source::create_table_partition_spec(schema, partition_by)?
                .assign_ids(metadata)
                .map_err(DataFusionError::Plan)?;
            commit_partition_spec(metadata, spec);
            Ok(())
        }
        LakeSourceAlterTableOperation::SetWriteOrder {
            order,
            distribution,
            case_sensitive,
        } => set_write_order(metadata, order, distribution.as_deref(), *case_sensitive),
        LakeSourceAlterTableOperation::SetLocation { location } => {
            if location.trim().is_empty() {
                return plan_err!("Table location cannot be empty");
            }
            metadata.location = location.trim_end_matches('/').to_string();
            Ok(())
        }
        LakeSourceAlterTableOperation::ReplaceColumns { schema, .. } => {
            if schema.fields().iter().any(|field| !field.is_nullable()) {
                return plan_err!("Cannot add a required column to an existing Iceberg table");
            }
            commit_schema(metadata, schema)
        }
        LakeSourceAlterTableOperation::AlterColumns {
            changes,
            case_sensitive,
        } => alter_columns(metadata, changes, *case_sensitive),
        LakeSourceAlterTableOperation::SetTableProperties { changes, if_exists } => {
            for (key, _) in changes {
                if (key != "format-version"
                    && crate::properties::is_reserved_iceberg_table_property(key))
                    || key.eq_ignore_ascii_case("table_type")
                    || key.eq_ignore_ascii_case("EXTERNAL")
                    || key.starts_with("spark.sql.")
                {
                    return plan_err!(
                        "Cannot alter reserved property '{key}' on catalog-managed Iceberg tables"
                    );
                }
            }
            crate::properties::apply_table_property_changes(metadata, changes, *if_exists)
        }
        LakeSourceAlterTableOperation::AlterColumnType {
            column_path,
            data_type,
            case_sensitive,
        } => alter_column_type(metadata, column_path, data_type, *case_sensitive),
        // Spark's Iceberg catalog rejects default value changes; tables keep the defaults
        // other engines set.
        LakeSourceAlterTableOperation::AlterColumnDefault { column_path, .. } => {
            not_impl_err!(
                "Cannot change the default value of {}: Iceberg column defaults cannot be set through Spark",
                column_path.join(".")
            )
        }
    }
}

/// Build protocol updates without accessing storage; REST catalogs publish their own metadata.
pub fn catalog_alter_updates(
    metadata: &TableMetadata,
    operation: &LakeSourceAlterTableOperation,
) -> Result<(
    Vec<crate::spec::TableRequirement>,
    Vec<crate::spec::catalog::TableUpdate>,
)> {
    use crate::spec::catalog::{TableRequirement, TableUpdate};
    let mut updated = metadata.clone();
    apply_operation(&mut updated, operation)?;
    let mut requirements = Vec::new();
    if let Some(uuid) = metadata.table_uuid {
        requirements.push(TableRequirement::UuidMatch { uuid });
    }
    let mut updates = Vec::new();
    if updated.location != metadata.location {
        updates.push(TableUpdate::SetLocation {
            location: updated.location.clone(),
        });
    }
    if updated.format_version != metadata.format_version {
        updates.push(TableUpdate::UpgradeFormatVersion {
            format_version: updated.format_version,
        });
    }
    if matches!(operation, LakeSourceAlterTableOperation::Index(_)) {
        requirements.push(TableRequirement::CurrentSchemaIdMatch {
            current_schema_id: metadata.current_schema_id,
        });
    }
    if updated.current_schema_id != metadata.current_schema_id {
        requirements.push(TableRequirement::CurrentSchemaIdMatch {
            current_schema_id: metadata.current_schema_id,
        });
        requirements.push(TableRequirement::LastAssignedFieldIdMatch {
            last_assigned_field_id: metadata.last_column_id,
        });
        let schema = updated
            .current_schema()
            .ok_or_else(|| DataFusionError::Plan("Missing Iceberg schema".to_string()))?;
        if let Some(existing) = metadata.schemas.iter().find(|existing| {
            existing.as_struct() == schema.as_struct()
                && existing
                    .identifier_field_ids()
                    .collect::<std::collections::HashSet<_>>()
                    == schema
                        .identifier_field_ids()
                        .collect::<std::collections::HashSet<_>>()
        }) {
            updates.push(TableUpdate::SetCurrentSchema {
                schema_id: existing.schema_id(),
            });
        } else {
            updates.push(TableUpdate::AddSchema {
                schema: Box::new(schema.clone()),
            });
            updates.push(TableUpdate::SetCurrentSchema { schema_id: -1 });
        }
    }
    if updated.default_spec_id != metadata.default_spec_id {
        requirements.push(TableRequirement::CurrentSchemaIdMatch {
            current_schema_id: metadata.current_schema_id,
        });
        requirements.push(TableRequirement::DefaultSpecIdMatch {
            default_spec_id: metadata.default_spec_id,
        });
        requirements.push(TableRequirement::LastAssignedPartitionIdMatch {
            last_assigned_partition_id: metadata.last_partition_id,
        });
        let spec = updated
            .default_partition_spec()
            .ok_or_else(|| DataFusionError::Plan("Missing Iceberg partition spec".into()))?;
        let spec_id = if metadata
            .partition_specs
            .iter()
            .any(|old| old.spec_id() == spec.spec_id())
        {
            spec.spec_id()
        } else {
            updates.push(TableUpdate::AddSpec { spec: spec.into() });
            -1
        };
        updates.push(TableUpdate::SetDefaultSpec { spec_id });
    }
    if updated.default_sort_order_id != metadata.default_sort_order_id {
        requirements.push(TableRequirement::CurrentSchemaIdMatch {
            current_schema_id: metadata.current_schema_id,
        });
        requirements.push(TableRequirement::DefaultSortOrderIdMatch {
            default_sort_order_id: i64::from(metadata.default_sort_order_id.unwrap_or(0)),
        });
        let order = updated
            .sort_orders
            .iter()
            .find(|order| Some(order.order_id as i32) == updated.default_sort_order_id)
            .ok_or_else(|| DataFusionError::Plan("Missing Iceberg sort order".into()))?;
        let sort_order_id = if metadata
            .sort_orders
            .iter()
            .any(|old| old.order_id == order.order_id)
        {
            order.order_id
        } else {
            updates.push(TableUpdate::AddSortOrder {
                sort_order: order.clone(),
            });
            -1
        };
        updates.push(TableUpdate::SetDefaultSortOrder { sort_order_id });
    }
    let properties = updated
        .properties
        .iter()
        .filter(|(key, value)| metadata.properties.get(*key) != Some(*value))
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect::<std::collections::HashMap<_, _>>();
    if !properties.is_empty() {
        updates.push(TableUpdate::SetProperties {
            updates: properties,
        });
    }
    let removals = metadata
        .properties
        .keys()
        .filter(|key| !updated.properties.contains_key(*key))
        .cloned()
        .collect::<Vec<_>>();
    if !removals.is_empty() {
        updates.push(TableUpdate::RemoveProperties { removals });
    }
    Ok((requirements, updates))
}

/// Whether Spark lets a change of a column from `from` to `to` reach the table format
/// (`Cast.canUpCast`); Spark rejects the other changes as NOT_SUPPORTED_CHANGE_COLUMN.
fn spark_can_up_cast(from: &Type, to: &Type) -> bool {
    use PrimitiveType::{Date, Decimal, Double, Float, Int, Long, String, Timestamp, Timestamptz};
    let (Type::Primitive(from), Type::Primitive(to)) = (from, to) else {
        return from == to;
    };
    let rank = |t: &PrimitiveType| match t {
        Int => Some(0),
        Long => Some(1),
        Float => Some(2),
        Double => Some(3),
        _ => None,
    };
    let digits = |t: &PrimitiveType| match t {
        Int => Some(10),
        Long => Some(20),
        _ => None,
    };
    match (from, to) {
        _ if from == to => true,
        (_, String) => true,
        (Date, Timestamp | Timestamptz) | (Timestamp, Timestamptz) | (Timestamptz, Timestamp) => {
            true
        }
        (
            Decimal {
                precision: p1,
                scale: s1,
            },
            Decimal {
                precision: p2,
                scale: s2,
            },
        ) => p2 - s2 >= p1 - s1 && s2 >= s1,
        (_, Decimal { precision, scale }) => digits(from).is_some_and(|d| precision - scale >= d),
        (Decimal { precision, scale }, _) => {
            *scale == 0 && digits(to).is_some_and(|d| *precision < d)
        }
        _ => rank(from).zip(rank(to)).is_some_and(|(a, b)| a < b),
    }
}

fn update_column(
    metadata: &mut TableMetadata,
    path: &[String],
    case_sensitive: bool,
    update: impl FnOnce(&mut NestedField) -> Result<()>,
) -> Result<()> {
    let current = metadata
        .current_schema()
        .ok_or_else(|| DataFusionError::Plan("Missing Iceberg schema".to_string()))?;
    let mut fields = current.fields().to_vec();
    update_nested_field(&mut fields, path, case_sensitive, update)?;
    let schema_id = metadata
        .schemas
        .iter()
        .map(Schema::schema_id)
        .max()
        .unwrap_or(0)
        + 1;
    let schema = Schema::builder()
        .with_schema_id(schema_id)
        .with_identifier_field_ids(current.identifier_field_ids())
        .with_fields(fields)
        .build()
        .map_err(DataFusionError::Plan)?;
    metadata.schemas.push(schema);
    metadata.current_schema_id = schema_id;
    Ok(())
}

fn commit_partition_spec(metadata: &mut TableMetadata, spec: crate::spec::PartitionSpec) {
    metadata.default_spec_id = spec.spec_id();
    metadata.last_partition_id = metadata
        .last_partition_id
        .max(spec.last_assigned_field_id());
    if !metadata
        .partition_specs
        .iter()
        .any(|old| old.spec_id() == spec.spec_id())
    {
        metadata.partition_specs.push(spec);
    }
}

fn alter_partition_spec(
    metadata: &mut TableMetadata,
    add: Option<&(
        lakeserve_common_datafusion::catalog::CatalogPartitionField,
        Option<String>,
    )>,
    drop: Option<&lakeserve_common_datafusion::catalog::CatalogPartitionField>,
) -> Result<()> {
    use crate::spec::{PartitionField, PartitionSpec, Transform};
    use crate::utils::partition_transform::{
        added_partition_field_name, iceberg_transform_from_partition_field,
    };
    let schema = metadata
        .current_schema()
        .ok_or_else(|| DataFusionError::Plan("Missing Iceberg schema".into()))?;
    let mut fields = metadata
        .default_partition_spec()
        .map(|spec| spec.fields().to_vec())
        .unwrap_or_default();
    if fields.iter().any(|field| !field.source_ids.is_empty()) {
        return not_impl_err!("Evolution of multi-source partition specs");
    }
    // V1 tombstones are retained by assign_ids when constructing the next spec.
    fields.retain(|field| field.transform != Transform::Void);
    if let Some(drop) = drop {
        let source = schema.field_id_by_name(&drop.column);
        let transform = iceberg_transform_from_partition_field(drop);
        let index = fields
            .iter()
            .position(|field| match source {
                Some(source) => field.source_id == source && field.transform == transform,
                None => transform == Transform::Identity && field.name == drop.column,
            })
            .ok_or_else(|| {
                DataFusionError::Plan(format!("Partition field '{}' does not exist", drop.column))
            })?;
        fields.remove(index);
    }
    if let Some((add, name)) = add {
        let source = schema.field_by_name(&add.column).ok_or_else(|| {
            DataFusionError::Plan(format!("Partition source '{}' does not exist", add.column))
        })?;
        if !matches!(source.field_type.as_ref(), Type::Primitive(_))
            || schema.field_path_by_id(source.id).is_none()
        {
            return plan_err!("Cannot partition by non-primitive column '{}'", add.column);
        }
        let transform = iceberg_transform_from_partition_field(add);
        if matches!(transform, Transform::Bucket(0) | Transform::Truncate(0)) {
            return plan_err!("Bucket count and truncate width must be positive");
        }
        transform
            .result_type(&source.field_type)
            .map_err(DataFusionError::Plan)?;
        let name = name
            .clone()
            .unwrap_or_else(|| added_partition_field_name(add));
        if name.is_empty() {
            return plan_err!("Partition field name cannot be empty");
        }
        if fields.iter().any(|field| {
            field.name == name || (field.source_id == source.id && field.transform == transform)
        }) {
            return plan_err!("Duplicate partition field '{name}'");
        }
        if let Some(named) = schema.field_by_name(&name)
            && (named.id != source.id || transform != Transform::Identity)
        {
            return plan_err!("Partition field name '{name}' conflicts with a schema field");
        }
        fields.push(PartitionField::new(source.id, 0, name, transform));
    }
    let mut builder = PartitionSpec::builder();
    for field in fields {
        builder =
            builder.add_field_with_id(field.source_id, field.field_id, field.name, field.transform);
    }
    let spec = builder
        .build()
        .assign_ids(metadata)
        .map_err(DataFusionError::Plan)?;
    commit_partition_spec(metadata, spec);
    Ok(())
}

fn set_write_order(
    metadata: &mut TableMetadata,
    requested: &[lakeserve_common_datafusion::catalog::CatalogSortField],
    distribution: Option<&str>,
    case_sensitive: bool,
) -> Result<()> {
    use crate::spec::{NullOrder, SortDirection, SortField, SortOrder};
    use crate::utils::partition_transform::iceberg_transform_from_partition_field;
    let schema = metadata
        .current_schema()
        .ok_or_else(|| DataFusionError::Plan("Missing Iceberg schema".into()))?;
    let fields = requested
        .iter()
        .map(|field| {
            let source = if case_sensitive {
                schema.field_by_name(&field.field.column)
            } else {
                schema
                    .field_by_name_case_insensitive(&field.field.column)
                    .map_err(DataFusionError::Plan)?
            }
            .ok_or_else(|| {
                DataFusionError::Plan(format!(
                    "Sort column '{}' does not exist",
                    field.field.column
                ))
            })?;
            if !matches!(source.field_type.as_ref(), Type::Primitive(_))
                || schema.field_path_by_id(source.id).is_none()
            {
                return plan_err!(
                    "Cannot sort by non-primitive column '{}'",
                    field.field.column
                );
            }
            let transform = iceberg_transform_from_partition_field(&field.field);
            if matches!(
                transform,
                crate::spec::Transform::Bucket(0) | crate::spec::Transform::Truncate(0)
            ) {
                return plan_err!("Bucket count and truncate width must be positive");
            }
            transform
                .result_type(&source.field_type)
                .map_err(DataFusionError::Plan)?;
            Ok(SortField {
                source_id: source.id,
                source_ids: vec![],
                transform,
                direction: if field.ascending {
                    SortDirection::Ascending
                } else {
                    SortDirection::Descending
                },
                null_order: if field.nulls_first {
                    NullOrder::First
                } else {
                    NullOrder::Last
                },
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let order_id = if let Some(order) = metadata
        .sort_orders
        .iter()
        .find(|order| order.fields == fields)
    {
        order.order_id
    } else {
        let order_id = if fields.is_empty() {
            0
        } else {
            metadata
                .sort_orders
                .iter()
                .map(|order| order.order_id)
                .max()
                .unwrap_or(0)
                + 1
        };
        metadata.sort_orders.push(SortOrder { order_id, fields });
        order_id
    };
    metadata.default_sort_order_id = Some(
        order_id
            .try_into()
            .map_err(|_| DataFusionError::Plan("Iceberg sort order ID overflow".into()))?,
    );
    if let Some(distribution) = distribution {
        metadata
            .properties
            .insert("write.distribution-mode".into(), distribution.into());
    }
    Ok(())
}

fn alter_identifier_fields(
    metadata: &mut TableMetadata,
    names: &[Vec<String>],
    drop: bool,
) -> Result<()> {
    use std::collections::HashSet;
    let current = metadata
        .current_schema()
        .ok_or_else(|| DataFusionError::Plan("Missing Iceberg schema".into()))?;
    let mut ids = if drop {
        current.identifier_field_ids().collect::<HashSet<_>>()
    } else {
        HashSet::new()
    };
    for name in names {
        let name = name.join(".");
        let field = current.field_by_name(&name).ok_or_else(|| {
            DataFusionError::Plan(format!(
                "Identifier field '{name}' not found in current schema"
            ))
        })?;
        if drop {
            if !ids.remove(&field.id) {
                return plan_err!("'{name}' is not an identifier field");
            }
        } else {
            ids.insert(field.id);
        }
    }
    // Reuse the native schema validator: identifiers must be required primitive
    // fields, outside lists/maps, with required struct ancestors, excluding floats.
    let schema = Schema::builder()
        .with_schema_id(
            metadata
                .schemas
                .iter()
                .map(Schema::schema_id)
                .max()
                .unwrap_or(0)
                + 1,
        )
        .with_fields(current.fields().to_vec())
        .with_identifier_field_ids(ids.iter().copied())
        .build()
        .map_err(DataFusionError::Plan)?;
    if let Some(existing) = metadata.schemas.iter().find(|existing| {
        existing.as_struct() == schema.as_struct()
            && existing.identifier_field_ids().collect::<HashSet<_>>() == ids
    }) {
        metadata.current_schema_id = existing.schema_id();
    } else {
        metadata.current_schema_id = schema.schema_id();
        metadata.schemas.push(schema);
    }
    Ok(())
}

fn alter_column_type(
    metadata: &mut TableMetadata,
    column_path: &[String],
    data_type: &DataType,
    case_sensitive: bool,
) -> Result<()> {
    let target = arrow_type_to_iceberg(data_type)?;
    let format_version = metadata.format_version;
    update_column(metadata, column_path, case_sensitive, |field| {
        // Spark's byte and short columns are Iceberg ints: changing an int to them
        // narrows it.
        if matches!(data_type, DataType::Int8 | DataType::Int16) {
            return plan_err!(
                "[NOT_SUPPORTED_CHANGE_COLUMN] Cannot change column type: {}: {} -> {data_type}",
                column_path.join("."),
                field.field_type
            );
        }
        if *field.field_type == target {
            return Ok(());
        }
        let to = validate_type_promotion(format_version, field, &column_path.join("."), &target)
            .map_err(|error| {
                if spark_can_up_cast(&field.field_type, &target) {
                    error
                } else {
                    DataFusionError::Plan(format!("[NOT_SUPPORTED_CHANGE_COLUMN] {error}"))
                }
            })?
            .clone();
        promote_field_defaults(field, &to)?;
        *field.field_type = target;
        Ok(())
    })
}

/// Applies the changes in order, as one new schema.
fn alter_columns(
    metadata: &mut TableMetadata,
    changes: &[ColumnChange<DataType>],
    case_sensitive: bool,
) -> Result<()> {
    use crate::datasource::type_converter::iceberg_schema_to_arrow;
    let schemas = metadata.schemas.len();
    let is_type = |change: &ColumnChange<DataType>| matches!(change, ColumnChange::Type { .. });
    for changes in changes.chunk_by(|left, right| !is_type(left) && !is_type(right)) {
        if let [ColumnChange::Type { path, data_type }] = changes {
            alter_column_type(metadata, path, data_type, case_sensitive)?;
            continue;
        }
        let current = metadata
            .current_schema()
            .ok_or_else(|| DataFusionError::Plan("Missing Iceberg schema".into()))?;
        let arrow = iceberg_schema_to_arrow(current)?;
        let updated = lakeserve_common_datafusion::column_change::alter_schema(
            &arrow,
            changes,
            case_sensitive,
        )?;
        commit_schema(metadata, &updated)?;
    }
    // The table never had the schemas between the first change and the last.
    let last = metadata.schemas.len().saturating_sub(1);
    if last > schemas {
        metadata.schemas.drain(schemas..last);
    }
    Ok(())
}

fn commit_schema(
    metadata: &mut TableMetadata,
    updated: &datafusion::arrow::datatypes::Schema,
) -> Result<()> {
    use crate::datasource::type_converter::arrow_field_to_iceberg;
    let current = metadata
        .current_schema()
        .ok_or_else(|| DataFusionError::Plan("Missing Iceberg schema".into()))?;
    let mut last_id = metadata.last_column_id;
    let fields = updated
        .fields()
        .iter()
        .map(|field| {
            let mut field = arrow_field_to_iceberg(field)?;
            assign_new_ids(&mut field, &mut last_id, current);
            Ok(Arc::new(field))
        })
        .collect::<Result<Vec<_>>>()?;
    let schema_id = metadata
        .schemas
        .iter()
        .map(Schema::schema_id)
        .max()
        .unwrap_or(0)
        + 1;
    let schema = Schema::builder()
        .with_schema_id(schema_id)
        .with_identifier_field_ids(current.identifier_field_ids())
        .with_fields(fields)
        .build()
        .map_err(DataFusionError::Plan)?;
    crate::operations::helpers::check_schema_format_version(
        &schema,
        metadata.format_version,
        crate::operations::helpers::SchemaFor::ExistingTable,
    )?;
    for spec in &metadata.partition_specs {
        for field in spec.fields() {
            let source = schema.field_by_id(field.source_id);
            if spec.spec_id() == metadata.default_spec_id
                && field.transform != crate::spec::Transform::Void
                && source.is_none()
            {
                return plan_err!("Cannot drop a column used by the current partition spec");
            }
            // Readers bind historical specs against the current schema too.
            // A spec whose source was dropped may retain its old name.
            if source.is_some()
                && let Some(named) = schema.field_by_name(&field.name)
                && named.id != field.source_id
            {
                return plan_err!(
                    "Partition field name '{}' conflicts with a different schema field",
                    field.name
                );
            }
        }
    }
    for order in &metadata.sort_orders {
        if Some(order.order_id) == metadata.default_sort_order_id.map(i64::from) {
            for field in &order.fields {
                if field.transform != crate::spec::Transform::Void
                    && schema.field_by_id(field.source_id).is_none()
                {
                    return plan_err!("Cannot drop a column used by the current sort order");
                }
            }
        }
    }
    let column_property_prefixes = [
        "write.metadata.metrics.column.",
        "write.parquet.bloom-filter-enabled.column.",
        "write.parquet.stats-enabled.column.",
    ];
    metadata.properties = metadata
        .properties
        .iter()
        .filter_map(|(key, value)| {
            for prefix in column_property_prefixes {
                if let Some(name) = key.strip_prefix(prefix)
                    && let Some(id) = current.field_id_by_name(name)
                {
                    return schema
                        .name_by_field_id(id)
                        .map(|name| (format!("{prefix}{name}"), value.clone()));
                }
            }
            Some((key.clone(), value.clone()))
        })
        .collect();
    let _ = crate::properties::evolve_column_index(metadata, &schema);
    if let Some(mapping) = metadata
        .properties
        .get(crate::spec::DEFAULT_SCHEMA_NAME_MAPPING)
    {
        let mapping: crate::spec::NameMapping = serde_json::from_str(mapping)
            .map_err(|e| DataFusionError::Plan(format!("Invalid Iceberg name mapping: {e}")))?;
        mapping.field_names().map_err(DataFusionError::Plan)?;
        let mapping = crate::spec::NameMapping::new(update_name_mapping(
            mapping.fields().iter(),
            schema.fields(),
        ));
        metadata.properties.insert(
            crate::spec::DEFAULT_SCHEMA_NAME_MAPPING.into(),
            serde_json::to_string(&mapping).map_err(external_error)?,
        );
    }
    metadata.schemas.push(schema);
    metadata.current_schema_id = schema_id;
    metadata.last_column_id = last_id;
    Ok(())
}

/// The name mapping of `schema`, by which files without field IDs are read: every column by its
/// name.
pub(crate) fn default_name_mapping(schema: &Schema) -> crate::spec::NameMapping {
    crate::spec::NameMapping::new(update_name_mapping(std::iter::empty(), schema.fields()))
}

fn update_name_mapping<'a>(
    mapping: impl Iterator<Item = &'a crate::spec::MappedField>,
    fields: &[Arc<NestedField>],
) -> Vec<crate::spec::MappedField> {
    use crate::spec::MappedField;
    let mut result = Vec::new();
    for mapped in mapping {
        let field = fields.iter().find(|f| Some(f.id) == mapped.field_id());
        // Keep historical aliases unless another field has claimed the name.
        let mut names = mapped
            .names()
            .iter()
            .filter(|name| {
                !fields
                    .iter()
                    .any(|f| &f.name == *name && Some(f.id) != mapped.field_id())
            })
            .cloned()
            .collect::<Vec<_>>();
        let nested = if let Some(field) = field {
            if !names.contains(&field.name) {
                names.push(field.name.clone());
            }
            update_name_mapping(
                mapped.fields().iter().map(Arc::as_ref),
                &nested_fields(&field.field_type),
            )
        } else {
            mapped.fields().iter().map(|f| f.as_ref().clone()).collect()
        };
        result.push(MappedField::new(mapped.field_id(), names, nested));
    }
    for field in fields {
        if !result
            .iter()
            .any(|mapped| mapped.field_id() == Some(field.id))
        {
            result.push(MappedField::new(
                Some(field.id),
                vec![field.name.clone()],
                update_name_mapping(std::iter::empty(), &nested_fields(&field.field_type)),
            ));
        }
    }
    result
}

fn nested_fields(ty: &Type) -> Vec<Arc<NestedField>> {
    match ty {
        Type::Struct(value) => value.fields().to_vec(),
        Type::List(value) => vec![value.element_field.clone()],
        Type::Map(value) => vec![value.key_field.clone(), value.value_field.clone()],
        _ => vec![],
    }
}

fn assign_new_ids(field: &mut NestedField, last_id: &mut i32, current: &Schema) {
    // Column DDL does not change existing primitive types. Preserve format-specific
    // annotations that Arrow cannot represent (for example geometry CRS).
    if let Some(old) = current.field_by_id(field.id)
        && matches!(old.field_type.as_ref(), Type::Primitive(_))
    {
        field.field_type = old.field_type.clone();
    }
    if field.id == 0 {
        *last_id += 1;
        field.id = *last_id;
    }
    match field.field_type.as_mut() {
        Type::Struct(value) => {
            let mut fields = value.fields().to_vec();
            for field in &mut fields {
                assign_new_ids(Arc::make_mut(field), last_id, current);
            }
            *value = crate::spec::StructType::new(fields);
        }
        Type::List(value) => {
            assign_new_ids(Arc::make_mut(&mut value.element_field), last_id, current)
        }
        Type::Map(value) => {
            assign_new_ids(Arc::make_mut(&mut value.key_field), last_id, current);
            assign_new_ids(Arc::make_mut(&mut value.value_field), last_id, current);
        }
        _ => {}
    }
}

fn update_nested_field(
    fields: &mut [Arc<NestedField>],
    path: &[String],
    case_sensitive: bool,
    update: impl FnOnce(&mut NestedField) -> Result<()>,
) -> Result<()> {
    let Some((name, rest)) = path.split_first() else {
        return plan_err!("Column name must not be empty");
    };
    let field = fields
        .iter_mut()
        .find(|field| {
            field.name == *name || (!case_sensitive && field.name.eq_ignore_ascii_case(name))
        })
        .ok_or_else(|| DataFusionError::Plan(format!("Column '{name}' does not exist")))?;
    let field = Arc::make_mut(field);
    if rest.is_empty() {
        return update(field);
    }
    match field.field_type.as_mut() {
        Type::Struct(value) => {
            let mut fields = value.fields().to_vec();
            update_nested_field(&mut fields, rest, case_sensitive, update)?;
            *value = crate::spec::StructType::new(fields);
            Ok(())
        }
        Type::List(value) if rest[0].eq_ignore_ascii_case("element") => update_nested_field(
            std::slice::from_mut(&mut value.element_field),
            rest,
            case_sensitive,
            update,
        ),
        Type::Map(value) if rest[0].eq_ignore_ascii_case("key") => update_nested_field(
            std::slice::from_mut(&mut value.key_field),
            rest,
            case_sensitive,
            update,
        ),
        Type::Map(value) if rest[0].eq_ignore_ascii_case("value") => update_nested_field(
            std::slice::from_mut(&mut value.value_field),
            rest,
            case_sensitive,
            update,
        ),
        _ => plan_err!("Column '{}' is not a nested field", path.join(".")),
    }
}

#[cfg(test)]
mod tests {
    #![expect(clippy::expect_used)]

    use datafusion::arrow::datatypes::TimeUnit;
    use lakeserve_common_datafusion::catalog::{CatalogPartitionField, PartitionTransform};

    use super::*;

    /// A table with `id BIGINT, d DATE, s STRING, i INT`, partitioned by `partition` on `d`.
    fn metadata(format_version: u8, partition: Option<&str>) -> TableMetadata {
        let fields = match partition {
            Some(transform) => serde_json::json!([
                {"source-id": 2, "field-id": 1000, "name": "d_part", "transform": transform}
            ]),
            None => serde_json::json!([]),
        };
        let json = serde_json::json!({
            "format-version": format_version,
            "table-uuid": "12345678-1234-1234-1234-123456789012",
            "location": "file:///table",
            "last-sequence-number": 0,
            "next-row-id": 0,
            "last-updated-ms": 0,
            "last-column-id": 4,
            "current-schema-id": 0,
            "schemas": [{"type": "struct", "schema-id": 0, "fields": [
                {"id": 1, "name": "id", "required": false, "type": "long"},
                {"id": 2, "name": "d", "required": false, "type": "date"},
                {"id": 3, "name": "s", "required": false, "type": "string"},
                {"id": 4, "name": "i", "required": false, "type": "int"}
            ]}],
            "default-spec-id": 0,
            "partition-specs": [{"spec-id": 0, "fields": fields}],
            "last-partition-id": 1000,
            "properties": {},
            "default-sort-order-id": 0,
            "sort-orders": [{"order-id": 0, "fields": []}]
        });
        TableMetadata::from_json(json.to_string().as_bytes()).expect("table metadata")
    }

    fn alter_type(metadata: &mut TableMetadata, column: &str, data_type: DataType) -> Result<()> {
        apply_operation(
            metadata,
            &LakeSourceAlterTableOperation::AlterColumnType {
                column_path: vec![column.to_string()],
                data_type,
                case_sensitive: false,
            },
        )
    }

    #[test]
    fn index_properties_validate_the_final_set_atomically() -> Result<()> {
        use crate::equality_index::{Analyzer, COLUMN, INVERTED_COLUMN, IndexConfig, TEXT_COLUMN};

        let mut table = metadata(2, None);
        let set = |key: &str, name: &str| LakeSourceAlterTableOperation::SetTableProperties {
            changes: vec![(key.into(), Some(name.into()))],
            if_exists: false,
        };
        for (key, name) in [
            (COLUMN, "missing"),
            (COLUMN, "id"),
            (TEXT_COLUMN, "i"),
            (INVERTED_COLUMN, "d"),
            (INVERTED_COLUMN, "s.nested"),
        ] {
            assert!(apply_operation(&mut table, &set(key, name)).is_err());
            assert!(table.properties.is_empty());
        }
        apply_operation(&mut table, &set(COLUMN, "s"))?;
        for key in [TEXT_COLUMN, INVERTED_COLUMN] {
            assert!(apply_operation(&mut table, &set(key, "s")).is_err());
            assert!(!table.properties.contains_key(key));
            assert_eq!(table.properties[COLUMN], "s");
        }
        let switch = LakeSourceAlterTableOperation::SetTableProperties {
            changes: vec![
                (INVERTED_COLUMN.into(), Some("i".into())),
                (COLUMN.into(), Some(String::new())),
            ],
            if_exists: false,
        };
        apply_operation(&mut table, &switch)?;
        alter_type(&mut table, "i", DataType::Int64)?;
        let config = IndexConfig::resolve(
            &table.properties,
            table.current_schema().expect("promoted schema"),
        )?
        .expect("inverted index survives integer promotion");
        assert_eq!(config.fields[0].field_id, 4);
        assert_eq!(config.fields[0].kind, Analyzer::Integer);
        Ok(())
    }

    #[test]
    fn column_indexes_follow_the_field_id_through_rename_and_drop() -> Result<()> {
        use lakeserve_common::spec::ColumnChange;

        use crate::equality_index::{Analyzer, COLUMN, INVERTED_COLUMN, IndexConfig, TEXT_COLUMN};
        use crate::spec::catalog::TableUpdate;

        for (key, name, kind) in [
            (COLUMN, "s", Analyzer::String),
            (INVERTED_COLUMN, "s", Analyzer::String),
            (INVERTED_COLUMN, "i", Analyzer::Integer),
            (INVERTED_COLUMN, "id", Analyzer::Integer),
            (TEXT_COLUMN, "s", Analyzer::Text),
            ("lakeserve.indexes.search", "s", Analyzer::Text),
        ] {
            let mut table = metadata(2, None);
            let set = LakeSourceAlterTableOperation::SetTableProperties {
                changes: vec![(key.into(), Some(name.into()))],
                if_exists: false,
            };
            apply_operation(&mut table, &set)?;
            let schema = table.current_schema().expect("current schema");
            let config = IndexConfig::resolve(&table.properties, schema)?.expect("indexed column");
            assert_eq!(config.fields[0].kind, kind);
            assert_eq!(
                Some(config.fields[0].field_id),
                schema.field_id_by_name(name)
            );
            let rename = LakeSourceAlterTableOperation::AlterColumns {
                changes: vec![ColumnChange::Rename {
                    path: vec![name.into()],
                    name: "renamed".into(),
                }],
                case_sensitive: true,
            };
            let (_, updates) = catalog_alter_updates(&table, &rename)?;
            assert!(updates.iter().any(|update| matches!(update,
                TableUpdate::SetProperties { updates } if updates.get(key).is_some_and(|v| v == "renamed"))));
            apply_operation(&mut table, &rename)?;
            assert_eq!(table.properties[key], "renamed");
            let drop_column = LakeSourceAlterTableOperation::AlterColumns {
                changes: vec![ColumnChange::Drop {
                    path: vec!["renamed".into()],
                    if_exists: false,
                }],
                case_sensitive: true,
            };
            let (_, updates) = catalog_alter_updates(&table, &drop_column)?;
            assert!(updates.iter().any(|update| matches!(update,
                TableUpdate::RemoveProperties { removals } if removals.iter().any(|k| k == key))));
            apply_operation(&mut table, &drop_column)?;
            assert!(!table.properties.contains_key(key));
        }
        Ok(())
    }

    #[test]
    fn named_indexes_validate_the_current_schema_and_commit_independently() -> Result<()> {
        use lakeserve_source::lakesource::IndexOperation;

        use crate::spec::catalog::{TableRequirement, TableUpdate};
        let mut table = metadata(2, None);
        let create = |name: &str, column: &str, if_not_exists| {
            LakeSourceAlterTableOperation::Index(IndexOperation::Create {
                name: name.into(),
                column: column.into(),
                if_not_exists,
                case_sensitive: false,
            })
        };
        let drop = |name: &str, if_exists| {
            LakeSourceAlterTableOperation::Index(IndexOperation::Drop {
                name: name.into(),
                if_exists,
                case_sensitive: false,
            })
        };
        let first = create("search", "S", false);
        let (requirements, updates) = catalog_alter_updates(&table, &first)?;
        assert!(
            requirements
                .iter()
                .any(|r| matches!(r, TableRequirement::CurrentSchemaIdMatch { .. }))
        );
        assert!(
            matches!(&updates[..], [TableUpdate::SetProperties { updates }]
            if updates.get("lakeserve.indexes.search").is_some_and(|s| s == "s"))
        );
        apply_operation(&mut table, &first)?;
        for op in [
            create("search", "i", false),
            create("same", "s", false),
            create("other", "d", false),
            create("bad", "unknown", false),
            drop("other", false),
        ] {
            assert!(apply_operation(&mut table, &op).is_err());
        }
        for op in [create("SEARCH", "i", true), drop("absent", true)] {
            assert!(catalog_alter_updates(&table, &op)?.1.is_empty());
        }
        apply_operation(&mut table, &create("by_id", "id", false))?;
        assert_eq!(table.properties.len(), 2);
        let other = drop("SEARCH", false);
        assert!(matches!(&catalog_alter_updates(&table, &other)?.1[..],
            [TableUpdate::RemoveProperties { removals }] if removals == &["lakeserve.indexes.search"]));
        apply_operation(&mut table, &other)?;
        assert_eq!(
            index_properties(&table),
            std::collections::HashMap::from([("lakeserve.indexes.by_id".into(), "id".into())])
        );
        Ok(())
    }

    #[test]
    fn added_partition_fields_get_iceberg_default_names() {
        let mut metadata = metadata(2, None);
        for transform in [
            Some(PartitionTransform::Bucket(4)),
            Some(PartitionTransform::Truncate(2)),
            Some(PartitionTransform::Year),
            None,
        ] {
            let column = if transform == Some(PartitionTransform::Year) {
                "d"
            } else if transform == Some(PartitionTransform::Truncate(2)) {
                "s"
            } else {
                "id"
            };
            apply_operation(
                &mut metadata,
                &LakeSourceAlterTableOperation::AlterPartitionSpec {
                    add: Some((
                        CatalogPartitionField {
                            column: column.to_string(),
                            transform,
                        },
                        None,
                    )),
                    drop: None,
                },
            )
            .expect("add partition field");
        }
        let names = metadata
            .default_partition_spec()
            .expect("spec")
            .fields()
            .iter()
            .map(|field| field.name.clone())
            .collect::<Vec<_>>();
        assert_eq!(names, ["id_bucket_4", "s_trunc_2", "d_year", "id"]);
    }

    #[test]
    fn promotions_follow_iceberg_java() {
        for version in [2, 3] {
            let mut metadata = metadata(version, Some("bucket[4]"));
            alter_type(&mut metadata, "id", DataType::Int64).expect("unchanged type");
            for target in [TimeUnit::Microsecond, TimeUnit::Nanosecond] {
                let error = alter_type(&mut metadata, "d", DataType::Timestamp(target, None))
                    .expect_err("date promotion");
                assert!(
                    error
                        .to_string()
                        .contains("Cannot change column type: d: date -> timestamp"),
                    "{error}"
                );
            }
        }
    }

    #[test]
    fn disallowed_type_changes_name_the_column_and_types() {
        let mut metadata = metadata(3, None);
        for (column, data_type, message) in [
            (
                "d",
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                "d: date -> timestamptz",
            ),
            ("id", DataType::Int32, "id: long -> int"),
            ("s", DataType::Int32, "s: string -> int"),
            ("i", DataType::Int16, "i: int -> Int16"),
            ("i", DataType::Int8, "i: int -> Int8"),
        ] {
            let error = alter_type(&mut metadata, column, data_type).expect_err("disallowed");
            assert!(error.to_string().contains(message), "{error}");
        }
    }

    #[test]
    fn column_defaults_cannot_be_set() {
        let mut metadata = metadata(3, None);
        let error = apply_operation(
            &mut metadata,
            &LakeSourceAlterTableOperation::AlterColumnDefault {
                column_path: vec!["s".to_string()],
                default: Some("'x'".to_string()),
            },
        )
        .expect_err("defaults are rejected");
        assert!(error.to_string().contains("cannot be set through Spark"));
    }

    #[test]
    fn spark_rejects_column_changes_that_are_not_up_casts() {
        let primitive = |t| Type::Primitive(t);
        let decimal = |precision, scale| primitive(PrimitiveType::Decimal { precision, scale });
        for (from, to, expected) in [
            (
                primitive(PrimitiveType::Int),
                primitive(PrimitiveType::Long),
                true,
            ),
            (
                primitive(PrimitiveType::Long),
                primitive(PrimitiveType::Int),
                false,
            ),
            (
                primitive(PrimitiveType::String),
                primitive(PrimitiveType::Int),
                false,
            ),
            (
                primitive(PrimitiveType::Int),
                primitive(PrimitiveType::String),
                true,
            ),
            (
                primitive(PrimitiveType::Date),
                primitive(PrimitiveType::Timestamp),
                true,
            ),
            (primitive(PrimitiveType::Int), decimal(12, 2), true),
            (primitive(PrimitiveType::Int), decimal(10, 2), false),
            (decimal(10, 2), decimal(14, 2), true),
            (decimal(10, 2), decimal(10, 3), false),
        ] {
            assert_eq!(spark_can_up_cast(&from, &to), expected, "{from} to {to}");
        }
    }

    #[test]
    fn a_version_3_column_needs_an_explicit_upgrade() {
        use datafusion::arrow::datatypes::{Field, Schema as ArrowSchema};

        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("d", DataType::Date32, true),
            Field::new("s", DataType::Utf8, true),
            Field::new("i", DataType::Int32, true),
            Field::new("t", DataType::Timestamp(TimeUnit::Nanosecond, None), true),
        ]));
        let add_column = LakeSourceAlterTableOperation::ReplaceColumns {
            schema,
            case_sensitive: false,
        };
        let mut metadata = metadata(2, None);
        let error = apply_operation(&mut metadata, &add_column).expect_err("version 2 table");
        assert!(
            error.to_string().contains(
                "Invalid schema for v2:\n- Invalid type for t: timestamp_ns is not supported until v3\n"
            ),
            "{error}"
        );
        assert!(
            error
                .to_string()
                .contains("ALTER TABLE ... SET TBLPROPERTIES ('format-version' = '3')"),
            "{error}"
        );
        assert_eq!(metadata.format_version, crate::spec::FormatVersion::V2);

        apply_operation(
            &mut metadata,
            &LakeSourceAlterTableOperation::SetTableProperties {
                changes: vec![("format-version".to_string(), Some("3".to_string()))],
                if_exists: false,
            },
        )
        .expect("upgrade");
        apply_operation(&mut metadata, &add_column).expect("version 3 table");
        assert_eq!(metadata.format_version, crate::spec::FormatVersion::V3);
        assert!(
            metadata
                .current_schema()
                .expect("schema")
                .field_by_name("t")
                .is_some()
        );
    }
}
