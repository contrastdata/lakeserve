// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

/// Bootstrap helper for creating the first snapshot in a new or empty Iceberg table
///
/// This module provides utilities for bootstrapping Iceberg tables when:
/// 1. The table metadata file doesn't exist (new table)
/// 2. The table metadata exists but has no current snapshot (e.g., after CREATE TABLE)
use std::collections::HashMap;
use std::sync::Arc;

use bytes::Bytes;
use datafusion_common::{DataFusionError, Result};
use lakeserve_common_datafusion::error::{CommitStateUnknownError, CommitValidationError};
use object_store::ObjectStoreExt;
use url::Url;

use crate::io::StoreContext;
use crate::operations::helpers::{SchemaFor, check_schema_format_version};
use crate::operations::metadata_commit::{PreviousMetadataFile, previous_metadata_log_entry};
use crate::operations::{CommitStatement, PreparedSnapshotCommit, SnapshotProducer, Transaction};
use crate::physical_plan::commit::IcebergCommitInfo;
use crate::spec::metadata::table_metadata::SnapshotLog;
use crate::spec::partition::PartitionSpec;
use crate::spec::schema::Schema as IcebergSchema;
use crate::spec::snapshots::{MAIN_BRANCH, SnapshotBuilder, SnapshotReference, SnapshotRetention};
use crate::spec::{FormatVersion, SortOrder, TableMetadata};
use crate::table::metadata_loader::{
    encode_metadata_file, metadata_file_extension_from_properties, metadata_file_version_from_path,
    write_version_hint,
};
use crate::utils::{WritePathMode, external_error};

/// Strategy for persisting metadata during bootstrap
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PersistStrategy {
    /// Generate and write a new version of the metadata file (standard Iceberg approach)
    NewVersion,
    /// Generate and write a new UUID-style metadata file for catalog-backed tables.
    NewUuidVersion,
}

/// Metadata file naming style for bootstrapping a table with no metadata files.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NewTableMetadataStyle {
    /// Hadoop/path table convention: `metadata/v1.metadata.json`.
    Hadoop,
    /// Catalog table convention: `metadata/00000-<uuid>.metadata.json`.
    Uuid,
}

#[derive(Debug)]
pub struct BootstrapResult {
    pub table_metadata: TableMetadata,
    pub metadata_file: String,
    /// The metadata as JSON, before the file's codec.
    pub metadata_json: Vec<u8>,
    pub(crate) kept: std::collections::HashSet<String>,
}

pub(crate) struct PreparedMetadataVersion {
    metadata_json: Vec<u8>,
    table_metadata: TableMetadata,
    metadata_path: object_store::path::Path,
    version_hint: String,
    metadata_bytes: Vec<u8>,
}

impl PreparedMetadataVersion {
    pub(crate) async fn publish(self, store: &StoreContext) -> Result<BootstrapResult> {
        publish_metadata_version(store, self, None).await
    }

    pub(crate) async fn stage(
        self,
        store: &StoreContext,
        uploads: &mut crate::operations::write::uncommitted::UncommittedFiles,
    ) -> Result<(String, Vec<u8>)> {
        let name = self.metadata_path.filename().ok_or_else(|| {
            DataFusionError::Internal("missing staged Iceberg metadata file name".into())
        })?;
        let path = object_store::path::Path::from("metadata/lakeserve-create").join(name);
        let file = path.to_string();
        uploads
            .create(
                &store.prefixed,
                path,
                Bytes::from(self.metadata_bytes).into(),
            )
            .await?;
        Ok((file, self.metadata_json))
    }
}

fn initial_metadata_version(metadata_style: NewTableMetadataStyle) -> i32 {
    match metadata_style {
        NewTableMetadataStyle::Hadoop => 1,
        NewTableMetadataStyle::Uuid => 0,
    }
}

fn prepare_metadata_version(
    table_metadata: TableMetadata,
    version: i32,
    metadata_style: NewTableMetadataStyle,
) -> Result<PreparedMetadataVersion> {
    let metadata_json = table_metadata.to_json().map_err(external_error)?;
    let file_extension = metadata_file_extension_from_properties(&table_metadata.properties)?;
    let (metadata_file, version_hint) = match metadata_style {
        NewTableMetadataStyle::Hadoop => (
            format!("metadata/v{version}{file_extension}"),
            version.to_string(),
        ),
        NewTableMetadataStyle::Uuid => {
            let file_name = format!("{version:05}-{}{}", uuid::Uuid::new_v4(), file_extension);
            (format!("metadata/{file_name}"), file_name)
        }
    };
    let metadata_bytes =
        encode_metadata_file(&metadata_file, &metadata_json).map_err(external_error)?;
    Ok(PreparedMetadataVersion {
        metadata_json,
        table_metadata,
        version_hint,
        metadata_path: metadata_file.into(),
        metadata_bytes,
    })
}

async fn publish_metadata_version(
    store_ctx: &StoreContext,
    prepared: PreparedMetadataVersion,
    pending: Option<&mut CommitStatement>,
) -> Result<BootstrapResult> {
    let metadata_path = prepared.metadata_path;
    let bytes = Bytes::from(prepared.metadata_bytes);
    let options = object_store::PutOptions {
        mode: object_store::PutMode::Create,
        ..Default::default()
    };
    if let Some(statement) = pending {
        crate::operations::write::uncommitted::UncommittedFiles::put(
            &store_ctx.prefixed,
            &metadata_path,
            bytes.into(),
            options,
        )
        .await?;
        statement.created(metadata_path.to_string());
    } else {
        if let Err(error) = store_ctx
            .prefixed
            .put_opts(&metadata_path, bytes.clone().into(), options)
            .await
        {
            if matches!(error, object_store::Error::AlreadyExists { .. })
                && let Ok(found) =
                    async { store_ctx.prefixed.get(&metadata_path).await?.bytes().await }.await
            {
                if found != bytes {
                    return Err(external_error(CommitValidationError(format!(
                        "another writer published {metadata_path}: {error}"
                    ))));
                }
            } else {
                return Err(external_error(CommitStateUnknownError(format!(
                    "cannot confirm publication of {metadata_path} after {error}"
                ))));
            }
        }
        write_version_hint(&store_ctx.prefixed, &prepared.version_hint).await;
    }

    Ok(BootstrapResult {
        table_metadata: prepared.table_metadata,
        metadata_file: metadata_path.to_string(),
        metadata_json: prepared.metadata_json,
        kept: Default::default(),
    })
}

pub(crate) async fn prepare_bootstrap_snapshot(
    table_url: &Url,
    store_ctx: &StoreContext,
    commit_info: &IcebergCommitInfo,
    table_metadata: &TableMetadata,
    statement: &mut CommitStatement,
) -> Result<PreparedSnapshotCommit> {
    let iceberg_schema = table_metadata
        .current_schema()
        .cloned()
        .ok_or_else(|| DataFusionError::Plan("No current schema in table metadata".to_string()))?;

    let partition_spec = table_metadata
        .default_partition_spec()
        .cloned()
        .unwrap_or_else(PartitionSpec::unpartitioned_spec);
    let format_version = table_metadata.format_version;
    let mut row_lineage_metadata = table_metadata.clone();
    let row_lineage_start_row_id = row_lineage_metadata.row_lineage_start_row_id();

    let empty_snapshot = SnapshotBuilder::new()
        .with_snapshot_id(0)
        .with_sequence_number(0)
        .with_manifest_list(String::new())
        .with_summary(crate::spec::snapshots::Summary::new(
            crate::spec::Operation::Append,
        ))
        .with_schema_id(iceberg_schema.schema_id())
        .build()
        .map_err(DataFusionError::Execution)?;

    let transaction = Transaction::new(
        table_url.to_string(),
        empty_snapshot,
        table_metadata.last_sequence_number,
    );
    let manifest_metadata = crate::spec::manifest::ManifestMetadata::new(
        Arc::new(iceberg_schema.clone()),
        iceberg_schema.schema_id(),
        partition_spec.clone(),
        format_version,
        crate::spec::ManifestContentType::Data,
    );

    let snapshot_producer = SnapshotProducer::new(
        &transaction,
        commit_info.data_files.clone(),
        Some(store_ctx.clone()),
        Some(manifest_metadata),
    )
    .with_bootstrap(true)
    .with_action_summary_properties(
        commit_info
            .action_summary
            .as_ref()
            .map(|summary| summary.properties())
            .unwrap_or_default(),
    )
    .with_added_delete_files(commit_info.delete_files.clone())
    .with_statistics(written_sketches(commit_info))
    .with_partition_specs(table_metadata.partition_specs.clone())
    .with_schema_history(&table_metadata.schemas)
    .with_row_lineage_start_row_id(row_lineage_start_row_id)
    .with_write_path_mode(WritePathMode::Absolute)
    .with_table_properties(&table_metadata.properties)
    .map_err(DataFusionError::Plan)?;

    snapshot_producer
        .prepare(commit_info.snapshot_update_kind, statement)
        .await
        .map_err(DataFusionError::Execution)
}

pub async fn bootstrap_new_table_with_style(
    table_url: &Url,
    store_ctx: &StoreContext,
    commit_info: &IcebergCommitInfo,
    metadata_style: NewTableMetadataStyle,
    statement: &mut CommitStatement,
) -> Result<BootstrapResult> {
    let iceberg_schema: IcebergSchema = commit_info
        .schema
        .clone()
        .ok_or_else(|| DataFusionError::Plan("Missing schema for bootstrap".to_string()))?;
    let partition_spec: PartitionSpec = commit_info
        .partition_spec
        .clone()
        .unwrap_or_else(PartitionSpec::unpartitioned_spec);
    let (format_version, table_properties) =
        crate::properties::metadata_properties_from_table_properties(
            &commit_info.table_properties,
            &iceberg_schema,
        )?;
    check_schema_format_version(&iceberg_schema, format_version, SchemaFor::NewTable)?;

    // Create a minimal transaction context (no parent snapshot)
    let empty_snapshot = SnapshotBuilder::new()
        .with_snapshot_id(0)
        .with_sequence_number(0)
        .with_manifest_list(String::new())
        .with_summary(crate::spec::snapshots::Summary::new(
            crate::spec::Operation::Append,
        ))
        .with_schema_id(iceberg_schema.schema_id())
        .build()
        .map_err(DataFusionError::Execution)?;

    let transaction = Transaction::new(table_url.to_string(), empty_snapshot, 0);
    let manifest_metadata = crate::spec::manifest::ManifestMetadata::new(
        Arc::new(iceberg_schema.clone()),
        iceberg_schema.schema_id(),
        partition_spec.clone(),
        format_version,
        crate::spec::ManifestContentType::Data,
    );
    let row_lineage_start_row_id = (format_version >= FormatVersion::V3).then_some(0);

    // Use SnapshotProducer in bootstrap mode
    let snapshot_producer = SnapshotProducer::new(
        &transaction,
        commit_info.data_files.clone(),
        Some(store_ctx.clone()),
        Some(manifest_metadata),
    )
    .with_bootstrap(true)
    .with_action_summary_properties(
        commit_info
            .action_summary
            .as_ref()
            .map(|summary| summary.properties())
            .unwrap_or_default(),
    )
    .with_added_delete_files(commit_info.delete_files.clone())
    .with_statistics(written_sketches(commit_info))
    .with_partition_specs(vec![partition_spec.clone()])
    .with_row_lineage_start_row_id(row_lineage_start_row_id)
    .with_write_path_mode(WritePathMode::Absolute);

    let prepared_snapshot = snapshot_producer
        .prepare(commit_info.snapshot_update_kind, statement)
        .await
        .map_err(DataFusionError::Execution)?;

    let snapshot = match prepared_snapshot
        .action_commit()
        .updates()
        .iter()
        .find_map(|update| match update {
            crate::spec::catalog::TableUpdate::AddSnapshot { snapshot } => Some(snapshot.clone()),
            _ => None,
        }) {
        Some(snapshot) => snapshot,
        None => {
            prepared_snapshot.cleanup(statement).await;
            return Err(DataFusionError::Plan(
                "No snapshot in bootstrap commit".to_string(),
            ));
        }
    };

    let commit_timestamp_ms = crate::utils::timestamp::monotonic_timestamp_ms();
    let mut table_metadata = TableMetadata {
        format_version,
        table_uuid: None,
        location: table_url.to_string(),
        last_sequence_number: snapshot.sequence_number(),
        last_updated_ms: commit_timestamp_ms,
        last_column_id: iceberg_schema.highest_field_id(),
        schemas: vec![iceberg_schema.clone()],
        current_schema_id: iceberg_schema.schema_id(),
        partition_specs: vec![partition_spec.clone()],
        default_spec_id: partition_spec.spec_id(),
        last_partition_id: partition_spec.last_assigned_field_id(),
        properties: table_properties,
        current_snapshot_id: Some(snapshot.snapshot_id()),
        next_row_id: snapshot.added_rows.and_then(|added_rows| {
            row_lineage_start_row_id.map(|start_row_id| start_row_id + added_rows)
        }),
        encryption_keys: vec![],
        snapshots: vec![snapshot.clone()],
        snapshot_log: vec![SnapshotLog {
            timestamp_ms: snapshot.timestamp_ms(),
            snapshot_id: snapshot.snapshot_id(),
        }],
        metadata_log: vec![],
        sort_orders: vec![],
        default_sort_order_id: None,
        refs: std::iter::once((
            crate::spec::snapshots::MAIN_BRANCH.to_string(),
            SnapshotReference {
                snapshot_id: snapshot.snapshot_id(),
                retention: SnapshotRetention::Branch {
                    min_snapshots_to_keep: None,
                    max_snapshot_age_ms: None,
                    max_ref_age_ms: None,
                },
            },
        ))
        .collect(),
        statistics: vec![],
        partition_statistics: vec![],
    };
    add_statistics(&mut table_metadata, &prepared_snapshot);
    table_metadata.ensure_required_format_fields();

    finish_bootstrap(
        store_ctx,
        table_metadata,
        initial_metadata_version(metadata_style),
        prepared_snapshot,
        metadata_style,
        statement,
    )
    .await
}

pub async fn bootstrap_empty_table_metadata(
    table_url: &Url,
    store_ctx: &StoreContext,
    iceberg_schema: IcebergSchema,
    partition_spec: PartitionSpec,
    table_properties: &[(String, String)],
    metadata_style: NewTableMetadataStyle,
) -> Result<BootstrapResult> {
    let prepared = prepare_empty_table_metadata(
        table_url,
        iceberg_schema,
        partition_spec,
        table_properties,
        metadata_style,
    )?;
    publish_metadata_version(store_ctx, prepared, None).await
}

pub(crate) fn prepare_empty_table_metadata(
    table_url: &Url,
    iceberg_schema: IcebergSchema,
    partition_spec: PartitionSpec,
    table_properties: &[(String, String)],
    metadata_style: NewTableMetadataStyle,
) -> Result<PreparedMetadataVersion> {
    let (format_version, table_properties) =
        crate::properties::metadata_properties_from_table_properties(
            table_properties,
            &iceberg_schema,
        )?;
    check_schema_format_version(&iceberg_schema, format_version, SchemaFor::NewTable)?;
    let commit_timestamp_ms = crate::utils::timestamp::monotonic_timestamp_ms();

    let mut table_metadata = TableMetadata {
        format_version,
        table_uuid: None,
        location: table_url.to_string(),
        last_sequence_number: 0,
        last_updated_ms: commit_timestamp_ms,
        last_column_id: iceberg_schema.highest_field_id(),
        schemas: vec![iceberg_schema.clone()],
        current_schema_id: iceberg_schema.schema_id(),
        partition_specs: vec![partition_spec.clone()],
        default_spec_id: partition_spec.spec_id(),
        last_partition_id: partition_spec.last_assigned_field_id(),
        properties: table_properties,
        current_snapshot_id: Some(-1),
        next_row_id: (format_version >= FormatVersion::V3).then_some(0),
        encryption_keys: vec![],
        snapshots: vec![],
        snapshot_log: vec![],
        metadata_log: vec![],
        sort_orders: vec![],
        default_sort_order_id: None,
        refs: HashMap::new(),
        statistics: vec![],
        partition_statistics: vec![],
    };
    table_metadata.ensure_required_format_fields();

    prepare_metadata_version(
        table_metadata,
        initial_metadata_version(metadata_style),
        metadata_style,
    )
}

pub async fn replace_empty_table_metadata(
    table_url: &Url,
    store_ctx: &StoreContext,
    iceberg_schema: IcebergSchema,
    partition_spec: PartitionSpec,
    table_properties: &[(String, String)],
    previous_metadata: &TableMetadata,
    latest_meta_path: &str,
    metadata_style: NewTableMetadataStyle,
) -> Result<BootstrapResult> {
    let prepared = prepare_empty_table_replacement(
        table_url,
        iceberg_schema,
        partition_spec,
        table_properties,
        previous_metadata,
        latest_meta_path,
        metadata_style,
    )?;
    publish_metadata_version(store_ctx, prepared, None).await
}

pub(crate) fn prepare_empty_table_replacement(
    table_url: &Url,
    iceberg_schema: IcebergSchema,
    partition_spec: PartitionSpec,
    table_properties: &[(String, String)],
    previous_metadata: &TableMetadata,
    latest_meta_path: &str,
    metadata_style: NewTableMetadataStyle,
) -> Result<PreparedMetadataVersion> {
    let previous_entry = previous_metadata_log_entry(
        table_url,
        PreviousMetadataFile::ObjectPath(latest_meta_path),
        previous_metadata.last_updated_ms,
    )?;
    let states_format_version = table_properties
        .iter()
        .any(|(key, _)| key == "format-version");
    let (requested_format_version, table_properties) =
        crate::properties::metadata_properties_from_table_properties(
            table_properties,
            &iceberg_schema,
        )?;
    // A replacement keeps the table's format version unless the statement sets one.
    let format_version = if states_format_version {
        previous_metadata
            .format_version
            .max(requested_format_version)
    } else {
        previous_metadata.format_version
    };
    check_schema_format_version(&iceberg_schema, format_version, SchemaFor::NewTable)?;
    let commit_timestamp_ms = crate::utils::timestamp::monotonic_timestamp_ms();

    let next_row_id = if format_version >= FormatVersion::V3 {
        let mut row_lineage_metadata = previous_metadata.clone();
        row_lineage_metadata.format_version = format_version;
        row_lineage_metadata.row_lineage_start_row_id()
    } else {
        None
    };

    let last_column_id = previous_metadata
        .last_column_id
        .max(iceberg_schema.highest_field_id());
    let last_partition_id = previous_metadata
        .last_partition_id
        .max(partition_spec.last_assigned_field_id());

    let mut replacement_metadata = previous_metadata.clone();
    replacement_metadata.format_version = format_version;
    replacement_metadata.location = table_url.to_string();
    replacement_metadata.last_updated_ms = commit_timestamp_ms;
    replacement_metadata.last_column_id = last_column_id;
    if !replacement_metadata
        .schemas
        .iter()
        .any(|schema| schema.schema_id() == iceberg_schema.schema_id())
    {
        replacement_metadata.schemas.push(iceberg_schema.clone());
    }
    replacement_metadata.current_schema_id = iceberg_schema.schema_id();
    if !replacement_metadata
        .partition_specs
        .iter()
        .any(|spec| spec.spec_id() == partition_spec.spec_id())
    {
        replacement_metadata
            .partition_specs
            .push(partition_spec.clone());
    }
    replacement_metadata.default_spec_id = partition_spec.spec_id();
    replacement_metadata.last_partition_id = last_partition_id;
    replacement_metadata.properties = table_properties;
    // Replacement preserves the UUID, so it must also preserve the retry fence.
    replacement_metadata.properties.extend(
        previous_metadata
            .properties
            .iter()
            .filter(|(k, _)| crate::producer::is_checkpoint_property(k))
            .map(|(k, v)| (k.clone(), v.clone())),
    );
    replacement_metadata.current_snapshot_id = Some(-1);
    replacement_metadata.next_row_id = next_row_id;
    replacement_metadata.metadata_log.push(previous_entry);
    replacement_metadata.refs.remove(MAIN_BRANCH);
    if format_version >= FormatVersion::V2 {
        if !replacement_metadata
            .sort_orders
            .iter()
            .any(|sort_order| sort_order.order_id == 0)
        {
            replacement_metadata
                .sort_orders
                .push(SortOrder::unsorted_order());
        }
        replacement_metadata.default_sort_order_id = Some(0);
    } else {
        replacement_metadata.default_sort_order_id = None;
    }
    replacement_metadata.ensure_required_format_fields();

    let version = metadata_file_version_from_path(latest_meta_path)
        .map(|version| version + 1)
        .unwrap_or_else(|| replacement_metadata.metadata_log.len() as i32 + 1);
    prepare_metadata_version(replacement_metadata, version, metadata_style)
}

/// Bootstrap the first snapshot for an existing table that has no current snapshot
///
/// This is used when a table was created via CREATE TABLE but has no data yet.
/// The persist_strategy determines how the metadata is written:
/// - NewVersion: Creates a new metadata version (standard Iceberg)
/// - NewUuidVersion: Creates a new UUID-style metadata version for catalog-backed tables
pub async fn bootstrap_first_snapshot(
    table_url: &Url,
    store_ctx: &StoreContext,
    commit_info: &IcebergCommitInfo,
    mut table_metadata: TableMetadata,
    latest_meta_path: &str,
    previous_metadata_file: Option<&str>,
    persist_strategy: PersistStrategy,
    statement: &mut CommitStatement,
) -> Result<BootstrapResult> {
    let previous_entry = previous_metadata_log_entry(
        table_url,
        previous_metadata_file.map_or(
            PreviousMetadataFile::ObjectPath(latest_meta_path),
            PreviousMetadataFile::CatalogLocation,
        ),
        table_metadata.last_updated_ms,
    )?;
    let prepared_snapshot = prepare_bootstrap_snapshot(
        table_url,
        store_ctx,
        commit_info,
        &table_metadata,
        statement,
    )
    .await?;

    let snapshot = match prepared_snapshot
        .action_commit()
        .updates()
        .iter()
        .find_map(|update| match update {
            crate::spec::catalog::TableUpdate::AddSnapshot { snapshot } => Some(snapshot.clone()),
            _ => None,
        }) {
        Some(snapshot) => snapshot,
        None => {
            prepared_snapshot.cleanup(statement).await;
            return Err(DataFusionError::Plan(
                "No snapshot in bootstrap commit".to_string(),
            ));
        }
    };

    let commit_timestamp_ms = crate::utils::timestamp::monotonic_timestamp_ms();
    table_metadata.current_snapshot_id = Some(snapshot.snapshot_id());
    table_metadata.snapshots.push(snapshot.clone());
    add_statistics(&mut table_metadata, &prepared_snapshot);
    table_metadata.snapshot_log.push(SnapshotLog {
        timestamp_ms: snapshot.timestamp_ms(),
        snapshot_id: snapshot.snapshot_id(),
    });
    table_metadata.metadata_log.push(previous_entry);
    table_metadata.last_sequence_number = snapshot.sequence_number();
    table_metadata.last_updated_ms = commit_timestamp_ms;
    if let Some(added_rows) = snapshot.added_rows {
        table_metadata.advance_next_row_id(added_rows);
    }

    table_metadata
        .refs
        .entry(MAIN_BRANCH.to_string())
        .or_insert_with(|| SnapshotReference {
            snapshot_id: snapshot.snapshot_id(),
            retention: SnapshotRetention::Branch {
                min_snapshots_to_keep: None,
                max_snapshot_age_ms: None,
                max_ref_age_ms: None,
            },
        });

    let version = metadata_file_version_from_path(latest_meta_path)
        .map(|version| version + 1)
        .unwrap_or_else(|| table_metadata.metadata_log.len() as i32 + 1);
    let metadata_style = match persist_strategy {
        PersistStrategy::NewVersion => NewTableMetadataStyle::Hadoop,
        PersistStrategy::NewUuidVersion => NewTableMetadataStyle::Uuid,
    };
    finish_bootstrap(
        store_ctx,
        table_metadata,
        version,
        prepared_snapshot,
        metadata_style,
        statement,
    )
    .await
}

async fn finish_bootstrap(
    store: &StoreContext,
    metadata: TableMetadata,
    version: i32,
    snapshot: PreparedSnapshotCommit,
    style: NewTableMetadataStyle,
    statement: &mut CommitStatement,
) -> Result<BootstrapResult> {
    let metadata = match prepare_metadata_version(metadata, version, style) {
        Ok(prepared) => prepared,
        Err(error) => {
            snapshot.cleanup(statement).await;
            return Err(error);
        }
    };
    if style == NewTableMetadataStyle::Uuid {
        let mut result = publish_metadata_version(store, metadata, Some(statement)).await?;
        result.kept = snapshot.kept_files();
        result.kept.insert(result.metadata_file.clone());
        Ok(result)
    } else {
        statement.begin_publication()?;
        let result = publish_metadata_version(store, metadata, None)
            .await
            .inspect_err(|error| {
                if matches!(error, DataFusionError::External(e) if e.is::<CommitValidationError>())
                {
                    statement.publication_did_not_happen();
                }
            })?;
        snapshot.commit_succeeded(statement).await;
        Ok(result)
    }
}

/// Writes the metadata file of a staged create or replace with its first snapshot, for a
/// catalog that holds the table's metadata pointer; the caller then swaps the pointer from
/// `base_metadata_location` (none for a create) to the written file.
pub(crate) async fn publish_staged_snapshot(
    table_url: &Url,
    store_ctx: &StoreContext,
    mut table_metadata: TableMetadata,
    prepared_snapshot: &PreparedSnapshotCommit,
    base_metadata_location: Option<&str>,
    statement: &mut CommitStatement,
) -> Result<BootstrapResult> {
    let snapshot = prepared_snapshot
        .action_commit()
        .updates()
        .iter()
        .find_map(|update| match update {
            crate::spec::catalog::TableUpdate::AddSnapshot { snapshot } => Some(snapshot.clone()),
            _ => None,
        })
        .ok_or_else(|| DataFusionError::Plan("No snapshot in staged table commit".to_string()))?;
    if let Some(base) = base_metadata_location {
        let entry = previous_metadata_log_entry(
            table_url,
            PreviousMetadataFile::CatalogLocation(base),
            table_metadata.last_updated_ms,
        )?;
        table_metadata.metadata_log.push(entry);
    }
    let commit_timestamp_ms = crate::utils::timestamp::monotonic_timestamp_ms();
    table_metadata.current_snapshot_id = Some(snapshot.snapshot_id());
    table_metadata.snapshots.push(snapshot.clone());
    add_statistics(&mut table_metadata, prepared_snapshot);
    table_metadata.snapshot_log.push(SnapshotLog {
        timestamp_ms: snapshot.timestamp_ms(),
        snapshot_id: snapshot.snapshot_id(),
    });
    table_metadata.last_sequence_number = snapshot.sequence_number();
    table_metadata.last_updated_ms = commit_timestamp_ms;
    if let Some(added_rows) = snapshot.added_rows {
        table_metadata.advance_next_row_id(added_rows);
    }
    table_metadata.refs.insert(
        MAIN_BRANCH.to_string(),
        SnapshotReference {
            snapshot_id: snapshot.snapshot_id(),
            retention: SnapshotRetention::Branch {
                min_snapshots_to_keep: None,
                max_snapshot_age_ms: None,
                max_ref_age_ms: None,
            },
        },
    );
    let version = base_metadata_location
        .and_then(metadata_file_version_from_path)
        .map(|version| version + 1)
        .unwrap_or(0);
    let prepared = prepare_metadata_version(table_metadata, version, NewTableMetadataStyle::Uuid)?;
    publish_metadata_version(store_ctx, prepared, Some(statement)).await
}

/// The sketches of the rows a write wrote, which are all the rows of the first snapshot of a
/// table.
fn written_sketches(
    commit_info: &IcebergCommitInfo,
) -> Option<crate::operations::statistics_file::SnapshotSketches> {
    let sketches = commit_info.statistics.as_ref()?.sketches.clone()?;
    Some(crate::operations::statistics_file::replacing_sketches(
        sketches,
        commit_info.row_count,
    ))
}

/// Adds to `table_metadata` the statistics file that `prepared_snapshot` wrote for its snapshot.
fn add_statistics(table_metadata: &mut TableMetadata, prepared_snapshot: &PreparedSnapshotCommit) {
    for update in prepared_snapshot.action_commit().updates() {
        if let crate::spec::catalog::TableUpdate::SetStatistics { statistics } = update {
            table_metadata
                .statistics
                .retain(|file| file.snapshot_id != statistics.snapshot_id);
            table_metadata.statistics.push(statistics.clone());
        }
    }
}

#[cfg(test)]
#[expect(clippy::expect_used)]
mod tests {
    use std::ops::Range;

    use futures::TryStreamExt;
    use futures::stream::BoxStream;
    use object_store::path::Path;
    use object_store::{
        CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
        ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult,
    };

    use super::*;
    use crate::spec::{
        BlobMetadata, NestedField, NullOrder, Operation, PartitionStatisticsFile, PrimitiveType,
        SortDirection, SortField, SortOrder, StatisticsFile, Transform, Type,
    };

    #[derive(Debug)]
    struct TestStore {
        memory_store: Arc<object_store::memory::InMemory>,
        put: PutFault,
    }

    #[derive(Debug)]
    enum PutFault {
        Reject(&'static str),
        LoseMetadataReply,
        Delayed {
            started: tokio::sync::mpsc::UnboundedSender<Path>,
            release: Arc<tokio::sync::Notify>,
            finished: tokio::sync::mpsc::UnboundedSender<bool>,
        },
    }

    impl std::fmt::Display for TestStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "bootstrap test store")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for TestStore {
        async fn put_opts(
            &self,
            location: &Path,
            payload: PutPayload,
            opts: PutOptions,
        ) -> object_store::Result<PutResult> {
            match &self.put {
                PutFault::Reject(suffix) if location.as_ref().ends_with(suffix) => {
                    return Err(object_store::Error::Generic {
                        store: "fail-put",
                        source: Box::new(std::io::Error::other("injected put failure")),
                    });
                }
                PutFault::LoseMetadataReply if location.as_ref().ends_with(".metadata.json") => {
                    self.memory_store.put_opts(location, payload, opts).await?;
                    return Err(object_store::Error::Generic {
                        store: "lost-reply",
                        source: "reply lost after PUT".into(),
                    });
                }
                PutFault::Delayed {
                    started,
                    release,
                    finished,
                } => {
                    let key = location.clone();
                    let _ = started.send(key.clone());
                    let store = Arc::clone(&self.memory_store);
                    let release = Arc::clone(release);
                    let finished = finished.clone();
                    return tokio::spawn(async move {
                        release.notified().await;
                        let result = store.put_opts(&key, payload, opts).await;
                        let _ = finished.send(result.is_ok());
                        result
                    })
                    .await?;
                }
                PutFault::Reject(_) | PutFault::LoseMetadataReply => {}
            }
            self.memory_store.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: PutMultipartOptions,
        ) -> object_store::Result<Box<dyn MultipartUpload>> {
            self.memory_store.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &Path,
            options: GetOptions,
        ) -> object_store::Result<GetResult> {
            self.memory_store.get_opts(location, options).await
        }

        async fn get_ranges(
            &self,
            location: &Path,
            ranges: &[Range<u64>],
        ) -> object_store::Result<Vec<Bytes>> {
            self.memory_store.get_ranges(location, ranges).await
        }

        fn delete_stream(
            &self,
            locations: BoxStream<'static, object_store::Result<Path>>,
        ) -> BoxStream<'static, object_store::Result<Path>> {
            self.memory_store.delete_stream(locations)
        }

        fn list(
            &self,
            prefix: Option<&Path>,
        ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
            self.memory_store.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&Path>,
        ) -> object_store::Result<ListResult> {
            self.memory_store.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &Path,
            to: &Path,
            options: CopyOptions,
        ) -> object_store::Result<()> {
            self.memory_store.copy_opts(from, to, options).await
        }
    }

    #[tokio::test(start_paused = true)]
    async fn standalone_create_cancellation_reclaims_a_metadata_put_that_finishes_late()
    -> Result<()> {
        use std::time::Duration;

        use datafusion::prelude::SessionContext;
        use lakeserve_common_datafusion::catalog::{
            CatalogProviderId, CatalogTableIdentity, CommitAuthority, LakehouseAuthority,
            LakehouseExecutionContext, LakehouseFormat, LakehouseOperation,
            MetadataPointerAuthority, ScanAuthority, TableLifecycle,
        };
        use lakeserve_source::lakesource::{
            LakeSource, LakeSourceCreateTableColumn, LakeSourceCreateTableInfo,
        };

        let url = Url::parse("s3://bucket/t/").expect("URL");
        let session = SessionContext::new();
        let memory = Arc::new(object_store::memory::InMemory::new());
        let (started, mut seen) = tokio::sync::mpsc::unbounded_channel();
        let (finished, mut put) = tokio::sync::mpsc::unbounded_channel();
        let release = Arc::new(tokio::sync::Notify::new());
        session.runtime_env().register_object_store(
            &url,
            Arc::new(TestStore {
                memory_store: Arc::clone(&memory),
                put: PutFault::Delayed {
                    started,
                    release: Arc::clone(&release),
                    finished,
                },
            }),
        );
        let context = LakehouseExecutionContext::catalog_table_context(
            CatalogProviderId("c".into()),
            vec!["c".into(), "db".into(), "t".into()],
            CatalogTableIdentity {
                table_id: None,
                table_uri: Some(url.to_string()),
            },
            LakehouseOperation::Create,
            LakehouseFormat::Iceberg,
            LakehouseAuthority::CatalogAuthoritative {
                lifecycle: TableLifecycle::Managed,
                pointer: MetadataPointerAuthority::CatalogPropertyCas,
                commit: CommitAuthority::IcebergMetadataLocationCas,
            },
            ScanAuthority::ClientLakeSource,
        );
        let info = LakeSourceCreateTableInfo {
            path: url.to_string(),
            columns: vec![LakeSourceCreateTableColumn {
                name: "id".into(),
                data_type: datafusion::arrow::datatypes::DataType::Int64,
                nullable: true,
                comment: None,
                default: None,
                generated_always_as: None,
                identity: None,
            }],
            comment: None,
            partition_by: vec![],
            properties: vec![],
            replace: false,
            lakehouse_table: Some(context),
        };
        let state = session.state();
        let mut create = Box::pin(crate::lake_source::IcebergLakeSource.create_table_metadata(
            session.runtime_env(),
            state.config(),
            info,
        ));
        let file = tokio::select! {
            result = &mut create => { result?; return datafusion_common::exec_err!("CREATE completed before its PUT"); }
            key = seen.recv() => key.expect("PUT started"),
        };
        assert!(file.as_ref().ends_with(".metadata.json"), "{file}");
        drop(create);
        tokio::time::sleep(Duration::from_secs(24 * 3600)).await;
        release.notify_one();
        assert_eq!(put.recv().await, Some(true));
        let deleted = tokio::time::timeout(Duration::from_secs(10), async {
            while memory.head(&file).await.is_ok() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .is_ok();
        assert!(deleted, "cancelled CREATE leaked {file}");
        Ok(())
    }

    #[tokio::test]
    async fn failed_conditional_create_does_not_claim_an_existing_object() -> Result<()> {
        let memory = Arc::new(object_store::memory::InMemory::new());
        let path = Path::from("metadata/stats.puffin");
        memory
            .put(&path, PutPayload::from_static(b"already published"))
            .await?;
        let store: Arc<dyn ObjectStore> = Arc::new(TestStore {
            memory_store: Arc::clone(&memory),
            put: PutFault::Reject("stats.puffin"),
        });
        let mut files = crate::operations::write::uncommitted::UncommittedFiles::default();
        assert!(
            files
                .create(&store, path.clone(), PutPayload::from_static(b"new"))
                .await
                .is_err()
        );
        files.delete().await;
        assert!(memory.head(&path).await.is_ok());
        Ok(())
    }

    #[tokio::test]
    async fn a_lost_hadoop_bootstrap_reply_reports_an_unknown_commit() -> Result<()> {
        let url = Url::parse("memory:///t/").expect("url");
        let store = StoreContext::new(
            Arc::new(TestStore {
                memory_store: Arc::new(object_store::memory::InMemory::new()),
                put: PutFault::LoseMetadataReply,
            }),
            &url,
        )?;
        let result = bootstrap_empty_table_metadata(
            &url,
            &store,
            IcebergSchema::builder().build().expect("schema"),
            PartitionSpec::unpartitioned_spec(),
            &[],
            NewTableMetadataStyle::Hadoop,
        )
        .await;
        assert!(
            matches!(result, Err(DataFusionError::External(e)) if e.is::<CommitStateUnknownError>())
        );
        store
            .prefixed
            .head(&Path::from("metadata/v1.metadata.json"))
            .await?;
        Ok(())
    }

    #[tokio::test]
    async fn bootstrap_cannot_overwrite_an_existing_metadata_version() {
        let table_url = Url::parse("file:///tmp/bootstrap-conflict/").expect("table URL");
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let store_ctx = StoreContext::new(store, &table_url).expect("store context");
        let schema = IcebergSchema::builder()
            .with_fields([Arc::new(NestedField::required(
                1,
                "id",
                Type::Primitive(PrimitiveType::Int),
            ))])
            .build()
            .expect("schema");
        let original = bootstrap_empty_table_metadata(
            &table_url,
            &store_ctx,
            schema.clone(),
            PartitionSpec::unpartitioned_spec(),
            &[],
            NewTableMetadataStyle::Hadoop,
        )
        .await
        .expect("first creation");
        let path = Path::from(original.metadata_file);
        let before = store_ctx
            .prefixed
            .get(&path)
            .await
            .expect("metadata")
            .bytes()
            .await
            .expect("bytes");
        let conflict = bootstrap_empty_table_metadata(
            &table_url,
            &store_ctx,
            schema,
            PartitionSpec::unpartitioned_spec(),
            &[("other".into(), "writer".into())],
            NewTableMetadataStyle::Hadoop,
        )
        .await;
        assert!(conflict.is_err());
        let after = store_ctx
            .prefixed
            .get(&path)
            .await
            .expect("metadata")
            .bytes()
            .await
            .expect("bytes");
        assert_eq!(before, after);
    }

    #[test]
    fn bootstrap_metadata_ignores_version_hint_failure() {
        futures::executor::block_on(async {
            let table_url = Url::parse("file:///tmp/version-hint-failure/").expect("table URL");
            let memory_store = Arc::new(object_store::memory::InMemory::new());
            let store: Arc<dyn ObjectStore> = Arc::new(TestStore {
                memory_store,
                put: PutFault::Reject("metadata/version-hint.text"),
            });
            let store_ctx = StoreContext::new(store, &table_url).expect("store context");
            let schema = IcebergSchema::builder()
                .with_schema_id(1)
                .with_fields([Arc::new(NestedField::required(
                    1,
                    "id",
                    Type::Primitive(PrimitiveType::Int),
                ))])
                .build()
                .expect("schema");

            let bootstrap = bootstrap_empty_table_metadata(
                &table_url,
                &store_ctx,
                schema,
                PartitionSpec::builder().with_spec_id(1).build(),
                &[("format-version".to_string(), "2".to_string())],
                NewTableMetadataStyle::Hadoop,
            )
            .await
            .expect("metadata publication must not depend on the version hint");

            store_ctx
                .prefixed
                .head(&Path::from(bootstrap.metadata_file))
                .await
                .expect("published metadata file");
        });
    }

    #[test]
    fn bootstrap_metadata_failure_preserves_snapshot_artifacts_when_publication_is_unknown() {
        futures::executor::block_on(async {
            let table_url =
                Url::parse("file:///tmp/bootstrap-metadata-failure/").expect("table URL");
            let memory_store = Arc::new(object_store::memory::InMemory::new());
            let store: Arc<dyn ObjectStore> = Arc::new(TestStore {
                memory_store: Arc::clone(&memory_store),
                put: PutFault::Reject(".metadata.json"),
            });
            let store_ctx = StoreContext::new(store, &table_url).expect("store context");
            let schema = IcebergSchema::builder()
                .with_schema_id(1)
                .with_fields([Arc::new(NestedField::required(
                    1,
                    "id",
                    Type::Primitive(PrimitiveType::Int),
                ))])
                .build()
                .expect("schema");
            let commit_info = IcebergCommitInfo {
                table_uri: table_url.to_string(),
                row_count: 0,
                data_files: vec![],
                delete_files: vec![],
                manifest_path: String::new(),
                manifest_list_path: String::new(),
                updates: vec![],
                requirements: vec![],
                action_summary: None,
                table_properties: vec![("format-version".to_string(), "2".to_string())],
                lakehouse_table: None,
                snapshot_update_kind: crate::operations::SnapshotUpdateKind::FastAppend,
                schema: Some(schema),
                partition_spec: Some(PartitionSpec::builder().with_spec_id(1).build()),
                statistics: None,
            };

            let mut statement = CommitStatement::new(1);
            let result = bootstrap_new_table_with_style(
                &table_url,
                &store_ctx,
                &commit_info,
                NewTableMetadataStyle::Hadoop,
                &mut statement,
            )
            .await;
            statement.abandon().await;

            assert!(
                matches!(result, Err(DataFusionError::External(ref e)) if e.is::<lakeserve_common_datafusion::error::CommitStateUnknownError>())
            );
            let remaining = memory_store
                .list(None)
                .try_collect::<Vec<_>>()
                .await
                .expect("list objects after failed bootstrap");
            assert!(
                remaining
                    .iter()
                    .any(|object| object.location.as_ref().contains("metadata/snap-")),
                "snapshot artifacts were removed after uncertain publication: {remaining:?}"
            );
        });
    }

    #[tokio::test]
    async fn a_conflicting_hadoop_bootstrap_does_not_leak_snapshot_artifacts() -> Result<()> {
        let url = Url::parse("memory:///table/").expect("table URL");
        let ctx = StoreContext::new(Arc::new(object_store::memory::InMemory::new()), &url)?;
        let head = Path::from("metadata/v1.metadata.json");
        ctx.prefixed
            .put(&head, PutPayload::from_static(b"other writer"))
            .await?;
        let mut statement = CommitStatement::new(1);
        assert!(
            bootstrap_new_table_with_style(
                &url,
                &ctx,
                &empty_commit(&url),
                NewTableMetadataStyle::Hadoop,
                &mut statement,
            )
            .await
            .is_err()
        );
        statement.abandon().await;
        assert_eq!(
            ctx.prefixed.list(None).try_collect::<Vec<_>>().await?.len(),
            1
        );
        assert_eq!(
            ctx.prefixed.get(&head).await?.bytes().await?,
            b"other writer"[..]
        );
        Ok(())
    }

    fn empty_commit(url: &Url) -> IcebergCommitInfo {
        IcebergCommitInfo {
            table_uri: url.to_string(),
            row_count: 0,
            data_files: vec![],
            delete_files: vec![],
            manifest_path: String::new(),
            manifest_list_path: String::new(),
            updates: vec![],
            requirements: vec![],
            action_summary: None,
            table_properties: vec![],
            lakehouse_table: None,
            snapshot_update_kind: crate::operations::SnapshotUpdateKind::FastAppend,
            schema: Some(IcebergSchema::builder().build().expect("schema")),
            partition_spec: None,
            statistics: None,
        }
    }

    #[tokio::test]
    async fn abandoning_a_staged_first_snapshot_removes_metadata_and_manifests() {
        let url = Url::parse("memory:///table/").expect("table URL");
        let ctx = StoreContext::new(Arc::new(object_store::memory::InMemory::new()), &url)
            .expect("store");
        let info = empty_commit(&url);
        let mut statement = CommitStatement::new(1);
        bootstrap_new_table_with_style(
            &url,
            &ctx,
            &info,
            NewTableMetadataStyle::Uuid,
            &mut statement,
        )
        .await
        .expect("staged");
        assert!(
            !ctx.prefixed
                .list(None)
                .try_collect::<Vec<_>>()
                .await
                .expect("list")
                .is_empty()
        );
        statement.abandon().await;
        assert!(
            ctx.prefixed
                .list(None)
                .try_collect::<Vec<_>>()
                .await
                .expect("list")
                .is_empty()
        );
    }

    #[test]
    fn bootstrap_metadata_preparation_failure_cleans_snapshot_artifacts() {
        futures::executor::block_on(async {
            let table_url = Url::parse("file:///tmp/bootstrap-metadata-preparation-failure/")
                .expect("table URL");
            let memory_store = Arc::new(object_store::memory::InMemory::new());
            let store: Arc<dyn ObjectStore> = memory_store.clone();
            let store_ctx = StoreContext::new(store, &table_url).expect("store context");
            let schema = IcebergSchema::builder()
                .with_schema_id(1)
                .with_fields([Arc::new(NestedField::required(
                    1,
                    "id",
                    Type::Primitive(PrimitiveType::Int),
                ))])
                .build()
                .expect("schema");
            let commit_info = IcebergCommitInfo {
                table_uri: table_url.to_string(),
                row_count: 0,
                data_files: vec![],
                delete_files: vec![],
                manifest_path: String::new(),
                manifest_list_path: String::new(),
                updates: vec![],
                requirements: vec![],
                action_summary: None,
                table_properties: vec![
                    ("format-version".to_string(), "2".to_string()),
                    (
                        "write.metadata.compression-codec".to_string(),
                        "zstd".to_string(),
                    ),
                ],
                lakehouse_table: None,
                snapshot_update_kind: crate::operations::SnapshotUpdateKind::FastAppend,
                schema: Some(schema),
                partition_spec: Some(PartitionSpec::builder().with_spec_id(1).build()),
                statistics: None,
            };

            let mut statement = CommitStatement::new(1);
            let error = bootstrap_new_table_with_style(
                &table_url,
                &store_ctx,
                &commit_info,
                NewTableMetadataStyle::Hadoop,
                &mut statement,
            )
            .await
            .expect_err("unsupported metadata codec must fail before publication");
            statement.abandon().await;
            assert!(
                error
                    .to_string()
                    .contains("Unsupported Iceberg metadata compression codec")
            );

            let remaining = memory_store
                .list(None)
                .try_collect::<Vec<_>>()
                .await
                .expect("list objects after failed bootstrap");
            assert!(
                remaining.is_empty(),
                "snapshot artifacts remain after metadata preparation failed: {remaining:?}"
            );
        });
    }

    #[test]
    fn replace_preserves_historical_snapshot_metadata_without_main_reference() {
        futures::executor::block_on(async {
            let table_url = Url::parse("file:///tmp/replaced-table/").expect("table URL");
            let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
            let store_ctx = StoreContext::new(store, &table_url).expect("store context");
            let original_schema = IcebergSchema::builder()
                .with_schema_id(1)
                .with_fields([Arc::new(NestedField::required(
                    1,
                    "id",
                    Type::Primitive(PrimitiveType::Int),
                ))])
                .build()
                .expect("original schema");
            let original_spec = PartitionSpec::builder().with_spec_id(1).build();
            let table_properties = vec![("format-version".to_string(), "2".to_string())];
            let bootstrap = bootstrap_empty_table_metadata(
                &table_url,
                &store_ctx,
                original_schema,
                original_spec,
                &table_properties,
                NewTableMetadataStyle::Hadoop,
            )
            .await
            .expect("bootstrap metadata");

            let mut previous = bootstrap.table_metadata;
            let historical_snapshot = SnapshotBuilder::new()
                .with_snapshot_id(17)
                .with_sequence_number(4)
                .with_timestamp_ms(123)
                .with_manifest_list("file:///tmp/replaced-table/metadata/snap-17.avro")
                .with_summary(crate::spec::snapshots::Summary::new(Operation::Append))
                .with_schema_id(1)
                .build()
                .expect("historical snapshot");
            previous.last_sequence_number = historical_snapshot.sequence_number();
            previous.current_snapshot_id = Some(historical_snapshot.snapshot_id());
            previous.snapshots = vec![historical_snapshot.clone()];
            previous.snapshot_log = vec![SnapshotLog {
                timestamp_ms: historical_snapshot.timestamp_ms,
                snapshot_id: historical_snapshot.snapshot_id(),
            }];
            previous.refs.insert(
                MAIN_BRANCH.to_string(),
                SnapshotReference {
                    snapshot_id: historical_snapshot.snapshot_id(),
                    retention: SnapshotRetention::Branch {
                        min_snapshots_to_keep: None,
                        max_snapshot_age_ms: None,
                        max_ref_age_ms: None,
                    },
                },
            );
            previous.refs.insert(
                "before_replace".to_string(),
                SnapshotReference {
                    snapshot_id: historical_snapshot.snapshot_id(),
                    retention: SnapshotRetention::Tag {
                        max_ref_age_ms: Some(86_400_000),
                    },
                },
            );
            previous.sort_orders = vec![SortOrder {
                order_id: 7,
                fields: vec![SortField {
                    source_id: 1,
                    source_ids: vec![],
                    transform: Transform::Identity,
                    direction: SortDirection::Ascending,
                    null_order: NullOrder::Last,
                }],
            }];
            previous.default_sort_order_id = Some(7);
            previous.statistics = vec![StatisticsFile {
                snapshot_id: historical_snapshot.snapshot_id(),
                statistics_path: "file:///tmp/replaced-table/metadata/stats.puffin".to_string(),
                file_size_in_bytes: 101,
                file_footer_size_in_bytes: 11,
                key_metadata: Some("key".to_string()),
                blob_metadata: vec![BlobMetadata {
                    r#type: "apache-datasketches-theta-v1".to_string(),
                    snapshot_id: historical_snapshot.snapshot_id(),
                    sequence_number: historical_snapshot.sequence_number(),
                    fields: vec![1],
                    properties: HashMap::from([("ndv".to_string(), "3".to_string())]),
                }],
            }];
            previous.partition_statistics = vec![PartitionStatisticsFile {
                snapshot_id: historical_snapshot.snapshot_id(),
                statistics_path: "file:///tmp/replaced-table/metadata/partition-stats.parquet"
                    .to_string(),
                file_size_in_bytes: 202,
            }];

            let replacement_schema = IcebergSchema::builder()
                .with_schema_id(2)
                .with_fields([Arc::new(NestedField::required(
                    2,
                    "value",
                    Type::Primitive(PrimitiveType::String),
                ))])
                .build()
                .expect("replacement schema");
            let replacement_spec = PartitionSpec::builder().with_spec_id(2).build();
            let replacement = replace_empty_table_metadata(
                &table_url,
                &store_ctx,
                replacement_schema,
                replacement_spec,
                &table_properties,
                &previous,
                &bootstrap.metadata_file,
                NewTableMetadataStyle::Hadoop,
            )
            .await
            .expect("replacement metadata")
            .table_metadata;

            assert_eq!(replacement.current_snapshot_id, Some(-1));
            assert_eq!(replacement.last_sequence_number, 4);
            assert_eq!(replacement.snapshots, vec![historical_snapshot]);
            assert_eq!(replacement.snapshot_log.len(), 1);
            assert_eq!(replacement.snapshot_log[0].snapshot_id, 17);
            assert!(!replacement.refs.contains_key(MAIN_BRANCH));
            assert_eq!(
                replacement
                    .refs
                    .get("before_replace")
                    .map(|reference| reference.snapshot_id),
                Some(17)
            );
            assert!(
                previous
                    .sort_orders
                    .iter()
                    .all(|sort_order| replacement.sort_orders.contains(sort_order))
            );
            assert_eq!(replacement.default_sort_order_id, Some(0));
            assert!(
                replacement
                    .sort_orders
                    .iter()
                    .any(|sort_order| sort_order.order_id == 0 && sort_order.fields.is_empty())
            );
            assert_eq!(replacement.statistics, previous.statistics);
            assert_eq!(
                replacement.partition_statistics,
                previous.partition_statistics
            );
        });
    }
}
