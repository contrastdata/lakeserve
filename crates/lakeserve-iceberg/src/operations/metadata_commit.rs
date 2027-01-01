use std::collections::{HashMap, HashSet};
use std::fmt::Display;
use std::sync::Arc;

use bytes::Bytes;
use datafusion_common::{DataFusionError, Result, internal_err, plan_err};
use lakeserve_common_datafusion::error::CommitStateUnknownError;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use url::Url;

use crate::io::StoreContext;
use crate::spec::partition::{PartitionSpec, UNPARTITIONED_LAST_ASSIGNED_ID, UnboundPartitionSpec};
use crate::spec::snapshots::MAIN_BRANCH;
use crate::spec::sort::SortOrder;
use crate::spec::{
    FormatVersion, MetadataLog, Schema, SnapshotLog, TableMetadata, TableRequirement, TableUpdate,
};
use crate::table::metadata_loader::{
    hadoop_metadata_file_names, metadata_file_extension_from_properties, metadata_file_payload,
    metadata_location_to_object_path, table_metadata_location, write_version_hint,
};
use crate::utils::external_error;
use crate::utils::metadata::metadata_files_for_version;

const METADATA_PREVIOUS_VERSIONS_MAX: &str = "write.metadata.previous-versions-max";
const METADATA_PREVIOUS_VERSIONS_MAX_DEFAULT: usize = 100;
const METADATA_DELETE_AFTER_COMMIT_ENABLED: &str = "write.metadata.delete-after-commit.enabled";
/// The id a commit's update uses for the schema, partition spec or sort order that an earlier
/// update of the commit added.
const LAST_ADDED: i32 = -1;

#[derive(Clone, Copy)]
pub enum MetadataFileStyle {
    /// Path tables can have both numbered and UUID-suffixed names.
    Versioned,
    /// A locked Hadoop catalog discovers versions by their three exact names.
    Hadoop,
    Unique,
}

/// Whose file a write found at its path.
enum Found {
    Ours,
    Others,
    Absent,
}

#[derive(Debug, PartialEq, Eq)]
pub enum MetadataWriteOutcome {
    Written,
    Conflict,
}

/// A prepared metadata object. Catalog pointer publication remains the caller's responsibility.
pub struct MetadataFileCommit {
    path: Path,
    location: String,
    /// The metadata as JSON, before the file's codec.
    json: Bytes,
    bytes: Bytes,
    version: i32,
    style: MetadataFileStyle,
    version_hint: String,
}

impl MetadataFileCommit {
    pub fn prepare(
        table_url: &Url,
        metadata: &TableMetadata,
        version: i32,
        style: MetadataFileStyle,
    ) -> Result<Self> {
        let json = Bytes::from(metadata.to_json().map_err(external_error)?);
        let extension = metadata_file_extension_from_properties(&metadata.properties)?;
        let (file, version_hint) = match style {
            MetadataFileStyle::Versioned | MetadataFileStyle::Hadoop => (
                format!("metadata/v{version}{extension}"),
                version.to_string(),
            ),
            MetadataFileStyle::Unique => {
                let name = format!("{version:05}-{}{extension}", uuid::Uuid::new_v4());
                (format!("metadata/{name}"), name)
            }
        };
        let location = table_metadata_location(table_url, &file)?;
        let bytes = metadata_file_payload(&file, &json).map_err(external_error)?;
        Ok(Self {
            path: Path::from(file),
            location,
            json,
            bytes,
            version,
            style,
            version_hint,
        })
    }

    pub fn location(&self) -> &str {
        &self.location
    }

    /// The exact document to be published, before file compression.
    pub fn metadata_json(&self) -> &[u8] {
        &self.json
    }

    /// Holds the written metadata in `cache` under its location.
    pub(crate) fn remember(&self, cache: &crate::cache::IcebergMetadataCache) {
        cache.insert_written_metadata(&self.location, &self.json);
    }

    /// Only definite conflicts may be retried. A versioned file is the commit itself, so another
    /// failure leaves it uncertain and fails with a [`CommitStateUnknownError`]; a uniquely named
    /// file publishes nothing until a catalog names it, so its failures are definite.
    ///
    /// The object store may send the write again after an answer it did not get, and the retry
    /// then finds the object that the first request wrote. A file found at this file's path is
    /// therefore this commit's own when it holds this commit's bytes, and another writer's
    /// otherwise.
    pub async fn write(&self, store: &StoreContext) -> Result<MetadataWriteOutcome> {
        use crate::operations::write::uncommitted::UncommittedFiles;
        let mut upload = UncommittedFiles::default();
        let result = if matches!(self.style, MetadataFileStyle::Unique) {
            upload
                .create(
                    &store.prefixed,
                    self.path.clone(),
                    self.bytes.clone().into(),
                )
                .await
        } else {
            store
                .prefixed
                .put_opts(
                    &self.path,
                    self.bytes.clone().into(),
                    object_store::PutOptions {
                        mode: object_store::PutMode::Create,
                        ..Default::default()
                    },
                )
                .await
                .map(|_| ())
        };
        match result {
            Ok(_) => {}
            Err(object_store::Error::AlreadyExists { .. }) => match self.found(store).await {
                Ok(Found::Ours) => log::warn!(
                    "Iceberg metadata file {} was written by an earlier attempt of this write",
                    self.path
                ),
                Ok(Found::Others | Found::Absent) => return Ok(MetadataWriteOutcome::Conflict),
                Err(check) => {
                    return Err(self.failed(format!(
                        "it exists and cannot be read to tell whose it is: {check}"
                    )));
                }
            },
            Err(error) => match self.found(store).await {
                Ok(Found::Ours) => log::warn!(
                    "Iceberg metadata file {} was written although writing it failed: {error}",
                    self.path
                ),
                Ok(Found::Others) => {
                    upload.hand_on();
                    return Ok(MetadataWriteOutcome::Conflict);
                }
                Ok(Found::Absent) | Err(_) => return Err(self.failed(error.to_string())),
            },
        }
        if self.has_competing_version(store).await.map_err(|e| {
            self.failed(format!("cannot check for another file of its version: {e}"))
        })? {
            match store.prefixed.delete(&self.path).await {
                Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
                Err(error) => {
                    return Err(self.failed(format!(
                        "another file has its version, and removing it failed: {error}"
                    )));
                }
            }
            return Ok(MetadataWriteOutcome::Conflict);
        }
        upload.hand_on();
        Ok(MetadataWriteOutcome::Written)
    }

    /// A Hadoop catalog publishes only vN files, under the table lock. Check
    /// exactly the other encodings its readers recognize, even after a successful
    /// conditional create. Listing the metadata directory here would stat every
    /// old version, manifest, manifest list and statistics file on every append.
    async fn has_competing_version(&self, store: &StoreContext) -> Result<bool> {
        match self.style {
            MetadataFileStyle::Unique => Ok(false),
            MetadataFileStyle::Versioned => Ok(metadata_files_for_version(store, self.version)
                .await?
                .iter()
                .any(|file| file != self.path.as_ref())),
            MetadataFileStyle::Hadoop => {
                for name in hadoop_metadata_file_names(self.version) {
                    let path = Path::from("metadata").join(name);
                    if path == self.path {
                        continue;
                    }
                    match store.prefixed.head(&path).await {
                        Ok(_) => return Ok(true),
                        Err(object_store::Error::NotFound { .. }) => {}
                        Err(error) => return Err(external_error(error)),
                    }
                }
                Ok(false)
            }
        }
    }

    /// Whose file is at this file's path, if any.
    async fn found(&self, store: &StoreContext) -> object_store::Result<Found> {
        match store.prefixed.get(&self.path).await {
            Ok(found) => Ok(if found.bytes().await? == self.bytes {
                Found::Ours
            } else {
                Found::Others
            }),
            Err(object_store::Error::NotFound { .. }) => Ok(Found::Absent),
            Err(error) => Err(error),
        }
    }

    /// The error of a write of this file that failed for `reason`.
    fn failed(&self, reason: String) -> DataFusionError {
        let message = format!(
            "writing Iceberg metadata file {} failed: {reason}",
            self.path
        );
        match self.style {
            MetadataFileStyle::Versioned | MetadataFileStyle::Hadoop => {
                DataFusionError::External(Box::new(CommitStateUnknownError(format!(
                    "{message}. A request still on its way may write it: check the table before \
                     retrying"
                ))))
            }
            MetadataFileStyle::Unique => DataFusionError::Execution(message),
        }
    }

    /// Removes a written metadata file that was not published.
    pub async fn discard(&self, store: &StoreContext) {
        if let Err(error) = store.prefixed.delete(&self.path).await {
            log::warn!(
                "failed to remove unpublished Iceberg metadata file {}: {error}",
                self.path
            );
        }
    }

    pub async fn write_hint(&self, store: &StoreContext) {
        write_version_hint(&store.prefixed, &self.version_hint).await;
    }
}

pub(crate) enum PreviousMetadataFile<'a> {
    /// An authoritative catalog pointer, which may be a URI or an absolute filesystem path.
    CatalogLocation(&'a str),
    /// An internal object-store key that must be resolved against the table location.
    ObjectPath(&'a str),
}

/// Record a file location, not the object-store key used to load the metadata.
pub(crate) fn previous_metadata_log_entry(
    table_url: &Url,
    previous_metadata_file: PreviousMetadataFile<'_>,
    previous_timestamp_ms: i64,
) -> Result<MetadataLog> {
    Ok(MetadataLog {
        timestamp_ms: previous_timestamp_ms,
        metadata_file: match previous_metadata_file {
            PreviousMetadataFile::CatalogLocation(location) => location.to_string(),
            PreviousMetadataFile::ObjectPath(path) => table_metadata_location(table_url, path)?,
        },
    })
}

/// Appends the previous metadata file to the log, which keeps the
/// `write.metadata.previous-versions-max` most recent files (100 by default, at least one), as
/// Iceberg does. Returns the entries it drops.
pub(crate) fn push_metadata_log(
    metadata: &mut TableMetadata,
    entry: MetadataLog,
) -> Vec<MetadataLog> {
    let max_entries = match metadata.properties.get(METADATA_PREVIOUS_VERSIONS_MAX) {
        Some(value) => match value.trim().parse::<i64>() {
            Ok(value) => usize::try_from(value).unwrap_or(0).max(1),
            Err(error) => {
                log::warn!(
                    "ignoring invalid {METADATA_PREVIOUS_VERSIONS_MAX} value {value:?}: {error}"
                );
                METADATA_PREVIOUS_VERSIONS_MAX_DEFAULT
            }
        },
        None => METADATA_PREVIOUS_VERSIONS_MAX_DEFAULT,
    };
    metadata.metadata_log.push(entry);
    let excess = metadata.metadata_log.len().saturating_sub(max_entries);
    metadata.metadata_log.drain(..excess).collect()
}

/// Deletes the metadata files a published commit dropped from the log when the table sets
/// `write.metadata.delete-after-commit.enabled`. Failures are logged and leave the file, as
/// Iceberg does.
pub async fn delete_removed_metadata_files(
    store: &Arc<dyn ObjectStore>,
    metadata: &TableMetadata,
    removed: &[MetadataLog],
) {
    let enabled = metadata
        .properties
        .get(METADATA_DELETE_AFTER_COMMIT_ENABLED)
        .is_some_and(|value| value.trim().eq_ignore_ascii_case("true"));
    if !enabled {
        return;
    }
    for entry in removed {
        let path = match metadata_location_to_object_path(&entry.metadata_file) {
            Ok(path) => path,
            Err(error) => {
                log::warn!(
                    "cannot delete old Iceberg metadata file {}: {error}",
                    entry.metadata_file
                );
                continue;
            }
        };
        match store.delete(&path).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
            Err(error) => log::warn!(
                "failed to delete old Iceberg metadata file {}: {error}",
                entry.metadata_file
            ),
        }
    }
}

/// Apply snapshot actions and record the previous metadata version exactly once. Returns the
/// metadata log entries the commit drops, for [`delete_removed_metadata_files`] once it is
/// published.
pub(crate) fn apply_snapshot_updates(
    table_url: &Url,
    metadata: &mut TableMetadata,
    updates: &[TableUpdate],
    previous_metadata_file: PreviousMetadataFile<'_>,
) -> Result<Vec<MetadataLog>> {
    let previous_entry =
        previous_metadata_log_entry(table_url, previous_metadata_file, metadata.last_updated_ms)?;
    let timestamp_ms = crate::utils::timestamp::monotonic_timestamp_ms();
    let mut last_added = LastAdded::default();
    for update in updates {
        if !matches!(
            update,
            TableUpdate::AddSnapshot { .. }
                | TableUpdate::SetSnapshotRef { .. }
                | TableUpdate::RemoveSnapshotRef { .. }
                | TableUpdate::RemoveSnapshots { .. }
                | TableUpdate::SetStatistics { .. }
                | TableUpdate::RemoveStatistics { .. }
                | TableUpdate::SetPartitionStatistics { .. }
                | TableUpdate::RemovePartitionStatistics { .. }
                | TableUpdate::RemovePartitionSpecs { .. }
                | TableUpdate::SetProperties { .. }
                | TableUpdate::RemoveSchemas { .. }
        ) {
            return internal_err!("Unsupported Iceberg snapshot metadata update");
        }
        apply_update(metadata, update, &mut last_added, timestamp_ms)?;
    }
    metadata.last_updated_ms = timestamp_ms;
    Ok(push_metadata_log(metadata, previous_entry))
}

/// Removes snapshots with their statistics and the refs left dangling, and drops the snapshot
/// log up to its last entry for a missing snapshot, so that the history has no gaps.
fn remove_snapshots(metadata: &mut TableMetadata, snapshot_ids: &[i64]) {
    let removed = snapshot_ids.iter().copied().collect::<HashSet<_>>();
    metadata
        .snapshots
        .retain(|snapshot| !removed.contains(&snapshot.snapshot_id()));
    metadata
        .statistics
        .retain(|file| !removed.contains(&file.snapshot_id));
    metadata
        .partition_statistics
        .retain(|file| !removed.contains(&file.snapshot_id));
    let retained = metadata
        .snapshots
        .iter()
        .map(|snapshot| snapshot.snapshot_id())
        .collect::<HashSet<_>>();
    let dangling = metadata
        .refs
        .iter()
        .filter(|(_, reference)| !retained.contains(&reference.snapshot_id))
        .map(|(name, _)| name.clone())
        .collect::<Vec<_>>();
    for name in dangling {
        remove_snapshot_ref(metadata, &name);
    }
    let mut snapshot_log = Vec::with_capacity(metadata.snapshot_log.len());
    for entry in &metadata.snapshot_log {
        if retained.contains(&entry.snapshot_id) {
            snapshot_log.push(entry.clone());
        } else {
            snapshot_log.clear();
        }
    }
    metadata.snapshot_log = snapshot_log;
}

/// Checks a commit's requirements against the table's current metadata, which is `None` for a
/// table that does not exist.
pub fn check_requirements(
    table_meta: Option<&TableMetadata>,
    requirements: &[TableRequirement],
) -> Result<()> {
    for requirement in requirements {
        match requirement {
            TableRequirement::NotExist => {
                if table_meta.is_some() {
                    return Err(DataFusionError::Plan(
                        "Iceberg table already exists but commit asserted non-existence."
                            .to_string(),
                    ));
                }
            }
            TableRequirement::LastAssignedFieldIdMatch {
                last_assigned_field_id,
            } => {
                let meta = table_meta.ok_or_else(|| {
                    DataFusionError::Plan(
                        "Iceberg table metadata missing while validating field id requirement"
                            .to_string(),
                    )
                })?;
                if &meta.last_column_id != last_assigned_field_id {
                    return Err(DataFusionError::Plan(format!(
                        "Iceberg commit failed: expected last assigned field id {} but found {}. Reload table metadata and retry.",
                        last_assigned_field_id, meta.last_column_id
                    )));
                }
            }
            TableRequirement::CurrentSchemaIdMatch { current_schema_id } => {
                let meta = table_meta.ok_or_else(|| {
                    DataFusionError::Plan(
                        "Iceberg table metadata missing while validating schema requirement"
                            .to_string(),
                    )
                })?;
                if &meta.current_schema_id != current_schema_id {
                    return Err(DataFusionError::Plan(format!(
                        "Iceberg commit failed: expected current schema id {} but found {}. Reload table metadata and retry.",
                        current_schema_id, meta.current_schema_id
                    )));
                }
            }
            TableRequirement::RefSnapshotIdMatch {
                r#ref: reference,
                snapshot_id,
            } => {
                let meta = table_meta.ok_or_else(|| {
                    DataFusionError::Plan(
                        "Iceberg table metadata missing while validating snapshot requirement"
                            .to_string(),
                    )
                })?;
                let actual = if reference == MAIN_BRANCH {
                    meta.current_snapshot_id
                } else {
                    meta.refs
                        .get(reference)
                        .map(|ref_entry| ref_entry.snapshot_id)
                };
                let actual = actual.filter(|snapshot_id| *snapshot_id >= 0);
                if &actual != snapshot_id {
                    return Err(DataFusionError::Plan(format!(
                        "Iceberg commit failed: reference '{}' expected snapshot {:?} but found {:?}",
                        reference, snapshot_id, actual
                    )));
                }
            }
            TableRequirement::UuidMatch { uuid } => {
                let meta = table_meta.ok_or_else(|| {
                    DataFusionError::Plan(
                        "Iceberg table metadata missing while validating UUID requirement"
                            .to_string(),
                    )
                })?;
                if meta.table_uuid.as_ref() != Some(uuid) {
                    return Err(DataFusionError::Plan(format!(
                        "Iceberg commit failed: expected table UUID {} but found {:?}. Reload table metadata and retry.",
                        uuid, meta.table_uuid
                    )));
                }
            }
            TableRequirement::LastAssignedPartitionIdMatch {
                last_assigned_partition_id,
            } => {
                let meta = table_meta.ok_or_else(|| {
                    DataFusionError::Plan(
                        "Iceberg table metadata missing while validating partition id requirement"
                            .to_string(),
                    )
                })?;
                if &meta.last_partition_id != last_assigned_partition_id {
                    return Err(DataFusionError::Plan(format!(
                        "Iceberg commit failed: expected last assigned partition id {} but found {}. Reload table metadata and retry.",
                        last_assigned_partition_id, meta.last_partition_id
                    )));
                }
            }
            TableRequirement::DefaultSpecIdMatch { default_spec_id } => {
                let meta = table_meta.ok_or_else(|| {
                    DataFusionError::Plan(
                        "Iceberg table metadata missing while validating partition spec requirement"
                            .to_string(),
                    )
                })?;
                if &meta.default_spec_id != default_spec_id {
                    return Err(DataFusionError::Plan(format!(
                        "Iceberg commit failed: expected default partition spec id {} but found {}. Reload table metadata and retry.",
                        default_spec_id, meta.default_spec_id
                    )));
                }
            }
            TableRequirement::DefaultSortOrderIdMatch {
                default_sort_order_id,
            } => {
                let meta = table_meta.ok_or_else(|| {
                    DataFusionError::Plan(
                        "Iceberg table metadata missing while validating sort order requirement"
                            .to_string(),
                    )
                })?;
                let actual = meta.default_sort_order_id.map(i64::from).unwrap_or(0);
                if &actual != default_sort_order_id {
                    return Err(DataFusionError::Plan(format!(
                        "Iceberg commit failed: expected default sort order id {} but found {}. Reload table metadata and retry.",
                        default_sort_order_id, actual
                    )));
                }
            }
        }
    }
    Ok(())
}

/// The metadata a catalog commit leaves: `updates` applied in order to `base`, the table's
/// current metadata and the location of its file, or to an empty table for a commit that
/// creates one, as an Iceberg REST catalog applies them. The previous file joins the metadata
/// log, and the entries the log drops are returned with the metadata, for
/// [`delete_removed_metadata_files`] once the commit is published.
pub fn apply_table_updates(
    base: Option<(&TableMetadata, &str)>,
    updates: &[TableUpdate],
) -> Result<(TableMetadata, Vec<MetadataLog>)> {
    let now = crate::utils::timestamp::monotonic_timestamp_ms();
    let (mut metadata, timestamp_ms) = match base {
        Some((base, _)) => (base.clone(), now.max(base.last_updated_ms + 1)),
        None => (empty_table_metadata(updates), now),
    };
    let mut last_added = LastAdded::default();
    for update in updates {
        apply_update(&mut metadata, update, &mut last_added, timestamp_ms)?;
    }
    metadata.last_updated_ms = timestamp_ms;
    let removed_metadata_log = match base {
        Some((base, location)) => push_metadata_log(
            &mut metadata,
            MetadataLog {
                timestamp_ms: base.last_updated_ms,
                metadata_file: location.to_string(),
            },
        ),
        None => Vec::new(),
    };
    if metadata.location.is_empty() {
        return plan_err!("Iceberg table metadata has no location");
    }
    if metadata.current_schema().is_none() {
        return plan_err!(
            "Iceberg table metadata has no schema {}",
            metadata.current_schema_id
        );
    }
    if metadata.default_partition_spec().is_none() {
        return plan_err!(
            "Iceberg table metadata has no partition spec {}",
            metadata.default_spec_id
        );
    }
    metadata.ensure_required_format_fields();
    Ok((metadata, removed_metadata_log))
}

/// A table without schemas, partition specs, sort orders or snapshots, in the format version
/// that the first of `updates` to set one sets.
fn empty_table_metadata(updates: &[TableUpdate]) -> TableMetadata {
    let format_version = updates
        .iter()
        .find_map(|update| match update {
            TableUpdate::UpgradeFormatVersion { format_version } => Some(*format_version),
            _ => None,
        })
        .unwrap_or(FormatVersion::V2);
    TableMetadata {
        format_version,
        table_uuid: None,
        location: String::new(),
        last_sequence_number: 0,
        last_updated_ms: 0,
        last_column_id: 0,
        schemas: vec![],
        current_schema_id: LAST_ADDED,
        partition_specs: vec![],
        default_spec_id: LAST_ADDED,
        last_partition_id: UNPARTITIONED_LAST_ASSIGNED_ID,
        properties: HashMap::new(),
        current_snapshot_id: Some(-1),
        next_row_id: None,
        encryption_keys: vec![],
        snapshots: vec![],
        snapshot_log: vec![],
        metadata_log: vec![],
        sort_orders: vec![],
        default_sort_order_id: None,
        refs: HashMap::new(),
        statistics: vec![],
        partition_statistics: vec![],
    }
}

/// The ids of the schema, partition spec and sort order that a commit's updates last added, and
/// the time of the snapshot they last added.
#[derive(Default)]
struct LastAdded {
    schema_id: Option<i32>,
    spec_id: Option<i32>,
    sort_order_id: Option<i64>,
    snapshot_timestamp_ms: Option<i64>,
}

/// `id`, or the id of the last added object of `kind` for `-1`.
fn resolve_last_added<T: Copy + PartialEq + From<i32> + Display>(
    id: T,
    last_added: Option<T>,
    kind: &str,
) -> Result<T> {
    if id != T::from(LAST_ADDED) {
        return Ok(id);
    }
    last_added.ok_or_else(|| {
        DataFusionError::Plan(format!(
            "Iceberg commit refers to the last added {kind}, but adds none"
        ))
    })
}

fn apply_update(
    metadata: &mut TableMetadata,
    update: &TableUpdate,
    last_added: &mut LastAdded,
    timestamp_ms: i64,
) -> Result<()> {
    match update {
        TableUpdate::UpgradeFormatVersion { format_version } => {
            if *format_version < metadata.format_version {
                return plan_err!(
                    "Cannot downgrade Iceberg format version from {:?} to {format_version:?}",
                    metadata.format_version
                );
            }
            metadata.format_version = *format_version;
        }
        TableUpdate::AssignUuid { uuid } => {
            if metadata.table_uuid.is_some_and(|current| current != *uuid) {
                return plan_err!("Cannot change the UUID of Iceberg table to {uuid}");
            }
            metadata.table_uuid = Some(*uuid);
        }
        TableUpdate::AddSchema { schema } => {
            let identifier_field_ids = schema.identifier_field_ids().collect::<HashSet<_>>();
            let existing = metadata.schemas.iter().find(|existing| {
                existing.as_struct() == schema.as_struct()
                    && existing.identifier_field_ids().collect::<HashSet<_>>()
                        == identifier_field_ids
            });
            let schema_id = match existing {
                Some(existing) => existing.schema_id(),
                None => {
                    let schema_id = metadata
                        .schemas
                        .iter()
                        .map(Schema::schema_id)
                        .max()
                        .map_or(0, |id| id + 1);
                    metadata.schemas.push(
                        Schema::builder()
                            .with_schema_id(schema_id)
                            .with_fields(schema.fields().to_vec())
                            .with_identifier_field_ids(identifier_field_ids)
                            .build()
                            .map_err(DataFusionError::Plan)?,
                    );
                    schema_id
                }
            };
            metadata.last_column_id = metadata.last_column_id.max(schema.highest_field_id());
            last_added.schema_id = Some(schema_id);
        }
        TableUpdate::SetCurrentSchema { schema_id } => {
            let schema_id = resolve_last_added(*schema_id, last_added.schema_id, "schema")?;
            if !metadata
                .schemas
                .iter()
                .any(|schema| schema.schema_id() == schema_id)
            {
                return plan_err!(
                    "Cannot set the current Iceberg schema to unknown schema {schema_id}"
                );
            }
            metadata.current_schema_id = schema_id;
        }
        TableUpdate::AddSpec { spec } => {
            let spec = bind_partition_spec(metadata, spec);
            let existing = metadata
                .partition_specs
                .iter()
                .find(|existing| existing.is_compatible_with(&spec));
            let spec_id = match existing {
                Some(existing) => existing.spec_id(),
                None => {
                    let spec_id = metadata
                        .partition_specs
                        .iter()
                        .map(PartitionSpec::spec_id)
                        .max()
                        .map_or(0, |id| id + 1);
                    metadata.last_partition_id = metadata
                        .last_partition_id
                        .max(spec.last_assigned_field_id());
                    metadata.partition_specs.push(spec.with_spec_id(spec_id));
                    spec_id
                }
            };
            last_added.spec_id = Some(spec_id);
        }
        TableUpdate::SetDefaultSpec { spec_id } => {
            let spec_id = resolve_last_added(*spec_id, last_added.spec_id, "partition spec")?;
            if !metadata
                .partition_specs
                .iter()
                .any(|spec| spec.spec_id() == spec_id)
            {
                return plan_err!(
                    "Cannot set the default Iceberg partition spec to unknown spec {spec_id}"
                );
            }
            metadata.default_spec_id = spec_id;
        }
        TableUpdate::AddSortOrder { sort_order } => {
            let existing = metadata
                .sort_orders
                .iter()
                .find(|existing| existing.fields == sort_order.fields)
                .map(|existing| existing.order_id);
            let sort_order_id = match existing {
                Some(order_id) => order_id,
                None if sort_order.fields.is_empty() => {
                    metadata.sort_orders.push(SortOrder::unsorted_order());
                    0
                }
                None => {
                    let order_id = metadata
                        .sort_orders
                        .iter()
                        .map(|order| order.order_id)
                        .max()
                        .unwrap_or(0)
                        + 1;
                    metadata.sort_orders.push(SortOrder {
                        order_id,
                        fields: sort_order.fields.clone(),
                    });
                    order_id
                }
            };
            last_added.sort_order_id = Some(sort_order_id);
        }
        TableUpdate::SetDefaultSortOrder { sort_order_id } => {
            let sort_order_id =
                resolve_last_added(*sort_order_id, last_added.sort_order_id, "sort order")?;
            if !metadata
                .sort_orders
                .iter()
                .any(|order| order.order_id == sort_order_id)
            {
                return plan_err!(
                    "Cannot set the default Iceberg sort order to unknown order {sort_order_id}"
                );
            }
            metadata.default_sort_order_id = Some(i32::try_from(sort_order_id).map_err(|_| {
                DataFusionError::Plan(format!(
                    "Iceberg sort order id out of range: {sort_order_id}"
                ))
            })?);
        }
        TableUpdate::AddSnapshot { snapshot } => {
            if metadata
                .snapshots
                .iter()
                .any(|existing| existing.snapshot_id() == snapshot.snapshot_id())
            {
                return plan_err!("Iceberg snapshot {} already exists", snapshot.snapshot_id());
            }
            metadata.last_sequence_number = metadata
                .last_sequence_number
                .max(snapshot.sequence_number());
            if let Some(added_rows) = snapshot.added_rows {
                metadata.advance_next_row_id(added_rows);
            }
            last_added.snapshot_timestamp_ms = Some(snapshot.timestamp_ms());
            metadata.snapshots.push(snapshot.clone());
        }
        TableUpdate::SetSnapshotRef {
            ref_name,
            reference,
        } => {
            if !metadata
                .snapshots
                .iter()
                .any(|snapshot| snapshot.snapshot_id() == reference.snapshot_id)
            {
                return plan_err!(
                    "Cannot set Iceberg reference '{ref_name}' to unknown snapshot {}",
                    reference.snapshot_id
                );
            }
            if ref_name == MAIN_BRANCH {
                // As in Iceberg, a snapshot the commit adds becomes current at its own time, which
                // time travel to the snapshot's `timestamp-ms` finds; a snapshot the table had,
                // as in a rollback, at the commit's. No entry is later than the commit, which
                // Iceberg requires of `last-updated-ms`, whatever clock stamped the snapshot.
                metadata.current_snapshot_id = Some(reference.snapshot_id);
                metadata.snapshot_log.push(SnapshotLog {
                    timestamp_ms: last_added
                        .snapshot_timestamp_ms
                        .map_or(timestamp_ms, |snapshot| snapshot.min(timestamp_ms)),
                    snapshot_id: reference.snapshot_id,
                });
            }
            metadata.refs.insert(ref_name.clone(), reference.clone());
        }
        TableUpdate::RemoveSnapshots { snapshot_ids } => remove_snapshots(metadata, snapshot_ids),
        TableUpdate::RemoveSnapshotRef { ref_name } => remove_snapshot_ref(metadata, ref_name),
        TableUpdate::SetLocation { location } => {
            metadata.location = location.trim_end_matches('/').to_string();
        }
        TableUpdate::SetProperties { updates } => {
            metadata.properties.extend(
                updates
                    .iter()
                    .map(|(key, value)| (key.clone(), value.clone())),
            );
        }
        TableUpdate::RemoveProperties { removals } => {
            for key in removals {
                metadata.properties.remove(key);
            }
        }
        TableUpdate::RemovePartitionSpecs { spec_ids } => {
            if spec_ids.contains(&metadata.default_spec_id) {
                return plan_err!(
                    "Cannot remove the default partition spec {}",
                    metadata.default_spec_id
                );
            }
            metadata
                .partition_specs
                .retain(|spec| !spec_ids.contains(&spec.spec_id()));
        }
        TableUpdate::SetStatistics { statistics } => {
            metadata
                .statistics
                .retain(|file| file.snapshot_id != statistics.snapshot_id);
            metadata.statistics.push(statistics.clone());
        }
        TableUpdate::RemoveStatistics { snapshot_id } => {
            metadata
                .statistics
                .retain(|file| file.snapshot_id != *snapshot_id);
        }
        TableUpdate::SetPartitionStatistics {
            partition_statistics,
        } => {
            metadata
                .partition_statistics
                .retain(|file| file.snapshot_id != partition_statistics.snapshot_id);
            metadata
                .partition_statistics
                .push(partition_statistics.clone());
        }
        TableUpdate::RemovePartitionStatistics { snapshot_id } => {
            metadata
                .partition_statistics
                .retain(|file| file.snapshot_id != *snapshot_id);
        }
        TableUpdate::RemoveSchemas { schema_ids } => {
            if schema_ids.contains(&metadata.current_schema_id) {
                return plan_err!(
                    "Cannot remove the current schema {}",
                    metadata.current_schema_id
                );
            }
            metadata
                .schemas
                .retain(|schema| !schema_ids.contains(&schema.schema_id()));
        }
    }
    Ok(())
}

/// Removes a reference; without the main branch the table has no current snapshot.
fn remove_snapshot_ref(metadata: &mut TableMetadata, ref_name: &str) {
    metadata.refs.remove(ref_name);
    if ref_name == MAIN_BRANCH {
        metadata.current_snapshot_id = Some(-1);
    }
}

/// The partition spec of `spec`, whose fields without an id take ids after the table's last.
fn bind_partition_spec(metadata: &TableMetadata, spec: &UnboundPartitionSpec) -> PartitionSpec {
    let mut next_field_id = spec
        .fields
        .iter()
        .filter_map(|field| field.field_id)
        .fold(metadata.last_partition_id, i32::max)
        + 1;
    let mut builder = PartitionSpec::builder();
    for field in &spec.fields {
        let field_id = field.field_id.unwrap_or_else(|| {
            next_field_id += 1;
            next_field_id - 1
        });
        builder =
            builder.add_field_with_id(field.source_id, field_id, &field.name, field.transform);
    }
    builder.build()
}

#[cfg(test)]
mod tests;
