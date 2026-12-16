//! The files a table's metadata reaches, as the readers of the table find them. The procedures
//! that delete files, `expire_snapshots` and `remove_orphan_files`, decide with it what no
//! reader needs.

use std::collections::HashSet;
use std::sync::Arc;

use datafusion::common::{DataFusionError, Result, plan_err};
use datafusion::execution::TaskContext;
use futures::{StreamExt, TryStreamExt};
use lakeserve_common::storage_credentials::store_scope;
use lakeserve_source::lakeprocedure::{LakeProcedureInvocation, LakeProcedureValue};
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use url::Url;

use crate::io::{StoreContext, load_manifest_list_with_version, read_scan_manifest};
use crate::operations::purge::is_not_found;
use crate::spec::{
    DataContentType, FormatVersion, Manifest, ManifestStatus, Snapshot, TableMetadata,
};
use crate::utils::external_error;

/// The most files a procedure deletes at once, whatever `max_concurrent_deletes` asks for.
pub(super) const MAX_DELETE_CONCURRENCY: usize = 256;
/// The files a procedure deletes at once unless `max_concurrent_deletes` says otherwise.
pub(super) const DEFAULT_DELETE_CONCURRENCY: usize = 16;
/// How many manifests and manifest lists are read at once.
const READ_CONCURRENCY: usize = 16;
/// How often a delete that fails is tried.
const DELETE_ATTEMPTS: u32 = 3;
const GC_ENABLED_KEY: &str = "gc.enabled";

/// Whether the table lets its files be deleted. Tables that share files with other tables set
/// `gc.enabled` to false.
pub(super) fn gc_enabled(metadata: &TableMetadata) -> bool {
    metadata
        .properties
        .get(GC_ENABLED_KEY)
        .is_none_or(|value| value.trim().eq_ignore_ascii_case("true"))
}

/// Fails for a table with encryption keys: its manifest lists cannot be read, so what its
/// snapshots reach is unknown.
pub(super) fn check_unencrypted(metadata: &TableMetadata) -> Result<()> {
    if !metadata.encryption_keys.is_empty()
        || metadata
            .snapshots
            .iter()
            .any(|snapshot| snapshot.key_id.is_some())
    {
        return plan_err!("Cannot delete files of an encrypted Iceberg table");
    }
    Ok(())
}

pub(super) fn optional_bool(
    invocation: &LakeProcedureInvocation,
    name: &str,
) -> Result<Option<bool>> {
    match invocation.argument(name) {
        Some(LakeProcedureValue::Boolean(value)) => Ok(Some(*value)),
        Some(LakeProcedureValue::Null) | None => Ok(None),
        value => plan_err!("Procedure argument '{name}' is not a boolean: {value:?}"),
    }
}

pub(super) fn optional_i32(
    invocation: &LakeProcedureInvocation,
    name: &str,
) -> Result<Option<i32>> {
    match invocation.argument(name) {
        Some(LakeProcedureValue::Int32(value)) => Ok(Some(*value)),
        Some(LakeProcedureValue::Null) | None => Ok(None),
        value => plan_err!("Procedure argument '{name}' is not an int: {value:?}"),
    }
}

/// The time of the timestamp argument `name`, in milliseconds since the epoch.
pub(super) fn optional_timestamp_ms(
    invocation: &LakeProcedureInvocation,
    name: &str,
) -> Result<Option<i64>> {
    match invocation.argument(name) {
        Some(LakeProcedureValue::TimestampMicros(value)) => Ok(Some(value.div_euclid(1000))),
        Some(LakeProcedureValue::Null) | None => Ok(None),
        value => plan_err!("Procedure argument '{name}' is not a timestamp: {value:?}"),
    }
}

/// The `max_concurrent_deletes` argument: how many files the procedure deletes at once.
pub(super) fn delete_concurrency(invocation: &LakeProcedureInvocation) -> Result<usize> {
    match optional_i32(invocation, "max_concurrent_deletes")? {
        None => Ok(DEFAULT_DELETE_CONCURRENCY),
        Some(value) => match usize::try_from(value) {
            Ok(value) if (1..=MAX_DELETE_CONCURRENCY).contains(&value) => Ok(value),
            _ => plan_err!("max_concurrent_deletes must be between 1 and {MAX_DELETE_CONCURRENCY}"),
        },
    }
}

/// What a file of a table is, in the order `expire_snapshots` counts the files it deletes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(super) enum FileKind {
    Data,
    PositionDeletes,
    EqualityDeletes,
    Manifest,
    ManifestList,
    Statistics,
}

impl From<DataContentType> for FileKind {
    fn from(content: DataContentType) -> Self {
        match content {
            DataContentType::Data => Self::Data,
            DataContentType::PositionDeletes => Self::PositionDeletes,
            DataContentType::EqualityDeletes => Self::EqualityDeletes,
        }
    }
}

/// Whether a file that is gone fails a read.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Missing {
    /// Any error fails the read.
    Fails,
    /// A file that is gone, or cannot be read, is left out with a warning.
    Skipped,
}

/// Whether a file at a location is one that a read of manifests returns.
pub(super) type KeepFile = Arc<dyn Fn(&str) -> Result<bool> + Send + Sync>;

/// The manifests a snapshot names.
pub(super) struct SnapshotManifests {
    /// The snapshot's manifest list, which a version 1 snapshot that names its manifests itself
    /// does not have.
    pub(super) list: Option<String>,
    /// The locations of the manifests. Empty for a manifest list that was skipped.
    pub(super) manifests: Vec<String>,
    /// The partition specs of the manifests, unknown for a snapshot without a manifest list
    /// and for one that was skipped.
    pub(super) spec_ids: Option<Vec<i32>>,
}

/// The store of a table and the places in it where readers find the files its metadata names.
pub(super) struct TableFiles {
    store: StoreContext,
    scope: Arc<str>,
    format_version: FormatVersion,
}

impl TableFiles {
    /// The files of the table at `table_url`, whose manifests were written with the schemas
    /// of `metadata` and of `earlier`, a version of the metadata that may hold schemas that
    /// `metadata` dropped.
    pub(super) fn new(
        ctx: &TaskContext,
        table_url: &Url,
        metadata: &TableMetadata,
        earlier: Option<&TableMetadata>,
    ) -> Result<Self> {
        let object_store = ctx
            .runtime_env()
            .object_store_registry
            .get_store(table_url)
            .map_err(external_error)?;
        let mut schemas = metadata.schemas.clone();
        for schema in earlier.iter().flat_map(|earlier| &earlier.schemas) {
            if schemas.iter().all(|s| s.schema_id() != schema.schema_id()) {
                schemas.push(schema.clone());
            }
        }
        let scope: Arc<str> = store_scope(table_url.scheme(), table_url.authority()).into();
        let store = StoreContext::new(object_store, table_url)?
            .restrict_to_store(Arc::clone(&scope))
            .with_manifest_schemas(schemas.into());
        Ok(Self {
            store,
            scope,
            format_version: metadata.format_version,
        })
    }

    /// Whether `raw` names an object of the table's own store. A location with another scheme
    /// or authority names an object that the table's store does not hold.
    pub(super) fn in_table_store(&self, raw: &str) -> bool {
        crate::utils::parse_absolute_url(raw)
            .is_none_or(|url| store_scope(url.scheme(), url.authority()) == *self.scope)
    }

    /// The object paths at which the readers of the table find `raw`. Scans resolve the
    /// locations of data files and metadata reads the locations of the other files; the two
    /// differ only for a location that is not written as Iceberg writes them, which then has
    /// two paths.
    pub(super) fn paths(&self, raw: &str) -> Result<Vec<Path>> {
        if raw.is_empty() {
            return plan_err!("An Iceberg file has an empty location");
        }
        let scanned = self.store.resolve_to_absolute_path(raw)?;
        let read = self.store.metadata_object_path(raw)?;
        Ok(if read == scanned {
            vec![read]
        } else {
            vec![read, scanned]
        })
    }

    /// The manifests of the `snapshots`. Snapshots that share a manifest list are read, and
    /// returned, once.
    pub(super) async fn snapshot_manifests(
        &self,
        snapshots: &[&Snapshot],
        missing: Missing,
    ) -> Result<Vec<SnapshotManifests>> {
        self.snapshot_manifests_at(snapshots, missing, str::to_owned)
            .await
    }

    pub(super) async fn snapshot_manifests_at(
        &self,
        snapshots: &[&Snapshot],
        missing: Missing,
        at: impl Fn(&str) -> String,
    ) -> Result<Vec<SnapshotManifests>> {
        let mut seen = HashSet::new();
        let snapshots = snapshots
            .iter()
            .filter(|snapshot| seen.insert((snapshot.manifest_list(), snapshot.manifests())))
            .map(|snapshot| {
                let inline = snapshot.manifests().unwrap_or_default().to_vec();
                (at(snapshot.manifest_list()), inline)
            })
            .collect::<Vec<_>>();
        futures::stream::iter(snapshots)
            .map(|(list, inline)| self.listed_manifests(list, inline, missing))
            .buffered(READ_CONCURRENCY)
            .try_collect()
            .await
    }

    /// The manifests that the manifest list at `list` names or, without one, the manifests
    /// `inline` that the snapshot names itself.
    async fn listed_manifests(
        &self,
        list: String,
        inline: Vec<String>,
        missing: Missing,
    ) -> Result<SnapshotManifests> {
        if list.is_empty() {
            return Ok(SnapshotManifests {
                list: None,
                manifests: inline,
                spec_ids: None,
            });
        }
        match load_manifest_list_with_version(&self.store, &list, self.format_version).await {
            Ok(read) => Ok(SnapshotManifests {
                list: Some(list),
                spec_ids: Some(
                    read.entries()
                        .iter()
                        .map(|manifest| manifest.partition_spec_id)
                        .collect(),
                ),
                manifests: read
                    .into_entries()
                    .into_iter()
                    .map(|manifest| manifest.manifest_path)
                    .collect(),
            }),
            Err(error) if missing == Missing::Skipped => {
                if !is_not_found(&error) {
                    log::warn!("cannot read the Iceberg manifest list {list}: {error}");
                }
                Ok(SnapshotManifests {
                    list: Some(list),
                    manifests: vec![],
                    spec_ids: None,
                })
            }
            Err(error) => Err(error),
        }
    }

    /// The files that the live entries of each of `manifests` name: the data and delete
    /// files a reader of a snapshot with the manifest reads. With `keep`, only the files
    /// whose location it accepts.
    pub(super) async fn live_files(
        &self,
        manifests: impl IntoIterator<Item = String>,
        missing: Missing,
        keep: Option<KeepFile>,
    ) -> Result<Vec<(FileKind, String)>> {
        let files: Vec<Vec<(FileKind, String)>> = futures::stream::iter(manifests)
            .map(|manifest| {
                let keep = keep.clone();
                self.manifest_live_files(manifest, missing, keep)
            })
            .buffer_unordered(READ_CONCURRENCY)
            .try_collect()
            .await?;
        Ok(files.into_iter().flatten().collect())
    }

    async fn manifest_live_files(
        &self,
        manifest: String,
        missing: Missing,
        keep: Option<KeepFile>,
    ) -> Result<Vec<(FileKind, String)>> {
        let read = read_scan_manifest(&self.store, &manifest, true, move |bytes, schemas| {
            let mut files = vec![];
            let mut failed = None;
            Manifest::visit_avro_with_schemas(bytes, schemas, |entry| {
                if failed.is_some()
                    || !matches!(
                        entry.status,
                        ManifestStatus::Added | ManifestStatus::Existing
                    )
                {
                    return;
                }
                let mut include = |kind, location: String| match keep
                    .as_ref()
                    .map_or(Ok(true), |keep| keep(&location))
                {
                    Ok(true) => files.push((kind, location)),
                    Ok(false) => {}
                    Err(error) => failed = Some(error),
                };
                let file = entry.data_file;
                // A companion follows the physical file even after the property
                // is removed. The retained-snapshot filter is per object path.
                if file.content == DataContentType::Data
                    && let Some(index) = crate::equality_index::sidecar_location(&file.file_path)
                {
                    include(FileKind::Statistics, index);
                }
                include(file.content.into(), file.file_path);
            })
            .map_err(DataFusionError::Execution)?;
            failed.map_or(Ok(files), Err)
        })
        .await;
        match read {
            Ok(files) => Ok(files),
            Err(error) if missing == Missing::Skipped => {
                if !is_not_found(&error) {
                    log::warn!("cannot read the Iceberg manifest {manifest}: {error}");
                }
                Ok(vec![])
            }
            Err(error) => Err(error),
        }
    }
}

/// Deletes the objects at `paths`, `concurrency` at once, and returns the ones it deleted.
/// One that cannot be deleted stays, with a warning; one that is gone already is not returned.
pub(super) async fn delete_objects<T>(
    store: &Arc<dyn ObjectStore>,
    paths: Vec<(Path, T)>,
    concurrency: usize,
) -> Vec<(Path, T)> {
    futures::stream::iter(paths)
        .map(|(path, tag)| async move {
            for attempt in 1..=DELETE_ATTEMPTS {
                match store.delete(&path).await {
                    Ok(()) => return Some((path, tag)),
                    Err(object_store::Error::NotFound { .. }) => return None,
                    Err(error) if attempt == DELETE_ATTEMPTS => {
                        log::warn!("cannot delete the Iceberg file {path}: {error}");
                    }
                    Err(_) => {
                        tokio::time::sleep(std::time::Duration::from_millis(10 * (1 << attempt)))
                            .await;
                    }
                }
            }
            None
        })
        .buffer_unordered(concurrency.clamp(1, MAX_DELETE_CONCURRENCY))
        .filter_map(futures::future::ready)
        .collect()
        .await
}
