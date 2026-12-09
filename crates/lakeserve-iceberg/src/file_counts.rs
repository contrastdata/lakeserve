//! The per-partition file counts of Iceberg tables, kept up to date from their manifests, which
//! table maintenance plans by and inserts are pushed back with.
//!
//! [`FileCounts`] is a server-level object keyed by table UUID. A refresh of a table reads its
//! current metadata through the catalog; when the table moved past the snapshot it last saw, it
//! reads only the manifests that the new snapshots added and applies their added and deleted
//! entries. It reads every manifest again when it has seen nothing of the table yet, when the
//! snapshot it last saw is no longer in the history of the current one (a rollback), or when the
//! size below which a file counts as unfinished changed.

use std::collections::HashSet;
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Instant;

use datafusion::prelude::SessionContext;
use datafusion_common::Result;
use lakeserve_maintenance::{
    DataFileInfo, PartitionId, Policy, SnapshotInfo, StatisticsState, TableFileCounts,
    is_maintained,
};
use moka::sync::Cache;
use uuid::Uuid;

use crate::cache::IcebergMetadataCacheOptions;
use crate::catalog_tables::load_iceberg_table;
use crate::io::{StoreContext, load_manifest, load_manifest_list_with_version};
use crate::operations::statistics_file::{statistics_entry, unreflected_rows};
use crate::spec::delete_index::PartitionKey;
use crate::spec::manifest::{DataContentType, ManifestStatus};
use crate::spec::snapshots::Operation;
use crate::spec::{ManifestContentType, ManifestFile, TableMetadata};
use crate::table::Table;

#[cfg(test)]
mod tests;

/// The file counts of the Iceberg tables that a server has looked at, by table UUID.
pub struct FileCounts {
    tables: Cache<Uuid, Arc<Entry>>,
}

impl Default for FileCounts {
    fn default() -> Self {
        let defaults = IcebergMetadataCacheOptions::default();
        Self {
            tables: Cache::builder()
                .max_capacity(defaults.snapshot_max_entries)
                .time_to_idle(defaults.snapshot_max_idle)
                .build(),
        }
    }
}

#[derive(Default)]
struct Entry {
    /// Serializes the refreshes of the table, so that one reads what another just read only once.
    refresh: tokio::sync::Mutex<Option<(Instant, String)>>,
    latest: Mutex<Option<Arc<TableFileCounts>>>,
}

impl Entry {
    fn latest(&self) -> Option<Arc<TableFileCounts>> {
        self.latest
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

impl FileCounts {
    pub fn new() -> Self {
        Self::default()
    }

    /// The counts of the table `table` (`[catalog, database..., table]`) at its current
    /// snapshot, read through the session's catalogs: `None` if it is not an Iceberg table.
    pub async fn refresh(
        &self,
        ctx: &SessionContext,
        table: &[String],
    ) -> Result<Option<Arc<TableFileCounts>>> {
        self.refresh_with(table, || load_iceberg_table(ctx, table))
            .await
    }

    async fn refresh_with<F: Future<Output = Result<Option<Table>>>>(
        &self,
        table: &[String],
        mut load: impl FnMut() -> F,
    ) -> Result<Option<Arc<TableFileCounts>>> {
        let started = Instant::now();
        let mut loaded = load().await?;
        while let Some(mut head) = loaded {
            let uuid = table_uuid(&head);
            let entry = self.tables.get_with(uuid, Arc::default);
            let mut published = entry.refresh.lock().await;
            if published.as_ref().is_some_and(|(at, location)| {
                *at >= started && location != head.metadata_location()
            }) {
                loaded = load().await?;
                match loaded {
                    Some(current) if table_uuid(&current) == uuid => head = current,
                    _ => continue,
                }
            }
            let previous = entry.latest();
            if published
                .as_ref()
                .is_some_and(|(_, loc)| loc == head.metadata_location())
                && let Some(counts) = &previous
                && counts.name == table
            {
                return Ok(Some(Arc::clone(counts)));
            }
            let counts = Arc::new(count(&head, table, uuid, previous.as_deref()).await?);
            *published = Some((Instant::now(), head.metadata_location().to_owned()));
            *entry.latest.lock().unwrap_or_else(PoisonError::into_inner) =
                Some(Arc::clone(&counts));
            return Ok(Some(counts));
        }
        Ok(None)
    }

    /// The counts of the table with `uuid` as last refreshed, without reading anything.
    pub fn get(&self, uuid: &Uuid) -> Option<Arc<TableFileCounts>> {
        self.tables.get(uuid)?.latest()
    }

    /// The counts of every table as last refreshed.
    pub fn all(&self) -> Vec<Arc<TableFileCounts>> {
        self.tables.run_pending_tasks();
        self.tables
            .iter()
            .filter_map(|(_, entry)| entry.latest())
            .collect()
    }

    /// Forgets the tables that `keep` rejects, such as those dropped since.
    pub fn retain(&self, mut keep: impl FnMut(&Uuid) -> bool) {
        for (uuid, _) in &self.tables {
            if !keep(&uuid) {
                self.tables.invalidate(uuid.as_ref());
            }
        }
    }
}

/// The table's UUID, or for a table whose metadata has none, one that its location names.
fn table_uuid(table: &Table) -> Uuid {
    table.metadata().table_uuid.unwrap_or_else(|| {
        let mut hasher = DefaultHasher::new();
        table.table_url().as_str().hash(&mut hasher);
        let high = hasher.finish();
        "lakeserve.file-counts".hash(&mut hasher);
        Uuid::from_u64_pair(high, hasher.finish())
    })
}

/// The counts of `table` at its current snapshot, from `previous` and the manifests that the
/// snapshots after it added when `previous` is of an ancestor and counted files by the same
/// size, and from all its manifests otherwise.
async fn count(
    table: &Table,
    name: &[String],
    uuid: Uuid,
    previous: Option<&TableFileCounts>,
) -> Result<TableFileCounts> {
    let metadata = table.metadata();
    let policy = Policy::for_table(&metadata.properties);
    let current = metadata.current_snapshot();
    let schemas = metadata.schemas.clone();
    let store = table
        .store_context()
        .clone()
        .with_manifest_schemas(schemas.into());
    let mut counts = match previous {
        Some(previous)
            if previous.min_file_size == policy.min_file_size
                && previous.snapshot_id == current.map(|snapshot| snapshot.snapshot_id()) =>
        {
            let mut counts = previous.clone();
            describe(&mut counts, metadata, name, uuid, &policy);
            return Ok(counts);
        }
        Some(previous) if previous.min_file_size == policy.min_file_size => {
            match new_snapshots(metadata, previous.snapshot_id) {
                Some(added) => {
                    let mut counts = previous.clone();
                    for snapshot_id in added {
                        apply_snapshot(&mut counts, metadata, &store, snapshot_id).await?;
                    }
                    counts
                }
                None => load_all(metadata, &store, &policy).await?,
            }
        }
        _ => load_all(metadata, &store, &policy).await?,
    };
    if let Some(snapshot) = current {
        let list = load_manifest_list_with_version(
            &store,
            snapshot.manifest_list(),
            metadata.format_version,
        )
        .await?;
        counts.manifests = list.entries().len() as u64;
        counts.manifest_bytes = list
            .entries()
            .iter()
            .map(|manifest| u64::try_from(manifest.manifest_length).unwrap_or(0))
            .sum();
    } else {
        counts.manifests = 0;
        counts.manifest_bytes = 0;
    }
    describe(&mut counts, metadata, name, uuid, &policy);
    Ok(counts)
}

/// Sets what the table metadata alone tells: the snapshot counted, the table's snapshots, rows
/// and statistics, and whether it is maintained.
fn describe(
    counts: &mut TableFileCounts,
    metadata: &TableMetadata,
    name: &[String],
    uuid: Uuid,
    policy: &Policy,
) {
    let current = metadata.current_snapshot();
    counts.name = name.to_vec();
    counts.uuid = Some(uuid.to_string());
    counts.properties = metadata.properties.clone();
    counts.maintained = is_maintained(&metadata.properties);
    counts.min_file_size = policy.min_file_size;
    counts.snapshot_id = current.map(|snapshot| snapshot.snapshot_id());
    counts.snapshot_ms = current.map(|snapshot| snapshot.timestamp_ms());
    counts.sorted = metadata.sort_orders.iter().any(|order| {
        Some(order.order_id) == metadata.default_sort_order_id.map(i64::from)
            && !order.is_unsorted()
    });
    counts.snapshots = metadata
        .snapshots
        .iter()
        .map(|snapshot| SnapshotInfo {
            id: snapshot.snapshot_id(),
            parent_id: snapshot.parent_snapshot_id(),
            timestamp_ms: snapshot.timestamp_ms(),
        })
        .collect();
    counts.records = current
        .and_then(|snapshot| {
            snapshot
                .summary()
                .additional_properties
                .get("total-records")?
                .parse()
                .ok()
        })
        .unwrap_or_else(|| counts.partitions.values().map(|p| p.records).sum());
    counts.statistics = match current {
        Some(snapshot) => {
            let id = snapshot.snapshot_id();
            let since = statistics_entry(metadata, id).map(|(file, _)| file.snapshot_id);
            StatisticsState {
                present: since.is_some(),
                unreflected_rows: unreflected_rows(metadata, id).unwrap_or(0),
                appends_only_since: since.is_some_and(|since| {
                    ancestors(metadata, id)
                        .take_while(|snapshot| *snapshot != since)
                        .all(|snapshot| operation(metadata, snapshot) == Some(Operation::Append))
                }),
            }
        }
        None => StatisticsState::default(),
    };
}

/// The IDs of `snapshot_id` and its ancestors, newest first.
fn ancestors(metadata: &TableMetadata, snapshot_id: i64) -> impl Iterator<Item = i64> + '_ {
    let mut next = Some(snapshot_id);
    let mut seen = HashSet::new();
    std::iter::from_fn(move || {
        let id = next?;
        if !seen.insert(id) {
            return None;
        }
        next = metadata
            .snapshots
            .iter()
            .find(|snapshot| snapshot.snapshot_id() == id)?
            .parent_snapshot_id();
        Some(id)
    })
}

fn operation(metadata: &TableMetadata, snapshot_id: i64) -> Option<Operation> {
    metadata
        .snapshots
        .iter()
        .find(|snapshot| snapshot.snapshot_id() == snapshot_id)
        .map(|snapshot| snapshot.summary().operation.clone())
}

/// The snapshots after `seen` up to the current one, oldest first, or `None` if `seen` is not
/// in the current snapshot's history.
fn new_snapshots(metadata: &TableMetadata, seen: Option<i64>) -> Option<Vec<i64>> {
    let current = metadata.current_snapshot()?.snapshot_id();
    let mut added = vec![];
    for id in ancestors(metadata, current) {
        if Some(id) == seen {
            added.reverse();
            return Some(added);
        }
        added.push(id);
    }
    None
}

/// What a manifest entry tells of its file, besides its status.
struct EntryFile<'a> {
    partition: PartitionId,
    file: &'a crate::spec::DataFile,
    data_sequence: i64,
    added_by: i64,
}

/// Counts every live file of the current snapshot.
async fn load_all(
    metadata: &TableMetadata,
    store: &StoreContext,
    policy: &Policy,
) -> Result<TableFileCounts> {
    let mut counts = TableFileCounts {
        min_file_size: policy.min_file_size,
        ..TableFileCounts::default()
    };
    let Some(snapshot) = metadata.current_snapshot() else {
        return Ok(counts);
    };
    let list =
        load_manifest_list_with_version(store, snapshot.manifest_list(), metadata.format_version)
            .await?;
    for manifest in list.entries() {
        read_manifest(&mut counts, metadata, store, manifest, None).await?;
    }
    Ok(counts)
}

/// Applies the files that the snapshot `snapshot_id` added and deleted.
async fn apply_snapshot(
    counts: &mut TableFileCounts,
    metadata: &TableMetadata,
    store: &StoreContext,
    snapshot_id: i64,
) -> Result<()> {
    let Some(snapshot) = metadata
        .snapshots
        .iter()
        .find(|snapshot| snapshot.snapshot_id() == snapshot_id)
    else {
        return Ok(());
    };
    let list =
        load_manifest_list_with_version(store, snapshot.manifest_list(), metadata.format_version)
            .await?;
    for manifest in list
        .entries()
        .iter()
        .filter(|manifest| manifest.added_snapshot_id == snapshot_id)
    {
        read_manifest(counts, metadata, store, manifest, Some(snapshot_id)).await?;
    }
    Ok(())
}

/// Counts the entries of `manifest`: its live ones for a full count (`changes_of` is `None`),
/// or those that the snapshot `changes_of` added or deleted.
async fn read_manifest(
    counts: &mut TableFileCounts,
    metadata: &TableMetadata,
    store: &StoreContext,
    manifest: &ManifestFile,
    changes_of: Option<i64>,
) -> Result<()> {
    let loaded = load_manifest(store, &manifest.manifest_path).await?;
    for entry in loaded.entries() {
        let added_by = entry.snapshot_id.unwrap_or(manifest.added_snapshot_id);
        let added = match (changes_of, entry.status) {
            (None, ManifestStatus::Deleted) => continue,
            (None, _) => true,
            (Some(snapshot), _) if snapshot != added_by => continue,
            (Some(_), ManifestStatus::Added) => true,
            (Some(_), ManifestStatus::Deleted) => false,
            (Some(_), ManifestStatus::Existing) => continue,
        };
        let file = &entry.data_file;
        let found = EntryFile {
            partition: PartitionId {
                spec_id: file.partition_spec_id,
                key: PartitionKey::new(file.partition_spec_id, &file.partition).bytes,
            },
            file,
            data_sequence: entry.sequence_number.unwrap_or(match entry.status {
                ManifestStatus::Added => manifest.sequence_number,
                _ => manifest.min_sequence_number,
            }),
            added_by,
        };
        let name = || partition_name(metadata, file.partition_spec_id, &file.partition);
        match (&manifest.content, file.content) {
            (ManifestContentType::Data, DataContentType::Data) if added => {
                let snapshot = metadata
                    .snapshots
                    .iter()
                    .find(|snapshot| snapshot.snapshot_id() == found.added_by);
                counts.add_data_file(
                    found.partition,
                    name,
                    DataFileInfo {
                        path: found.file.file_path.clone(),
                        size: found.file.file_size_in_bytes,
                        records: found.file.record_count,
                        data_sequence: found.data_sequence,
                        added_ms: snapshot.map_or(0, |snapshot| snapshot.timestamp_ms()),
                    },
                    snapshot
                        .is_none_or(|snapshot| snapshot.summary().operation != Operation::Replace),
                );
            }
            (ManifestContentType::Data, _) => counts.remove_data_file(
                &found.partition,
                &found.file.file_path,
                found.file.file_size_in_bytes,
                found.file.record_count,
            ),
            (ManifestContentType::Deletes, _) => {
                counts.change_delete_file(found.partition, name, found.file.record_count, added)
            }
        }
    }
    Ok(())
}

/// The partition as Iceberg names its directory, such as `day=2026-12-01/kind=a`.
fn partition_name(
    metadata: &TableMetadata,
    spec_id: i32,
    values: &[Option<crate::spec::Literal>],
) -> String {
    let Some(spec) = metadata
        .partition_specs
        .iter()
        .find(|spec| spec.spec_id() == spec_id)
    else {
        return format!("spec {spec_id}");
    };
    let schema = metadata.current_schema();
    spec.fields()
        .iter()
        .enumerate()
        .map(|(index, field)| {
            let value = values.get(index).and_then(Option::as_ref);
            let human = schema
                .and_then(|schema| schema.field_by_id(field.source_id))
                .and_then(|source| field.transform.result_type(&source.field_type).ok())
                .map_or_else(
                    || format!("{value:?}"),
                    |result| field.transform.to_human_string(&result, value),
                );
            format!("{}={human}", field.name)
        })
        .collect::<Vec<_>>()
        .join("/")
}
