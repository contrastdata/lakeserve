//! Like Iceberg's rewriteManifests, this is a replace snapshot with zero row changes.
//! Copy only touched manifests. Every live entry becomes EXISTING with its original
//! sequence numbers, snapshot ID and row lineage, so the same deletes keep applying.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use bytes::Bytes;
use datafusion::common::{DataFusionError, Result, exec_err};
use datafusion::execution::TaskContext;
use object_store::path::Path;
use url::Url;
use uuid::Uuid;

use super::MaterializePlan;
use crate::cache::IcebergMetadataCache;
use crate::datasource::scan::snapshot_files::SnapshotFiles;
use crate::equality_index::{TextIndex, receipt};
use crate::io::{
    StoreContext, absolute_location, manifest_cpu, read_scan_manifest, remember_written,
};
use crate::operations::summary::SnapshotMetrics;
use crate::operations::write::uncommitted::UncommittedFiles;
use crate::operations::{SnapshotProducer, Transaction};
use crate::procedure::snapshot::PreparedSnapshotOperation;
use crate::spec::{
    FormatVersion, MAIN_BRANCH, Manifest, ManifestContentType, ManifestFile,
    ManifestListWriteContext, ManifestListWriter, ManifestStatus, ManifestWriter, Operation,
    SnapshotBuilder, SnapshotReference, SnapshotRetention, TableMetadata, TableRequirement,
    TableUpdate,
};
use crate::utils::snapshot_id::generate_session_snapshot_id;
use crate::utils::timestamp::monotonic_timestamp_ms;

pub(super) async fn existing(
    store: &StoreContext,
    parent: &ManifestFile,
    format: FormatVersion,
) -> Result<Manifest> {
    let parent = parent.clone();
    let path = parent.manifest_path.clone();
    read_scan_manifest(store, &path, false, move |bytes, schemas| {
        let (entries, mut metadata) = Manifest::parse_avro_with_schemas(bytes, schemas)
            .map_err(DataFusionError::Execution)?
            .into_parts();
        metadata.format_version = format;
        let mut next = parent.first_row_id;
        let mut live = Vec::with_capacity(entries.len());
        for entry in entries {
            if entry.status == ManifestStatus::Deleted {
                continue;
            }
            let mut entry = SnapshotProducer::materialize_inherited_entry(
                Arc::unwrap_or_clone(entry),
                &parent,
                &mut next,
            )
            .map_err(DataFusionError::Execution)?;
            entry.status = ManifestStatus::Existing;
            live.push(entry);
        }
        Ok(Manifest::new(metadata, live))
    })
    .await
}

/// Write `entries` as a replacement for `parent`, keeping its row lineage. Stamp the
/// manifest's own sequence number only once the commit knows it.
async fn write_replacement(
    url: &Url,
    snapshot_id: i64,
    parent: &ManifestFile,
    entries: Manifest,
) -> Result<(String, ManifestFile, Bytes)> {
    let relative = format!("metadata/{}-m0.avro", Uuid::new_v4());
    let path = absolute_location(url, &relative);
    let (mut replacement, bytes) = manifest_cpu(move || {
        let (entries, metadata) = entries.into_parts();
        let mut writer = ManifestWriter::new(Some(snapshot_id), None, metadata);
        for entry in entries {
            writer
                .add_existing_entry(Arc::unwrap_or_clone(entry))
                .map_err(DataFusionError::Execution)?;
        }
        let bytes = writer
            .to_avro_bytes_v2()
            .map_err(DataFusionError::Execution)?;
        // Every entry has an explicit sequence number.
        let file = writer
            .into_manifest_file(path, 0, snapshot_id)
            .map_err(DataFusionError::Execution)?;
        Ok((file, Bytes::from(bytes)))
    })
    .await?;
    replacement.manifest_length = bytes.len() as i64;
    replacement.first_row_id = parent.first_row_id;
    Ok((relative, replacement, bytes))
}

/// One replaced manifest and the receipts it carries, keyed by data file identity.
struct Replacement {
    original: ManifestFile,
    replacement: ManifestFile,
    receipts: HashMap<u64, TextIndex>,
}

pub(super) struct Changes {
    snapshot_id: i64,
    updated: usize,
    /// Every manifest of the snapshot the batch read. A manifest outside this set was
    /// written by a concurrent commit since then.
    known: HashSet<String>,
    replacements: HashMap<String, Replacement>,
}

impl Changes {
    pub(super) fn new(ctx: &TaskContext, read: &SnapshotFiles) -> Self {
        Self {
            snapshot_id: generate_session_snapshot_id(ctx.session_config()),
            updated: 0,
            known: read
                .manifest_list()
                .entries()
                .iter()
                .map(|file| file.manifest_path.clone())
                .collect(),
            replacements: HashMap::new(),
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.replacements.is_empty()
    }

    pub(super) async fn replace(
        &mut self,
        store: &StoreContext,
        url: &Url,
        uploads: &mut UncommittedFiles,
        parent: &ManifestFile,
        entries: Manifest,
        count: usize,
    ) -> Result<()> {
        let receipts = entries
            .entries()
            .iter()
            .filter_map(|entry| {
                let file = &entry.data_file;
                Some((receipt::key(file), file.text_index.as_deref()?.clone()))
            })
            .collect();
        let (relative, replacement, bytes) =
            write_replacement(url, self.snapshot_id, parent, entries).await?;
        uploads
            .create(
                &store.base,
                store.resolve_to_absolute_path(&relative)?,
                bytes.clone().into(),
            )
            .await?;
        remember_written(store, &Path::from(relative), &bytes);
        self.updated += count;
        self.replacements.insert(
            parent.manifest_path.clone(),
            Replacement {
                original: parent.clone(),
                replacement,
                receipts,
            },
        );
        Ok(())
    }

    /// A concurrent append can merge a replaced manifest into a new one, carrying the same
    /// files. Attach the receipts to those files where they live now. A file that a
    /// concurrent commit removed keeps no receipt, so this never restores a removed file.
    async fn rebase(
        &self,
        store: &StoreContext,
        url: &Url,
        current: &[ManifestFile],
        version: FormatVersion,
        moved: HashMap<u64, &TextIndex>,
    ) -> Result<(HashMap<String, ManifestFile>, Vec<(String, Vec<u8>)>)> {
        let mut swapped = HashMap::new();
        let mut written = vec![];
        if moved.is_empty() {
            return Ok((swapped, written));
        }
        for file in current.iter().filter(|file| {
            file.content == ManifestContentType::Data
                && !self.known.contains(&file.manifest_path)
                && file.existing_files_count.unwrap_or(1) + file.added_files_count.unwrap_or(1) > 0
        }) {
            let mut entries = existing(store, file, version).await?;
            let mut attached = false;
            for entry in &mut entries.entries {
                let data = &entry.data_file;
                let Some(index) = moved.get(&receipt::key(data)) else {
                    continue;
                };
                // Another materialization may already have covered the file.
                if data
                    .text_index
                    .as_deref()
                    .is_some_and(|old| old.bytes != 0 && index.fields_subset_of(old))
                {
                    continue;
                }
                Arc::make_mut(entry).data_file.text_index = Some(Box::new((*index).clone()));
                attached = true;
            }
            if attached {
                let (relative, replacement, bytes) =
                    write_replacement(url, self.snapshot_id, file, entries).await?;
                swapped.insert(file.manifest_path.clone(), replacement);
                written.push((relative, bytes.to_vec()));
            }
        }
        Ok((swapped, written))
    }

    pub(super) async fn prepare(
        &self,
        store: &StoreContext,
        cache: &IcebergMetadataCache,
        url: &Url,
        plan: &MaterializePlan,
        metadata: TableMetadata,
    ) -> Result<PreparedSnapshotOperation<Option<i64>>> {
        plan.validate(&metadata)?;
        let Some(parent) = metadata.current_snapshot() else {
            return exec_err!("No current snapshot during MATERIALIZE INDEX");
        };
        let main = metadata.refs.get(MAIN_BRANCH);
        if main.is_some_and(|r| !r.is_branch() || r.snapshot_id != parent.snapshot_id())
            || parent.key_id.is_some()
        {
            return exec_err!("Invalid or encrypted main snapshot during MATERIALIZE INDEX");
        }
        let snapshot_id = self.snapshot_id;
        let version = metadata.format_version;
        let parent_id = parent.snapshot_id();
        let sequence_number = Transaction::new(
            url.to_string(),
            parent.clone(),
            metadata.last_sequence_number,
        )
        .next_sequence_number(version)
        .map_err(DataFusionError::Execution)?;
        let files = SnapshotFiles::load(cache, url, store, parent.manifest_list(), version).await?;
        let current = files.manifest_list().entries();
        let present: HashSet<&str> = current.iter().map(|f| f.manifest_path.as_str()).collect();
        // Receipts whose manifest a concurrent commit rewrote or merged.
        let moved = self
            .replacements
            .values()
            .filter(|r| !present.contains(r.original.manifest_path.as_str()))
            .flat_map(|r| r.receipts.iter().map(|(key, index)| (*key, index)))
            .collect::<HashMap<_, _>>();
        let (swapped, manifests) = self.rebase(store, url, current, version, moved).await?;
        let mut writer = ManifestListWriter::new();
        let mut replaced = 0;
        for file in current {
            let new = match self.replacements.get(&file.manifest_path) {
                Some(r) if *file == r.original => Some(&r.replacement),
                // The same path names the same immutable manifest.
                Some(_) => {
                    return exec_err!(
                        "Selected manifests changed during MATERIALIZE INDEX. Retry against the current table"
                    );
                }
                None => swapped.get(&file.manifest_path),
            };
            match new {
                Some(new) => {
                    let mut new = new.clone();
                    new.sequence_number = sequence_number;
                    writer.append(new);
                    replaced += 1;
                }
                None => writer.append(file.clone()),
            }
        }
        if replaced == 0 {
            // Every selected file was removed concurrently. Nothing is left to record.
            return Ok(PreparedSnapshotOperation {
                requirements: vec![],
                updates: vec![],
                manifests: vec![],
                changed: false,
                output: None,
            });
        }
        let first_row_id = metadata
            .next_row_id
            .filter(|_| version >= FormatVersion::V3);
        let context = ManifestListWriteContext {
            version,
            snapshot_id,
            parent_snapshot_id: Some(parent_id),
            sequence_number,
            first_row_id,
        };
        let bytes = writer
            .to_bytes_with_context(context)
            .map_err(DataFusionError::Execution)?;
        let list = format!("metadata/snap-{snapshot_id}-0-{}.avro", Uuid::new_v4());
        let summary = SnapshotMetrics::default()
            .summary(Operation::Replace, Some(parent.summary()))
            .with_property("lakeserve.materialized-index-files", self.updated);
        // Manifests that a concurrent commit merged, to which this commit moved receipts.
        let summary = if swapped.is_empty() {
            summary
        } else {
            summary.with_property(
                "lakeserve.materialized-index-rebased-manifests",
                swapped.len(),
            )
        };
        let mut builder = SnapshotBuilder::new()
            .with_snapshot_id(snapshot_id)
            .with_parent_snapshot_id(parent_id)
            .with_schema_id(metadata.current_schema_id)
            .with_sequence_number(sequence_number)
            .with_timestamp_ms(monotonic_timestamp_ms())
            .with_manifest_list(absolute_location(url, &list))
            .with_summary(summary);
        if let Some(id) = first_row_id {
            builder = builder.with_first_row_id(id).with_added_rows(0);
        }
        let snapshot = builder.build().map_err(DataFusionError::Execution)?;
        let retention = main
            .map(|r| r.retention.clone())
            .unwrap_or(SnapshotRetention::Branch {
                min_snapshots_to_keep: None,
                max_snapshot_age_ms: None,
                max_ref_age_ms: None,
            });
        Ok(PreparedSnapshotOperation {
            requirements: vec![
                TableRequirement::UuidMatch {
                    uuid: plan.table_uuid,
                },
                TableRequirement::CurrentSchemaIdMatch {
                    current_schema_id: metadata.current_schema_id,
                },
                TableRequirement::RefSnapshotIdMatch {
                    r#ref: MAIN_BRANCH.to_string(),
                    snapshot_id: Some(parent_id),
                },
            ],
            updates: vec![
                TableUpdate::AddSnapshot { snapshot },
                TableUpdate::SetSnapshotRef {
                    ref_name: MAIN_BRANCH.to_string(),
                    reference: SnapshotReference {
                        snapshot_id,
                        retention,
                    },
                },
            ],
            manifests: manifests.into_iter().chain([(list, bytes)]).collect(),
            changed: true,
            output: Some(snapshot_id),
        })
    }
}
