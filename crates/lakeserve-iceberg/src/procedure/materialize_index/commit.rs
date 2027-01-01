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

use super::{MaterializePlan, Results, Selected};
use crate::cache::IcebergMetadataCache;
use crate::datasource::scan::snapshot_files::SnapshotFiles;
use crate::equality_index::TextIndex;
use crate::io::{
    StoreContext, absolute_location, manifest_cpu, read_scan_manifest, remember_written,
};
use crate::operations::summary::SnapshotMetrics;
use crate::operations::write::uncommitted::UncommittedFiles;
use crate::operations::{SnapshotProducer, Transaction};
use crate::procedure::snapshot::PreparedSnapshotOperation;
use crate::spec::avro_utils::MetadataCompression;
use crate::spec::{
    DataFileFormat, FormatVersion, Literal, MAIN_BRANCH, Manifest, ManifestContentType,
    ManifestEntry, ManifestFile, ManifestListWriteContext, ManifestListWriter, ManifestStatus,
    ManifestWriter, Operation, SnapshotBuilder, SnapshotReference, SnapshotRetention,
    TableMetadata, TableRequirement, TableUpdate,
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

/// Keep only the identity and the change for a selected file. A merged
/// manifest can contain thousands of unrelated files and column bounds.
pub(super) struct Update {
    path: String,
    rows: u64,
    bytes: u64,
    sequence: Option<i64>,
    first_row_id: Option<i64>,
    spec_id: i32,
    partition: Vec<Option<Literal>>,
    previous: Option<Box<TextIndex>>,
    index: TextIndex,
    upload: Option<Path>,
}

impl Update {
    pub(super) fn install(
        entry: &mut ManifestEntry,
        index: TextIndex,
        upload: Option<Path>,
    ) -> Self {
        let file = &mut entry.data_file;
        Self {
            path: file.file_path.clone(),
            rows: file.record_count,
            bytes: file.file_size_in_bytes,
            sequence: entry.file_sequence_number,
            first_row_id: file.first_row_id,
            spec_id: file.partition_spec_id,
            partition: file.partition.clone(),
            previous: file.text_index.replace(Box::new(index.clone())),
            index,
            upload,
        }
    }

    fn applies(&self, entry: &ManifestEntry) -> bool {
        let file = &entry.data_file;
        // The map key is the complete raw path. Check the remaining
        // identity, including partition values used for omitted columns.
        // Preserve a concurrently published receipt. A repair may replace
        // the very receipt it verified and found unreadable.
        file.record_count == self.rows
            && file.file_size_in_bytes == self.bytes
            && file.file_format == DataFileFormat::Parquet
            && file.key_metadata.is_none()
            && entry.file_sequence_number == self.sequence
            && file.first_row_id == self.first_row_id
            && file.partition_spec_id == self.spec_id
            && file.partition == self.partition
            && (file.text_index == self.previous
                || file
                    .text_index
                    .as_ref()
                    .is_none_or(|index| index.bytes == 0))
    }

    fn discard(&self, results: &mut Results, obsolete: &mut Vec<Path>) {
        results.skipped_files += 1;
        if let Some(path) = &self.upload {
            results.built -= 1;
            results.bytes -= i64::from(self.index.bytes);
            obsolete.push(path.clone());
        } else {
            results.reused -= 1;
        }
    }
}

struct Replacement<'a> {
    original: &'a ManifestFile,
    manifest: ManifestFile,
    path: Path,
    updates: Vec<Update>,
}

pub(super) struct Changes<'a> {
    snapshot_id: i64,
    read: &'a SnapshotFiles,
    store: &'a StoreContext,
    url: &'a Url,
    compression: MetadataCompression,
    replacements: HashMap<&'a str, Replacement<'a>>,
}

impl<'a> Changes<'a> {
    pub(super) fn new(
        ctx: &TaskContext,
        read: &'a SnapshotFiles,
        store: &'a StoreContext,
        url: &'a Url,
        compression: MetadataCompression,
    ) -> Self {
        Self {
            snapshot_id: generate_session_snapshot_id(ctx.session_config()),
            read,
            store,
            url,
            compression,
            replacements: HashMap::new(),
        }
    }

    pub(super) async fn replace(
        &mut self,
        uploads: &mut UncommittedFiles,
        group: Selected<'a>,
    ) -> Result<()> {
        let Selected {
            parent,
            manifest,
            updates,
            ..
        } = group;
        let (manifest, path) = self.stage(uploads, parent, manifest).await?;
        self.replacements.insert(
            &parent.manifest_path,
            Replacement {
                original: parent,
                manifest,
                path,
                updates,
            },
        );
        Ok(())
    }

    // Stage one replacement at a time, including on retry. A single selected
    // file can live in a manifest with thousands of unrelated entries.
    async fn stage(
        &self,
        uploads: &mut UncommittedFiles,
        parent: &ManifestFile,
        entries: Manifest,
    ) -> Result<(ManifestFile, Path)> {
        let (id, compression) = (self.snapshot_id, self.compression);
        let relative = format!("metadata/{}-m0.avro", Uuid::new_v4());
        let path = absolute_location(self.url, &relative);
        let (mut replacement, bytes) = manifest_cpu(move || {
            let (entries, metadata) = entries.into_parts();
            let mut writer =
                ManifestWriter::new(Some(id), None, metadata).with_compression(compression);
            for entry in entries {
                writer
                    .add_existing_entry(Arc::unwrap_or_clone(entry))
                    .map_err(DataFusionError::Execution)?;
            }
            let bytes = writer
                .to_avro_bytes_v2()
                .map_err(DataFusionError::Execution)?;
            // Every entry has an explicit sequence number. Stamp the manifest itself
            // only once the next sequence number is known.
            let file = writer
                .into_manifest_file(path, 0, id)
                .map_err(DataFusionError::Execution)?;
            Ok((file, Bytes::from(bytes)))
        })
        .await?;
        replacement.manifest_length = bytes.len() as i64;
        replacement.first_row_id = parent.first_row_id;
        let path = self.store.resolve_to_absolute_path(&relative)?;
        uploads
            .create(&self.store.base, path.clone(), bytes.clone().into())
            .await?;
        remember_written(self.store, &Path::from(relative), &bytes);
        Ok((replacement, path))
    }

    // A retry starts with the original staged files and a fresh manifest
    // list. Re-read only new data manifests that can contain moved files.
    async fn rebase<'b>(
        &self,
        files: &'b SnapshotFiles,
        version: FormatVersion,
        results: &mut Results,
        obsolete: &mut Vec<Path>,
        uploads: &mut UncommittedFiles,
    ) -> Result<HashMap<&'b str, ManifestFile>> {
        let mut rebased = HashMap::new();
        if Arc::ptr_eq(self.read.manifest_list(), files.manifest_list()) {
            return Ok(rebased);
        }
        let current = files.manifest_list().entries();
        let mut missing = self.replacements.keys().copied().collect::<HashSet<_>>();
        for file in current {
            missing.remove(file.manifest_path.as_str());
        }
        if missing.is_empty() {
            return Ok(rebased);
        }
        let mut pending = HashMap::new();
        for path in missing {
            let change = &self.replacements[path];
            obsolete.push(change.path.clone());
            for update in &change.updates {
                if pending.insert(update.path.as_str(), update).is_some() {
                    return exec_err!("Duplicate selected data file during MATERIALIZE INDEX");
                }
            }
        }
        let known = self
            .read
            .data_manifests()
            .iter()
            .map(|m| m.entry.manifest_path.as_str())
            .collect::<HashSet<_>>();
        for parent in current {
            if pending.is_empty() {
                break;
            }
            if parent.content != ManifestContentType::Data
                || parent.existing_files_count == Some(0)
                || known.contains(parent.manifest_path.as_str())
            {
                continue;
            }
            if parent.key_metadata.is_some() {
                return exec_err!("MATERIALIZE INDEX cannot read an encrypted manifest");
            }
            // Finish the decode before acquiring another manifest CPU permit.
            let mut manifest = existing(self.store, parent, version).await?;
            let mut changed = false;
            for entry in &mut manifest.entries {
                if let Some(update) = pending.remove(entry.data_file.file_path.as_str()) {
                    if update.applies(entry) {
                        Arc::make_mut(entry).data_file.text_index =
                            Some(Box::new(update.index.clone()));
                        changed = true;
                    } else {
                        update.discard(results, obsolete);
                    }
                }
            }
            if changed {
                let (replacement, _) = self.stage(uploads, parent, manifest).await?;
                rebased.insert(parent.manifest_path.as_str(), replacement);
            }
        }
        // Files removed by deletes or rewrites stay removed.
        for update in pending.into_values() {
            update.discard(results, obsolete);
        }
        Ok(rebased)
    }

    pub(super) async fn prepare(
        &self,
        cache: &IcebergMetadataCache,
        plan: &MaterializePlan,
        metadata: TableMetadata,
        mut results: Results,
    ) -> Result<PreparedSnapshotOperation<(Results, Vec<Path>)>> {
        let url = self.url;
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
            Some(parent.clone()),
            metadata.last_sequence_number,
        )
        .next_sequence_number(version)
        .map_err(DataFusionError::Execution)?;
        let files =
            SnapshotFiles::load(cache, url, self.store, parent.manifest_list(), version).await?;
        let current = files.manifest_list().entries();
        let mut obsolete = vec![];
        let mut staged = UncommittedFiles::default();
        let mut rebased = self
            .rebase(&files, version, &mut results, &mut obsolete, &mut staged)
            .await?;
        let moved = rebased.len();
        let mut writer = ManifestListWriter::new();
        for file in current {
            let path = file.manifest_path.as_str();
            let mut new = if let Some(change) = self.replacements.get(path) {
                if file != change.original {
                    return exec_err!(
                        "Selected manifest changed in place during MATERIALIZE INDEX"
                    );
                }
                change.manifest.clone()
            } else if let Some(manifest) = rebased.remove(path) {
                manifest
            } else {
                writer.append(file.clone());
                continue;
            };
            new.sequence_number = sequence_number;
            writer.append(new);
        }
        let updated = results.built + results.reused;
        if updated == 0 {
            return Ok(PreparedSnapshotOperation {
                requirements: vec![],
                updates: vec![],
                staged,
                manifests: vec![],
                changed: false,
                output: (results, vec![]),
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
        let mut summary = SnapshotMetrics::default()
            .summary(Operation::Replace, Some(parent.summary()))
            .with_property("lakeserve.materialized-index-files", updated);
        if moved > 0 {
            summary =
                summary.with_property("lakeserve.materialized-index-rebased-manifests", moved);
        }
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
        results.snapshot_id = Some(snapshot_id);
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
            staged,
            manifests: vec![(list, bytes)],
            changed: true,
            output: (results, obsolete),
        })
    }
}
