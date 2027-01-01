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

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use bytes::Bytes;
use object_store::path::Path as ObjectPath;
use serde::{Deserialize, Serialize};
use url::Url;

use super::{ActionCommit, CommitBranch, Transaction};
use crate::datasource::scan::snapshot_files::{
    cached_manifest_list, load_snapshot_files_in_background,
};
use crate::io::StoreContext;
use crate::operation_metrics::IcebergOperation;
use crate::operations::write::partition::build_partition_dir;
use crate::spec::avro_utils::MetadataCompression;
use crate::spec::manifest::ManifestEntry;
use crate::spec::manifest_list::{ManifestListWriteContext, ManifestListWriter};
use crate::spec::{
    DataFile, FormatVersion, ManifestContentType, ManifestFile, ManifestStatus, Operation,
    PartitionSpec, Schema, Snapshot, SnapshotBuilder, SnapshotReference, SnapshotRetention,
    TableUpdate,
};
use crate::utils::join_table_uri;

pub(super) fn manifest_inputs(
    manifest_metadata: &crate::spec::manifest::ManifestMetadata,
    partition_specs: &[PartitionSpec],
    files: &[DataFile],
    content: ManifestContentType,
) -> Result<Vec<(crate::spec::manifest::ManifestMetadata, Vec<DataFile>)>, String> {
    let mut files_by_spec = BTreeMap::<i32, Vec<DataFile>>::new();
    for file in files {
        files_by_spec
            .entry(file.partition_spec_id)
            .or_default()
            .push(file.clone());
    }

    let manifest_kind = match content {
        ManifestContentType::Data => "data",
        ManifestContentType::Deletes => "delete",
    };

    files_by_spec
        .into_iter()
        .map(|(spec_id, files)| {
            let partition_spec = partition_specs
                .iter()
                .chain(std::iter::once(&manifest_metadata.partition_spec))
                .find(|spec| spec.spec_id() == spec_id)
                .cloned()
                .ok_or_else(|| {
                    format!(
                        "cannot write Iceberg {manifest_kind} manifest: partition spec {spec_id} is missing from table metadata"
                    )
                })?;
            let mut metadata = manifest_metadata.clone();
            metadata.partition_spec = partition_spec;
            metadata.content = content.clone();
            Ok((metadata, files))
        })
        .collect()
}

fn validate_delete_files_for_format(
    format_version: FormatVersion,
    delete_files: &[DataFile],
) -> Result<(), String> {
    if delete_files
        .iter()
        .any(|file| file.content == crate::spec::DataContentType::Data)
    {
        return Err("Iceberg delete manifest input contains a data file".to_string());
    }
    if format_version == FormatVersion::V1 && !delete_files.is_empty() {
        return Err("Iceberg v1 snapshots cannot add delete files".to_string());
    }
    let mut referenced_paths = HashSet::new();
    for file in delete_files {
        if file.is_deletion_vector() {
            if format_version != FormatVersion::V3 {
                return Err("Iceberg deletion vectors require format-version 3".to_string());
            }
            file.validate_deletion_vector()?;
            if !referenced_paths.insert(file.referenced_data_file.as_deref()) {
                return Err(
                    "Multiple Iceberg deletion vectors reference the same data file".to_string(),
                );
            }
        } else if format_version == FormatVersion::V3
            && file.content == crate::spec::DataContentType::PositionDeletes
        {
            return Err("Iceberg v3 snapshots cannot add position delete files; v3 requires deletion vectors".to_string());
        }
    }
    Ok(())
}

fn manifest_counts_are_complete(manifest_file: &crate::spec::manifest_list::ManifestFile) -> bool {
    manifest_file.added_files_count.is_some()
        && manifest_file.existing_files_count.is_some()
        && manifest_file.deleted_files_count.is_some()
        && manifest_file.added_rows_count.is_some()
        && manifest_file.existing_rows_count.is_some()
        && manifest_file.deleted_rows_count.is_some()
}

async fn populate_retained_manifest_counts(
    store_ctx: &StoreContext,
    manifest_file: &mut crate::spec::manifest_list::ManifestFile,
) -> Result<(), String> {
    if manifest_counts_are_complete(manifest_file) && manifest_file.partitions.is_some() {
        return Ok(());
    }

    let manifest = crate::io::load_manifest(store_ctx, manifest_file.manifest_path.as_str())
        .await
        .map_err(|error| {
            format!(
                "failed to load retained manifest {} to recover missing counts or summaries: {error}",
                manifest_file.manifest_path
            )
        })?;
    if manifest_file.partitions.is_none() {
        manifest_file.partitions = Some(crate::spec::manifest::partition_summaries(
            manifest.metadata(),
            manifest.entries(),
        )?);
    }
    let mut file_counts = [0i32; 3];
    let mut row_counts = [0i64; 3];
    for entry in manifest.entries() {
        let index = match entry.status {
            ManifestStatus::Added => 0,
            ManifestStatus::Existing => 1,
            ManifestStatus::Deleted => 2,
        };
        file_counts[index] = file_counts[index]
            .checked_add(1)
            .ok_or_else(|| "Iceberg manifest file count overflow".to_string())?;
        let record_count = i64::try_from(entry.data_file.record_count)
            .map_err(|_| "Iceberg manifest row count overflow".to_string())?;
        row_counts[index] = row_counts[index]
            .checked_add(record_count)
            .ok_or_else(|| "Iceberg manifest row count overflow".to_string())?;
    }

    manifest_file
        .added_files_count
        .get_or_insert(file_counts[0]);
    manifest_file
        .existing_files_count
        .get_or_insert(file_counts[1]);
    manifest_file
        .deleted_files_count
        .get_or_insert(file_counts[2]);
    manifest_file.added_rows_count.get_or_insert(row_counts[0]);
    manifest_file
        .existing_rows_count
        .get_or_insert(row_counts[1]);
    manifest_file
        .deleted_rows_count
        .get_or_insert(row_counts[2]);
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SnapshotUpdateKind {
    Truncate,
    FastAppend,
    FullOverwrite,
    RowDelta,
    CopyOnWrite,
    /// Row-level COW actions classified from files added and removed at runtime.
    RowLevelRewrite,
    /// `rewrite_data_files`: replaces data files with files of the same rows, which keep the
    /// data sequence number of the snapshot the rewrite read.
    RewriteDataFiles,
    /// `rewrite_manifests`: the same files, listed in other manifests.
    RewriteManifests,
    /// `rewrite_position_delete_files`: replaces delete files with others of the same deletes.
    RewriteDeleteFiles,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct SnapshotChanges {
    added_data_files: usize,
    added_delete_files: usize,
    removed_data_files: usize,
    dynamic_partition_overwrite: bool,
}

impl SnapshotChanges {
    fn new(
        added_data_files: &[DataFile],
        added_delete_files: &[DataFile],
        removed_data_files: usize,
        dynamic_partition_overwrite: bool,
    ) -> Self {
        Self {
            added_data_files: added_data_files.len(),
            added_delete_files: added_delete_files.len(),
            removed_data_files,
            dynamic_partition_overwrite,
        }
    }

    fn adds_data_files(self) -> bool {
        self.added_data_files > 0
    }

    fn adds_delete_files(self) -> bool {
        self.added_delete_files > 0
    }
}

impl SnapshotUpdateKind {
    fn summary_operation(
        self,
        changes: SnapshotChanges,
        operation: Option<IcebergOperation>,
    ) -> Operation {
        match self {
            Self::Truncate => Operation::Delete,
            Self::RewriteDataFiles | Self::RewriteManifests | Self::RewriteDeleteFiles => {
                Operation::Replace
            }
            Self::FastAppend => Operation::Append,
            Self::FullOverwrite if changes.adds_data_files() => Operation::Overwrite,
            Self::FullOverwrite => Operation::Delete,
            Self::RowDelta if changes.adds_data_files() && !changes.adds_delete_files() => {
                Operation::Append
            }
            Self::RowDelta if changes.adds_delete_files() && !changes.adds_data_files() => {
                Operation::Delete
            }
            Self::RowDelta => Operation::Overwrite,
            Self::CopyOnWrite if changes.dynamic_partition_overwrite => Operation::Overwrite,
            Self::RowLevelRewrite
                if changes.adds_data_files() && changes.removed_data_files == 0 =>
            {
                Operation::Append
            }
            Self::CopyOnWrite | Self::RowLevelRewrite if changes.adds_data_files() => {
                Operation::Overwrite
            }
            Self::RowLevelRewrite
                if !changes.adds_delete_files()
                    && changes.removed_data_files == 0
                    && matches!(
                        operation,
                        Some(
                            IcebergOperation::Update
                                | IcebergOperation::Delete
                                | IcebergOperation::Merge
                        )
                    ) =>
            {
                Operation::Overwrite
            }
            Self::CopyOnWrite | Self::RowLevelRewrite => Operation::Delete,
        }
    }

    pub(crate) fn is_targeted_rewrite(self) -> bool {
        matches!(
            self,
            Self::Truncate | Self::CopyOnWrite | Self::RowLevelRewrite | Self::RewriteDataFiles
        )
    }
}

pub struct SnapshotProducer<'a> {
    pub tx: &'a Transaction,
    pub added_data_files: Vec<DataFile>,
    pub added_delete_files: Vec<DataFile>,
    pub removed_data_file_paths: Vec<String>,
    pub removed_delete_files: Vec<DataFile>,
    /// Delete files that added delete files carry forward.
    pub replaced_delete_file_paths: Vec<String>,
    pub store_ctx: Option<StoreContext>,
    pub manifest_metadata: Option<crate::spec::manifest::ManifestMetadata>,
    pub partition_specs: Vec<PartitionSpec>,
    pub write_path_mode: crate::utils::WritePathMode,
    pub row_lineage_start_row_id: Option<i64>,
    pub dynamic_partition_overwrite: bool,
    /// The data sequence number of the added data files, if not the new snapshot's: that of
    /// the snapshot a rewrite read, so that deletes committed since still apply to its rows.
    added_data_sequence_number: Option<i64>,
    /// The data sequence number of the added delete files, if not the new snapshot's: that of
    /// the newest delete file that they replace.
    added_delete_sequence_number: Option<i64>,
    manifest_merge: super::manifest_merge::ManifestMergeConfig,
    pub(super) manifest_compression: MetadataCompression,
    /// The most partitions whose changes the summary describes one by one.
    partition_summary_limit: usize,
    /// The manifests to rewrite, rather than to merge.
    manifest_rewrite: Option<super::manifest_rewrite::ManifestRewrite>,
    action_summary_properties: crate::operation_metrics::ActionSummaryProperties,
    /// The sketches of the snapshot's columns, for its statistics file.
    statistics: Option<super::statistics_file::SnapshotSketches>,
    branch: CommitBranch,
    /// The branch's reference before the commit, whose retention the commit keeps.
    base_reference: Option<SnapshotReference>,
}

/// One attempt's snapshot: the catalog updates that add it and the objects it references.
pub(crate) struct PreparedSnapshotCommit {
    action_commit: ActionCommit,
    manifest_list: String,
    manifests: HashSet<String>,
    /// The snapshot's statistics file, if it has one.
    statistics_file: Option<String>,
    /// How many manifests were rewritten, if that is what the commit does.
    rewritten: Option<super::manifest_rewrite::RewrittenManifests>,
    /// What a scan of the snapshot reads its files with.
    table_uri: String,
    store_ctx: StoreContext,
    format_version: FormatVersion,
}

impl PreparedSnapshotCommit {
    pub(crate) fn action_commit(&self) -> &ActionCommit {
        &self.action_commit
    }

    pub(crate) fn rewritten_manifests(
        &self,
    ) -> Option<super::manifest_rewrite::RewrittenManifests> {
        self.rewritten
    }

    #[cfg(test)]
    fn into_action_commit(self) -> ActionCommit {
        self.action_commit
    }

    /// Removes the manifest list of an attempt that did not commit; its manifests stay for the
    /// next attempt.
    pub(crate) async fn cleanup(self, statement: &mut super::CommitStatement) {
        statement.discard(&self.manifest_list).await;
        if let Some(statistics_file) = &self.statistics_file {
            statement.discard(statistics_file).await;
        }
    }

    /// Ends the statement with this attempt committed, removing what the snapshot does not use.
    /// Load the manifest list for the next scan. Data manifests are warmed only on opt-in.
    pub(crate) async fn commit_succeeded(self, statement: &mut super::CommitStatement) {
        if let Some(cache) = statement.metadata_cache()
            && let Ok(table_url) = Url::parse(&self.table_uri)
        {
            load_snapshot_files_in_background(
                Arc::clone(cache),
                table_url,
                self.store_ctx.clone(),
                self.manifest_list.clone(),
                self.format_version,
                cache.manifest_prefetch,
            );
        }
        statement.committed(&self.kept_files()).await;
    }

    pub(crate) fn kept_files(self) -> HashSet<String> {
        let mut kept = self.manifests;
        kept.insert(self.manifest_list);
        kept.extend(self.statistics_file);
        kept
    }
}

/// The statistics file of a snapshot, encoded, for its commit to upload with the snapshot's
/// manifest list.
struct StatisticsUpload {
    location: String,
    path: ObjectPath,
    bytes: Bytes,
    update: TableUpdate,
}

/// Encodes the statistics file of snapshot `snapshot_id` with `sketches`; nothing if it can't be
/// encoded, as statistics never fail a commit.
fn encode_statistics_file(
    statement: &mut super::CommitStatement,
    table_uri: &str,
    write_path_mode: &crate::utils::WritePathMode,
    snapshot_id: i64,
    sequence_number: i64,
    attempt: u32,
    sketches: &super::statistics_file::SnapshotSketches,
) -> Option<StatisticsUpload> {
    let encoded = super::statistics_file::statistics_blobs(snapshot_id, sequence_number, sketches)
        .and_then(|blobs| {
            let (puffin, footer_size) = super::statistics_file::encode_puffin(&blobs)?;
            Ok((blobs, puffin, footer_size))
        });
    let (blobs, puffin, footer_size) = encoded
        .inspect_err(|error| log::warn!("snapshot {snapshot_id} keeps no statistics: {error}"))
        .ok()?;
    let rel = format!(
        "metadata/{snapshot_id}-{attempt}-{}.stats",
        uuid::Uuid::new_v4()
    );
    let location = join_table_uri(table_uri, &rel, write_path_mode);
    statement.created(location.clone());
    let update = TableUpdate::SetStatistics {
        statistics: super::statistics_file::statistics_file(
            snapshot_id,
            location.clone(),
            puffin.len(),
            footer_size,
            blobs,
        ),
    };
    Some(StatisticsUpload {
        location,
        path: ObjectPath::from(rel.as_str()),
        bytes: Bytes::from(puffin),
        update,
    })
}

impl<'a> SnapshotProducer<'a> {
    pub fn new(
        tx: &'a Transaction,
        added_data_files: Vec<DataFile>,
        store_ctx: Option<StoreContext>,
        manifest_metadata: Option<crate::spec::manifest::ManifestMetadata>,
    ) -> Self {
        Self {
            tx,
            added_data_files,
            added_delete_files: Vec::new(),
            removed_data_file_paths: Vec::new(),
            removed_delete_files: Vec::new(),
            replaced_delete_file_paths: Vec::new(),
            store_ctx,
            manifest_metadata,
            partition_specs: Vec::new(),
            write_path_mode: crate::utils::WritePathMode::Absolute,
            row_lineage_start_row_id: None,
            dynamic_partition_overwrite: false,
            added_data_sequence_number: None,
            added_delete_sequence_number: None,
            manifest_merge: Default::default(),
            manifest_compression: Default::default(),
            partition_summary_limit: 0,
            manifest_rewrite: None,
            action_summary_properties: Default::default(),
            statistics: None,
            branch: CommitBranch::default(),
            base_reference: None,
        }
    }

    /// Commits to `branch`, which `reference` is before the commit. As in Iceberg, moving a branch
    /// to the new snapshot keeps the branch's retention settings, which other engines'
    /// `expire_snapshots` read; without a reference the branch gets none.
    pub fn with_branch(
        mut self,
        branch: CommitBranch,
        reference: Option<&SnapshotReference>,
    ) -> Self {
        self.branch = branch;
        self.base_reference = reference.cloned();
        self
    }

    /// Reads how the snapshot writes its manifests and summary from the table properties.
    pub fn with_table_properties(
        mut self,
        properties: &std::collections::HashMap<String, String>,
    ) -> Result<Self, String> {
        self.manifest_merge =
            super::manifest_merge::ManifestMergeConfig::from_properties(properties)?;
        self.manifest_compression = MetadataCompression::of_manifests(properties)?;
        self.partition_summary_limit = super::summary::partition_limit(properties)?;
        Ok(self)
    }

    /// Rewrites manifests of the parent, whose files the snapshot then lists in others.
    pub(crate) fn with_manifest_rewrite(
        mut self,
        rewrite: super::manifest_rewrite::ManifestRewrite,
    ) -> Self {
        self.manifest_rewrite = Some(rewrite);
        self
    }

    /// Writes a statistics file of the snapshot's columns with the snapshot.
    pub(crate) fn with_statistics(
        mut self,
        statistics: Option<super::statistics_file::SnapshotSketches>,
    ) -> Self {
        self.statistics = statistics;
        self
    }

    pub(crate) fn with_action_summary_properties(
        mut self,
        properties: crate::operation_metrics::ActionSummaryProperties,
    ) -> Self {
        self.action_summary_properties = properties;
        self
    }

    pub fn with_write_path_mode(mut self, mode: crate::utils::WritePathMode) -> Self {
        self.write_path_mode = mode;
        self
    }

    pub fn with_row_lineage_start_row_id(mut self, start_row_id: Option<i64>) -> Self {
        self.row_lineage_start_row_id = start_row_id;
        self
    }

    /// Gives the added data files the data sequence number `sequence_number` rather than the
    /// new snapshot's, as Iceberg's `RewriteFiles` does for the files of a compaction.
    pub fn with_added_data_sequence_number(mut self, sequence_number: Option<i64>) -> Self {
        self.added_data_sequence_number = sequence_number;
        self
    }

    /// Gives the added delete files the data sequence number `sequence_number` rather than the
    /// new snapshot's, so that they delete no row that was written since.
    pub(crate) fn with_added_delete_sequence_number(mut self, sequence_number: i64) -> Self {
        self.added_delete_sequence_number = Some(sequence_number);
        self
    }

    /// The data sequence number of the added files of `content`, if not the new snapshot's.
    pub(super) fn added_sequence_number(&self, content: &ManifestContentType) -> Option<i64> {
        match content {
            ManifestContentType::Data => self.added_data_sequence_number,
            ManifestContentType::Deletes => self.added_delete_sequence_number,
        }
    }

    pub fn with_added_delete_files(mut self, delete_files: Vec<DataFile>) -> Self {
        self.added_delete_files = delete_files;
        self
    }

    pub fn with_removed_data_file_paths(mut self, removed_data_file_paths: Vec<String>) -> Self {
        self.removed_data_file_paths = removed_data_file_paths;
        self
    }

    /// Delete files the snapshot removes along with the data of replaced partitions.
    pub fn with_removed_delete_files(mut self, files: Vec<DataFile>) -> Self {
        self.removed_delete_files = files;
        self
    }

    /// Delete files whose deletes the added delete files carry forward.
    pub fn with_replaced_delete_file_paths(mut self, paths: Vec<String>) -> Self {
        self.replaced_delete_file_paths = paths;
        self
    }

    /// The delete files the snapshot removes by name and offset: those of replaced partitions,
    /// and those whose deletes the added delete files carry forward.
    fn removed_delete_file_keys(&self) -> HashSet<(&str, Option<i64>)> {
        self.removed_delete_files
            .iter()
            .map(|file| (file.file_path.as_str(), file.content_offset))
            .chain(
                self.replaced_delete_file_paths
                    .iter()
                    .map(|path| (path.as_str(), None)),
            )
            .collect()
    }

    pub fn with_partition_specs(mut self, partition_specs: Vec<PartitionSpec>) -> Self {
        self.partition_specs = partition_specs;
        self
    }

    pub fn mark_dynamic_partition_overwrite(mut self, enabled: bool) -> Self {
        self.dynamic_partition_overwrite = enabled;
        self
    }

    pub(crate) fn materialize_inherited_entry(
        mut entry: ManifestEntry,
        manifest_file: &ManifestFile,
        inherited_next_row_id: &mut Option<i64>,
    ) -> Result<ManifestEntry, String> {
        entry.snapshot_id = entry.snapshot_id.or(Some(manifest_file.added_snapshot_id));
        if matches!(entry.status, ManifestStatus::Added) || manifest_file.sequence_number == 0 {
            entry.sequence_number = entry
                .sequence_number
                .or(Some(manifest_file.sequence_number));
            entry.file_sequence_number = entry
                .file_sequence_number
                .or(Some(manifest_file.sequence_number));
        } else if entry.sequence_number.is_none() || entry.file_sequence_number.is_none() {
            return Err(
                "existing and deleted manifest entries require explicit data and file sequence numbers"
                    .to_string(),
            );
        }

        if entry.data_file.first_row_id.is_none() {
            entry.data_file.first_row_id = *inherited_next_row_id;
            if let Some(next_row_id) = inherited_next_row_id {
                let record_count = i64::try_from(entry.data_file.record_count)
                    .map_err(|_| "Iceberg data file record count exceeds i64".to_string())?;
                *next_row_id = next_row_id
                    .checked_add(record_count)
                    .ok_or_else(|| "Iceberg row lineage id overflow".to_string())?;
            }
        }
        Ok(entry)
    }

    #[cfg(test)]
    async fn commit(self, update_kind: SnapshotUpdateKind) -> Result<ActionCommit, String> {
        let mut statement =
            super::CommitStatement::new(crate::utils::snapshot_id::generate_snapshot_id());
        let prepared = self.prepare(update_kind, &mut statement).await;
        statement.keep_all();
        Ok(prepared?.into_action_commit())
    }

    /// Prepares one attempt's snapshot on the transaction's base: the manifests it uses, written
    /// once per statement, and a manifest list of its own.
    pub(crate) async fn prepare(
        self,
        update_kind: SnapshotUpdateKind,
        statement: &mut super::CommitStatement,
    ) -> Result<PreparedSnapshotCommit, String> {
        if let Some(reference) = &self.base_reference
            && !reference.is_branch()
        {
            return Err(format!("Ref {} is a tag, not a branch", self.branch.name()));
        }
        let removed_data_file_paths = self
            .removed_data_file_paths
            .iter()
            .cloned()
            .collect::<HashSet<_>>();
        if removed_data_file_paths.iter().any(String::is_empty) {
            return Err("Iceberg removed data file path cannot be empty".to_string());
        }
        if update_kind.is_targeted_rewrite() {
            if !self.added_delete_files.is_empty() {
                return Err(
                    "Iceberg copy-on-write commit cannot add row-level delete files".to_string(),
                );
            }
        } else if !removed_data_file_paths.is_empty() {
            return Err(
                "Iceberg removed data files require a copy-on-write snapshot update".to_string(),
            );
        }
        let store_ctx = self
            .store_ctx
            .clone()
            .ok_or_else(|| "store context not available".to_string())?;
        let attempt = statement.next_attempt(&store_ctx);
        let added_delete_files = match &statement.added_delete_files {
            Some(files) => files.clone(),
            None => {
                let (files, written) = super::dv_merge::merge_duplicate_deletion_vectors(
                    &store_ctx,
                    self.added_delete_files.clone(),
                )
                .await?;
                statement.merged_vectors(&self.added_delete_files, &files, written);
                statement.added_delete_files = Some(files.clone());
                files
            }
        };
        let timestamp_ms = crate::utils::timestamp::monotonic_timestamp_ms();
        let changes = SnapshotChanges::new(
            &self.added_data_files,
            &added_delete_files,
            removed_data_file_paths.len(),
            self.dynamic_partition_overwrite,
        );
        let operation =
            update_kind.summary_operation(changes, self.action_summary_properties.operation());
        // Manifest metadata: the caller's, derived from the table's schema and spec, or else
        // derived from the transaction's current snapshot.
        let metadata = match self.manifest_metadata.clone() {
            Some(meta) => meta,
            _ => {
                let schema_id = self
                    .tx
                    .parent()
                    .and_then(Snapshot::schema_id)
                    .unwrap_or_default();
                let schema = Schema::builder()
                    .with_schema_id(schema_id)
                    .with_fields(vec![])
                    .build()
                    .map_err(|e| format!("schema build error: {e}"))?;
                let partition_spec = PartitionSpec::builder().with_spec_id(0).build();
                crate::spec::manifest::ManifestMetadata::new(
                    std::sync::Arc::new(schema.clone()),
                    schema_id,
                    partition_spec,
                    FormatVersion::V2,
                    ManifestContentType::Data,
                )
            }
        };
        let format_version = metadata.format_version;
        validate_delete_files_for_format(format_version, &added_delete_files)?;

        let snapshot_id = statement.snapshot_id();
        let sequence_number = self.tx.next_sequence_number(format_version)?;
        let parent_snapshot = self.tx.parent();
        let mut parent_manifests = Vec::new();
        if let Some(parent_snapshot) =
            parent_snapshot.filter(|parent| !parent.manifest_list().is_empty())
        {
            let cached = match (statement.metadata_cache(), Url::parse(self.tx.table_uri())) {
                (Some(cache), Ok(table_url)) => {
                    cached_manifest_list(cache, &table_url, parent_snapshot.manifest_list()).await
                }
                _ => None,
            };
            let list = match cached {
                Some(list) => list.entries().to_vec(),
                None => crate::io::load_manifest_list_with_version(
                    &store_ctx,
                    parent_snapshot.manifest_list(),
                    format_version,
                )
                .await
                .map_err(|error| format!("failed to load the parent manifest list: {error}"))?
                .into_entries(),
            };
            for mut manifest in list {
                populate_retained_manifest_counts(&store_ctx, &mut manifest).await?;
                parent_manifests.push(manifest);
            }
        }

        let new_manifests = self
            .new_manifests(statement, &metadata, &added_delete_files)?
            .iter()
            .map(|location| {
                statement
                    .pending(location)
                    .map(|pending| pending.stamped(sequence_number))
                    .ok_or_else(|| format!("new Iceberg manifest {location} is not pending"))
            })
            .collect::<Result<Vec<_>, String>>()?;
        let removal = super::manifests::Removal {
            data_paths: &removed_data_file_paths,
            delete_files: self.removed_delete_file_keys(),
            all_data: update_kind == SnapshotUpdateKind::FullOverwrite,
            all_deletes: matches!(
                update_kind,
                SnapshotUpdateKind::Truncate | SnapshotUpdateKind::FullOverwrite
            ),
            replaced_vectors: added_delete_files
                .iter()
                .filter(|file| file.is_deletion_vector())
                .filter_map(|file| file.referenced_data_file.clone())
                .collect(),
        };
        let filtered = self
            .filter_manifests(&store_ctx, statement, &parent_manifests, &removal)
            .await?;

        let mut metrics = super::summary::SnapshotMetrics::default();
        for file in self.added_data_files.iter().chain(&added_delete_files) {
            metrics.added(file);
        }
        let mut found_paths = HashSet::new();
        let (mut data_manifests, mut delete_manifests): (Vec<_>, Vec<_>) = new_manifests
            .into_iter()
            .partition(|manifest| manifest.content == ManifestContentType::Data);
        for (parent, filtered) in parent_manifests.iter().zip(filtered) {
            let manifest = match &filtered.rewritten {
                Some(location) => statement
                    .pending(location)
                    .map(|pending| pending.stamped(sequence_number))
                    .ok_or_else(|| {
                        format!("filtered Iceberg manifest {location} is not pending")
                    })?,
                None => parent.clone(),
            };
            match parent.content {
                ManifestContentType::Data => data_manifests.push(manifest),
                ManifestContentType::Deletes => delete_manifests.push(manifest),
            }
            found_paths.extend(filtered.removed_paths);
            metrics.merge(&filtered.removed);
        }
        let removes_parent_data =
            update_kind.is_targeted_rewrite() || update_kind == SnapshotUpdateKind::FullOverwrite;
        if removes_parent_data {
            let mut missing_paths = removed_data_file_paths
                .difference(&found_paths)
                .cloned()
                .collect::<Vec<_>>();
            if !missing_paths.is_empty() {
                missing_paths.sort();
                return Err(format!(
                    "Iceberg data files are not live in the expected parent snapshot: {}",
                    missing_paths.join(", ")
                ));
            }
        }

        let merge_config = self.manifest_merge;
        let mut rewritten = None;
        let mut manifests = match &self.manifest_rewrite {
            Some(rewrite) => {
                data_manifests.extend(delete_manifests);
                let (manifests, counts) = self
                    .rewrite_manifests(
                        &store_ctx,
                        statement,
                        data_manifests,
                        rewrite,
                        &merge_config,
                        sequence_number,
                    )
                    .await?;
                rewritten = Some(counts);
                manifests
            }
            None => {
                let kept =
                    |manifest: &ManifestFile| super::manifests::should_keep(manifest, snapshot_id);
                data_manifests.retain(kept);
                delete_manifests.retain(kept);
                let mut manifests = self
                    .merge_manifests(
                        &store_ctx,
                        statement,
                        data_manifests,
                        &merge_config,
                        sequence_number,
                    )
                    .await?;
                manifests.extend(
                    self.merge_manifests(
                        &store_ctx,
                        statement,
                        delete_manifests,
                        &merge_config,
                        sequence_number,
                    )
                    .await?,
                );
                manifests
            }
        };

        // Data manifests without a first row id reserve ids for every row they list, as
        // Iceberg's manifest list writer does.
        let mut next_row_id = self.row_lineage_start_row_id;
        let mut snapshot_added_rows = 0;
        if let Some(next_row_id) = &mut next_row_id {
            for manifest in &mut manifests {
                if manifest.content == ManifestContentType::Data && manifest.first_row_id.is_none()
                {
                    manifest.first_row_id = Some(*next_row_id);
                    let rows = manifest.added_rows_count.unwrap_or(0)
                        + manifest.existing_rows_count.unwrap_or(0);
                    *next_row_id += rows;
                    snapshot_added_rows += rows;
                }
            }
        }

        let previous_summary = parent_snapshot.map(Snapshot::summary);
        let mut summary = metrics.summary(operation, previous_summary);
        summary =
            metrics.describe_partitions(summary, self.partition_summary_limit, |id, partition| {
                let spec = (self
                    .partition_specs
                    .iter()
                    .chain([&metadata.partition_spec]))
                .find(|spec| spec.spec_id() == id)?;
                build_partition_dir(&spec.into(), &metadata.schema, partition).ok()
            });
        if self.dynamic_partition_overwrite {
            summary = summary.with_property("replace-partitions", "true");
        }
        if let Some(counts) = rewritten {
            summary = counts.add_to(summary);
        }

        let mut list_writer = ManifestListWriter::new();
        for manifest in &manifests {
            list_writer.append(manifest.clone());
        }
        let parent_snapshot_id = parent_snapshot.map(Snapshot::snapshot_id);
        let list_bytes = list_writer.to_bytes_with_context(ManifestListWriteContext {
            version: format_version,
            snapshot_id,
            parent_snapshot_id,
            sequence_number,
            first_row_id: self.row_lineage_start_row_id,
        })?;
        // Every attempt writes a list of its own, as Iceberg names them.
        let list_rel = format!(
            "metadata/snap-{snapshot_id}-{attempt}-{}.avro",
            uuid::Uuid::new_v4()
        );
        let manifest_list = join_table_uri(self.tx.table_uri(), &list_rel, &self.write_path_mode);
        statement.created(manifest_list.clone());
        let statistics = match self.statistics.as_ref() {
            Some(sketches) if !sketches.columns.is_empty() => encode_statistics_file(
                statement,
                self.tx.table_uri(),
                &self.write_path_mode,
                snapshot_id,
                sequence_number,
                attempt,
                sketches,
            ),
            _ => None,
        };
        // The statistics file uploads with the manifest list, and a commit that can't upload it
        // goes on without it.
        let statistics_put = async {
            match &statistics {
                Some(upload) => Some(
                    super::statement::put(&store_ctx, upload.path.clone(), upload.bytes.clone())
                        .await,
                ),
                None => None,
            }
        };
        let (uploaded, statistics_put) = tokio::join!(
            statement.upload(
                &store_ctx,
                &manifests,
                vec![(ObjectPath::from(list_rel.as_str()), Bytes::from(list_bytes))],
            ),
            statistics_put
        );
        uploaded?;
        let (statistics_update, statistics_file) = match (statistics, statistics_put) {
            (Some(upload), Some(Ok(()))) => {
                // A later append merges into the sketches, which the metadata cache keeps.
                if let (Some(cache), Some(sketches)) =
                    (statement.metadata_cache(), self.statistics.as_ref())
                {
                    cache.insert_snapshot_sketches(
                        upload.location.clone(),
                        Arc::new(sketches.clone()),
                    );
                }
                (Some(upload.update), Some(upload.location))
            }
            (Some(upload), Some(Err(error))) => {
                log::warn!("snapshot {snapshot_id} keeps no statistics: {error}");
                statement.discard(&upload.location).await;
                (None, None)
            }
            _ => (None, None),
        };

        let schema_id = if let Some(meta) = &self.manifest_metadata {
            meta.schema_id
        } else {
            parent_snapshot
                .and_then(Snapshot::schema_id)
                .unwrap_or_default()
        };
        for (key, value) in self.action_summary_properties.iter() {
            summary = summary.with_property(key, value);
        }
        for (key, value) in self.branch.summary() {
            if key == "operation" || summary.additional_properties.contains_key(key) {
                return Err(format!(
                    "Cannot set the snapshot property {key}, which Iceberg sets itself"
                ));
            }
            summary = summary.with_property(key, value);
        }
        let mut snapshot_builder = SnapshotBuilder::new()
            .with_snapshot_id(snapshot_id)
            .with_sequence_number(sequence_number)
            .with_timestamp_ms(timestamp_ms)
            .with_manifest_list(manifest_list.clone())
            .with_summary(summary)
            .with_schema_id(schema_id);
        if let Some(parent_snapshot_id) = parent_snapshot_id {
            snapshot_builder = snapshot_builder.with_parent_snapshot_id(parent_snapshot_id);
        }
        if let Some(start_row_id) = self.row_lineage_start_row_id {
            snapshot_builder = snapshot_builder
                .with_first_row_id(start_row_id)
                .with_added_rows(snapshot_added_rows);
        }
        let new_snapshot = snapshot_builder.build()?;
        let retention = match &self.base_reference {
            Some(reference) => reference.retention.clone(),
            None => SnapshotRetention::Branch {
                min_snapshots_to_keep: None,
                max_snapshot_age_ms: None,
                max_ref_age_ms: None,
            },
        };
        let mut updates = vec![TableUpdate::AddSnapshot {
            snapshot: new_snapshot.clone(),
        }];
        if self.branch.staged_as().is_none() {
            updates.push(TableUpdate::SetSnapshotRef {
                ref_name: self.branch.name().to_string(),
                reference: SnapshotReference {
                    snapshot_id,
                    retention,
                },
            });
        }
        updates.extend(statistics_update);
        let requirements = self
            .branch
            .requirements(self.base_reference.as_ref(), parent_snapshot_id);
        Ok(PreparedSnapshotCommit {
            action_commit: ActionCommit::new(updates, requirements),
            manifest_list,
            statistics_file,
            rewritten,
            manifests: manifests
                .into_iter()
                .map(|manifest| manifest.manifest_path)
                .collect(),
            table_uri: self.tx.table_uri().to_string(),
            store_ctx,
            format_version,
        })
    }
}

#[cfg(test)]
#[expect(clippy::expect_used)]
mod tests;
