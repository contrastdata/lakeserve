//! The manifests of a new snapshot: this statement's own, the parent's after removals, and
//! merges of both, as Iceberg's `MergingSnapshotProducer` builds them. Each is written once per
//! statement and reused by later attempts through [`CommitStatement`].

use std::collections::HashSet;

use bytes::Bytes;
use futures::{StreamExt, TryStreamExt, stream};
use object_store::path::Path as ObjectPath;

use super::SnapshotProducer;
use super::manifest_merge::{ManifestMergeConfig, MergeOutput, plan_merge};
use super::statement::{CommitStatement, FilteredManifest, PendingManifest};
use crate::io::StoreContext;
use crate::spec::manifest::{
    ManifestEntry, ManifestMetadata, ManifestWriter, ManifestWriterBuilder,
};
use crate::spec::{DataContentType, DataFile, ManifestContentType, ManifestFile, ManifestStatus};
use crate::utils::join_table_uri;

/// How many manifests are read or merged at once.
pub(super) const MANIFEST_CONCURRENCY: usize = 16;

/// What a snapshot removes from its parent's manifests.
pub(crate) struct Removal<'r> {
    pub data_paths: &'r HashSet<String>,
    pub delete_files: HashSet<(&'r str, Option<i64>)>,
    pub all_data: bool,
    pub all_deletes: bool,
    /// Data files whose deletion vector this snapshot replaces.
    pub replaced_vectors: HashSet<String>,
}

impl Removal<'_> {
    /// A key that identifies the removal, for reusing filtered manifests across attempts.
    fn key(&self) -> String {
        let mut paths = self.data_paths.iter().collect::<Vec<_>>();
        paths.sort();
        let mut vectors = self.replaced_vectors.iter().collect::<Vec<_>>();
        vectors.sort();
        let mut deletes = self.delete_files.iter().collect::<Vec<_>>();
        deletes.sort();
        let mut hasher = std::hash::DefaultHasher::new();
        std::hash::Hash::hash(
            &(paths, vectors, deletes, self.all_data, self.all_deletes),
            &mut hasher,
        );
        format!("{:016x}", std::hash::Hasher::finish(&hasher))
    }

    fn removes_data(&self, file: &DataFile) -> bool {
        self.all_data || self.data_paths.contains(&file.file_path)
    }

    fn removes_deletes(&self, file: &DataFile) -> bool {
        self.all_deletes
            || self
                .delete_files
                .contains(&(file.file_path.as_str(), file.content_offset))
            || (file.content == DataContentType::PositionDeletes
                && file.referenced_data_file.as_ref().is_some_and(|path| {
                    self.replaced_vectors.contains(path) || self.data_paths.contains(path)
                }))
    }
}

impl SnapshotProducer<'_> {
    fn manifest_location(&self) -> (String, ObjectPath) {
        let relative = format!("metadata/manifest-{}.avro", uuid::Uuid::new_v4());
        let location = join_table_uri(self.tx.table_uri(), &relative, &self.write_path_mode);
        (location, ObjectPath::from(relative.as_str()))
    }

    /// Encodes `writer` as a manifest of this statement, uploaded once a snapshot uses it.
    pub(crate) fn pend_manifest(
        &self,
        statement: &mut CommitStatement,
        writer: ManifestWriter,
        first_row_id: Option<i64>,
    ) -> Result<String, String> {
        let writer = writer.with_compression(self.manifest_compression);
        let bytes = writer.to_avro_bytes_v2()?;
        let (location, object_path) = self.manifest_location();
        let entries = writer.entries().cloned().collect::<Vec<_>>();
        let mut file = writer.into_manifest_file(location, 0, statement.snapshot_id())?;
        file.manifest_length = i64::try_from(bytes.len())
            .map_err(|_| "Iceberg manifest length exceeds i64".to_string())?;
        file.first_row_id = first_row_id;
        Ok(statement.add_pending(PendingManifest::new(
            file,
            entries,
            object_path,
            Bytes::from(bytes),
        )))
    }

    /// The manifests of this statement's added files, written by its first attempt.
    pub(crate) fn new_manifests(
        &self,
        statement: &mut CommitStatement,
        metadata: &ManifestMetadata,
        delete_files: &[DataFile],
    ) -> Result<Vec<String>, String> {
        let key = format!(
            "{:?}/{}/{:?}/{:?}",
            metadata.format_version,
            metadata.schema_id,
            self.added_sequence_number(&ManifestContentType::Data),
            self.added_sequence_number(&ManifestContentType::Deletes),
        );
        if let Some((cached, locations)) = &statement.new_manifests
            && cached == &key
        {
            return Ok(locations.clone());
        }
        let snapshot_id = statement.snapshot_id();
        let mut locations = Vec::new();
        for (content, files) in [
            (ManifestContentType::Data, self.added_data_files.as_slice()),
            (ManifestContentType::Deletes, delete_files),
        ] {
            let data_sequence_number = self.added_sequence_number(&content);
            for (metadata, files) in
                super::snapshot::manifest_inputs(metadata, &self.partition_specs, files, content)?
            {
                let mut writer =
                    ManifestWriterBuilder::new(Some(snapshot_id), None, metadata).build();
                for file in files {
                    match data_sequence_number {
                        Some(sequence_number) => writer.add_entry(ManifestEntry::new(
                            ManifestStatus::Added,
                            Some(snapshot_id),
                            Some(sequence_number),
                            None,
                            file,
                        )),
                        None => writer.add(file),
                    }
                }
                locations.push(self.pend_manifest(statement, writer, None)?);
            }
        }
        statement.new_manifests = Some((key, locations.clone()));
        Ok(locations)
    }

    /// Filters the parent's manifests through `removal`, rewriting those it changes.
    pub(crate) async fn filter_manifests(
        &self,
        store: &StoreContext,
        statement: &mut CommitStatement,
        parents: &[ManifestFile],
        removal: &Removal<'_>,
    ) -> Result<Vec<FilteredManifest>, String> {
        let key = removal.key();
        let keys = parents
            .iter()
            .map(|parent| format!("{}|{key}", parent.manifest_path))
            .collect::<Vec<_>>();
        let missing = parents
            .iter()
            .zip(&keys)
            .filter(|(_, key)| !statement.filtered.contains_key(*key))
            .map(|(parent, _)| parent)
            .collect::<Vec<_>>();
        let loads = missing
            .into_iter()
            .map(|parent| self.load_removable(store, parent, removal))
            .collect::<Vec<_>>();
        let loaded = stream::iter(loads)
            .buffered(MANIFEST_CONCURRENCY)
            .try_collect::<Vec<_>>()
            .await?;
        for (parent, manifest) in loaded {
            let filtered = match manifest {
                Some(manifest) => self.filter_manifest(statement, parent, manifest, removal)?,
                None => FilteredManifest::default(),
            };
            statement
                .filtered
                .insert(format!("{}|{key}", parent.manifest_path), filtered);
        }
        Ok(keys
            .iter()
            .map(|key| statement.filtered[key].clone())
            .collect())
    }

    /// Reads a parent manifest that `removal` may change.
    async fn load_removable<'p>(
        &self,
        store: &StoreContext,
        parent: &'p ManifestFile,
        removal: &Removal<'_>,
    ) -> Result<(&'p ManifestFile, Option<crate::spec::manifest::Manifest>), String> {
        if !self.may_remove(parent, removal) {
            return Ok((parent, None));
        }
        crate::io::load_manifest(store, &parent.manifest_path)
            .await
            .map(|manifest| (parent, Some(manifest)))
            .map_err(|error| {
                format!(
                    "failed to load Iceberg parent manifest {}: {error}",
                    parent.manifest_path
                )
            })
    }

    /// Whether `removal` can remove anything from a parent manifest, without reading it.
    fn may_remove(&self, parent: &ManifestFile, removal: &Removal<'_>) -> bool {
        let live = parent.added_files_count.is_none_or(|count| count > 0)
            || parent.existing_files_count.is_none_or(|count| count > 0);
        live && match parent.content {
            ManifestContentType::Data => removal.all_data || !removal.data_paths.is_empty(),
            ManifestContentType::Deletes => {
                removal.all_deletes
                    || !removal.delete_files.is_empty()
                    || !removal.data_paths.is_empty()
                    || !removal.replaced_vectors.is_empty()
            }
        }
    }

    fn filter_manifest(
        &self,
        statement: &mut CommitStatement,
        parent: &ManifestFile,
        manifest: crate::spec::manifest::Manifest,
        removal: &Removal<'_>,
    ) -> Result<FilteredManifest, String> {
        let data = parent.content == ManifestContentType::Data;
        let removes = |file: &DataFile| {
            if data {
                removal.removes_data(file)
            } else {
                removal.removes_deletes(file)
            }
        };
        let live = |entry: &ManifestEntry| entry.status != ManifestStatus::Deleted;
        if !manifest
            .entries()
            .iter()
            .any(|entry| live(entry) && removes(&entry.data_file))
        {
            return Ok(FilteredManifest::default());
        }
        let (entries, mut metadata) = manifest.into_parts();
        if data {
            let partition_spec = self
                .partition_specs
                .iter()
                .find(|spec| spec.spec_id() == parent.partition_spec_id)
                .cloned()
                .or_else(|| {
                    (metadata.partition_spec.spec_id() == parent.partition_spec_id)
                        .then(|| metadata.partition_spec.clone())
                })
                .ok_or_else(|| {
                    format!(
                        "Iceberg parent manifest references unknown partition spec {}",
                        parent.partition_spec_id
                    )
                })?;
            if let Some(current) = &self.manifest_metadata
                && partition_spec
                    .fields()
                    .iter()
                    .all(|field| current.schema.field_by_id(field.source_id).is_some())
            {
                // Dropped partition source columns still need their historical types.
                metadata.schema = current.schema.clone();
            }
            metadata.schema_id = metadata.schema.schema_id();
            metadata.partition_spec = partition_spec;
        }
        if let Some(current) = &self.manifest_metadata {
            metadata.format_version = current.format_version;
        }
        let mut filtered = FilteredManifest::default();
        let mut writer =
            ManifestWriterBuilder::new(Some(statement.snapshot_id()), None, metadata).build();
        let mut next_row_id = if data { parent.first_row_id } else { None };
        for entry in entries.iter().filter(|entry| live(entry)) {
            let mut entry = Self::materialize_inherited_entry(
                entry.as_ref().clone(),
                parent,
                &mut next_row_id,
            )?;
            entry.data_file.partition_spec_id = parent.partition_spec_id;
            if removes(&entry.data_file) {
                if entry.data_file.content == DataContentType::Data {
                    filtered
                        .removed_paths
                        .push(entry.data_file.file_path.clone());
                }
                filtered.removed.removed(&entry.data_file);
                writer.add_deleted_entry(entry)?;
            } else {
                writer.add_existing_entry(entry)?;
            }
        }
        filtered.rewritten = Some(self.pend_manifest(
            statement,
            writer,
            data.then_some(parent.first_row_id).flatten(),
        )?);
        Ok(filtered)
    }

    /// The live entries of a committed manifest, which `file` lists, with all that they inherit.
    pub(super) fn live_entries(
        manifest: &crate::spec::manifest::Manifest,
        file: &ManifestFile,
    ) -> Result<Vec<ManifestEntry>, String> {
        let mut next_row_id = file.first_row_id;
        (manifest.entries().iter())
            .filter(|entry| entry.status != ManifestStatus::Deleted)
            .map(|entry| {
                let mut entry = Self::materialize_inherited_entry(
                    entry.as_ref().clone(),
                    file,
                    &mut next_row_id,
                )?;
                entry.data_file.partition_spec_id = file.partition_spec_id;
                Ok(entry)
            })
            .collect()
    }

    /// The metadata of a merged manifest of `spec_id`, if the current schema has the spec's
    /// source columns.
    pub(super) fn merge_metadata(&self, spec_id: i32) -> Option<ManifestMetadata> {
        let current = self.manifest_metadata.as_ref()?;
        let spec = self
            .partition_specs
            .iter()
            .find(|spec| spec.spec_id() == spec_id)?;
        if !spec
            .fields()
            .iter()
            .all(|field| current.schema.field_by_id(field.source_id).is_some())
        {
            return None;
        }
        let mut metadata = current.clone();
        metadata.partition_spec = spec.clone();
        Some(metadata)
    }

    /// Merges `manifests`, the newest first, as Iceberg's `ManifestMergeManager` does.
    pub(crate) async fn merge_manifests(
        &self,
        store: &StoreContext,
        statement: &mut CommitStatement,
        manifests: Vec<ManifestFile>,
        config: &ManifestMergeConfig,
        sequence_number: i64,
    ) -> Result<Vec<ManifestFile>, String> {
        let plan = plan_merge(&manifests, config)
            .into_iter()
            .flat_map(|output| match output {
                MergeOutput::Merge { spec_id, inputs }
                    if self.merge_metadata(spec_id).is_none() =>
                {
                    inputs.into_iter().map(MergeOutput::Keep).collect()
                }
                output => vec![output],
            })
            .collect::<Vec<_>>();
        let mut bins = Vec::new();
        for output in &plan {
            if let MergeOutput::Merge { spec_id, inputs } = output {
                let paths = inputs
                    .iter()
                    .map(|&index| manifests[index].manifest_path.clone())
                    .collect::<Vec<_>>();
                if !statement.merged.contains_key(&paths) {
                    bins.push((*spec_id, inputs.clone(), paths));
                }
            }
        }
        let statement_view = &*statement;
        let writers = bins
            .iter()
            .map(|(spec_id, inputs, _)| {
                let inputs = inputs
                    .iter()
                    .map(|&index| manifests[index].clone())
                    .collect::<Vec<_>>();
                self.merged_writer(store, statement_view, *spec_id, inputs)
            })
            .collect::<Vec<_>>();
        let writers = stream::iter(writers)
            .buffered(MANIFEST_CONCURRENCY)
            .try_collect::<Vec<_>>()
            .await?;
        for ((_, _, paths), writer) in bins.into_iter().zip(writers) {
            let location = self.pend_manifest(statement, writer, None)?;
            statement.merged.insert(paths, location);
        }
        let mut output = Vec::with_capacity(plan.len());
        for item in plan {
            match item {
                MergeOutput::Keep(index) => output.push(manifests[index].clone()),
                MergeOutput::Merge { inputs, .. } => {
                    let paths = inputs
                        .iter()
                        .map(|&index| manifests[index].manifest_path.clone())
                        .collect::<Vec<_>>();
                    let location = &statement.merged[&paths];
                    let pending = statement.pending(location).ok_or_else(|| {
                        format!("merged Iceberg manifest {location} is not pending")
                    })?;
                    output.push(pending.stamped(sequence_number));
                }
            }
        }
        Ok(output)
    }

    /// The entries of one merged manifest: this snapshot's additions and deletions stay so,
    /// other live entries become existing, and earlier snapshots' deletions are dropped.
    async fn merged_writer(
        &self,
        store: &StoreContext,
        statement: &CommitStatement,
        spec_id: i32,
        inputs: Vec<ManifestFile>,
    ) -> Result<ManifestWriter, String> {
        let snapshot_id = statement.snapshot_id();
        let mut metadata = self.merge_metadata(spec_id).ok_or_else(|| {
            format!("Iceberg manifests of partition spec {spec_id} cannot be merged")
        })?;
        if let Some(first) = inputs.first() {
            metadata.content = first.content.clone();
        }
        let mut writer = ManifestWriterBuilder::new(Some(snapshot_id), None, metadata).build();
        let loads = inputs
            .iter()
            .filter(|input| statement.pending(&input.manifest_path).is_none())
            .map(|input| crate::io::load_manifest(store, &input.manifest_path))
            .collect::<Vec<_>>();
        let mut committed = stream::iter(loads)
            .buffered(MANIFEST_CONCURRENCY)
            .try_collect::<Vec<_>>()
            .await
            .map_err(|error| error.to_string())?
            .into_iter();
        for input in &inputs {
            let entries = match statement.pending(&input.manifest_path) {
                // Uncommitted manifests are read without inheritance.
                Some(pending) => pending.entries.as_ref().clone(),
                // Earlier snapshots' deletions are dropped from merged manifests.
                None => {
                    let manifest = committed
                        .next()
                        .ok_or_else(|| "a merged Iceberg manifest was not loaded".to_string())?;
                    Self::live_entries(&manifest, input)?
                }
            };
            for entry in entries {
                let ours = entry.snapshot_id == Some(snapshot_id);
                match entry.status {
                    ManifestStatus::Deleted if ours => writer.add_entry(entry),
                    ManifestStatus::Deleted => {}
                    ManifestStatus::Added if ours => writer.add_entry(entry),
                    ManifestStatus::Added | ManifestStatus::Existing => {
                        writer.add_existing_entry(entry)?
                    }
                }
            }
        }
        Ok(writer)
    }
}

/// Iceberg's `shouldKeep`: a manifest with no live files is dropped unless this snapshot wrote it.
pub(crate) fn should_keep(manifest: &ManifestFile, snapshot_id: i64) -> bool {
    manifest.added_files_count.is_none_or(|count| count > 0)
        || manifest.existing_files_count.is_none_or(|count| count > 0)
        || manifest.added_snapshot_id == snapshot_id
}
