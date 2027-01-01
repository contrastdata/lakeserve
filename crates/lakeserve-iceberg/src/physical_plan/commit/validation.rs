//! Validation of the commits made after the snapshot a write read, as Iceberg's
//! `MergingSnapshotProducer` validates overwrites, row deltas, partition replacements and
//! rewrites. A commit whose concurrent commits do not conflict rebases onto them.

use std::collections::{HashMap, HashSet};
use std::fmt::Display;

use datafusion_common::{DataFusionError, Result};
use datafusion_expr::Expr;
use futures::{StreamExt, TryStreamExt, stream};
use lakeserve_common_datafusion::error::CommitValidationError;
use serde::{Deserialize, Serialize};

use crate::datasource::predicate::Predicate;
use crate::io::{StoreContext, load_manifest_list_with_version};
use crate::operations::SnapshotUpdateKind;
use crate::spec::delete_index::referenced_path;
use crate::spec::snapshots::Operation;
use crate::spec::{
    DataContentType, DataFile, ManifestStatus, PartitionKey, PartitionKeys, PartitionSpec, Schema,
    Snapshot, TableMetadata,
};
use crate::table::files::manifest_entries;

/// Iceberg's isolation levels for writes that depend on the table state they read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum IsolationLevel {
    /// Concurrent commits must not add data the write would have read, nor delete it.
    Serializable,
    /// Concurrent commits must not delete data the write read.
    Snapshot,
}

impl IsolationLevel {
    pub fn parse(value: &str) -> Result<Self> {
        if value.eq_ignore_ascii_case("serializable") {
            Ok(Self::Serializable)
        } else if value.eq_ignore_ascii_case("snapshot") {
            Ok(Self::Snapshot)
        } else {
            Err(DataFusionError::Plan(format!(
                "unknown Iceberg isolation level: {value}; expected serializable or snapshot"
            )))
        }
    }
}

/// The rows a write read or replaces, evaluated on the partitions and metrics of files.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConflictFilter {
    predicate: Predicate,
    description: String,
}

impl ConflictFilter {
    /// A filter that every row matches.
    pub fn always_true() -> Self {
        Self {
            predicate: Predicate::Constant(Some(true)),
            description: "true".to_string(),
        }
    }

    pub(crate) fn new(schema: &Schema, expr: &Expr) -> Self {
        Self {
            predicate: Predicate::new(schema, expr),
            description: expr.human_display().to_string(),
        }
    }

    fn may_match(&self, file: &DataFile, specs: &[PartitionSpec]) -> bool {
        self.predicate.file(file, spec(specs, file)).may_match()
    }

    /// The live data files the filter selects for removal, as Iceberg's row-filter deletes
    /// select them: every row of a selected file matches, and no other file has a match.
    pub(crate) async fn matching_live_files(
        &self,
        store: &StoreContext,
        metadata: &TableMetadata,
    ) -> Result<Vec<String>> {
        let specs = metadata.partition_specs.as_slice();
        crate::table::files::collect_live_files(store, metadata, 8, |file| {
            if file.content != DataContentType::Data {
                return Ok(None);
            }
            let truth = self.predicate.file(&file, spec(specs, &file));
            if file.record_count == 0 || truth.all_match() {
                Ok(Some(file.file_path))
            } else if truth.may_match() {
                Err(validation_error(format!(
                    "Cannot delete file where some, but not all, rows match filter {}: {}",
                    self.description, file.file_path
                )))
            } else {
                Ok(None)
            }
        })
        .await
    }
}

/// How a commit treats the snapshots committed after the snapshot its write read.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CommitValidation {
    /// The snapshot the write read; `None` validates the whole table history.
    pub starting_snapshot_id: Option<i64>,
    /// The conflicts that fail the commit; `None` rebases without validation.
    pub isolation_level: Option<IsolationLevel>,
    pub filter: ConflictFilter,
    /// Whether the commit removes the files `filter` selects in the table it commits to, as
    /// Iceberg's row-filter deletes and overwrites do, rather than the files the write chose.
    pub removes_matching_files: bool,
}

/// The files a commit adds and removes.
pub(crate) struct PendingCommit<'a> {
    pub kind: SnapshotUpdateKind,
    pub dynamic_partition_overwrite: bool,
    pub added_data_files: &'a [DataFile],
    pub added_delete_files: &'a [DataFile],
    pub removed_data_file_paths: &'a [String],
}

/// The checks Iceberg makes for one kind of commit.
#[derive(Debug, Default, PartialEq, Eq)]
struct Checks {
    /// No added data file matches the filter (or the replaced partitions).
    added_data: bool,
    /// No added delete file matches the filter (or the replaced partitions).
    added_deletes: bool,
    /// No deleted data file matches the filter (or the replaced partitions).
    deleted_data: bool,
    /// The files the commit removes are still live and have no new deletes.
    removed_files: bool,
    /// The data files the added delete files reference are still live, and none got a
    /// deletion vector from another commit.
    referenced_files: bool,
}

impl Checks {
    fn new(validation: &CommitValidation, pending: &PendingCommit<'_>) -> Self {
        let isolation = validation.isolation_level;
        let serializable = isolation == Some(IsolationLevel::Serializable);
        let validates_deletes = isolation.is_some();
        let by_filter =
            validation.removes_matching_files || pending.kind == SnapshotUpdateKind::FullOverwrite;
        match pending.kind {
            SnapshotUpdateKind::FastAppend => Self::default(),
            // `DeleteFiles` by a row filter: the filter selects files in the table it commits to.
            SnapshotUpdateKind::Truncate => Self::default(),
            // Replaced files must still be live. Concurrent equality deletes are safe only
            // when their scope is unchanged; position deletes cannot follow rewritten rows.
            SnapshotUpdateKind::RewriteDataFiles => Self {
                removed_files: true,
                ..Self::default()
            },
            SnapshotUpdateKind::RowDelta => Self {
                added_data: serializable,
                added_deletes: validates_deletes,
                referenced_files: true,
                ..Self::default()
            },
            // `ReplacePartitions` and the row-filter forms of `OverwriteFiles`.
            _ if pending.dynamic_partition_overwrite || by_filter => Self {
                added_data: serializable,
                added_deletes: validates_deletes,
                deleted_data: validates_deletes,
                ..Self::default()
            },
            // `OverwriteFiles` removing the files a copy-on-write rewrite chose.
            _ => Self {
                added_data: serializable,
                removed_files: validates_deletes,
                ..Self::default()
            },
        }
    }

    fn any(&self) -> bool {
        self != &Self::default()
    }
}

/// The files that the snapshots after the starting snapshot added and deleted, from the
/// operations whose changes Iceberg validates.
#[derive(Debug, Default)]
pub(crate) struct History {
    /// Data files added by `append` and `overwrite` snapshots.
    pub added_data_files: Vec<DataFile>,
    /// Data files deleted by `overwrite`, `replace` and `delete` snapshots.
    pub deleted_data_files: Vec<DataFile>,
    /// Delete files added by `overwrite` and `delete` snapshots.
    pub added_delete_files: Vec<DataFile>,
    /// The keys of the table's partitions.
    pub keys: PartitionKeys,
}

impl History {
    /// The snapshots after `starting_snapshot_id` up to `current`, newest first.
    fn snapshots<'a>(
        metadata: &'a TableMetadata,
        starting_snapshot_id: Option<i64>,
        current: &'a Snapshot,
    ) -> Result<Vec<&'a Snapshot>> {
        let mut snapshots = vec![current];
        let mut last = current;
        while last.parent_snapshot_id() != starting_snapshot_id {
            let parent = last.parent_snapshot_id().and_then(|id| {
                metadata
                    .snapshots
                    .iter()
                    .find(|snapshot| snapshot.snapshot_id() == id)
            });
            match parent {
                Some(parent) => {
                    snapshots.push(parent);
                    last = parent;
                }
                None => {
                    return Err(validation_error(format!(
                        "Cannot determine history between starting snapshot {} and the last known ancestor {}",
                        display_snapshot_id(starting_snapshot_id),
                        last.snapshot_id()
                    )));
                }
            }
        }
        Ok(snapshots)
    }

    /// The files that `snapshots` themselves changed.
    pub(crate) async fn load(
        store: &StoreContext,
        metadata: &TableMetadata,
        snapshots: &[&Snapshot],
    ) -> Result<Self> {
        let ids = snapshots
            .iter()
            .map(|snapshot| (snapshot.snapshot_id(), snapshot.summary().operation.clone()))
            .collect::<HashMap<_, _>>();
        let mut manifests = vec![];
        for snapshot in snapshots {
            let list = load_manifest_list_with_version(
                store,
                snapshot.manifest_list(),
                metadata.format_version,
            )
            .await?;
            manifests.extend(
                list.entries()
                    .iter()
                    .filter(|manifest| manifest.added_snapshot_id == snapshot.snapshot_id())
                    .cloned(),
            );
        }
        let entries = stream::iter(manifests)
            .map(|manifest| async move { manifest_entries(store, &manifest).await })
            .buffered(8)
            .try_collect::<Vec<_>>()
            .await?;
        let mut history = Self {
            keys: PartitionKeys::new(&metadata.partition_specs, &metadata.schemas),
            ..Self::default()
        };
        for entry in entries.into_iter().flatten() {
            let Some(operation) = entry.snapshot_id.and_then(|id| ids.get(&id)) else {
                continue;
            };
            let file = entry.data_file;
            match (entry.status, file.content) {
                (ManifestStatus::Added, DataContentType::Data)
                    if matches!(operation, Operation::Append | Operation::Overwrite) =>
                {
                    history.added_data_files.push(file);
                }
                (ManifestStatus::Deleted, DataContentType::Data)
                    if !matches!(operation, Operation::Append) =>
                {
                    history.deleted_data_files.push(file);
                }
                (
                    ManifestStatus::Added,
                    DataContentType::PositionDeletes | DataContentType::EqualityDeletes,
                ) if matches!(operation, Operation::Overwrite | Operation::Delete) => {
                    history.added_delete_files.push(file);
                }
                _ => {}
            }
        }
        Ok(history)
    }
}

impl CommitValidation {
    /// Validates the commits after the starting snapshot in `metadata`, the table state the
    /// commit is prepared against.
    pub(crate) async fn validate(
        &self,
        store: &StoreContext,
        metadata: &TableMetadata,
        pending: &PendingCommit<'_>,
    ) -> Result<()> {
        let checks = Checks::new(self, pending);
        if !checks.any() {
            return Ok(());
        }
        let Some(current) = metadata.current_snapshot() else {
            return match self.starting_snapshot_id {
                Some(starting) => Err(validation_error(format!(
                    "Cannot determine history between starting snapshot {starting} and the last known ancestor null"
                ))),
                None => Ok(()),
            };
        };
        if Some(current.snapshot_id()) == self.starting_snapshot_id {
            return Ok(());
        }
        let snapshots = History::snapshots(metadata, self.starting_snapshot_id, current)?;
        let history = History::load(store, metadata, &snapshots).await?;
        let removed_data_files = if checks.removed_files
            && history
                .added_delete_files
                .iter()
                .filter(|file| {
                    pending.kind != SnapshotUpdateKind::RewriteDataFiles
                        || !is_global(file, &metadata.partition_specs)
                })
                .any(|file| referenced_path(file).is_none())
        {
            let paths = pending
                .removed_data_file_paths
                .iter()
                .collect::<HashSet<_>>();
            crate::table::files::collect_live_files(store, metadata, 8, |file| {
                Ok(paths.contains(&file.file_path).then_some(file))
            })
            .await?
        } else {
            vec![]
        };
        self.check(
            &checks,
            &history,
            pending,
            &metadata.partition_specs,
            &removed_data_files,
        )
    }

    fn check(
        &self,
        checks: &Checks,
        history: &History,
        pending: &PendingCommit<'_>,
        specs: &[PartitionSpec],
        removed_data_files: &[DataFile],
    ) -> Result<()> {
        let keys = &history.keys;
        let partitions = pending
            .dynamic_partition_overwrite
            .then(|| ReplacedPartitions::new(pending.added_data_files, specs, keys));
        let selects = |file: &DataFile| match &partitions {
            Some(partitions) => partitions.contains(file, specs, keys),
            None => self.filter.may_match(file, specs),
        };
        let scope = match &partitions {
            Some(partitions) => format!("partitions {partitions}"),
            None => self.filter.description.clone(),
        };
        if checks.added_data {
            conflicts(
                history.added_data_files.iter().filter(|file| selects(file)),
                |files| {
                    format!(
                        "Found conflicting files that can contain records matching {scope}: {files}"
                    )
                },
            )?;
        }
        if checks.added_deletes {
            conflicts(
                history
                    .added_delete_files
                    .iter()
                    .filter(|file| selects(file)),
                |files| {
                    format!(
                        "Found new conflicting delete files that can apply to records matching {scope}: {files}"
                    )
                },
            )?;
        }
        if checks.deleted_data {
            conflicts(
                history
                    .deleted_data_files
                    .iter()
                    .filter(|file| selects(file)),
                |files| {
                    format!(
                        "Found conflicting deleted files that can contain records matching {scope}: {files}"
                    )
                },
            )?;
        }
        if checks.removed_files {
            let removed = pending
                .removed_data_file_paths
                .iter()
                .map(String::as_str)
                .collect::<HashSet<_>>();
            let missing = history
                .deleted_data_files
                .iter()
                .map(|file| file.file_path.as_str())
                .filter(|path| removed.contains(path))
                .collect::<Vec<_>>();
            if !missing.is_empty() {
                return Err(validation_error(format!(
                    "Missing required files to delete: {}",
                    missing.join(",")
                )));
            }
            let replaced = history.added_delete_files.iter().find_map(|delete| {
                if pending.kind == SnapshotUpdateKind::RewriteDataFiles
                    && delete.content == DataContentType::EqualityDeletes
                {
                    if is_global(delete, specs) {
                        return None;
                    }
                    return migrated_delete_input(
                        delete,
                        removed_data_files,
                        pending.added_data_files,
                        keys,
                    )
                    .map(|file| file.file_path.clone());
                }
                match referenced_path(delete) {
                    Some(path) => removed.contains(path.as_str()).then_some(path),
                    None => removed_data_files
                        .iter()
                        .find(|file| is_global(delete, specs) || applies(delete, file, keys))
                        .map(|file| file.file_path.clone()),
                }
            });
            if let Some(replaced) = replaced {
                return Err(validation_error(format!(
                    "Cannot commit, found new delete for replaced data file: {replaced}"
                )));
            }
        }
        if checks.referenced_files {
            conflicts(
                history.deleted_data_files.iter().filter(|file| {
                    pending
                        .added_delete_files
                        .iter()
                        .any(|delete| applies(delete, file, keys))
                }),
                |files| format!("Cannot commit, missing data files: {files}"),
            )?;
            let concurrent = history
                .added_delete_files
                .iter()
                .filter(|file| file.is_deletion_vector())
                .filter_map(|file| Some((file.referenced_data_file.as_deref()?, file)))
                .collect::<HashMap<_, _>>();
            for delete in pending
                .added_delete_files
                .iter()
                .filter(|file| file.is_deletion_vector())
            {
                if let Some(path) = delete.referenced_data_file.as_deref()
                    && let Some(other) = concurrent.get(path)
                {
                    return Err(validation_error(format!(
                        "Found concurrently added DV for {path}: {}",
                        other.file_path
                    )));
                }
            }
        }
        Ok(())
    }
}

/// The partitions a partition replacement overwrites: those of the files it adds.
struct ReplacedPartitions {
    keys: HashSet<PartitionKey>,
    descriptions: Vec<String>,
    whole_table: bool,
}

impl ReplacedPartitions {
    fn new(added_data_files: &[DataFile], specs: &[PartitionSpec], keys: &PartitionKeys) -> Self {
        let whole_table = added_data_files
            .iter()
            .any(|file| spec(specs, file).is_none_or(PartitionSpec::is_unpartitioned));
        let mut replaced = HashSet::new();
        let mut descriptions = vec![];
        for file in added_data_files {
            if replaced.insert(keys.of(file)) {
                descriptions.push(format!("{:?}", file.partition));
            }
        }
        Self {
            keys: replaced,
            descriptions,
            whole_table,
        }
    }

    fn contains(&self, file: &DataFile, specs: &[PartitionSpec], keys: &PartitionKeys) -> bool {
        self.whole_table || is_global(file, specs) || self.keys.contains(&keys.of(file))
    }
}

impl Display for ReplacedPartitions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.whole_table {
            f.write_str("true")
        } else {
            write!(f, "[{}]", self.descriptions.join(", "))
        }
    }
}

fn spec<'a>(specs: &'a [PartitionSpec], file: &DataFile) -> Option<&'a PartitionSpec> {
    specs
        .iter()
        .find(|spec| spec.spec_id() == file.partition_spec_id)
}

/// Whether an equality delete file applies to every partition.
fn is_global(file: &DataFile, specs: &[PartitionSpec]) -> bool {
    file.content == DataContentType::EqualityDeletes
        && spec(specs, file).is_none_or(PartitionSpec::is_unpartitioned)
}

/// Whether a delete file can delete rows of a data file, by its referenced file or partition.
fn applies(delete: &DataFile, data: &DataFile, keys: &PartitionKeys) -> bool {
    match referenced_path(delete) {
        Some(path) => path == data.file_path,
        None => keys.same_scope(delete, data),
    }
}

/// A rewritten input whose rows can move into or out of this partition-scoped equality delete.
/// Within one spec its partition tuple is a function of unchanged row values.
fn migrated_delete_input<'a>(
    delete: &DataFile,
    inputs: &'a [DataFile],
    outputs: &[DataFile],
    keys: &PartitionKeys,
) -> Option<&'a DataFile> {
    let adds_in_scope = outputs.iter().any(|file| applies(delete, file, keys));
    let adds_other_spec = outputs
        .iter()
        .any(|file| file.partition_spec_id != delete.partition_spec_id);
    inputs.iter().find(|file| {
        (adds_other_spec && applies(delete, file, keys))
            || (adds_in_scope && file.partition_spec_id != delete.partition_spec_id)
    })
}

/// Fails with `message` when `files` is not empty.
fn conflicts<'a>(
    files: impl Iterator<Item = &'a DataFile>,
    message: impl FnOnce(String) -> String,
) -> Result<()> {
    let paths = files
        .map(|file| file.file_path.as_str())
        .collect::<Vec<_>>();
    if paths.is_empty() {
        return Ok(());
    }
    Err(validation_error(message(format!("[{}]", paths.join(", ")))))
}

fn display_snapshot_id(snapshot_id: Option<i64>) -> String {
    snapshot_id.map_or_else(|| "null".to_string(), |id| id.to_string())
}

fn validation_error(message: String) -> DataFusionError {
    DataFusionError::External(Box::new(CommitValidationError(message)))
}

#[cfg(test)]
#[expect(clippy::expect_used)]
mod tests {
    use std::sync::Arc;

    use datafusion_expr::{col, lit};

    use super::*;
    use crate::spec::{
        DataFileFormat, Literal, NestedField, PrimitiveLiteral, PrimitiveType, Transform, Type,
    };

    const SERIALIZABLE: Option<IsolationLevel> = Some(IsolationLevel::Serializable);
    const SNAPSHOT: Option<IsolationLevel> = Some(IsolationLevel::Snapshot);

    fn schema() -> Schema {
        Schema::builder()
            .with_fields([
                Arc::new(NestedField::optional(
                    1,
                    "id",
                    Type::Primitive(PrimitiveType::Int),
                )),
                Arc::new(NestedField::optional(
                    2,
                    "part",
                    Type::Primitive(PrimitiveType::String),
                )),
            ])
            .build()
            .expect("schema")
    }

    fn specs() -> Vec<PartitionSpec> {
        vec![
            PartitionSpec::builder()
                .with_spec_id(1)
                .add_field(2, "part", Transform::Identity)
                .build(),
        ]
    }

    fn file(path: &str, part: &str, content: DataContentType) -> DataFile {
        DataFile {
            content,
            file_path: path.to_string(),
            file_format: DataFileFormat::Parquet,
            partition: vec![Some(Literal::Primitive(PrimitiveLiteral::String(
                part.to_string(),
            )))],
            record_count: 1,
            file_size_in_bytes: 1,
            column_sizes: HashMap::new(),
            value_counts: HashMap::new(),
            null_value_counts: HashMap::new(),
            nan_value_counts: HashMap::new(),
            lower_bounds: HashMap::new(),
            upper_bounds: HashMap::new(),
            block_size_in_bytes: None,
            key_metadata: None,
            split_offsets: vec![],
            equality_ids: vec![],
            sort_order_id: None,
            first_row_id: None,
            partition_spec_id: 1,
            referenced_data_file: None,
            content_offset: None,
            content_size_in_bytes: None,
            text_index: None,
        }
    }

    fn data(path: &str, part: &str) -> DataFile {
        file(path, part, DataContentType::Data)
    }

    /// A position delete file for the data files of a partition.
    fn partition_deletes(path: &str, part: &str) -> DataFile {
        file(path, part, DataContentType::PositionDeletes)
    }

    /// A position delete file, or a deletion vector, for one data file.
    fn file_deletes(path: &str, part: &str, data_file: &str, vector: bool) -> DataFile {
        let mut file = file(path, part, DataContentType::PositionDeletes);
        file.referenced_data_file = Some(data_file.to_string());
        if vector {
            file.file_format = DataFileFormat::Puffin;
        }
        file
    }

    fn validation(isolation_level: Option<IsolationLevel>, part: Option<&str>) -> CommitValidation {
        CommitValidation {
            starting_snapshot_id: Some(1),
            isolation_level,
            filter: match part {
                Some(part) => ConflictFilter::new(&schema(), &col("part").eq(lit(part))),
                None => ConflictFilter::always_true(),
            },
            removes_matching_files: false,
        }
    }

    struct Case<'a> {
        kind: SnapshotUpdateKind,
        dynamic: bool,
        added_data: &'a [DataFile],
        added_deletes: &'a [DataFile],
        removed: &'a [String],
    }

    impl<'a> Case<'a> {
        fn new(kind: SnapshotUpdateKind) -> Self {
            Self {
                kind,
                dynamic: false,
                added_data: &[],
                added_deletes: &[],
                removed: &[],
            }
        }

        fn check(
            &self,
            validation: &CommitValidation,
            history: &History,
            removed_files: &[DataFile],
        ) -> Result<()> {
            let pending = PendingCommit {
                kind: self.kind,
                dynamic_partition_overwrite: self.dynamic,
                added_data_files: self.added_data,
                added_delete_files: self.added_deletes,
                removed_data_file_paths: self.removed,
            };
            let checks = Checks::new(validation, &pending);
            validation.check(&checks, history, &pending, &specs(), removed_files)
        }
    }

    fn message(result: Result<()>) -> String {
        result.expect_err("the commit must conflict").to_string()
    }

    #[test]
    fn rewrite_validates_concurrent_equality_delete_scope_across_specs() {
        let mut specs = specs();
        specs.push(
            PartitionSpec::builder()
                .with_spec_id(2)
                .add_field(2, "prefix", Transform::Truncate(1))
                .build(),
        );
        specs.push(PartitionSpec::unpartitioned_spec());
        let source = data("old", "a");
        let mut destination = data("rewritten", "a");
        destination.partition_spec_id = 2;
        let same_spec_source = DataFile {
            file_path: "newer".into(),
            ..destination.clone()
        };
        let validation = validation(None, None);
        for (inputs, delete_spec, conflicts) in [
            (vec![source.clone()], 1, true),
            (vec![source.clone(), same_spec_source.clone()], 2, true),
            (vec![same_spec_source], 2, false),
            (vec![source], 0, false),
        ] {
            let mut delete = file("eq", "a", DataContentType::EqualityDeletes);
            delete.partition_spec_id = delete_spec;
            delete.equality_ids.push(1);
            if delete_spec == 0 {
                delete.partition.clear();
            }
            let removed = inputs
                .iter()
                .map(|f| f.file_path.clone())
                .collect::<Vec<_>>();
            let pending = PendingCommit {
                kind: SnapshotUpdateKind::RewriteDataFiles,
                dynamic_partition_overwrite: false,
                added_data_files: std::slice::from_ref(&destination),
                added_delete_files: &[],
                removed_data_file_paths: &removed,
            };
            let history = History {
                added_delete_files: vec![delete],
                ..Default::default()
            };
            let checks = Checks::new(&validation, &pending);
            assert_eq!(
                validation
                    .check(&checks, &history, &pending, &specs, &inputs)
                    .is_err(),
                conflicts,
                "delete spec {delete_spec}, input paths {removed:?}"
            );
        }
    }

    /// A file whose manifest predates the promotion of its DATE partition conflicts with the
    /// commits to its TIMESTAMP partition since.
    #[test]
    fn commits_conflict_across_the_promotion_of_a_date_partition() {
        let specs = specs();
        let schema = Schema::builder()
            .with_fields([NestedField::optional(
                2,
                "part",
                Type::Primitive(PrimitiveType::Timestamp),
            )
            .into()])
            .build()
            .expect("schema");
        let of = |path, content, value| {
            let mut file = file(path, "", content);
            file.partition = vec![Some(Literal::Primitive(value))];
            file
        };
        let day = PrimitiveLiteral::Int(19723);
        for (offset, conflicts) in [(0, true), (1, false)] {
            let timestamp = PrimitiveLiteral::Long(19723 * 86_400_000_000 + offset);
            let history = |added_data_files, added_delete_files| History {
                added_data_files,
                added_delete_files,
                keys: PartitionKeys::new(&specs, [&schema]),
                ..Default::default()
            };
            let check = |case: Case, history: History, removed: &[DataFile]| {
                case.check(&validation(SERIALIZABLE, None), &history, removed)
                    .is_err()
            };
            // Replacing the partition while a writer of the old schema appended to it.
            let added = [of("new", DataContentType::Data, timestamp.clone())];
            let replace = Case {
                dynamic: true,
                added_data: &added,
                ..Case::new(SnapshotUpdateKind::CopyOnWrite)
            };
            let appended = of("appended", DataContentType::Data, day.clone());
            assert_eq!(
                check(replace, history(vec![appended], vec![]), &[]),
                conflicts
            );
            // Rewriting an old file while its partition gained a position delete.
            let old = of("old", DataContentType::Data, day.clone());
            let removed = ["old".to_string()];
            let rewrite = Case {
                removed: &removed,
                ..Case::new(SnapshotUpdateKind::RewriteDataFiles)
            };
            let delete = of("delete", DataContentType::PositionDeletes, timestamp);
            assert_eq!(
                check(rewrite, history(vec![], vec![delete]), &[old]),
                conflicts
            );
        }
    }

    /// Rewriting a file of a bucketed date while an equality delete of its values, which the
    /// promotion of the date moved to another bucket, was committed.
    #[test]
    fn commits_conflict_across_the_buckets_of_a_promoted_date() {
        let specs = [PartitionSpec::builder()
            .with_spec_id(1)
            .add_field(2, "d_bucket", Transform::Bucket(16))
            .build()];
        let schemas = [PrimitiveType::Date, PrimitiveType::Timestamp].map(|primitive| {
            Schema::builder()
                .with_fields([NestedField::optional(2, "d", Type::Primitive(primitive)).into()])
                .build()
                .expect("schema")
        });
        let of = |path, content, bucket| {
            let mut file = file(path, "", content);
            file.partition = vec![Some(Literal::Primitive(PrimitiveLiteral::Int(bucket)))];
            file
        };
        let old = of("old", DataContentType::Data, 3);
        let removed = ["old".to_string()];
        for (equality_ids, conflicts) in [(vec![1, 2], true), (vec![1], false)] {
            let mut delete = of("delete", DataContentType::EqualityDeletes, 9);
            delete.equality_ids = equality_ids;
            let history = History {
                added_delete_files: vec![delete],
                keys: PartitionKeys::new(&specs, &schemas),
                ..Default::default()
            };
            let rewrite = Case {
                removed: &removed,
                ..Case::new(SnapshotUpdateKind::CopyOnWrite)
            };
            let checked = rewrite.check(
                &validation(SERIALIZABLE, None),
                &history,
                std::slice::from_ref(&old),
            );
            assert_eq!(checked.is_err(), conflicts);
        }
    }

    #[test]
    fn operations_validate_what_iceberg_validates() {
        let pending = |kind, dynamic| PendingCommit {
            kind,
            dynamic_partition_overwrite: dynamic,
            added_data_files: &[],
            added_delete_files: &[],
            removed_data_file_paths: &[],
        };
        let checks = |kind, dynamic, isolation_level, removes_matching_files| {
            let mut validation = validation(isolation_level, None);
            validation.removes_matching_files = removes_matching_files;
            Checks::new(&validation, &pending(kind, dynamic))
        };
        for isolation_level in [None, SERIALIZABLE, SNAPSHOT] {
            assert!(
                !checks(
                    SnapshotUpdateKind::FastAppend,
                    false,
                    isolation_level,
                    false
                )
                .any()
            );
            assert!(!checks(SnapshotUpdateKind::Truncate, false, isolation_level, true).any());
        }
        // Row-filter deletes and overwrites without an isolation level only rebase.
        for kind in [
            SnapshotUpdateKind::RowLevelRewrite,
            SnapshotUpdateKind::CopyOnWrite,
            SnapshotUpdateKind::FullOverwrite,
        ] {
            assert!(!checks(kind, false, None, true).any());
        }
        assert_eq!(
            checks(SnapshotUpdateKind::RowLevelRewrite, false, SNAPSHOT, false),
            Checks {
                removed_files: true,
                ..Checks::default()
            }
        );
        assert_eq!(
            checks(SnapshotUpdateKind::RowDelta, false, SNAPSHOT, false),
            Checks {
                added_deletes: true,
                referenced_files: true,
                ..Checks::default()
            }
        );
        assert_eq!(
            checks(SnapshotUpdateKind::CopyOnWrite, true, SERIALIZABLE, false),
            Checks {
                added_data: true,
                added_deletes: true,
                deleted_data: true,
                ..Checks::default()
            }
        );
    }

    #[test]
    fn copy_on_write_conflicts_with_added_data_only_when_serializable() {
        let removed = ["s3://t/data/a1.parquet".to_string()];
        let case = Case {
            removed: &removed,
            added_data: &[],
            ..Case::new(SnapshotUpdateKind::RowLevelRewrite)
        };
        let history = History {
            added_data_files: vec![data("s3://t/data/a2.parquet", "a")],
            ..History::default()
        };
        assert_eq!(
            message(case.check(&validation(SERIALIZABLE, Some("a")), &history, &[])),
            "External error: Found conflicting files that can contain records matching \
             part = a: [s3://t/data/a2.parquet]"
        );
        case.check(&validation(SNAPSHOT, Some("a")), &history, &[])
            .expect("snapshot isolation allows concurrent appends");
        case.check(&validation(SERIALIZABLE, Some("b")), &history, &[])
            .expect("an append outside the filter does not conflict");
    }

    #[test]
    fn copy_on_write_conflicts_with_deletes_of_its_files_under_both_levels() {
        let removed = ["s3://t/data/a1.parquet".to_string()];
        let case = Case {
            removed: &removed,
            ..Case::new(SnapshotUpdateKind::RowLevelRewrite)
        };
        let deleted = History {
            deleted_data_files: vec![data("s3://t/data/a1.parquet", "a")],
            ..History::default()
        };
        let referenced = History {
            added_delete_files: vec![file_deletes(
                "s3://t/data/d1.parquet",
                "a",
                "s3://t/data/a1.parquet",
                false,
            )],
            ..History::default()
        };
        let partition = History {
            added_delete_files: vec![partition_deletes("s3://t/data/d2.parquet", "a")],
            ..History::default()
        };
        let removed_files = [data("s3://t/data/a1.parquet", "a")];
        for isolation_level in [SERIALIZABLE, SNAPSHOT] {
            let validation = validation(isolation_level, Some("a"));
            assert!(
                message(case.check(&validation, &deleted, &[]))
                    .contains("Missing required files to delete: s3://t/data/a1.parquet")
            );
            assert!(message(case.check(&validation, &referenced, &[])).contains(
                "Cannot commit, found new delete for replaced data file: s3://t/data/a1.parquet"
            ));
            assert!(
                message(case.check(&validation, &partition, &removed_files))
                    .contains("found new delete for replaced data file")
            );
            let other = History {
                deleted_data_files: vec![data("s3://t/data/a3.parquet", "a")],
                added_delete_files: vec![
                    file_deletes(
                        "s3://t/data/d3.parquet",
                        "a",
                        "s3://t/data/a3.parquet",
                        false,
                    ),
                    partition_deletes("s3://t/data/d4.parquet", "b"),
                ],
                ..History::default()
            };
            case.check(&validation, &other, &removed_files)
                .expect("changes to other files do not conflict");
        }
    }

    #[test]
    fn row_delta_validates_its_filter_and_referenced_files() {
        let deletes = [file_deletes(
            "s3://t/data/dv.puffin",
            "a",
            "s3://t/data/a1.parquet",
            true,
        )];
        let case = Case {
            added_deletes: &deletes,
            ..Case::new(SnapshotUpdateKind::RowDelta)
        };
        let appended = History {
            added_data_files: vec![data("s3://t/data/a2.parquet", "a")],
            ..History::default()
        };
        assert!(
            message(case.check(&validation(SERIALIZABLE, Some("a")), &appended, &[]))
                .contains("Found conflicting files")
        );
        case.check(&validation(SNAPSHOT, Some("a")), &appended, &[])
            .expect("snapshot isolation allows concurrent appends");
        let deleted_rows = History {
            added_delete_files: vec![file_deletes(
                "s3://t/data/d2.parquet",
                "a",
                "s3://t/data/a2.parquet",
                false,
            )],
            ..History::default()
        };
        let concurrent_vector = History {
            added_delete_files: vec![file_deletes(
                "s3://t/data/other.puffin",
                "a",
                "s3://t/data/a1.parquet",
                true,
            )],
            ..History::default()
        };
        let removed_file = History {
            deleted_data_files: vec![data("s3://t/data/a1.parquet", "a")],
            ..History::default()
        };
        for isolation_level in [SERIALIZABLE, SNAPSHOT] {
            assert!(
                message(case.check(&validation(isolation_level, Some("a")), &deleted_rows, &[]))
                    .contains("Found new conflicting delete files that can apply to records matching part = a")
            );
            case.check(&validation(isolation_level, Some("b")), &deleted_rows, &[])
                .expect("deletes outside the filter do not conflict");
            assert!(
                message(case.check(&validation(isolation_level, Some("b")), &removed_file, &[]))
                    .contains("Cannot commit, missing data files: [s3://t/data/a1.parquet]")
            );
            assert!(
                message(case.check(
                    &validation(isolation_level, Some("b")),
                    &concurrent_vector,
                    &[]
                ))
                .contains("Found concurrently added DV for s3://t/data/a1.parquet")
            );
        }
    }

    #[test]
    fn row_filter_overwrite_conflicts_with_deleted_data_in_its_filter() {
        let mut validation = validation(SNAPSHOT, Some("a"));
        validation.removes_matching_files = true;
        let case = Case::new(SnapshotUpdateKind::CopyOnWrite);
        let history = History {
            added_data_files: vec![data("s3://t/data/a2.parquet", "a")],
            deleted_data_files: vec![data("s3://t/data/a1.parquet", "a")],
            ..History::default()
        };
        assert!(message(case.check(&validation, &history, &[])).contains(
            "Found conflicting deleted files that can contain records matching part = a"
        ));
        validation.isolation_level = None;
        case.check(&validation, &history, &[])
            .expect("an overwrite without an isolation level does not validate");
    }

    #[test]
    fn partition_replacement_conflicts_within_its_partitions() {
        let added = [data("s3://t/data/new.parquet", "a")];
        let case = Case {
            dynamic: true,
            added_data: &added,
            ..Case::new(SnapshotUpdateKind::CopyOnWrite)
        };
        let history = |part| History {
            added_data_files: vec![data("s3://t/data/a2.parquet", part)],
            ..History::default()
        };
        assert!(
            message(case.check(&validation(SERIALIZABLE, None), &history("a"), &[]))
                .contains("Found conflicting files that can contain records matching partitions")
        );
        case.check(&validation(SERIALIZABLE, None), &history("b"), &[])
            .expect("an append to another partition does not conflict");
        case.check(&validation(SNAPSHOT, None), &history("a"), &[])
            .expect("snapshot isolation allows concurrent appends");
    }

    fn metadata(snapshots: &[(i64, Option<i64>)]) -> TableMetadata {
        let snapshots = snapshots
            .iter()
            .map(|(id, parent)| {
                serde_json::json!({
                    "snapshot-id": id,
                    "parent-snapshot-id": parent,
                    "sequence-number": id,
                    "timestamp-ms": id,
                    "manifest-list": format!("s3://t/metadata/snap-{id}.avro"),
                    "summary": {"operation": "append"},
                })
            })
            .collect::<Vec<_>>();
        let json = serde_json::json!({
            "format-version": 2,
            "table-uuid": "12345678-1234-1234-1234-123456789012",
            "location": "s3://t",
            "last-sequence-number": 9,
            "last-updated-ms": 1,
            "last-column-id": 2,
            "current-schema-id": 0,
            "schemas": [{"type": "struct", "schema-id": 0, "fields": []}],
            "default-spec-id": 0,
            "partition-specs": [{"spec-id": 0, "fields": []}],
            "last-partition-id": 999,
            "default-sort-order-id": 0,
            "sort-orders": [{"order-id": 0, "fields": []}],
            "snapshots": snapshots,
        });
        TableMetadata::from_json(&serde_json::to_vec(&json).expect("metadata JSON"))
            .expect("metadata")
    }

    #[test]
    fn history_covers_the_snapshots_after_the_starting_one() {
        let metadata = metadata(&[(1, None), (2, Some(1)), (3, Some(2)), (5, Some(4))]);
        let snapshot = |id: i64| {
            metadata
                .snapshots
                .iter()
                .find(|snapshot| snapshot.snapshot_id() == id)
                .expect("snapshot")
        };
        let ids = |starting, current| {
            History::snapshots(&metadata, starting, snapshot(current)).map(|snapshots| {
                snapshots
                    .iter()
                    .map(|s| s.snapshot_id())
                    .collect::<Vec<_>>()
            })
        };
        assert_eq!(ids(Some(1), 3).expect("history"), vec![3, 2]);
        assert_eq!(ids(None, 3).expect("history"), vec![3, 2, 1]);
        assert!(
            ids(Some(1), 5)
                .expect_err("snapshot 4 is not retained")
                .to_string()
                .contains("Cannot determine history between starting snapshot 1 and the last known ancestor 5")
        );
        assert!(ids(Some(7), 3).is_err());
    }
}
