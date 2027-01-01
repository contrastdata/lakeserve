use lakeserve_source::lakeprocedure::{
    LakeProcedure, LakeProcedureAccess, LakeProcedureDataType, LakeProcedureField,
    LakeProcedureParameter, LakeProcedureTarget,
};

/// Procedures in the Iceberg catalog's `system` namespace.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum IcebergProcedureType {
    /// Moves the current table state back to an ancestor snapshot ID.
    RollbackToSnapshot,
    /// Uses snapshot-log history to restore the state that was current at a timestamp.
    RollbackToTimestamp,
    /// Sets the current snapshot from an arbitrary snapshot ID or reference without requiring it to
    /// be an ancestor.
    SetCurrentSnapshot,
    /// Applies an append or dynamic-overwrite snapshot as a new current snapshot while
    /// retaining the source snapshot.
    CherrypickSnapshot,
    /// Reorganizes data files, commonly compacting small files or sorting table data.
    RewriteDataFiles,
    /// Builds the missing physical text indexes for a bounded set of data files.
    MaterializeIndex,
    /// Rewrites and clusters manifests to reduce metadata and scan-planning cost.
    RewriteManifests,
    /// Finds and optionally deletes files that are not referenced by table metadata.
    RemoveOrphanFiles,
    /// Expires snapshots and deletes files that are no longer required by any retained
    /// snapshot or reference.
    ExpireSnapshots,
    /// Replaces a source table with an Iceberg table that references its existing data files.
    Migrate,
    /// Creates a lightweight Iceberg table that initially shares another table's data files.
    Snapshot,
    /// Imports existing data files into an Iceberg table without moving them.
    AddFiles,
    /// Returns the parent lineage of a selected snapshot, defaulting to the current snapshot.
    AncestorsOf,
    /// Creates a catalog entry for an existing Iceberg metadata JSON file.
    RegisterTable,
    /// Publishes the uniquely identified staged WAP snapshot into the current table state.
    PublishChanges,
    /// Creates a view exposing row changes between selected snapshots or timestamps.
    CreateChangelogView,
    /// Compacts positional-delete files and removes dangling positional-delete records.
    RewritePositionDeleteFiles,
    /// Advances one branch head to the descendant snapshot referenced by another branch.
    FastForward,
    /// Computes table-level NDV statistics and writes a registered statistics file.
    ComputeTableStats,
    /// Computes and registers partition statistics, incrementally when prior statistics exist.
    ComputePartitionStats,
    /// Stages metadata with rewritten path prefixes and a copy manifest; it does not copy the
    /// table's files.
    RewriteTablePath,
}

impl IcebergProcedureType {
    /// All Iceberg procedure types.
    pub(super) const ALL: &'static [Self] = &[
        Self::RollbackToSnapshot,
        Self::RollbackToTimestamp,
        Self::SetCurrentSnapshot,
        Self::CherrypickSnapshot,
        Self::RewriteDataFiles,
        Self::MaterializeIndex,
        Self::RewriteManifests,
        Self::RemoveOrphanFiles,
        Self::ExpireSnapshots,
        Self::Migrate,
        Self::Snapshot,
        Self::AddFiles,
        Self::AncestorsOf,
        Self::RegisterTable,
        Self::PublishChanges,
        Self::CreateChangelogView,
        Self::RewritePositionDeleteFiles,
        Self::FastForward,
        Self::ComputeTableStats,
        Self::ComputePartitionStats,
        Self::RewriteTablePath,
    ];

    pub(super) fn parse(name: &str) -> Option<Self> {
        Self::ALL
            .iter()
            .copied()
            .find(|procedure_type| procedure_type.name().eq_ignore_ascii_case(name))
    }

    pub(super) const fn name(self) -> &'static str {
        match self {
            Self::RollbackToSnapshot => "rollback_to_snapshot",
            Self::RollbackToTimestamp => "rollback_to_timestamp",
            Self::SetCurrentSnapshot => "set_current_snapshot",
            Self::CherrypickSnapshot => "cherrypick_snapshot",
            Self::RewriteDataFiles => "rewrite_data_files",
            Self::MaterializeIndex => "materialize_index",
            Self::RewriteManifests => "rewrite_manifests",
            Self::RemoveOrphanFiles => "remove_orphan_files",
            Self::ExpireSnapshots => "expire_snapshots",
            Self::Migrate => "migrate",
            Self::Snapshot => "snapshot",
            Self::AddFiles => "add_files",
            Self::AncestorsOf => "ancestors_of",
            Self::RegisterTable => "register_table",
            Self::PublishChanges => "publish_changes",
            Self::CreateChangelogView => "create_changelog_view",
            Self::RewritePositionDeleteFiles => "rewrite_position_delete_files",
            Self::FastForward => "fast_forward",
            Self::ComputeTableStats => "compute_table_stats",
            Self::ComputePartitionStats => "compute_partition_stats",
            Self::RewriteTablePath => "rewrite_table_path",
        }
    }

    pub(super) fn descriptor(self) -> Option<LakeProcedure> {
        let string = LakeProcedureDataType::Utf8;
        let int = LakeProcedureDataType::Int32;
        let long = LakeProcedureDataType::Int64;
        let timestamp = LakeProcedureDataType::TimestampMicros;
        let (parameters, output, access) = match self {
            Self::AncestorsOf => (
                vec![
                    LakeProcedureParameter::required("table", string),
                    LakeProcedureParameter::optional("snapshot_id", long),
                ],
                vec![
                    LakeProcedureField::new("snapshot_id", long, true),
                    LakeProcedureField::new("timestamp", long, true),
                ],
                LakeProcedureAccess::MetadataRead,
            ),
            Self::RollbackToSnapshot => (
                vec![
                    LakeProcedureParameter::required("table", string),
                    LakeProcedureParameter::required("snapshot_id", long),
                ],
                snapshot_change_output(false),
                LakeProcedureAccess::MetadataCommit,
            ),
            Self::RollbackToTimestamp => (
                vec![
                    LakeProcedureParameter::required("table", string),
                    LakeProcedureParameter::required("timestamp", timestamp),
                ],
                snapshot_change_output(false),
                LakeProcedureAccess::MetadataCommit,
            ),
            Self::SetCurrentSnapshot => (
                vec![
                    LakeProcedureParameter::required("table", string),
                    LakeProcedureParameter::optional("snapshot_id", long),
                    LakeProcedureParameter::optional("ref", string),
                ],
                snapshot_change_output(true),
                LakeProcedureAccess::MetadataCommit,
            ),
            Self::CherrypickSnapshot => (
                vec![
                    LakeProcedureParameter::required("table", string),
                    LakeProcedureParameter::required("snapshot_id", long),
                ],
                picked_snapshot_output(),
                LakeProcedureAccess::MetadataCommit,
            ),
            Self::PublishChanges => (
                vec![
                    LakeProcedureParameter::required("table", string),
                    LakeProcedureParameter::required("wap_id", string),
                ],
                picked_snapshot_output(),
                LakeProcedureAccess::MetadataCommit,
            ),
            Self::FastForward => (
                vec![
                    LakeProcedureParameter::required("table", string),
                    LakeProcedureParameter::required("branch", string),
                    LakeProcedureParameter::required("to", string),
                ],
                vec![
                    LakeProcedureField::new("branch_updated", string, false),
                    LakeProcedureField::new("previous_ref", long, true),
                    LakeProcedureField::new("updated_ref", long, false),
                ],
                LakeProcedureAccess::MetadataCommit,
            ),
            Self::CreateChangelogView => (
                vec![
                    LakeProcedureParameter::required("table", string),
                    LakeProcedureParameter::optional("changelog_view", string),
                    LakeProcedureParameter::optional("options", LakeProcedureDataType::StringMap),
                    LakeProcedureParameter::optional(
                        "compute_updates",
                        LakeProcedureDataType::Boolean,
                    ),
                    LakeProcedureParameter::optional(
                        "identifier_columns",
                        LakeProcedureDataType::Utf8List,
                    ),
                    LakeProcedureParameter::optional("net_changes", LakeProcedureDataType::Boolean),
                ],
                vec![LakeProcedureField::new("changelog_view", string, false)],
                LakeProcedureAccess::MetadataRead,
            ),
            Self::ComputeTableStats => (
                vec![
                    LakeProcedureParameter::required("table", string),
                    LakeProcedureParameter::optional("snapshot_id", long),
                    LakeProcedureParameter::optional("columns", LakeProcedureDataType::Utf8List),
                    LakeProcedureParameter::optional(
                        "column_groups",
                        LakeProcedureDataType::Utf8List,
                    ),
                ],
                vec![LakeProcedureField::new("statistics_file", string, false)],
                LakeProcedureAccess::MetadataCommit,
            ),
            Self::MaterializeIndex => (
                vec![
                    LakeProcedureParameter::required("table", string),
                    LakeProcedureParameter::required("index_name", string),
                    LakeProcedureParameter::optional("where", LakeProcedureDataType::SqlPredicate),
                    LakeProcedureParameter::optional("max_files", long),
                    LakeProcedureParameter::optional("max_bytes", long),
                    LakeProcedureParameter::optional("dry_run", LakeProcedureDataType::Boolean),
                    LakeProcedureParameter::optional("verify", LakeProcedureDataType::Boolean),
                ],
                lakeserve_common_datafusion::command::materialize_index_schema()
                    .fields()
                    .iter()
                    .map(|field| {
                        LakeProcedureField::new(
                            field.name(),
                            field.data_type().clone(),
                            field.is_nullable(),
                        )
                    })
                    .collect(),
                LakeProcedureAccess::MetadataCommit,
            ),
            Self::RewriteDataFiles => (
                vec![
                    LakeProcedureParameter::required("table", string),
                    LakeProcedureParameter::optional("strategy", string),
                    LakeProcedureParameter::optional("sort_order", string),
                    LakeProcedureParameter::optional("options", LakeProcedureDataType::StringMap),
                    LakeProcedureParameter::optional("where", LakeProcedureDataType::SqlPredicate),
                    LakeProcedureParameter::optional("files", LakeProcedureDataType::Utf8List),
                ],
                vec![
                    LakeProcedureField::new("rewritten_data_files_count", int, false),
                    LakeProcedureField::new("added_data_files_count", int, false),
                    LakeProcedureField::new("rewritten_bytes_count", long, false),
                    LakeProcedureField::new("failed_data_files_count", int, false),
                    LakeProcedureField::new("removed_delete_files_count", int, false),
                ],
                LakeProcedureAccess::MetadataCommit,
            ),
            Self::RewritePositionDeleteFiles => (
                vec![
                    LakeProcedureParameter::required("table", string),
                    LakeProcedureParameter::optional("options", LakeProcedureDataType::StringMap),
                    LakeProcedureParameter::optional("where", LakeProcedureDataType::SqlPredicate),
                ],
                vec![
                    LakeProcedureField::new("rewritten_delete_files_count", int, false),
                    LakeProcedureField::new("added_delete_files_count", int, false),
                    LakeProcedureField::new("rewritten_bytes_count", long, false),
                    LakeProcedureField::new("added_bytes_count", long, false),
                ],
                LakeProcedureAccess::MetadataCommit,
            ),
            Self::RewriteManifests => (
                vec![
                    LakeProcedureParameter::required("table", string),
                    LakeProcedureParameter::optional("use_caching", LakeProcedureDataType::Boolean),
                    LakeProcedureParameter::optional("spec_id", int),
                    LakeProcedureParameter::optional("sort_by", LakeProcedureDataType::Utf8List),
                ],
                ["rewritten_manifests_count", "added_manifests_count"]
                    .into_iter()
                    .map(|name| LakeProcedureField::new(name, int, false))
                    .collect(),
                LakeProcedureAccess::MetadataCommit,
            ),
            Self::AddFiles => (
                vec![
                    LakeProcedureParameter::required("table", string),
                    LakeProcedureParameter::required("source_table", string),
                    LakeProcedureParameter::optional(
                        "partition_filter",
                        LakeProcedureDataType::StringMap,
                    ),
                    LakeProcedureParameter::optional(
                        "check_duplicate_files",
                        LakeProcedureDataType::Boolean,
                    ),
                    LakeProcedureParameter::optional("parallelism", int),
                ],
                vec![
                    LakeProcedureField::new("added_files_count", long, false),
                    LakeProcedureField::new("changed_partition_count", long, true),
                ],
                LakeProcedureAccess::MetadataCommit,
            ),
            Self::RegisterTable => (
                vec![
                    LakeProcedureParameter::required("table", string),
                    LakeProcedureParameter::required("metadata_file", string),
                ],
                [
                    "current_snapshot_id",
                    "total_records_count",
                    "total_data_files_count",
                ]
                .into_iter()
                .map(|name| LakeProcedureField::new(name, long, true))
                .collect(),
                LakeProcedureAccess::MetadataCommit,
            ),
            Self::RemoveOrphanFiles => (
                vec![
                    LakeProcedureParameter::required("table", string),
                    LakeProcedureParameter::optional("older_than", timestamp),
                    LakeProcedureParameter::optional("location", string),
                    LakeProcedureParameter::optional("dry_run", LakeProcedureDataType::Boolean),
                    LakeProcedureParameter::optional(
                        "equal_schemes",
                        LakeProcedureDataType::StringMap,
                    ),
                    LakeProcedureParameter::optional(
                        "equal_authorities",
                        LakeProcedureDataType::StringMap,
                    ),
                    LakeProcedureParameter::optional("prefix_mismatch_mode", string),
                ],
                vec![LakeProcedureField::new(
                    "orphan_file_location",
                    string,
                    false,
                )],
                LakeProcedureAccess::MetadataCommit,
            ),
            Self::ExpireSnapshots => (
                vec![
                    LakeProcedureParameter::required("table", string),
                    LakeProcedureParameter::optional("older_than", timestamp),
                    LakeProcedureParameter::optional("retain_last", LakeProcedureDataType::Int32),
                    LakeProcedureParameter::optional(
                        "max_concurrent_deletes",
                        LakeProcedureDataType::Int32,
                    ),
                    LakeProcedureParameter::optional(
                        "stream_results",
                        LakeProcedureDataType::Boolean,
                    ),
                    LakeProcedureParameter::optional(
                        "snapshot_ids",
                        LakeProcedureDataType::Int64List,
                    ),
                    LakeProcedureParameter::optional(
                        "clean_expired_metadata",
                        LakeProcedureDataType::Boolean,
                    ),
                ],
                [
                    "deleted_data_files_count",
                    "deleted_position_delete_files_count",
                    "deleted_equality_delete_files_count",
                    "deleted_manifest_files_count",
                    "deleted_manifest_lists_count",
                    "deleted_statistics_files_count",
                ]
                .into_iter()
                .map(|name| LakeProcedureField::new(name, long, true))
                .collect(),
                LakeProcedureAccess::MetadataCommit,
            ),
            _ => return None,
        };
        Some(LakeProcedure {
            name: self.name().to_string(),
            parameters,
            output,
            access,
            target: match self {
                // Its table does not exist yet.
                Self::RegisterTable => LakeProcedureTarget::Catalog,
                _ => LakeProcedureTarget::table("table"),
            },
        })
    }

    pub(super) fn unsupported_reason(self) -> String {
        format!(
            "Iceberg system procedure '{}' is recognized but not implemented",
            self.name()
        )
    }
}

fn snapshot_change_output(previous_nullable: bool) -> Vec<LakeProcedureField> {
    vec![
        LakeProcedureField::new(
            "previous_snapshot_id",
            LakeProcedureDataType::Int64,
            previous_nullable,
        ),
        LakeProcedureField::new("current_snapshot_id", LakeProcedureDataType::Int64, false),
    ]
}

fn picked_snapshot_output() -> Vec<LakeProcedureField> {
    ["source_snapshot_id", "current_snapshot_id"]
        .into_iter()
        .map(|name| LakeProcedureField::new(name, LakeProcedureDataType::Int64, false))
        .collect()
}
