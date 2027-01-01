use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::{Result, internal_err};
use lakeserve_source::lakerelation::{LakeRelationAccess, LakeRelationTimeTravel};

use super::{
    entries, files, history, manifests, metadata_log_entries, partitions, position_deletes, refs,
    snapshots, statistics,
};
use crate::cache::IcebergMetadataCache;
use crate::spec::{DataContentType, ManifestContentType, TableMetadata};
use crate::table::Table;
use crate::table::files::{EntrySelection, ManifestScope, SnapshotScope};

/// Metadata relations owned by an Iceberg table rather than by its catalog.
#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub(crate) enum IcebergMetadataRelationType {
    /// Manifest entries in the current snapshot, including their add/delete status and sequence
    /// lineage.
    Entries,
    /// Live data and delete content files referenced by the current snapshot.
    Files,
    /// The data-file subset of [`Self::Files`].
    DataFiles,
    /// The position- and equality-delete-file subset of [`Self::Files`].
    DeleteFiles,
    /// The snapshot log of states that were current, annotated with current ancestry.
    History,
    /// The retained metadata JSON log, followed by the current metadata JSON file.
    MetadataLogEntries,
    /// All valid snapshots retained in the current table metadata.
    Snapshots,
    /// Named snapshot branches and tags together with their retention policies.
    Refs,
    /// Manifest-list entries referenced by the current snapshot.
    Manifests,
    /// Current-snapshot content-file metrics aggregated by partition spec and partition tuple.
    Partitions,
    /// Data files reachable across all retained snapshots; a file may appear more than once.
    AllDataFiles,
    /// Delete files reachable across all retained snapshots; a file may appear more than once.
    AllDeleteFiles,
    /// Data and delete files reachable across all retained snapshots.
    AllFiles,
    /// Manifest-list entries across all retained snapshots, including the referencing snapshot.
    AllManifests,
    /// Manifest entries across all retained snapshots.
    AllEntries,
    /// Individual positional-delete records applicable to the current snapshot, not merely
    /// delete-file descriptors.
    PositionDeletes,
    /// The statistics files of retained snapshots, and how stale those of the current one are:
    /// a table of Lakeserve's own.
    Statistics,
    /// The rows that the snapshots of the current one's history inserted and deleted, each with
    /// its snapshot: a scan of data files, which the relation's provider does not read.
    Changes,
}

impl IcebergMetadataRelationType {
    /// All metadata relation types.
    pub(crate) const ALL: &'static [Self] = &[
        Self::Entries,
        Self::Files,
        Self::DataFiles,
        Self::DeleteFiles,
        Self::History,
        Self::MetadataLogEntries,
        Self::Snapshots,
        Self::Refs,
        Self::Manifests,
        Self::Partitions,
        Self::AllDataFiles,
        Self::AllDeleteFiles,
        Self::AllFiles,
        Self::AllManifests,
        Self::AllEntries,
        Self::PositionDeletes,
        Self::Statistics,
        Self::Changes,
    ];

    pub(crate) fn parse(name: &str) -> Option<Self> {
        Self::ALL
            .iter()
            .copied()
            .find(|relation_type| relation_type.name().eq_ignore_ascii_case(name))
    }

    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Entries => "entries",
            Self::Files => "files",
            Self::DataFiles => "data_files",
            Self::DeleteFiles => "delete_files",
            Self::History => "history",
            Self::MetadataLogEntries => "metadata_log_entries",
            Self::Snapshots => "snapshots",
            Self::Refs => "refs",
            Self::Manifests => "manifests",
            Self::Partitions => "partitions",
            Self::AllDataFiles => "all_data_files",
            Self::AllDeleteFiles => "all_delete_files",
            Self::AllFiles => "all_files",
            Self::AllManifests => "all_manifests",
            Self::AllEntries => "all_entries",
            Self::PositionDeletes => "position_deletes",
            Self::Statistics => "statistics",
            Self::Changes => "changes",
        }
    }

    /// What the relation reads if its rows are those of manifest entries: `None` if it is made
    /// from the table's metadata, its manifest lists or a summary of its manifests.
    pub(super) fn entries(
        self,
        snapshot_id: Option<i64>,
    ) -> Option<(ManifestScope, EntrySelection)> {
        use ManifestContentType::{Data, Deletes};

        let one = SnapshotScope::of(snapshot_id);
        let all = SnapshotScope::All;
        let live = EntrySelection::live;
        let (snapshots, content, selection) = match self {
            Self::Entries => (one, None, EntrySelection::all()),
            Self::Files => (one, None, live()),
            Self::DataFiles => (one, Some(Data), live()),
            Self::DeleteFiles => (one, Some(Deletes), live()),
            Self::PositionDeletes => (
                one,
                Some(Deletes),
                live().of_content(DataContentType::PositionDeletes),
            ),
            Self::AllEntries => (all, None, EntrySelection::all()),
            Self::AllFiles => (all, None, live()),
            Self::AllDataFiles => (all, Some(Data), live()),
            Self::AllDeleteFiles => (all, Some(Deletes), live()),
            Self::History
            | Self::MetadataLogEntries
            | Self::Snapshots
            | Self::Refs
            | Self::Manifests
            | Self::Partitions
            | Self::AllManifests
            | Self::Statistics
            | Self::Changes => return None,
        };
        Some((ManifestScope { snapshots, content }, selection))
    }

    /// Whether the relation's rows are those of manifest entries.
    pub(crate) fn lists_entries(self) -> bool {
        self.entries(None).is_some()
    }

    /// What a read of the relation reads.
    pub(crate) fn access(self) -> LakeRelationAccess {
        match self {
            Self::Changes => LakeRelationAccess::DataRead,
            _ => LakeRelationAccess::MetadataRead,
        }
    }

    /// Whether the relation can be read as of an earlier snapshot. As in Iceberg, those that list
    /// what the table's metadata holds accept one and are the same as of any.
    pub(crate) fn time_travel(self) -> LakeRelationTimeTravel {
        match self {
            Self::AllDataFiles
            | Self::AllDeleteFiles
            | Self::AllFiles
            | Self::AllManifests
            | Self::AllEntries
            | Self::Statistics
            | Self::Changes => LakeRelationTimeTravel::Unsupported,
            Self::Entries
            | Self::Files
            | Self::DataFiles
            | Self::DeleteFiles
            | Self::History
            | Self::MetadataLogEntries
            | Self::Snapshots
            | Self::Refs
            | Self::Manifests
            | Self::Partitions
            | Self::PositionDeletes => LakeRelationTimeTravel::Supported,
        }
    }

    pub(super) fn schema(self, metadata: &TableMetadata) -> Result<SchemaRef> {
        Ok(match self {
            Self::Entries | Self::AllEntries => entries::schema(metadata)?,
            Self::Files
            | Self::DataFiles
            | Self::DeleteFiles
            | Self::AllDataFiles
            | Self::AllDeleteFiles
            | Self::AllFiles => files::schema(metadata)?,
            Self::PositionDeletes => position_deletes::schema(metadata)?,
            Self::Partitions => partitions::schema(metadata)?,
            Self::History => history::schema(),
            Self::MetadataLogEntries => metadata_log_entries::schema(),
            Self::Snapshots => snapshots::schema(),
            Self::Refs => refs::schema(),
            Self::Manifests => manifests::schema(),
            Self::AllManifests => manifests::all_schema(),
            Self::Statistics => statistics::schema(),
            Self::Changes => return internal_err!("{} is a scan of data files", self.name()),
        })
    }

    /// The rows of a relation that [`Self::entries`] is `None` for.
    pub(crate) async fn record_batch(
        self,
        table: &Table,
        cache: &IcebergMetadataCache,
        snapshot_id: Option<i64>,
        projection: &[usize],
    ) -> Result<RecordBatch> {
        let scope = SnapshotScope::of(snapshot_id);
        let batch = match self {
            Self::History => history::batch(table.metadata()),
            Self::MetadataLogEntries => {
                metadata_log_entries::batch(table.metadata(), table.metadata_location())
            }
            Self::Refs => refs::batch(table.metadata()),
            Self::Snapshots => snapshots::batch(table.metadata()),
            Self::Manifests => return manifests::batch(table, cache, scope, projection).await,
            Self::AllManifests => {
                return manifests::batch(table, cache, SnapshotScope::All, projection).await;
            }
            Self::Partitions => partitions::batch(table, cache, scope).await,
            Self::Statistics => statistics::batch(table.metadata()),
            Self::Changes => internal_err!("{} is a scan of data files", self.name()),
            Self::Entries
            | Self::Files
            | Self::DataFiles
            | Self::DeleteFiles
            | Self::AllDataFiles
            | Self::AllDeleteFiles
            | Self::AllFiles
            | Self::AllEntries
            | Self::PositionDeletes => {
                internal_err!("{} requires a manifest scan", self.name())
            }
        }?;
        Ok(batch.project(projection)?)
    }
}
