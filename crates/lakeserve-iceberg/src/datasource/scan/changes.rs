//! Reads of what snapshots changed: the files that appends added, which an incremental read
//! returns, or all files that the snapshots of a range added and deleted, which the metadata table
//! `changes` returns with what happened to each.

use datafusion::common::{not_impl_err, plan_datafusion_err};
use futures::{StreamExt, TryStreamExt};

use super::files_relation::{MANIFEST_FETCH_CONCURRENCY, select_files};
use super::planning::{SnapshotFiles, may_hold};
use super::*;
use crate::spec::ManifestStatus;

/// The snapshots whose changes a scan reads, without the deletes of any, though later ones may
/// have removed the files that they added.
#[derive(Debug, Clone)]
pub(crate) struct Changes {
    pub(crate) snapshots: Arc<[Snapshot]>,
    /// Whether the files that they deleted are read, and not only those that they added.
    pub(crate) deletions: bool,
}

/// What a snapshot did with a file, and so with each of its rows.
#[derive(Debug, Clone, Copy)]
pub(crate) struct FileChange {
    pub(super) deleted: bool,
    /// The place of the snapshot among those of the scan.
    pub(super) ordinal: i32,
    pub(super) snapshot_id: i64,
}

impl FileChange {
    pub(super) fn kind(&self) -> &'static str {
        match self.deleted {
            true => "DELETE",
            false => "INSERT",
        }
    }
}

impl IcebergScan {
    /// The files of `changes` that may match `filters`, with their data sequence numbers.
    pub(super) async fn changed_files(
        &self,
        changes: &Changes,
        filters: &[Expr],
        cache: &IcebergMetadataCache,
        store_ctx: &StoreContext,
    ) -> Result<Vec<((Arc<DataFile>, i64), FileChange)>> {
        let table_url = parse_table_uri(&self.table_uri)?;
        let specs: HashMap<i32, &PartitionSpec> = (self.partition_specs.iter())
            .map(|spec| (spec.spec_id(), spec))
            .collect();
        let predicate = Predicate::conjunction(&self.schema, filters);
        let (table_url, specs, predicate) = (&table_url, &specs, &predicate);
        let of_snapshot = |(ordinal, snapshot): (usize, &Snapshot)| {
            let snapshot_id = snapshot.snapshot_id();
            let list = snapshot.manifest_list().to_string();
            async move {
                let ordinal = i32::try_from(ordinal).map_err(|_| {
                    plan_datafusion_err!("too many snapshots to read the changes of")
                })?;
                let files =
                    SnapshotFiles::load(cache, table_url, store_ctx, &list, self.format_version)
                        .await?;
                if changes.deletions && files.has_delete_manifests() {
                    return not_impl_err!(
                        "Delete files are currently not supported in changelog scans"
                    );
                }
                // The manifests of the snapshots before it are in its list as well.
                let manifests = (files.data_manifests().iter()).filter(|manifest| {
                    manifest.entry.added_snapshot_id == snapshot_id
                        && may_hold(&manifest.entry, specs, predicate)
                });
                let mut selected = vec![];
                for manifest in manifests {
                    let entry = &manifest.entry;
                    let kinds = [
                        (false, &ManifestStatus::Added, entry.added_files_count),
                        (true, &ManifestStatus::Deleted, entry.deleted_files_count),
                    ];
                    for (deleted, status, count) in kinds {
                        if count == Some(0) || (deleted && !changes.deletions) {
                            continue;
                        }
                        let change = FileChange {
                            deleted,
                            ordinal,
                            snapshot_id,
                        };
                        let files = manifest.files_with(status, store_ctx).await?;
                        let spec = specs.get(&entry.partition_spec_id).copied();
                        let files = select_files(&files, Some(predicate), spec);
                        selected.extend(files.into_iter().map(|file| (file, change)));
                    }
                }
                Ok(selected)
            }
        };
        let reads: Vec<_> = (changes.snapshots.iter().enumerate())
            .map(of_snapshot)
            .collect();
        let files: Vec<_> = futures::stream::iter(reads)
            .buffered(MANIFEST_FETCH_CONCURRENCY)
            .try_collect()
            .await?;
        Ok(files.into_iter().flatten().collect())
    }
}
