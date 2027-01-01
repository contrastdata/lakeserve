// SPDX-License-Identifier: Apache-2.0

//! The `expire_snapshots` procedure: it removes snapshots and references from the table's
//! metadata by Iceberg's retention rules, and then deletes the files that only the removed
//! snapshots reached.
//!
//! The retention rules and the metadata updates are ported from Sail
//! (https://github.com/lakehq/sail at 7fa0aa0,
//! `crates/sail-iceberg/src/procedure/expire_snapshots.rs`), which follows `RemoveSnapshots`
//! of Apache Iceberg. The commit and the file deletion are Lakeserve's.
//!
//! The metadata change is committed first. Files are deleted only afterwards, and only the
//! ones that the table's metadata, read again after the commit, no longer reaches. A crash in
//! between leaves files that nothing names, which `remove_orphan_files` deletes, and never
//! a snapshot that names a deleted file.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use datafusion::arrow::array::{Int64Array, RecordBatch};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::{DataFusionError, Result, exec_err, plan_err};
use datafusion::execution::TaskContext;
use lakeserve_common::storage_credentials::{
    canonical_store_scheme, is_scoped_scheme, store_scope,
};
use lakeserve_common_datafusion::catalog::{LakehouseExecutionContext, PublishDeadline};
use lakeserve_source::lakeprocedure::{LakeProcedureInvocation, LakeProcedureValue};
use object_store::path::Path;
use url::Url;

use super::arguments::{optional_bool, optional_i32};
use super::reachable::{
    FileKind, Missing, TableFiles, check_unencrypted, delete_concurrency, delete_objects,
    gc_enabled, optional_timestamp_ms,
};
use super::snapshot::{PreparedSnapshotOperation, commit_prepared_operation};
use super::table::{load_current_metadata, load_current_metadata_file};
use crate::io::{StoreContext, absolute_location};
use crate::operations::commit_retry::commit_turn;
use crate::operations::statistics_file::{
    BASE_SNAPSHOT_ID, THETA_SKETCH_BLOB, UNREFLECTED_ROWS, file_base_snapshot_id,
    file_unreflected_rows, listed_column_groups, statistics_entry,
};
use crate::operations::write::uncommitted::{self, UncommittedFiles};
use crate::spec::snapshots::{MAIN_BRANCH, SnapshotReference, SnapshotRetention};
use crate::spec::{Snapshot, StatisticsFile, TableMetadata, TableRequirement, TableUpdate};
use crate::table::metadata_loader::load_metadata_file_bytes;
use crate::utils::timestamp::monotonic_timestamp_ms;

#[cfg(test)]
#[expect(clippy::expect_used)]
pub(super) mod tests;

const MAX_SNAPSHOT_AGE_MS: &str = "history.expire.max-snapshot-age-ms";
const MIN_SNAPSHOTS_TO_KEEP: &str = "history.expire.min-snapshots-to-keep";
const MAX_REF_AGE_MS: &str = "history.expire.max-ref-age-ms";
const MAX_SNAPSHOT_AGE_MS_DEFAULT: i64 = 5 * 24 * 60 * 60 * 1000;

/// The arguments of a call of `expire_snapshots`.
pub(super) struct ExpireSnapshots {
    /// When the call started, in milliseconds since the epoch: ages are measured from it. It is
    /// read from the clock that stamps snapshots, which runs ahead of the system's when commits
    /// follow each other within a millisecond, so that no snapshot of this server is from later.
    now_ms: i64,
    older_than_ms: Option<i64>,
    retain_last: Option<i32>,
    snapshot_ids: BTreeSet<i64>,
    clean_expired_metadata: bool,
    delete_concurrency: usize,
}

/// What an expiry removes from a table's metadata.
#[derive(Debug, Default, PartialEq, Eq)]
struct Selection {
    snapshot_ids: BTreeSet<i64>,
    /// The references whose age is past their limit, by name.
    refs: Vec<String>,
}

impl ExpireSnapshots {
    pub(super) fn from_invocation(invocation: &LakeProcedureInvocation) -> Result<Self> {
        let retain_last = optional_i32(invocation, "retain_last")?;
        if retain_last.is_some_and(|value| value < 1) {
            return plan_err!("Number of snapshots to retain must be at least 1");
        }
        // The files to delete are found and deleted as a stream either way.
        optional_bool(invocation, "stream_results")?;
        let snapshot_ids = match invocation.argument("snapshot_ids") {
            Some(LakeProcedureValue::Int64List(ids)) => ids.iter().copied().collect(),
            Some(LakeProcedureValue::Null) | None => BTreeSet::new(),
            value => {
                return plan_err!(
                    "Procedure argument 'snapshot_ids' is not an array of longs: {value:?}"
                );
            }
        };
        Ok(Self {
            now_ms: monotonic_timestamp_ms(),
            older_than_ms: optional_timestamp_ms(invocation, "older_than")?,
            retain_last,
            snapshot_ids,
            clean_expired_metadata: optional_bool(invocation, "clean_expired_metadata")?
                .unwrap_or(false),
            delete_concurrency: delete_concurrency(invocation)?,
        })
    }

    // SPDX-SnippetBegin
    // SPDX-License-Identifier: Apache-2.0
    // SPDX-SnippetComment: Credit: https://github.com/apache/iceberg/blob/212aa894e919ff9fdf89160da4aadcbe6858ac01/core/src/main/java/org/apache/iceberg/RemoveSnapshots.java#L213-L365
    /// The snapshots and references that the call removes from `metadata`, as Iceberg's
    /// `RemoveSnapshots` selects them.
    ///
    /// A reference other than `main` goes when its snapshot is older than the reference's
    /// `max-ref-age-ms`. Each remaining branch keeps its newest ancestors: at least
    /// `min-snapshots-to-keep` of them, and every one after those that is not older than
    /// `max-snapshot-age-ms`, up to the first that is. A snapshot that no remaining reference
    /// reaches stays while it is not older than the table's limit. `older_than` and
    /// `retain_last` replace the table's `history.expire.*` defaults, and the limits a
    /// reference sets itself replace both. The snapshots of `snapshot_ids` go as well, unless a
    /// remaining reference names one.
    fn select(&self, metadata: &TableMetadata) -> Result<Selection> {
        if !gc_enabled(metadata) {
            return plan_err!(
                "Cannot expire snapshots: GC is disabled (deleting files may corrupt other tables)"
            );
        }
        let property = |name: &str, default: i64| -> Result<i64> {
            metadata.properties.get(name).map_or(Ok(default), |value| {
                value.trim().parse::<i64>().map_err(|_| {
                    DataFusionError::Plan(format!("Invalid Iceberg property {name}: {value}"))
                })
            })
        };
        let cutoff = match self.older_than_ms {
            Some(older_than) => older_than,
            None => self
                .now_ms
                .saturating_sub(property(MAX_SNAPSHOT_AGE_MS, MAX_SNAPSHOT_AGE_MS_DEFAULT)?),
        };
        let min_count = match self.retain_last {
            Some(retain_last) => i64::from(retain_last),
            None => property(MIN_SNAPSHOTS_TO_KEEP, 1)?,
        };
        if min_count < 1 {
            return plan_err!("Number of snapshots to retain must be at least 1");
        }
        let max_ref_age = property(MAX_REF_AGE_MS, i64::MAX)?;
        let snapshots: HashMap<i64, &Snapshot> = metadata
            .snapshots
            .iter()
            .map(|snapshot| (snapshot.snapshot_id, snapshot))
            .collect();
        let mut refs = metadata.refs.clone();
        if let Some(current) = current_snapshot_id(metadata) {
            refs.entry(MAIN_BRANCH.to_string())
                .or_insert(SnapshotReference {
                    snapshot_id: current,
                    retention: SnapshotRetention::Branch {
                        min_snapshots_to_keep: None,
                        max_snapshot_age_ms: None,
                        max_ref_age_ms: None,
                    },
                });
        }
        let mut removed_refs = vec![];
        refs.retain(|name, reference| {
            let max_age = match reference.retention {
                SnapshotRetention::Branch { max_ref_age_ms, .. }
                | SnapshotRetention::Tag { max_ref_age_ms } => {
                    max_ref_age_ms.unwrap_or(max_ref_age)
                }
            };
            let retain = name == MAIN_BRANCH
                || snapshots
                    .get(&reference.snapshot_id)
                    .is_some_and(|s| self.now_ms.saturating_sub(s.timestamp_ms) <= max_age);
            if !retain {
                removed_refs.push(name.clone());
            }
            retain
        });
        removed_refs.sort_unstable();
        let mut retained: HashSet<i64> = refs.values().map(|r| r.snapshot_id).collect();
        // The current snapshot stays even if the main reference of the metadata disagrees.
        retained.extend(current_snapshot_id(metadata));
        if let Some(id) = self.snapshot_ids.iter().find(|id| retained.contains(id)) {
            return plan_err!(
                "Cannot expire {id}. Still referenced by refs or the current snapshot"
            );
        }
        let mut referenced = retained.clone();
        for reference in refs.values() {
            let SnapshotRetention::Branch {
                min_snapshots_to_keep,
                max_snapshot_age_ms,
                ..
            } = reference.retention
            else {
                continue;
            };
            let min_count = min_snapshots_to_keep.map_or(min_count, i64::from);
            let cutoff = max_snapshot_age_ms.map_or(cutoff, |age| self.now_ms.saturating_sub(age));
            let mut next = Some(reference.snapshot_id);
            let mut seen = HashSet::new();
            let mut retaining = true;
            while let Some(snapshot) = next.and_then(|id| snapshots.get(&id)) {
                if !seen.insert(snapshot.snapshot_id) {
                    return plan_err!("Cyclic Iceberg snapshot ancestry");
                }
                referenced.insert(snapshot.snapshot_id);
                if retaining && (seen.len() as i64 <= min_count || snapshot.timestamp_ms >= cutoff)
                {
                    retained.insert(snapshot.snapshot_id);
                } else {
                    retaining = false;
                }
                next = snapshot.parent_snapshot_id;
            }
        }
        for snapshot in &metadata.snapshots {
            if !referenced.contains(&snapshot.snapshot_id) && snapshot.timestamp_ms >= cutoff {
                retained.insert(snapshot.snapshot_id);
            }
        }
        Ok(Selection {
            snapshot_ids: metadata
                .snapshots
                .iter()
                .map(|snapshot| snapshot.snapshot_id)
                .filter(|id| !retained.contains(id) || self.snapshot_ids.contains(id))
                .collect(),
            refs: removed_refs,
        })
    }
    // SPDX-SnippetEnd

    /// The metadata updates of the call for a table whose metadata is `metadata`. Its output
    /// is the snapshots it removes.
    async fn prepare(
        &self,
        ctx: &TaskContext,
        table_url: &Url,
        metadata: &TableMetadata,
    ) -> Result<PreparedSnapshotOperation<BTreeSet<i64>>> {
        check_unencrypted(metadata)?;
        let selection = self.select(metadata)?;
        let expired = &selection.snapshot_ids;
        // A commit that moved a reference since this metadata was read is a conflict, after
        // which the selection is made again: the snapshot that a moved reference names now
        // must not be one this call removes.
        let mut requirements: Vec<_> = metadata
            .refs
            .iter()
            .map(|(name, reference)| TableRequirement::RefSnapshotIdMatch {
                r#ref: name.clone(),
                snapshot_id: Some(reference.snapshot_id),
            })
            .collect();
        if !metadata.refs.contains_key(MAIN_BRANCH) {
            requirements.push(TableRequirement::RefSnapshotIdMatch {
                r#ref: MAIN_BRANCH.to_string(),
                snapshot_id: current_snapshot_id(metadata),
            });
        }
        // SPDX-SnippetBegin
        // SPDX-License-Identifier: Apache-2.0
        // SPDX-SnippetComment: Credit: https://github.com/apache/iceberg/blob/212aa894e919ff9fdf89160da4aadcbe6858ac01/core/src/main/java/org/apache/iceberg/TableMetadata.java#L1429-L1469
        let mut updates: Vec<_> = selection
            .refs
            .iter()
            .map(|ref_name| TableUpdate::RemoveSnapshotRef {
                ref_name: ref_name.clone(),
            })
            .collect();
        if !expired.is_empty() {
            updates.push(TableUpdate::RemoveSnapshots {
                snapshot_ids: expired.iter().copied().collect(),
            });
        }
        updates.extend(
            metadata
                .statistics
                .iter()
                .filter(|file| expired.contains(&file.snapshot_id))
                .map(|file| TableUpdate::RemoveStatistics {
                    snapshot_id: file.snapshot_id,
                }),
        );
        updates.extend(
            kept_statistics(metadata, expired)
                .into_iter()
                .map(|statistics| TableUpdate::SetStatistics { statistics }),
        );
        updates.extend(
            metadata
                .partition_statistics
                .iter()
                .filter(|file| expired.contains(&file.snapshot_id))
                .map(|file| TableUpdate::RemovePartitionStatistics {
                    snapshot_id: file.snapshot_id,
                }),
        );
        // SPDX-SnippetEnd
        if self.clean_expired_metadata {
            requirements.push(TableRequirement::CurrentSchemaIdMatch {
                current_schema_id: metadata.current_schema_id,
            });
            requirements.push(TableRequirement::DefaultSpecIdMatch {
                default_spec_id: metadata.default_spec_id,
            });
            updates.extend(
                self.unused_metadata(ctx, table_url, metadata, expired)
                    .await?,
            );
        }
        Ok(PreparedSnapshotOperation {
            requirements,
            changed: !updates.is_empty(),
            updates,
            staged: Default::default(),
            manifests: vec![],
            output: selection.snapshot_ids,
        })
    }

    /// The updates that remove the schemas and partition specs that no snapshot uses once the
    /// `expired` ones are gone, for `clean_expired_metadata`. The current schema and the
    /// default spec stay.
    async fn unused_metadata(
        &self,
        ctx: &TaskContext,
        table_url: &Url,
        metadata: &TableMetadata,
        expired: &BTreeSet<i64>,
    ) -> Result<Vec<TableUpdate>> {
        let retained = metadata
            .snapshots
            .iter()
            .filter(|snapshot| !expired.contains(&snapshot.snapshot_id))
            .collect::<Vec<_>>();
        let mut updates = vec![];
        // A snapshot that names no schema may be read with any of them.
        if retained.iter().all(|snapshot| snapshot.schema_id.is_some()) {
            let used = retained
                .iter()
                .filter_map(|snapshot| snapshot.schema_id)
                .chain([metadata.current_schema_id])
                .collect::<HashSet<_>>();
            let schema_ids = metadata
                .schemas
                .iter()
                .map(|schema| schema.schema_id())
                .filter(|id| !used.contains(id))
                .collect::<Vec<_>>();
            if !schema_ids.is_empty() {
                updates.push(TableUpdate::RemoveSchemas { schema_ids });
            }
        }
        let files = TableFiles::new(ctx, table_url, metadata, None)?;
        let manifests = files.snapshot_manifests(&retained, Missing::Fails).await?;
        // The specs of manifests that a snapshot names without a manifest list are unknown.
        if let Some(used) = manifests
            .iter()
            .map(|manifests| manifests.spec_ids.as_deref())
            .collect::<Option<Vec<_>>>()
        {
            let used = used
                .into_iter()
                .flatten()
                .copied()
                .chain([metadata.default_spec_id])
                .collect::<HashSet<_>>();
            let spec_ids = metadata
                .partition_specs
                .iter()
                .map(|spec| spec.spec_id())
                .filter(|id| !used.contains(id))
                .collect::<Vec<_>>();
            if !spec_ids.is_empty() {
                updates.push(TableUpdate::RemovePartitionSpecs { spec_ids });
            }
        }
        Ok(updates)
    }
}

/// The statistics that the branches of `metadata` keep once the `expired` snapshots are gone.
///
/// A branch's newest statistics are those of its nearest ancestor that has them. When that
/// ancestor expires, its entry moves to the oldest snapshot the branch keeps, so that a table
/// whose current snapshot is a compaction, which writes none, keeps the statistics of the appends
/// before it and later appends still merge into them. The moved entry counts the row changes of
/// the snapshots between, which its sketches do not reflect, and keeps the snapshot its sketches
/// were computed of in full.
fn kept_statistics(metadata: &TableMetadata, expired: &BTreeSet<i64>) -> Vec<StatisticsFile> {
    if expired.is_empty() {
        return vec![];
    }
    let snapshots: HashMap<i64, &Snapshot> = metadata
        .snapshots
        .iter()
        .map(|snapshot| (snapshot.snapshot_id, snapshot))
        .collect();
    let heads = metadata
        .refs
        .values()
        .filter(|reference| matches!(reference.retention, SnapshotRetention::Branch { .. }))
        .map(|reference| reference.snapshot_id)
        .chain(current_snapshot_id(metadata));
    let has_statistics: HashSet<_> = metadata.statistics.iter().map(|f| f.snapshot_id).collect();
    let mut kept: Vec<StatisticsFile> = vec![];
    for head in heads {
        // The oldest snapshot the branch keeps, before the first it loses.
        let mut oldest = None;
        let mut next = Some(head);
        for _ in 0..=snapshots.len() {
            let Some(snapshot) = next
                .filter(|id| !expired.contains(id))
                .and_then(|id| snapshots.get(&id))
            else {
                break;
            };
            if has_statistics.contains(&snapshot.snapshot_id) {
                oldest = None;
                break;
            }
            oldest = Some(snapshot.snapshot_id);
            next = snapshot.parent_snapshot_id;
        }
        let Some(target) = oldest else {
            continue;
        };
        if kept.iter().any(|moved| moved.snapshot_id == target) {
            continue;
        }
        let Some((file, changed)) = statistics_entry(metadata, target) else {
            continue;
        };
        let schema = |snapshot| {
            let id = snapshots.get(&snapshot)?.schema_id?;
            metadata
                .schemas
                .iter()
                .find(|schema| schema.schema_id() == id)
        };
        if metadata.schemas.len() > 1 {
            let Some((source, dest)) = schema(file.snapshot_id).zip(schema(target)) else {
                continue;
            };
            if source.schema_id() != dest.schema_id()
                && file.blob_metadata.iter().flat_map(|blob| blob.fields.iter().copied())
                    .chain(listed_column_groups(file).into_iter().flat_map(|(fields, _)| fields))
                    .any(|id| !matches!(source.field_by_id(id).zip(dest.field_by_id(id)), Some((a,b)) if a.field_type == b.field_type))
            {
                continue;
            }
        }
        let unreflected = file_unreflected_rows(file).saturating_add(changed);
        let base = file_base_snapshot_id(file);
        let mut moved = file.clone();
        moved.snapshot_id = target;
        for blob in &mut moved.blob_metadata {
            if blob.r#type != THETA_SKETCH_BLOB {
                continue;
            }
            blob.properties
                .insert(BASE_SNAPSHOT_ID.to_string(), base.to_string());
            if unreflected > 0 {
                blob.properties
                    .insert(UNREFLECTED_ROWS.to_string(), unreflected.to_string());
            } else {
                blob.properties.remove(UNREFLECTED_ROWS);
            }
        }
        kept.push(moved);
    }
    kept
}

/// The table's current snapshot, which metadata without one writes as -1 or leaves out.
fn current_snapshot_id(metadata: &TableMetadata) -> Option<i64> {
    metadata.current_snapshot_id.filter(|id| *id != -1)
}

/// Runs `expire_snapshots`: commits the removal of the snapshots and references the call
/// selects, then deletes the files that only they reached. Returns how many files of each
/// kind it deleted.
pub(super) async fn expire_snapshots(
    ctx: &TaskContext,
    table_url: &Url,
    table_properties: &[(String, String)],
    lakehouse_table: Option<&LakehouseExecutionContext>,
    invocation: &LakeProcedureInvocation,
) -> Result<RecordBatch> {
    let call = ExpireSnapshots::from_invocation(invocation)?;
    let (_, deleted) =
        execute_expire(ctx, table_url, table_properties, lakehouse_table, &call).await?;
    output(invocation.procedure.schema(), &deleted)
}

pub(super) async fn verify_expiry_predecessor(
    ctx: &TaskContext,
    table_url: &Url,
    base_location: Option<&str>,
    response: Option<&serde_json::Value>,
    updates: &[TableUpdate],
) -> Result<()> {
    let metadata = response.map_or(&serde_json::Value::Null, |response| &response["metadata"]);
    let Some(previous) = metadata["metadata-log"]
        .as_array()
        .and_then(|entries| entries.last())
        .and_then(|entry| entry["metadata-file"].as_str())
        .filter(|location| !location.is_empty())
    else {
        return exec_err!("Expiry committed but its predecessor is unknown; no files deleted");
    };
    let previous_url = crate::utils::parse_absolute_url(previous);
    if previous_url.is_none() && Some(previous) == base_location {
        return Ok(());
    }
    let same_scheme = |a: &str, b: &str| {
        a.eq_ignore_ascii_case(b)
            || !is_scoped_scheme(a)
                && !is_scoped_scheme(b)
                && canonical_store_scheme(a) == canonical_store_scheme(b)
    };
    let in_store = previous_url.is_some_and(|url| {
        url.query().is_none()
            && url.fragment().is_none()
            && url.authority() == table_url.authority()
            && same_scheme(url.scheme(), table_url.scheme())
    });
    if in_store
        && let Some((scheme, rest)) = previous.split_once(':')
        && let Some((base_scheme, base_rest)) = base_location.and_then(|base| base.split_once(':'))
        && rest == base_rest
        && same_scheme(scheme, base_scheme)
    {
        return Ok(());
    }
    if in_store
        && let Ok(store) = ctx.runtime_env().object_store_registry.get_store(table_url)
        && let Ok(bytes) = load_metadata_file_bytes(&store, previous).await
        && let Ok(before) = TableMetadata::from_json(&bytes)
    {
        let mut lost = vec![];
        for (name, reference) in before.refs {
            let removed = updates.iter().any(|update| {
                matches!(update, TableUpdate::RemoveSnapshotRef { ref_name } if ref_name == &name)
            });
            if !removed && metadata["refs"].get(&name).is_none() {
                lost.push(format!("{name} (snapshot {})", reference.snapshot_id));
            }
        }
        if !lost.is_empty() {
            lost.sort_unstable();
            return exec_err!(
                "Expiry committed over a concurrent catalog change and removed {}; no files deleted",
                lost.join(", ")
            );
        }
    }
    exec_err!("Expiry committed on an unverified predecessor; no files deleted")
}

pub(super) async fn copy_carried_statistics(
    store: &StoreContext,
    table_url: &Url,
    updates: &mut [TableUpdate],
    uploads: &mut UncommittedFiles,
) -> Result<()> {
    let store = store
        .clone()
        .restrict_to_store(store_scope(table_url.scheme(), table_url.authority()).into());
    for update in updates {
        let TableUpdate::SetStatistics { statistics } = update else {
            continue;
        };
        let source = store.metadata_object_path(&statistics.statistics_path)?;
        let name = format!(
            "metadata/{}-{}.stats",
            statistics.snapshot_id,
            uuid::Uuid::new_v4()
        );
        let location = absolute_location(table_url, &name);
        let dest = store.resolve_to_absolute_path(&location)?;
        uploads.copy(&store.base, source, dest).await?;
        statistics.statistics_path = location;
    }
    Ok(())
}

async fn execute_expire(
    ctx: &TaskContext,
    table_url: &Url,
    table_properties: &[(String, String)],
    lakehouse_table: Option<&LakehouseExecutionContext>,
    call: &ExpireSnapshots,
) -> Result<(usize, Vec<FileKind>)> {
    let uuid = load_current_metadata(ctx, table_url, table_properties, lakehouse_table)
        .await?
        .table_uuid;
    let committed = commit_prepared_operation(
        ctx,
        table_url,
        table_properties,
        lakehouse_table,
        true,
        uuid,
        (PublishDeadline::start(), Default::default()),
        |metadata| async move { call.prepare(ctx, table_url, &metadata).await },
    )
    .await?;
    let expired = committed.output;
    if expired.is_empty() {
        return Ok((0, vec![]));
    }
    let expired_count = expired.len();
    // From here on the snapshots are gone from the table. Whatever goes wrong only leaves
    // files behind, so it is logged and the call reports what it did delete.
    //
    // Do the manifest reachability scan and file deletes WITHOUT holding `commit_turn`, taking
    // `commit_turn` only briefly to recheck the current version before deleting. Lakeserve
    // writers always write new files at fresh UUID paths, and any concurrent commit that landed
    // during the reachability scan is caught by the brief recheck.
    let loaded =
        load_current_metadata_file(ctx, table_url, table_properties, lakehouse_table).await;
    let scan = match loaded {
        Ok((current_path, current)) => {
            unreachable_files_scan(ctx, table_url, &committed.base, &current, &expired)
                .await
                .map(|scan| (current_path, scan))
        }
        Err(error) => Err(error),
    };
    let (current_path, mut scan) = match scan {
        Ok(result) => result,
        Err(error) => {
            log::warn!(
                "expired {expired_count} snapshots of the Iceberg table at {table_url}, but none \
                 of their files is deleted: {error}",
            );
            return Ok((expired_count, vec![]));
        }
    };
    #[cfg(test)]
    tests::pause_after_reachability(ctx).await;
    if !scan.paths.is_empty() {
        let rechecked = {
            let _turn = commit_turn(ctx.session_config(), table_url.as_str()).await;
            load_current_metadata_file(ctx, table_url, table_properties, lakehouse_table).await
        };
        let recheck_result = match rechecked {
            Ok((recheck_path, recheck_meta)) => {
                if recheck_meta.table_uuid != committed.base.table_uuid
                    || recheck_meta.location != committed.base.location
                {
                    plan_err!("the table was replaced by another")
                } else if !gc_enabled(&recheck_meta) {
                    plan_err!("gc.enabled was set to false")
                } else if let Err(error) = check_unencrypted(&recheck_meta) {
                    Err(error)
                } else if recheck_path != current_path {
                    subtract_added_snapshots(
                        ctx,
                        table_url,
                        &committed.base,
                        &recheck_meta,
                        &mut scan,
                    )
                    .await
                } else {
                    Ok(())
                }
            }
            Err(error) => Err(error),
        };
        if let Err(error) = recheck_result {
            log::warn!(
                "expired {expired_count} snapshots of the Iceberg table at {table_url}, but none \
                 of their files is deleted after version recheck: {error}",
            );
            return Ok((expired_count, vec![]));
        }
        scan.paths
            .retain(|path, _| !uncommitted::is_in_flight(path));
    }
    let unreachable: Vec<(Path, FileKind)> = scan.paths.into_iter().collect();
    let store = ctx
        .runtime_env()
        .object_store_registry
        .get_store(table_url)
        .map_err(crate::utils::external_error)?;
    #[cfg(test)]
    tests::pause_before_delete(ctx).await;
    // Content files go first and manifest lists last, so that if the deletion stops halfway,
    // the files it leaves can still be found from the manifest lists that earlier metadata
    // versions name, as `DROP TABLE ... PURGE` finds them.
    let mut deleted = vec![];
    for phase in [
        &[
            FileKind::Data,
            FileKind::PositionDeletes,
            FileKind::EqualityDeletes,
        ][..],
        &[FileKind::Manifest],
        &[FileKind::ManifestList, FileKind::Statistics],
    ] {
        let paths = unreachable
            .iter()
            .filter(|(_, kind)| phase.contains(kind))
            .cloned()
            .collect();
        deleted.extend(
            delete_objects(&store, paths, call.delete_concurrency)
                .await
                .into_iter()
                .map(|(_, kind)| kind),
        );
    }
    Ok((expired_count, deleted))
}

struct UnreachableScan {
    paths: BTreeMap<Path, FileKind>,
    seen_snapshots: HashSet<i64>,
    seen_manifests: BTreeSet<String>,
}

/// Subtracts files referenced by snapshots added after the initial reachability read (plus any
/// newly added statistics files) without re-reading already inspected manifests.
async fn subtract_added_snapshots(
    ctx: &TaskContext,
    table_url: &Url,
    base: &TableMetadata,
    current: &TableMetadata,
    scan: &mut UnreachableScan,
) -> Result<()> {
    let files = Arc::new(TableFiles::new(ctx, table_url, current, Some(base))?);
    for statistics in statistics_files(current, |_| true) {
        for path in files.paths(statistics)? {
            scan.paths.remove(&path);
        }
    }
    let added_snapshots = current
        .snapshots
        .iter()
        .filter(|snapshot| scan.seen_snapshots.insert(snapshot.snapshot_id))
        .collect::<Vec<_>>();
    if added_snapshots.is_empty() {
        return Ok(());
    }
    let lists = files
        .snapshot_manifests(&added_snapshots, Missing::Fails)
        .await?;
    let mut new_manifests = BTreeSet::new();
    for snapshot in &lists {
        if let Some(list) = &snapshot.list {
            for path in files.paths(list)? {
                scan.paths.remove(&path);
            }
        }
        for manifest in &snapshot.manifests {
            for path in files.paths(manifest)? {
                scan.paths.remove(&path);
            }
            if scan.seen_manifests.insert(manifest.clone()) {
                new_manifests.insert(manifest.clone());
            }
        }
    }
    if !new_manifests.is_empty() && !scan.paths.is_empty() {
        let candidates = Arc::new(scan.paths.keys().cloned().collect::<HashSet<_>>());
        let named = {
            let files = Arc::clone(&files);
            let candidates = Arc::clone(&candidates);
            move |file: &str| {
                Ok(files
                    .paths(file)?
                    .iter()
                    .any(|path| candidates.contains(path)))
            }
        };
        for (_, file) in files
            .live_files(new_manifests, Missing::Fails, Some(Arc::new(named)))
            .await?
        {
            for path in files.paths(&file)? {
                scan.paths.remove(&path);
            }
        }
    }
    Ok(())
}

/// The files that the `expired` snapshots of `base` reached and that `current`, the
/// table's metadata after the expiry was committed, does not: what the expiry may delete.
///
/// Only the manifest lists of the expired snapshots and the manifests that no snapshot of
/// `current` names are read to find them. If those manifests name live files, every manifest
/// of `current` is read as well: a file that an expired snapshot's manifest names stays
/// while a manifest of a retained snapshot names it, whatever manifest that is.
///
/// A file whose location is in another store than the table's, or which the table's readers
/// could find at two paths, is never returned.
#[cfg(test)]
async fn unreachable_files(
    ctx: &TaskContext,
    table_url: &Url,
    base: &TableMetadata,
    current: &TableMetadata,
    expired: &BTreeSet<i64>,
) -> Result<Vec<(Path, FileKind)>> {
    Ok(
        unreachable_files_scan(ctx, table_url, base, current, expired)
            .await?
            .paths
            .into_iter()
            .collect(),
    )
}

async fn unreachable_files_scan(
    ctx: &TaskContext,
    table_url: &Url,
    base: &TableMetadata,
    current: &TableMetadata,
    expired: &BTreeSet<i64>,
) -> Result<UnreachableScan> {
    if current.table_uuid != base.table_uuid || current.location != base.location {
        return plan_err!("the table was replaced by another");
    }
    if !gc_enabled(current) {
        return plan_err!("gc.enabled was set to false");
    }
    check_unencrypted(current)?;
    let retained_ids = current
        .snapshots
        .iter()
        .map(|snapshot| snapshot.snapshot_id)
        .collect::<HashSet<_>>();
    let expired_snapshots = base
        .snapshots
        .iter()
        .filter(|snapshot| {
            expired.contains(&snapshot.snapshot_id) && !retained_ids.contains(&snapshot.snapshot_id)
        })
        .collect::<Vec<_>>();
    let files = Arc::new(TableFiles::new(ctx, table_url, current, Some(base))?);

    let retained_snapshots = current.snapshots.iter().collect::<Vec<_>>();
    let retained = files
        .snapshot_manifests(&retained_snapshots, Missing::Fails)
        .await?;
    let mut reachable = HashSet::new();
    let mut retained_manifests = BTreeSet::new();
    for snapshot in &retained {
        if let Some(list) = &snapshot.list {
            reachable.extend(files.paths(list)?);
        }
        for manifest in &snapshot.manifests {
            reachable.extend(files.paths(manifest)?);
            retained_manifests.insert(manifest.clone());
        }
    }
    for statistics in statistics_files(current, |_| true) {
        reachable.extend(files.paths(statistics)?);
    }

    let mut content = Candidates::default();
    for statistics in statistics_files(base, |snapshot_id| {
        expired.contains(&snapshot_id) && !retained_ids.contains(&snapshot_id)
    }) {
        content.add(&files, &reachable, FileKind::Statistics, statistics);
    }
    let mut candidates = Candidates::default();
    let mut manifests = BTreeSet::new();
    for snapshot in files
        .snapshot_manifests(&expired_snapshots, Missing::Skipped)
        .await?
    {
        // A list that could not be read stays: it is how its manifests can still be found.
        if let Some(list) = snapshot.list.filter(|_| snapshot.spec_ids.is_some()) {
            candidates.add(&files, &reachable, FileKind::ManifestList, &list);
        }
        for manifest in snapshot.manifests {
            if candidates.add(&files, &reachable, FileKind::Manifest, &manifest) {
                manifests.insert(manifest);
            }
        }
    }
    for (kind, file) in files.live_files(manifests, Missing::Skipped, None).await? {
        content.add(&files, &reachable, kind, &file);
    }
    if !content.paths.is_empty() {
        let candidates = Arc::new(content.paths.keys().cloned().collect::<HashSet<_>>());
        let named = {
            let files = Arc::clone(&files);
            let candidates = Arc::clone(&candidates);
            move |file: &str| {
                Ok(files
                    .paths(file)?
                    .iter()
                    .any(|path| candidates.contains(path)))
            }
        };
        for (_, file) in files
            .live_files(
                retained_manifests.clone(),
                Missing::Fails,
                Some(Arc::new(named)),
            )
            .await?
        {
            for path in files.paths(&file)? {
                content.paths.remove(&path);
            }
        }
    }
    candidates.paths.extend(content.paths);
    Ok(UnreachableScan {
        paths: candidates.paths.into_iter().collect(),
        seen_snapshots: retained_ids,
        seen_manifests: retained_manifests,
    })
}

/// The locations of the statistics and partition statistics files of the snapshots of
/// `metadata` that `of` selects.
pub(super) fn statistics_files(
    metadata: &TableMetadata,
    of: impl Fn(i64) -> bool,
) -> impl Iterator<Item = &str> {
    let statistics = metadata
        .statistics
        .iter()
        .map(|file| (file.snapshot_id, file.statistics_path.as_str()));
    let partition_statistics = metadata
        .partition_statistics
        .iter()
        .map(|file| (file.snapshot_id, file.statistics_path.as_str()));
    statistics
        .chain(partition_statistics)
        .filter(move |(snapshot_id, _)| of(*snapshot_id))
        .map(|(_, path)| path)
}

/// Files that an expiry may delete, by their object path.
#[derive(Default)]
struct Candidates {
    paths: HashMap<Path, FileKind>,
}

impl Candidates {
    /// Adds the file at `location` unless a path of it is `reachable`, and returns whether
    /// nothing reachable is at its paths. A file whose location has no single path in the
    /// table's store is never added.
    fn add(
        &mut self,
        files: &TableFiles,
        reachable: &HashSet<Path>,
        kind: FileKind,
        location: &str,
    ) -> bool {
        let paths = match files.paths(location) {
            Ok(paths) => paths,
            Err(error) => {
                log::warn!("the Iceberg file {location} is kept: {error}");
                return false;
            }
        };
        if paths.iter().any(|path| reachable.contains(path)) {
            return false;
        }
        match paths.as_slice() {
            [path] if files.in_table_store(location) => {
                self.paths.entry(path.clone()).or_insert(kind);
            }
            _ => log::warn!(
                "the Iceberg file {location} is kept: it is outside the table's store, or its \
                 location has more than one reading"
            ),
        }
        true
    }
}

/// The row that `expire_snapshots` returns: how many of the `deleted` files are of each kind.
fn output(schema: SchemaRef, deleted: &[FileKind]) -> Result<RecordBatch> {
    let count = |kind: FileKind| {
        let count = deleted.iter().filter(|deleted| **deleted == kind).count();
        Arc::new(Int64Array::from(vec![count as i64])) as _
    };
    Ok(RecordBatch::try_new(
        schema,
        vec![
            count(FileKind::Data),
            count(FileKind::PositionDeletes),
            count(FileKind::EqualityDeletes),
            count(FileKind::Manifest),
            count(FileKind::ManifestList),
            count(FileKind::Statistics),
        ],
    )?)
}
