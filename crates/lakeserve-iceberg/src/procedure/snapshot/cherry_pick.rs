//! `cherrypick_snapshot` and `publish_changes`: the changes of a snapshot that is not in the
//! table's history, such as one that write-audit-publish staged, become its current state.

use std::collections::HashSet;
use std::sync::Arc;

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::{DataFusionError, Result, plan_err};
use datafusion::execution::TaskContext;
use lakeserve_common_datafusion::catalog::{LakehouseExecutionContext, PublishDeadline};

use super::commit::commit_prepared_operation;
use super::operation::{
    PreparedSnapshotOperation, ancestor_chain, main_snapshot_id, prepare_main_reference_update,
    snapshot_change_batch,
};
use super::producer::{NextSnapshot, prepare_snapshot};
use crate::io::StoreContext;
use crate::operations::summary::{PUBLISHED_WAP_ID, SOURCE_SNAPSHOT_ID, WAP_ID};
use crate::operations::write::partition::build_partition_dir;
use crate::operations::{CommitBranch, SnapshotUpdateKind};
use crate::physical_plan::commit::validation::History;
use crate::spec::partition::UnboundPartitionSpec;
use crate::spec::{DataFile, Operation, Snapshot, TableMetadata};
use crate::utils::external_error;

/// The snapshot whose changes to apply.
pub(crate) enum CherryPick {
    Snapshot(i64),
    /// The one staged under this write-audit-publish id.
    Staged(String),
}

pub(crate) async fn cherry_pick(
    ctx: &TaskContext,
    table_url: &url::Url,
    table_properties: &[(String, String)],
    lakehouse_table: Option<&LakehouseExecutionContext>,
    pick: CherryPick,
    schema: SchemaRef,
) -> Result<RecordBatch> {
    let object_store = ctx
        .runtime_env()
        .object_store_registry
        .get_store(table_url)
        .map_err(external_error)?;
    let store = StoreContext::new(object_store, table_url)?;
    let committed = commit_prepared_operation(
        ctx,
        table_url,
        table_properties,
        lakehouse_table,
        false,
        None,
        (PublishDeadline::start(), Default::default()),
        |metadata| {
            let schema = Arc::clone(&schema);
            async {
                let metadata = metadata;
                pick.prepare(&store, table_url, &metadata, schema).await
            }
        },
    )
    .await?;
    Ok(committed.output)
}

fn wap_id(snapshot: &Snapshot) -> Option<&str> {
    summary_property(snapshot, WAP_ID)
}

fn summary_property<'a>(snapshot: &'a Snapshot, key: &str) -> Option<&'a str> {
    let value = snapshot.summary().additional_properties.get(key)?;
    (!value.is_empty()).then_some(value.as_str())
}

impl CherryPick {
    fn source<'a>(&self, metadata: &'a TableMetadata) -> Result<&'a Snapshot> {
        match self {
            Self::Snapshot(id) => metadata
                .snapshots
                .iter()
                .find(|snapshot| snapshot.snapshot_id() == *id)
                .ok_or_else(|| {
                    DataFusionError::Plan(format!("Cannot cherry-pick unknown snapshot ID: {id}"))
                }),
            Self::Staged(id) => {
                let mut staged =
                    (metadata.snapshots.iter()).filter(|snapshot| wap_id(snapshot) == Some(id));
                match (staged.next(), staged.next()) {
                    (Some(snapshot), None) => Ok(snapshot),
                    (None, _) => plan_err!("Cannot apply unknown WAP ID '{id}'"),
                    (Some(_), Some(_)) => plan_err!(
                        "Cannot apply non-unique WAP ID. Found multiple snapshots with WAP ID '{id}'"
                    ),
                }
            }
        }
    }

    /// Prepares the commit on `metadata`: `main` moves to the picked snapshot if that was made from
    /// the current one, or else gets a new snapshot with the same changes. As in Iceberg, only
    /// appends and replaced partitions can be applied to another state than they were made from.
    async fn prepare(
        &self,
        store: &StoreContext,
        table_url: &url::Url,
        metadata: &TableMetadata,
        schema: SchemaRef,
    ) -> Result<PreparedSnapshotOperation> {
        let source = self.source(metadata)?;
        let source_id = source.snapshot_id();
        let current = main_snapshot_id(metadata);
        let history = match current {
            Some(current) => ancestor_chain(metadata, current)?,
            None => vec![],
        };
        let wap_id = wap_id(source);
        if let Some(wap_id) = wap_id
            && history.iter().any(|snapshot| {
                [WAP_ID, PUBLISHED_WAP_ID]
                    .iter()
                    .any(|key| summary_property(snapshot, key) == Some(wap_id))
            })
        {
            return plan_err!(
                "Duplicate request to cherry pick wap id that was published already: {wap_id}"
            );
        }
        let output = |id| snapshot_change_batch(schema, Some(source_id), id, false);
        if source.parent_snapshot_id() == current {
            return prepare_main_reference_update(metadata, current, source_id, output(source_id)?);
        }
        if history
            .iter()
            .any(|snapshot| snapshot.snapshot_id() == source_id)
        {
            return plan_err!("Cannot cherrypick snapshot {source_id}: already an ancestor");
        }
        let source_name = source_id.to_string();
        if let Some(picked) = history.iter().find(|snapshot| {
            summary_property(snapshot, SOURCE_SNAPSHOT_ID) == Some(source_name.as_str())
        }) {
            return plan_err!(
                "Cannot cherrypick snapshot {source_id}: already picked to create ancestor {}",
                picked.snapshot_id()
            );
        }
        let replaces_partitions = match source.summary().operation {
            Operation::Append => false,
            Operation::Overwrite
                if summary_property(source, "replace-partitions") == Some("true") =>
            {
                true
            }
            _ => {
                return plan_err!(
                    "Cannot cherry-pick snapshot {source_id}: not append, dynamic overwrite, or fast-forward"
                );
            }
        };
        let changes = History::load(store, metadata, &[source]).await?;
        if replaces_partitions {
            validate_replaced_partitions(store, metadata, source, &history, &changes).await?;
        }
        // The rows are new to the table's current state, and get row ids as such.
        let added = changes
            .added_data_files
            .into_iter()
            .map(|file| DataFile {
                first_row_id: None,
                ..file
            })
            .collect();
        let removed = changes
            .deleted_data_files
            .into_iter()
            .map(|file| file.file_path)
            .collect();

        let mut branch =
            CommitBranch::default().with_summary_property(SOURCE_SNAPSHOT_ID, source_name);
        if let Some(wap_id) = wap_id {
            branch = branch.with_summary_property(PUBLISHED_WAP_ID, wap_id.to_string());
        }
        let next = NextSnapshot::new(store, table_url, metadata, branch)?;
        let producer = (next.producer(added)?)
            .with_removed_data_file_paths(removed)
            .mark_dynamic_partition_overwrite(replaces_partitions);
        let kind = if replaces_partitions {
            SnapshotUpdateKind::CopyOnWrite
        } else {
            SnapshotUpdateKind::FastAppend
        };
        prepare_snapshot(producer, kind, |id, _| output(id)).await
    }
}

/// Partitions can be replaced only if none has got files since the snapshot that `source` was made
/// from, which the table's current state must still descend from.
async fn validate_replaced_partitions(
    store: &StoreContext,
    metadata: &TableMetadata,
    source: &Snapshot,
    history: &[&Snapshot],
    changes: &History,
) -> Result<()> {
    let base = source.parent_snapshot_id();
    let since = match base {
        None => history,
        Some(base) => match history.iter().position(|s| s.snapshot_id() == base) {
            Some(position) => &history[..position],
            None => {
                return plan_err!(
                    "Cannot cherry-pick overwrite not based on an ancestor of the current state: {}",
                    source.snapshot_id()
                );
            }
        },
    };
    let replaced = (changes.added_data_files.iter())
        .map(|file| changes.keys.of(file))
        .collect::<HashSet<_>>();
    let committed = History::load(store, metadata, since).await?;
    match (committed.added_data_files.iter()).find(|file| replaced.contains(&changes.keys.of(file)))
    {
        Some(file) => plan_err!(
            "Cannot cherry-pick replace partitions with changed partition: {}",
            partition_name(metadata, file)?
        ),
        None => Ok(()),
    }
}

fn partition_name(metadata: &TableMetadata, file: &DataFile) -> Result<String> {
    let spec = (metadata.partition_specs.iter())
        .find(|spec| spec.spec_id() == file.partition_spec_id)
        .map(UnboundPartitionSpec::from);
    match (spec, metadata.current_schema()) {
        (Some(spec), Some(schema)) => {
            build_partition_dir(&spec, schema, &file.partition).map_err(DataFusionError::Execution)
        }
        _ => Ok(format!("{:?}", file.partition)),
    }
}
