//! The new snapshots that procedures add to a table's `main` branch.

use datafusion::arrow::array::RecordBatch;
use datafusion::common::{DataFusionError, Result};

use super::operation::{PreparedSnapshotOperation, main_snapshot_id, snapshot};
use crate::io::StoreContext;
use crate::operations::snapshot::PreparedSnapshotCommit;
use crate::operations::{
    CommitBranch, CommitStatement, SnapshotProducer, SnapshotUpdateKind, Transaction,
};
use crate::spec::{DataFile, FormatVersion, PartitionSpec, TableMetadata};

/// What a snapshot that follows the current one of `metadata` is made from.
pub(super) struct NextSnapshot<'a> {
    store: &'a StoreContext,
    metadata: &'a TableMetadata,
    transaction: Transaction,
    branch: CommitBranch,
}

impl<'a> NextSnapshot<'a> {
    pub(super) fn new(
        store: &'a StoreContext,
        table_url: &url::Url,
        metadata: &'a TableMetadata,
        branch: CommitBranch,
    ) -> Result<Self> {
        let current = main_snapshot_id(metadata)
            .map(|id| snapshot(metadata, id).cloned())
            .transpose()?;
        Ok(Self {
            store,
            metadata,
            transaction: Transaction::new(
                table_url.to_string(),
                current,
                metadata.last_sequence_number,
            ),
            branch,
        })
    }

    pub(super) fn producer(&self, added: Vec<DataFile>) -> Result<SnapshotProducer<'_>> {
        let metadata = self.metadata;
        let schema = metadata.current_schema().ok_or_else(|| {
            DataFusionError::Plan("Iceberg table metadata has no current schema".to_string())
        })?;
        let spec = metadata
            .default_partition_spec()
            .cloned()
            .unwrap_or_else(PartitionSpec::unpartitioned_spec);
        let manifest_metadata =
            (self.transaction).default_manifest_metadata(schema, &spec, metadata.format_version);
        SnapshotProducer::new(
            &self.transaction,
            added,
            Some(self.store.clone()),
            Some(manifest_metadata),
        )
        .with_branch(self.branch.clone(), self.branch.reference(metadata)?)
        .with_partition_specs(metadata.partition_specs.clone())
        .with_row_lineage_start_row_id(
            (metadata.format_version >= FormatVersion::V3)
                .then(|| metadata.next_row_id.unwrap_or(0)),
        )
        .with_table_properties(&metadata.properties)
        .map_err(DataFusionError::Plan)
    }
}

/// Prepares the commit of the snapshot of `producer`. `output` makes the procedure's result from
/// the snapshot's ID and what was prepared.
pub(super) async fn prepare_snapshot(
    producer: SnapshotProducer<'_>,
    kind: SnapshotUpdateKind,
    output: impl FnOnce(i64, &PreparedSnapshotCommit) -> Result<RecordBatch>,
) -> Result<PreparedSnapshotOperation> {
    let snapshot_id = crate::utils::snapshot_id::generate_snapshot_id();
    let mut statement = CommitStatement::new(snapshot_id);
    let prepared = producer
        .prepare(kind, &mut statement)
        .await
        .map_err(DataFusionError::Execution)?;
    Ok(PreparedSnapshotOperation {
        requirements: prepared.action_commit().requirements().to_vec(),
        updates: prepared.action_commit().updates().to_vec(),
        staged: statement.hand_over(),
        manifests: vec![],
        output: output(snapshot_id, &prepared)?,
        changed: true,
    })
}
