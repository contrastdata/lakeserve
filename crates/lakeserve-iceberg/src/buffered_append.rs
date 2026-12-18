//! Appends that a server may buffer: an append into an existing Iceberg table of a catalog whose
//! rows come with the statement, as VALUES or a client's local relation, with no write options of
//! the statement but the table's location. A server that buffers them commits the rows of many
//! statements together, with an ordinary insert plan, once it knows the table by its UUID.

use std::sync::Arc;

use datafusion::common::Result;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::datasource::{MemTable, source_as_provider};
use datafusion::logical_expr::LogicalPlan;
use datafusion_expr::Extension;
use lakeserve_common_datafusion::catalog::{LakehouseExecutionContext, LakehouseFormat};
use lakeserve_common_datafusion::command::CommandOutput;
use lakeserve_logical_plan::barrier::BarrierNode;
use lakeserve_source::datasource::{OptionLayer, SinkMode};
use uuid::Uuid;

use crate::lake_source::IcebergWriteNode;
use crate::physical_plan::commit::commit_exec::StagedAppend;

/// A buffered append exhausted the table's conflict budget, and its snapshot is
/// known to be absent. Keep this distinct from a lost publication response.
/// Only the server answering the individual inserts can offer a client retry.
#[derive(Debug)]
pub struct CommitConflict(pub u32);

impl std::fmt::Display for CommitConflict {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Iceberg commit failed after {} attempts due to concurrent metadata updates",
            self.0
        )
    }
}

impl std::error::Error for CommitConflict {}

/// An append that a server may buffer.
#[derive(Debug, Clone)]
pub struct BufferableAppend<'a> {
    /// The table, as the statement named it.
    pub table: Vec<String>,
    pub version: (Uuid, i32),
    /// Properties of this table as resolved for the write, excluding client write options.
    pub properties: &'a [(String, String)],
    /// The statement's rows, cast and fitted to the table.
    pub input: Arc<LogicalPlan>,
    /// What the statement answers.
    pub output: CommandOutput,
}

/// The buffer runs in a server session and cannot carry a caller's storage
/// credentials from one job to another.
pub(crate) fn has_session_credentials(table: &LakehouseExecutionContext) -> bool {
    table.rest_session.as_ref().is_some_and(|session| {
        session.storage_credential_count > 0 || session.vended_credentials.get().is_some()
    })
}

/// The append that `plan` makes, if a server may buffer it.
pub fn bufferable_append(plan: &LogicalPlan) -> Option<BufferableAppend<'_>> {
    let node = iceberg_write(plan)?;
    let options = node.options();
    let lakehouse_table = options.lakehouse_table.as_ref()?;
    let version = lakehouse_table.iceberg_schema_version?;
    let eligible = matches!(options.mode, SinkMode::Append)
        && matches!(options.output, CommandOutput::Empty | CommandOutput::Count)
        && lakehouse_table.format == LakehouseFormat::Iceberg
        && !has_session_credentials(lakehouse_table)
        && !options.defer_commit
        && options.planned_metadata_location.is_none()
        && options.target_file_size.is_none()
        && !options.preserve_input_partitions
        && options.bucket_by.is_none()
        && options.expected_table_uuid.is_none()
        && options.options.iter().all(|layer| match layer {
            OptionLayer::TablePropertyList { .. } | OptionLayer::TableLocation { .. } => true,
            OptionLayer::OptionList { items } => items.iter().all(|(key, _)| key == "path"),
            _ => false,
        });
    let input = node_input(node);
    (eligible && rows_come_with_the_statement(&input)).then(|| BufferableAppend {
        table: lakehouse_table.catalog_table().to_vec(),
        version,
        properties: options
            .options
            .iter()
            .find_map(|layer| match layer {
                OptionLayer::TablePropertyList { items } => Some(items.as_slice()),
                _ => None,
            })
            .unwrap_or_default(),
        input,
        output: options.output,
    })
}

/// The Iceberg write that `plan` is, alone or behind a barrier with no preconditions.
fn iceberg_write(plan: &LogicalPlan) -> Option<&IcebergWriteNode> {
    let LogicalPlan::Extension(Extension { node }) = plan else {
        return None;
    };
    if let Some(barrier) = node.as_any().downcast_ref::<BarrierNode>() {
        return if barrier.preconditions().is_empty() {
            iceberg_write(barrier.plan())
        } else {
            None
        };
    }
    node.as_any().downcast_ref::<IcebergWriteNode>()
}

fn node_input(node: &IcebergWriteNode) -> Arc<LogicalPlan> {
    use datafusion_expr::UserDefinedLogicalNodeCore;
    Arc::new(node.inputs()[0].clone())
}

/// Whether every row of `plan` comes from the statement itself: its leaves, subqueries' included,
/// are VALUES, empty relations and tables held in memory, as a client's local relation is.
fn rows_come_with_the_statement(plan: &LogicalPlan) -> bool {
    let mut only_rows = true;
    let _ = plan.apply_with_subqueries(|node| {
        only_rows = match node {
            LogicalPlan::Values(_) | LogicalPlan::EmptyRelation(_) => true,
            LogicalPlan::TableScan(scan) => {
                scan.table_name
                    == datafusion_common::TableReference::bare(datafusion_expr::UNNAMED_TABLE)
                    && source_as_provider(&scan.source)
                        .is_ok_and(|provider| provider.is::<MemTable>())
            }
            LogicalPlan::Extension(_) => false,
            node => !node.inputs().is_empty(),
        };
        Ok(if only_rows {
            TreeNodeRecursion::Continue
        } else {
            TreeNodeRecursion::Stop
        })
    });
    only_rows
}

/// Plan a buffered append that returns its row count and snapshot ID. Check
/// `uuid` at planning and commit time. When writers share a snapshot, carry
/// forward the first writer's frequency sampling stride until the table has rows.
pub fn buffered_append(
    plan: LogicalPlan,
    uuid: Uuid,
    previous: Option<&StagedAppend>,
) -> Result<LogicalPlan> {
    let Some(write) = iceberg_write(&plan) else {
        return Ok(plan);
    };
    let mut options = write.options().clone();
    options.output = CommandOutput::Appended;
    options.expected_table_uuid = Some(uuid);
    options.initial_frequency_stride = previous.and_then(StagedAppend::frequency_stride);
    Ok(LogicalPlan::Extension(Extension {
        node: Arc::new(IcebergWriteNode::new(node_input(write), options)?),
    }))
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::datatypes::Schema;
    use datafusion::datasource::provider_as_source;
    use datafusion_expr::{LogicalPlanBuilder, UNNAMED_TABLE};

    use super::*;

    #[test]
    fn only_anonymous_client_relations_count_as_inline_rows() -> Result<()> {
        let source = provider_as_source(Arc::new(MemTable::try_new(
            Arc::new(Schema::empty()),
            vec![vec![]],
        )?));
        for (name, inline) in [(UNNAMED_TABLE, true), ("catalog_source", false)] {
            let plan = LogicalPlanBuilder::scan(name, Arc::clone(&source), None)?.build()?;
            assert_eq!(rows_come_with_the_statement(&plan), inline);
        }
        Ok(())
    }

    #[tokio::test]
    async fn a_table_with_session_storage_credentials_is_not_buffered() -> Result<()> {
        use datafusion::prelude::SessionContext;
        use lakeserve_common_datafusion::catalog::{
            CatalogProviderId, CatalogTableIdentity, IcebergRestTableSessionRef,
            LakehouseAuthority, LakehouseExecutionContext, LakehouseOperation, ScanAuthority,
        };
        use lakeserve_source::datasource::{DataSource, SinkInfo};

        let mut target = LakehouseExecutionContext::catalog_table_context(
            CatalogProviderId("rest".into()),
            vec!["t".into()],
            CatalogTableIdentity {
                table_id: None,
                table_uri: None,
            },
            LakehouseOperation::Write,
            LakehouseFormat::Iceberg,
            LakehouseAuthority::PathManaged,
            ScanAuthority::ClientLakeSource,
        );
        target.rest_session = Some(IcebergRestTableSessionRef {
            fingerprint: "session".into(),
            storage_credential_count: 1,
            scan_planning_mode: None,
            remote_signing_enabled: false,
            vended_credentials: Default::default(),
        });
        target.iceberg_schema_version = Some((Uuid::new_v4(), 0));
        let plan = crate::lake_source::IcebergLakeSource
            .create_writer(
                &SessionContext::new().state(),
                SinkInfo {
                    input: LogicalPlanBuilder::empty(true).build()?,
                    sql_insert: true,
                    mode: SinkMode::Append,
                    partition_by: vec![],
                    bucket_by: None,
                    sort_order: vec![],
                    options: vec![OptionLayer::OptionList {
                        items: vec![("path".into(), "file:///t".into())],
                    }],
                    lakehouse_table: Some(target),
                },
            )
            .await?;
        assert!(bufferable_append(&plan).is_none());
        Ok(())
    }
}
