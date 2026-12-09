//! Appends that a server may buffer: an append into an existing Iceberg table of a catalog whose
//! rows come with the statement, as VALUES or a client's local relation, with no write options of
//! the statement but the table's location. A server that buffers them commits the rows of many
//! statements together, with an ordinary insert plan, once it knows the table by its UUID.

use std::sync::Arc;

use datafusion::catalog::Session;
use datafusion::common::Result;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::datasource::{MemTable, source_as_provider};
use datafusion::logical_expr::LogicalPlan;
use datafusion_expr::Extension;
use lakeserve_common_datafusion::catalog::LakehouseFormat;
use lakeserve_common_datafusion::command::CommandOutput;
use lakeserve_logical_plan::barrier::BarrierNode;
use lakeserve_source::datasource::{OptionLayer, SinkMode};
use uuid::Uuid;

use crate::lake_source::{
    IcebergWriteNode, WriteTarget, catalog_managed_iceberg_from_options,
    metadata_location_from_options,
};
use crate::table::Table;

/// An append that a server may buffer.
#[derive(Debug, Clone)]
pub struct BufferableAppend {
    /// The table, as the statement named it.
    pub table: Vec<String>,
    /// The statement's rows, cast and fitted to the table.
    pub input: Arc<LogicalPlan>,
    /// What the statement answers.
    pub output: CommandOutput,
}

/// The append that `plan` makes, if a server may buffer it.
pub fn bufferable_append(plan: &LogicalPlan) -> Option<BufferableAppend> {
    let node = iceberg_write(plan)?;
    let options = node.options();
    let lakehouse_table = options.lakehouse_table.as_ref()?;
    let eligible = matches!(options.mode, SinkMode::Append)
        && matches!(options.output, CommandOutput::Empty | CommandOutput::Count)
        && lakehouse_table.format == LakehouseFormat::Iceberg
        && !lakehouse_table
            .rest_session
            .as_ref()
            .is_some_and(|session| {
                session.storage_credential_count > 0 || session.vended_credentials.get().is_some()
            })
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

/// The UUID of the table that `plan`, a bufferable append, goes to, as the table is now; `None`
/// if the table does not exist or has none.
pub async fn append_table_uuid(ctx: &dyn Session, plan: &LogicalPlan) -> Result<Option<Uuid>> {
    let Some(node) = iceberg_write(plan) else {
        return Ok(None);
    };
    let options = node.options();
    let target = WriteTarget::find(
        ctx,
        options.path.clone(),
        None,
        metadata_location_from_options(&options.options).as_deref(),
        catalog_managed_iceberg_from_options(&options.options),
        options.lakehouse_table.as_ref(),
    )
    .await?;
    let Ok(metadata_path) = target.metadata_path else {
        return Ok(None);
    };
    let table = Table::load_with_metadata_location(
        ctx.runtime_env().as_ref(),
        crate::cache::IcebergMetadataCache::of(ctx.config())?.as_ref(),
        target.table_url,
        Some(metadata_path),
    )
    .await?;
    Ok(table.metadata().table_uuid)
}

/// `plan`, a bufferable append, as the commit of buffered rows into the table with `uuid`: it
/// answers the rows it committed and the snapshot it added, and fails as if the table were not
/// found unless the table still has `uuid` when it is planned and when it commits.
pub fn buffered_append(plan: LogicalPlan, uuid: Uuid) -> Result<LogicalPlan> {
    let Some(write) = iceberg_write(&plan) else {
        return Ok(plan);
    };
    let mut options = write.options().clone();
    options.output = CommandOutput::Appended;
    options.expected_table_uuid = Some(uuid);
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
