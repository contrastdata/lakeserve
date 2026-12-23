//! The Iceberg writes among the appends that a server may buffer (see
//! [`lakeserve_logical_plan::append`]), and the ordinary insert plan that commits buffered rows.

use std::sync::Arc;

use datafusion::common::Result;
use datafusion::logical_expr::LogicalPlan;
use datafusion_expr::{Extension, UserDefinedLogicalNodeCore};
use lakeserve_common_datafusion::catalog::LakehouseFormat;
use lakeserve_common_datafusion::command::CommandOutput;
use lakeserve_logical_plan::append::{BufferableAppend, as_write};
use lakeserve_source::datasource::SinkMode;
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

/// The append that `plan` makes to an Iceberg table, if a server may buffer it.
pub fn bufferable_append(plan: &LogicalPlan) -> Option<BufferableAppend<'_>> {
    let node = as_write::<IcebergWriteNode>(plan)?;
    let options = node.options();
    let lakehouse_table = options.lakehouse_table.as_ref()?;
    let eligible = matches!(options.mode, SinkMode::Append)
        && lakehouse_table.format == LakehouseFormat::Iceberg
        && !options.defer_commit
        && options.planned_metadata_location.is_none()
        && options.target_file_size.is_none()
        && !options.preserve_input_partitions
        && options.bucket_by.is_none()
        && options.expected_table_uuid.is_none();
    if !eligible {
        return None;
    }
    BufferableAppend::new(
        node.inputs()[0],
        Some(lakehouse_table),
        &options.options,
        options.output,
    )
}

/// Plan a buffered append that returns its row count and snapshot ID. Check
/// `uuid` at planning and commit time. When writers share a snapshot, carry
/// forward the first writer's frequency sampling stride until the table has rows.
pub fn buffered_append(
    plan: LogicalPlan,
    uuid: Uuid,
    previous: Option<&StagedAppend>,
) -> Result<LogicalPlan> {
    let Some(write) = as_write::<IcebergWriteNode>(&plan) else {
        return Ok(plan);
    };
    let mut options = write.options().clone();
    options.output = CommandOutput::Appended;
    options.expected_table_uuid = Some(uuid);
    options.initial_frequency_stride = previous.and_then(StagedAppend::frequency_stride);
    Ok(LogicalPlan::Extension(Extension {
        node: Arc::new(IcebergWriteNode::new(
            Arc::new(write.inputs()[0].clone()),
            options,
        )?),
    }))
}

#[cfg(test)]
mod tests {
    use datafusion_expr::LogicalPlanBuilder;
    use lakeserve_source::datasource::OptionLayer;

    use super::*;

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
        target.schema_version = Some((Uuid::new_v4(), 0));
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
