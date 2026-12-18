use datafusion_common::{DataFusionError, Result, plan_err};
use lakeserve_catalog::error::CatalogError;
use lakeserve_catalog::lakehouse::{LakehouseCommitOutcome, LakehouseCommitRequest};
use lakeserve_catalog::manager::CatalogManager;
use lakeserve_catalog::provider::AlterTableOptions;
use lakeserve_common_datafusion::catalog::managed::{
    METADATA_LOCATION_UNDERSCORE_KEY, PREVIOUS_METADATA_LOCATION_KEY,
    existing_metadata_location_key,
};
use lakeserve_common_datafusion::catalog::{
    CommitAuthority, LakehouseExecutionContext, PublishDeadline, TableKind, TableStatus,
};
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;

use crate::lake_source::{
    catalog_managed_iceberg_from_properties, metadata_location_from_properties,
};
use crate::spec::catalog::TableUpdate;
use crate::spec::{TableMetadata, TableRequirement};
use crate::utils::external_error;

#[derive(Debug, Clone, Eq, PartialEq)]
pub(crate) enum CatalogCommitOutcome {
    Committed(CatalogCommittedTable),
    NotSupported,
    Conflict,
}

pub(crate) fn definitely_rejected(error: &DataFusionError) -> bool {
    matches!(error, DataFusionError::External(cause) if matches!(cause.downcast_ref::<CatalogError>(), Some(CatalogError::CommitRejected(_))))
}

/// Whether a catalog rejected a metadata location update because the location moved.
pub(crate) fn is_catalog_conflict(error: &DataFusionError) -> bool {
    matches!(
        error,
        DataFusionError::External(error)
            if matches!(error.downcast_ref::<CatalogError>(), Some(CatalogError::Conflict(_)))
    )
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub(crate) struct CatalogCommittedTable {
    metadata_location: Option<String>,
    payload: Option<serde_json::Value>,
}

impl CatalogCommittedTable {
    fn from_payload(payload: Option<serde_json::Value>) -> Self {
        let metadata_location = payload
            .as_ref()
            .and_then(|payload| payload.get("metadata-location"))
            .and_then(serde_json::Value::as_str)
            .map(ToString::to_string);
        Self {
            metadata_location,
            payload,
        }
    }

    pub(crate) fn metadata_location(&self) -> Option<&str> {
        self.metadata_location.as_deref()
    }

    pub(crate) fn payload(&self) -> Option<&serde_json::Value> {
        self.payload.as_ref()
    }
}

#[derive(Debug, Default)]
pub(crate) struct CatalogTableInfo {
    pub(crate) metadata_location: Option<String>,
    pub(crate) is_catalog_managed_iceberg_table: bool,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub(crate) enum IcebergCatalogCommitMode {
    Filesystem,
    MetadataLocationCas,
    CatalogCommit,
    CompatibilityCatalogCommit,
}

impl IcebergCatalogCommitMode {
    pub(crate) fn resolve(
        context: Option<&LakehouseExecutionContext>,
        catalog_table_info: &CatalogTableInfo,
        table_properties: &[(String, String)],
    ) -> Result<Self> {
        if let Some(context) = context {
            if matches!(context.commit, CommitAuthority::Filesystem)
                && catalog_table_info.is_catalog_managed_iceberg_table
            {
                return Ok(Self::MetadataLocationCas);
            }
            return match context.commit {
                CommitAuthority::IcebergMetadataLocationCas => Ok(Self::MetadataLocationCas),
                CommitAuthority::IcebergRestCommit | CommitAuthority::VersionedCatalogCommit => {
                    Ok(Self::CatalogCommit)
                }
                CommitAuthority::Filesystem => Ok(Self::Filesystem),
                CommitAuthority::ReadOnly => plan_err!(
                    "Iceberg metadata commit is forbidden by the resolved read-only catalog authority"
                ),
            };
        }

        if catalog_table_info.is_catalog_managed_iceberg_table
            || catalog_managed_iceberg_from_properties(table_properties)
        {
            Ok(Self::CompatibilityCatalogCommit)
        } else {
            Ok(Self::Filesystem)
        }
    }

    pub(crate) fn uses_catalog_metadata(self) -> bool {
        !matches!(self, Self::Filesystem)
    }

    pub(crate) fn uses_catalog_commit(self) -> bool {
        matches!(self, Self::CatalogCommit | Self::CompatibilityCatalogCommit)
    }

    pub(crate) fn uses_metadata_location_update(self) -> bool {
        matches!(
            self,
            Self::MetadataLocationCas | Self::CompatibilityCatalogCommit
        )
    }
}

pub(crate) struct IcebergCatalogCommitCoordinator<'a, C: SessionExtensionAccessor + ?Sized> {
    context: &'a C,
    catalog_table: &'a [String],
    metadata_location_only: bool,
}

impl<'a, C: SessionExtensionAccessor + ?Sized> IcebergCatalogCommitCoordinator<'a, C> {
    pub(crate) fn new(context: &'a C, catalog_table: &'a [String]) -> Self {
        Self {
            context,
            catalog_table,
            metadata_location_only: false,
        }
    }

    pub(crate) fn with_location_only(mut self) -> Self {
        self.metadata_location_only = true;
        self
    }

    pub(crate) async fn load_table_info(
        context: &C,
        catalog_table: &[String],
    ) -> Result<CatalogTableInfo> {
        let manager = match context.extension::<CatalogManager>() {
            Ok(manager) => manager,
            Err(err) => {
                log::debug!(
                    "Catalog manager unavailable while resolving Iceberg metadata location: {err}"
                );
                return Ok(CatalogTableInfo::default());
            }
        };
        match manager.get_table_for_commit(catalog_table).await {
            Ok(status) => Ok(catalog_table_info_from_status(&status)),
            Err(CatalogError::NotFound(_, _)) | Err(CatalogError::NotSupported(_)) => {
                Ok(CatalogTableInfo::default())
            }
            Err(err) => Err(external_error(err)),
        }
    }

    pub(crate) async fn load_metadata_location(
        context: &C,
        catalog_table: &[String],
    ) -> Result<Option<String>> {
        Ok(Self::load_table_info(context, catalog_table)
            .await?
            .metadata_location)
    }

    /// The metadata location the catalog records for the table now, or `None` if the catalog has
    /// no such table. Unlike [`Self::load_metadata_location`], an answer that does not tell the
    /// location, such as a catalog that cannot load tables for a commit, is an error.
    pub(crate) async fn load_current_metadata_location(
        context: &C,
        catalog_table: &[String],
    ) -> Result<Option<String>> {
        let manager = context.extension::<CatalogManager>()?;
        match manager.get_table_for_commit(catalog_table).await {
            Ok(status) => match catalog_table_info_from_status(&status).metadata_location {
                Some(location) => Ok(Some(location)),
                None => Err(DataFusionError::Execution(format!(
                    "the catalog records no metadata location for {}",
                    catalog_table.join(".")
                ))),
            },
            Err(CatalogError::NotFound(_, _)) => Ok(None),
            Err(err) => Err(external_error(err)),
        }
    }

    pub(crate) async fn commit(
        &self,
        lakehouse_table: &LakehouseExecutionContext,
        requirements: Vec<TableRequirement>,
        updates: Vec<TableUpdate>,
        expected_local_metadata_location: Option<String>,
        publish_deadline: PublishDeadline,
        submitted: &mut bool,
    ) -> Result<CatalogCommitOutcome> {
        let manager = self.context.extension::<CatalogManager>()?;
        let requirements = requirements
            .into_iter()
            .map(serde_json::to_value)
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(external_error)?;
        let updates = updates
            .into_iter()
            .map(serde_json::to_value)
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(external_error)?;
        let mut context = lakehouse_table.clone();
        context.publish_deadline = Some(publish_deadline);
        publish_deadline.check()?;
        match lakeserve_catalog::publication::track(
            submitted,
            manager.commit_lakehouse_table(
                self.catalog_table,
                LakehouseCommitRequest {
                    context,
                    format: "iceberg".to_string(),
                    expected_local_metadata_location,
                    metadata_location_only: self.metadata_location_only,
                    requirements,
                    updates,
                    payload: None,
                },
            ),
        )
        .await
        {
            Ok(outcome) => match outcome {
                LakehouseCommitOutcome::Committed { payload, .. } => Ok(
                    CatalogCommitOutcome::Committed(CatalogCommittedTable::from_payload(payload)),
                ),
                LakehouseCommitOutcome::Noop { .. } => Ok(CatalogCommitOutcome::Committed(
                    CatalogCommittedTable::from_payload(None),
                )),
                LakehouseCommitOutcome::RetryableConflict { message } => {
                    log::warn!("Iceberg catalog commit conflict: {message}");
                    Ok(CatalogCommitOutcome::Conflict)
                }
                LakehouseCommitOutcome::StateUnknown { message } => Err(DataFusionError::External(
                    Box::new(CatalogError::CommitStateUnknown(message.into())),
                )),
                LakehouseCommitOutcome::Rejected { message } => Err(DataFusionError::External(
                    Box::new(CatalogError::CommitRejected(message)),
                )),
            },
            Err(CatalogError::NotSupported(err) | CatalogError::UnsupportedCapability(err)) => {
                log::debug!("Iceberg catalog commit is not supported: {err}");
                Ok(CatalogCommitOutcome::NotSupported)
            }
            Err(CatalogError::Conflict(err)) => {
                log::warn!("Iceberg catalog commit conflict: {err}");
                Ok(CatalogCommitOutcome::Conflict)
            }
            Err(CatalogError::Unavailable(err)) => Err(DataFusionError::External(Box::new(
                lakeserve_common_datafusion::error::UnavailableError::new(err),
            ))),
            Err(err) => Err(external_error(err)),
        }
    }

    pub(crate) async fn update_metadata_location(
        &self,
        existing_properties: &[(String, String)],
        previous_metadata_location: Option<&str>,
        new_metadata_location: &str,
        publish_deadline: PublishDeadline,
        submitted: &mut bool,
    ) -> Result<()> {
        let manager = self.context.extension::<CatalogManager>()?;
        let options = metadata_location_update_options(
            existing_properties,
            previous_metadata_location,
            new_metadata_location,
            publish_deadline,
        );
        publish_deadline
            .check()
            .map_err(|error| external_error(CatalogError::CommitRejected(error.to_string())))?;
        lakeserve_catalog::publication::track(
            submitted,
            manager.alter_table(self.catalog_table, options),
        )
        .await
        .map_err(external_error)
    }

    pub(crate) async fn update_metadata_location_with_alter(
        &self,
        existing_properties: &[(String, String)],
        previous_metadata_location: &str,
        new_metadata_location: &str,
        changes: Vec<AlterTableOptions>,
        publish_deadline: PublishDeadline,
        submitted: &mut bool,
    ) -> Result<()> {
        let manager = self.context.extension::<CatalogManager>()?;
        let mut options = vec![metadata_location_update_options(
            existing_properties,
            Some(previous_metadata_location),
            new_metadata_location,
            publish_deadline,
        )];
        options.extend(changes);
        publish_deadline
            .check()
            .map_err(|error| external_error(CatalogError::CommitRejected(error.to_string())))?;
        lakeserve_catalog::publication::track(
            submitted,
            manager.alter_table_atomically(self.catalog_table, options),
        )
        .await
        .map_err(external_error)
    }
}

fn metadata_location_update_options(
    existing_properties: &[(String, String)],
    previous_metadata_location: Option<&str>,
    new_metadata_location: &str,
    publish_deadline: PublishDeadline,
) -> AlterTableOptions {
    let metadata_location_key = existing_metadata_location_key(existing_properties)
        .map(ToString::to_string)
        .unwrap_or_else(|| METADATA_LOCATION_UNDERSCORE_KEY.to_string());
    let mut properties = vec![(metadata_location_key, new_metadata_location.to_string())];
    if let Some(previous_metadata_location) = previous_metadata_location {
        properties.push((
            PREVIOUS_METADATA_LOCATION_KEY.to_string(),
            previous_metadata_location.to_string(),
        ));
    }
    AlterTableOptions::PublishMetadataLocation {
        properties,
        publish_deadline,
    }
}

pub(crate) fn catalog_table_info_from_status(status: &TableStatus) -> CatalogTableInfo {
    match &status.kind {
        TableKind::Table {
            format: _,
            properties,
            ..
        } => CatalogTableInfo {
            metadata_location: metadata_location_from_properties(properties),
            is_catalog_managed_iceberg_table: catalog_managed_iceberg_from_properties(properties),
        },
        _ => CatalogTableInfo::default(),
    }
}

pub(crate) fn catalog_requirements(
    table_meta: &TableMetadata,
    commit_requirements: &[TableRequirement],
    action_requirements: &[TableRequirement],
) -> Vec<TableRequirement> {
    let mut requirements = Vec::with_capacity(
        commit_requirements.len()
            + action_requirements.len()
            + usize::from(table_meta.table_uuid.is_some()),
    );
    requirements.extend_from_slice(commit_requirements);
    requirements.extend_from_slice(action_requirements);
    if let Some(uuid) = table_meta.table_uuid
        && !requirements
            .iter()
            .any(|requirement| matches!(requirement, TableRequirement::UuidMatch { uuid: u } if *u == uuid))
        {
            requirements.push(TableRequirement::UuidMatch { uuid });
        }
    requirements
}

#[cfg(test)]
mod tests {
    use super::*;

    fn iceberg_context(commit: CommitAuthority) -> LakehouseExecutionContext {
        let mut context = LakehouseExecutionContext::catalog_table_context(
            lakeserve_common_datafusion::catalog::CatalogProviderId("test".to_string()),
            vec![
                "test".to_string(),
                "default".to_string(),
                "items".to_string(),
            ],
            lakeserve_common_datafusion::catalog::CatalogTableIdentity {
                table_id: Some("items-id".to_string()),
                table_uri: Some("s3://bucket/items".to_string()),
            },
            lakeserve_common_datafusion::catalog::LakehouseOperation::Maintenance,
            lakeserve_common_datafusion::catalog::LakehouseFormat::Iceberg,
            lakeserve_common_datafusion::catalog::LakehouseAuthority::PathManaged,
            lakeserve_common_datafusion::catalog::ScanAuthority::ClientLakeSource,
        );
        context.commit = commit;
        context
    }

    #[test]
    fn committed_table_preserves_rest_commit_payload_metadata_location() {
        let payload = serde_json::json!({
            "metadata-location": "s3://bucket/table/metadata/00002-uuid.metadata.json",
            "metadata": {
                "table-uuid": "table-uuid"
            }
        });

        let committed = CatalogCommittedTable::from_payload(Some(payload.clone()));

        assert_eq!(
            committed.metadata_location(),
            Some("s3://bucket/table/metadata/00002-uuid.metadata.json")
        );
        assert_eq!(committed.payload(), Some(&payload));
    }

    #[test]
    fn read_only_commit_authority_never_falls_back_to_filesystem() -> Result<()> {
        let context = iceberg_context(CommitAuthority::ReadOnly);
        let Err(error) =
            IcebergCatalogCommitMode::resolve(Some(&context), &CatalogTableInfo::default(), &[])
        else {
            return plan_err!("read-only authority unexpectedly allowed metadata commit");
        };
        assert!(error.to_string().contains("read-only catalog authority"));
        Ok(())
    }
}
