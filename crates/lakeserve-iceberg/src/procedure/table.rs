use datafusion::common::{Result, plan_err};
use datafusion::execution::TaskContext;
use lakeserve_common_datafusion::catalog::LakehouseExecutionContext;
use lakeserve_source::datasource::{OptionLayer, SourceInfo};
use lakeserve_source::lakeprocedure::{
    LakeProcedureAccess, LakeProcedureCall, LakeProcedureExecutionTarget,
};
use serde::{Deserialize, Serialize};

use crate::catalog_support::commit::{CatalogTableInfo, IcebergCatalogCommitCoordinator};
use crate::lake_source::{
    IcebergLakeSource, catalog_managed_iceberg_from_properties, metadata_location_from_properties,
    resolve_iceberg_metadata_location, validate_iceberg_lakehouse_storage_access,
};
use crate::operations::purge::is_not_found;
use crate::spec::TableMetadata;
use crate::table::metadata_file_gone;
use crate::table::metadata_loader::{
    load_metadata_file_bytes, metadata_location_to_object_path_string,
};
use crate::utils::external_error;

/// How many times the table's current metadata is looked up when the file of the version found
/// is gone before it is read.
const CURRENT_METADATA_ATTEMPTS: usize = 3;

#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub(crate) struct ProcedureTable {
    pub(super) table_location: String,
    pub(super) table_properties: Vec<(String, String)>,
    pub(super) lakehouse_table: Option<LakehouseExecutionContext>,
}

impl ProcedureTable {
    pub(crate) async fn from_execution_target(
        target: LakeProcedureExecutionTarget,
    ) -> Result<Self> {
        let LakeProcedureExecutionTarget::Table(info) = target else {
            return plan_err!("Iceberg system procedures require a table target");
        };
        Self::from_source_info(*info).await
    }

    pub(super) async fn from_source_info(info: SourceInfo) -> Result<Self> {
        validate_iceberg_lakehouse_storage_access(info.lakehouse_table.as_ref())?;
        let table_location = match info.paths.as_slice() {
            [path] => path.clone(),
            paths => {
                return plan_err!(
                    "Iceberg table requires exactly one path, got {}",
                    paths.len()
                );
            }
        };
        IcebergLakeSource::parse_table_url(info.paths).await?;
        let table_properties = info
            .options
            .iter()
            .filter_map(|layer| match layer {
                OptionLayer::TablePropertyList { items } => Some(items.as_slice()),
                _ => None,
            })
            .flatten()
            .cloned()
            .collect();
        Ok(Self {
            table_location,
            table_properties,
            lakehouse_table: info.lakehouse_table,
        })
    }

    pub(crate) fn validate_for_call(&self, call: &LakeProcedureCall) -> Result<()> {
        call.validate()?;
        let Some(lakeserve_source::lakeprocedure::LakeProcedureTableTarget::Table { binding }) =
            call.target.as_ref()
        else {
            return plan_err!("Iceberg procedure table is missing its bound call target");
        };
        let Some(context) = self.lakehouse_table.as_ref() else {
            return plan_err!("Iceberg procedure table is missing its lakehouse context");
        };
        if !binding.matches_access_context(context) {
            return plan_err!("Iceberg procedure table does not match its bound call target");
        }
        if let Some(identity_location) = context.table_identity.table_uri.as_deref()
            && identity_location != self.table_location
        {
            return plan_err!(
                "Iceberg procedure table location does not match its bound table identity"
            );
        }
        validate_iceberg_lakehouse_storage_access(Some(context))
    }

    /// The table's name in its catalog and its location, if `call` is of a procedure that
    /// commits to the table: what the observers of the server's commits are told once it ran.
    pub(crate) fn observed_commit(
        &self,
        call: &LakeProcedureCall,
    ) -> Option<(Vec<String>, String)> {
        let procedure = &call.invocation.procedure;
        let commits = procedure.access == LakeProcedureAccess::MetadataCommit
            && !procedure.name.eq_ignore_ascii_case("remove_orphan_files");
        let table = self.lakehouse_table.as_ref()?.catalog_table().to_vec();
        commits.then(|| (table, self.table_location.clone()))
    }

    pub(crate) async fn table_url(&self) -> Result<url::Url> {
        IcebergLakeSource::parse_table_url(vec![self.table_location.clone()]).await
    }

    pub(crate) fn lakehouse_table(&self) -> Option<&LakehouseExecutionContext> {
        self.lakehouse_table.as_ref()
    }
}

pub(super) async fn load_current_metadata(
    ctx: &TaskContext,
    table_url: &url::Url,
    table_properties: &[(String, String)],
    lakehouse_table: Option<&LakehouseExecutionContext>,
) -> Result<TableMetadata> {
    load_current_metadata_file(ctx, table_url, table_properties, lakehouse_table)
        .await
        .map(|(_, metadata)| metadata)
}

/// The table's current metadata and the object path of the file it was read from.
pub(super) async fn load_current_metadata_file(
    ctx: &TaskContext,
    table_url: &url::Url,
    table_properties: &[(String, String)],
    lakehouse_table: Option<&LakehouseExecutionContext>,
) -> Result<(String, TableMetadata)> {
    let object_store = ctx
        .runtime_env()
        .object_store_registry
        .get_store(table_url)
        .map_err(external_error)?;
    let catalog_table = lakehouse_table.map(|context| context.catalog_table());
    let mut attempt = 1;
    loop {
        let catalog_info = match catalog_table {
            Some(table) => IcebergCatalogCommitCoordinator::load_table_info(ctx, table).await?,
            None => CatalogTableInfo::default(),
        };
        let recorded_metadata_location = catalog_info
            .metadata_location
            .or_else(|| metadata_location_from_properties(table_properties));
        let metadata_location = resolve_iceberg_metadata_location(
            lakehouse_table,
            recorded_metadata_location,
            catalog_info.is_catalog_managed_iceberg_table
                || catalog_managed_iceberg_from_properties(table_properties),
        )?;
        let metadata_file = match &metadata_location {
            Some(location) => metadata_location_to_object_path_string(location)?,
            None => crate::table::find_latest_metadata_file(&object_store, table_url).await?,
        };
        match load_metadata_file_bytes(&object_store, &metadata_file).await {
            Ok(bytes) => {
                let metadata = TableMetadata::from_json(&bytes).map_err(external_error)?;
                return Ok((metadata_file, metadata));
            }
            // Later commits replaced the version found and their clean-up deleted its file.
            Err(error) if is_not_found(&error) && attempt < CURRENT_METADATA_ATTEMPTS => {
                attempt += 1;
            }
            Err(error) if is_not_found(&error) => {
                return Err(metadata_file_gone(
                    metadata_location.as_deref().unwrap_or(&metadata_file),
                ));
            }
            Err(error) => return Err(error),
        }
    }
}
