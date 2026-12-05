//! A catalog table as a writer outside SQL finds it before it writes.

use std::collections::HashMap;

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::prelude::SessionContext;
use datafusion_common::{Result, plan_err};
use lakeserve_catalog::error::CatalogError;
use lakeserve_catalog::lakehouse::{
    BeginTableAccessRequest, ResolveLakehouseTableRequest, TableAccessPurpose,
};
use lakeserve_catalog::manager::CatalogManager;
use lakeserve_common_datafusion::catalog::{LakehouseFormat, LakehouseOperation, TableKind};
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
use lakeserve_source::datasource::{OptionLayer, SourceInfo};
use uuid::Uuid;

use crate::lake_source::{IcebergReadPurpose, load_iceberg_read_table};
use crate::utils::external_error;

/// The state of an Iceberg table that a commit to it would build on.
#[derive(Clone, Debug)]
pub struct CurrentTable {
    /// The catalog, the levels of the database and the table, as the catalog names them.
    pub name: Vec<String>,
    pub uuid: Option<Uuid>,
    /// The table's schema as an `INSERT` into it takes its rows.
    pub schema: SchemaRef,
    pub properties: HashMap<String, String>,
}

/// Reads the Iceberg table `table`, a name that resolves as in SQL against the session's
/// current catalog and database, from its catalog as a write does before it commits: not from
/// the table state that the server holds for reads. `None` when the catalog has no such table.
pub async fn load_current_table(
    ctx: &SessionContext,
    table: &[String],
) -> Result<Option<CurrentTable>> {
    let manager = ctx.extension::<CatalogManager>()?;
    let status = match manager.get_table_for_commit(table).await {
        Ok(status) => status,
        Err(CatalogError::NotFound(..)) => return Ok(None),
        Err(error) => return Err(external_error(error)),
    };
    let TableKind::Table {
        location,
        format,
        properties,
        ..
    } = status.kind
    else {
        return plan_err!("{} is a view", table.join("."));
    };
    if !format.eq_ignore_ascii_case("iceberg") {
        return plan_err!(
            "{} is a {format} table, not an Iceberg table",
            table.join(".")
        );
    }
    let mut name: Vec<String> = status.catalog.into_iter().collect();
    name.extend(status.database);
    name.push(status.name);
    let resolved = manager
        .resolve_lakehouse_table(
            &name,
            ResolveLakehouseTableRequest {
                catalog_table: name.clone(),
                operation: LakehouseOperation::Read,
                requested_format: Some(LakehouseFormat::from_format_name(&format)),
                options: vec![],
            },
        )
        .await
        .map_err(external_error)?;
    let access = BeginTableAccessRequest {
        context: resolved.execution.clone(),
        purpose: TableAccessPurpose::DataWrite,
    };
    let context = match manager.begin_table_access(&name, access).await {
        Ok(session) => session.context,
        Err(CatalogError::NotSupported(_) | CatalogError::UnsupportedCapability(_)) => {
            resolved.execution
        }
        Err(error) => return Err(external_error(error)),
    };
    let info = SourceInfo {
        paths: location.into_iter().collect(),
        lakehouse_table: Some(context.for_operation(LakehouseOperation::WritePrecondition)),
        schema: None,
        constraints: Default::default(),
        partition_by: vec![],
        bucket_by: None,
        sort_order: vec![],
        options: vec![OptionLayer::TablePropertyList { items: properties }],
        read_case_sensitive: false,
    };
    let (loaded, options) =
        load_iceberg_read_table(&ctx.state(), info, IcebergReadPurpose::DataScan).await?;
    let metadata = loaded.metadata();
    Ok(Some(CurrentTable {
        name,
        uuid: metadata.table_uuid,
        schema: loaded.new_scan(&options)?.schema(),
        properties: metadata.properties.clone(),
    }))
}
