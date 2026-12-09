//! Iceberg tables as server subsystems find them through the session's catalogs, outside any
//! statement: the tables of a catalog, and one table's current metadata.

use std::collections::HashSet;

use datafusion::catalog::Session;
use datafusion::execution::TaskContext;
use datafusion::prelude::SessionContext;
use datafusion_common::Result;
use lakeserve_catalog::error::CatalogError;
use lakeserve_catalog::lakehouse::{
    BeginTableAccessRequest, ResolveLakehouseTableRequest, TableAccessPurpose,
};
use lakeserve_catalog::manager::CatalogManager;
use lakeserve_common_datafusion::catalog::{LakehouseFormat, LakehouseOperation, TableKind};
use lakeserve_common_datafusion::error::CommitValidationError;
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
use lakeserve_maintenance::is_maintained;
use lakeserve_source::datasource::{OptionLayer, SourceInfo};
use uuid::Uuid;

use crate::lake_source::{IcebergReadPurpose, load_iceberg_read_table};
use crate::spec::TableMetadata;
use crate::table::Table;
use crate::utils::external_error;

pub struct MaintenanceTarget(pub Uuid);

pub(crate) fn check_base(ctx: &TaskContext, meta: &TableMetadata, id: Option<Uuid>) -> Result<()> {
    let automatic = ctx.session_config().get_extension::<MaintenanceTarget>();
    if id.is_some_and(|id| meta.table_uuid != Some(id))
        || automatic
            .is_some_and(|t| meta.table_uuid != Some(t.0) || !is_maintained(&meta.properties))
    {
        let error = CommitValidationError("procedure target changed".into());
        return Err(external_error(error));
    }
    Ok(())
}

/// The deepest database that [`list_iceberg_tables`] looks into.
const MAX_DATABASE_DEPTH: usize = 8;

/// An Iceberg table that a listing of its catalog found.
#[derive(Debug, Clone)]
pub struct ListedTable {
    /// `[catalog, database..., table]`.
    pub name: Vec<String>,
    pub properties: Vec<(String, String)>,
}

/// Lists the Iceberg tables of every database of `catalog`, with the properties the catalog
/// lists them with.
pub async fn list_iceberg_tables(ctx: &SessionContext, catalog: &str) -> Result<Vec<ListedTable>> {
    let manager = ctx.extension::<CatalogManager>()?;
    let mut databases: Vec<Vec<String>> = vec![];
    let mut seen = HashSet::new();
    let mut pending = vec![vec![catalog.to_string()]];
    while let Some(prefix) = pending.pop() {
        let listed = match manager.list_databases(&prefix, None).await {
            Ok(listed) => listed,
            Err(_) if prefix.len() > 1 => continue,
            Err(error) => return Err(external_error(error)),
        };
        for database in listed {
            let mut name = vec![catalog.to_string()];
            name.extend(database.database);
            if name.len() > MAX_DATABASE_DEPTH + 1 || !seen.insert(name.clone()) {
                continue;
            }
            pending.push(name.clone());
            databases.push(name);
        }
    }
    let mut tables = vec![];
    for database in databases {
        let listed = match manager.list_tables(&database, None).await {
            Ok(listed) => listed,
            Err(CatalogError::NotFound(..)) => continue,
            Err(error) => return Err(external_error(error)),
        };
        for status in listed {
            let TableKind::Table {
                format, properties, ..
            } = status.kind
            else {
                continue;
            };
            if !format.eq_ignore_ascii_case("iceberg") {
                continue;
            }
            let mut name = database.clone();
            name.push(status.name);
            tables.push(ListedTable { name, properties });
        }
    }
    Ok(tables)
}

/// Loads the current metadata of the Iceberg table `table` (`[catalog, database..., table]`)
/// through its catalog, as a scan of it would: `None` if there is no such table or it is not
/// an Iceberg table.
pub async fn load_iceberg_table(ctx: &SessionContext, table: &[String]) -> Result<Option<Table>> {
    let manager = ctx.extension::<CatalogManager>()?;
    let status = match manager.get_table(table).await {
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
        return Ok(None);
    };
    let Some(location) = location.filter(|_| format.eq_ignore_ascii_case("iceberg")) else {
        return Ok(None);
    };
    let resolved = manager
        .resolve_lakehouse_table(
            table,
            ResolveLakehouseTableRequest {
                catalog_table: table.to_vec(),
                operation: LakehouseOperation::Read,
                requested_format: Some(LakehouseFormat::from_format_name(&format)),
                options: vec![],
            },
        )
        .await
        .map_err(external_error)?;
    let access = BeginTableAccessRequest {
        context: resolved.execution.clone(),
        purpose: TableAccessPurpose::MetadataRead,
    };
    let context = match manager.begin_table_access(table, access).await {
        Ok(session) => session.context,
        Err(CatalogError::NotSupported(_) | CatalogError::UnsupportedCapability(_)) => {
            resolved.execution
        }
        Err(error) => return Err(external_error(error)),
    };
    let info = SourceInfo {
        paths: vec![location],
        lakehouse_table: Some(context),
        schema: None,
        constraints: Default::default(),
        partition_by: vec![],
        bucket_by: None,
        sort_order: vec![],
        options: vec![OptionLayer::TablePropertyList { items: properties }],
        read_case_sensitive: false,
    };
    let state = ctx.state();
    let session: &dyn Session = &state;
    let (table, _) = load_iceberg_read_table(session, info, IcebergReadPurpose::DataScan).await?;
    Ok(Some(table))
}

impl MaintenanceTarget {
    pub async fn load(ctx: &SessionContext, name: &[String]) -> Result<Option<Self>> {
        let manager = ctx.extension::<CatalogManager>()?;
        manager.refresh_table(name).await.map_err(external_error)?;
        Ok(load_iceberg_table(ctx, name).await?.and_then(|table| {
            let meta = table.metadata();
            is_maintained(&meta.properties).then_some(Self(meta.table_uuid?))
        }))
    }
}
