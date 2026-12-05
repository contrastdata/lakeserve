//! A table's current snapshot as table maintenance reads it: every live data file with the
//! deletes that apply to it, and what the snapshot's manifest list says of its manifests.
//!
//! The files come from the scan planner, so that they are the files a rewrite of the same
//! snapshot would select from, counted as it counts them, and from the caches that scans and
//! commits of the server fill: reading a snapshot again decodes no manifest, and reading the
//! next one decodes the manifests that are new.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use datafusion::prelude::SessionContext;
use datafusion_common::{Result, plan_err};
use lakeserve_catalog::error::CatalogError;
use lakeserve_catalog::lakehouse::{
    BeginTableAccessRequest, ResolveLakehouseTableRequest, TableAccessPurpose,
};
use lakeserve_catalog::manager::CatalogManager;
use lakeserve_common_datafusion::catalog::{
    LakehouseFormat, LakehouseOperation, TableKind, TableStatus,
};
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
use lakeserve_source::datasource::{OptionLayer, SourceInfo};

use crate::lake_source::{IcebergReadPurpose, load_iceberg_read_table};
use crate::spec::{DataFile, ManifestContentType, TableMetadata};
use crate::utils::external_error;

/// A live data file of a snapshot.
#[derive(Debug, Clone)]
pub struct LiveDataFile {
    pub file: Arc<DataFile>,
    /// The sequence number of the snapshot that added the file's rows.
    pub data_sequence_number: i64,
    /// The delete files that apply to the file.
    pub delete_files: u64,
    /// The rows that the deletion vector or the position delete files of this file alone
    /// remove, as `rewrite_data_files` counts them for its `delete-ratio-threshold`.
    pub deleted_records: u64,
}

/// An Iceberg table at its current snapshot.
#[derive(Debug, Clone)]
pub struct LiveTable {
    /// The catalog, the levels of the database and the table, as the catalog names them.
    pub name: Vec<String>,
    pub metadata: Arc<TableMetadata>,
    pub data_files: Vec<LiveDataFile>,
    /// The delete files of the snapshot, whether or not they apply to a live data file.
    pub delete_files: u64,
    /// The manifests of the snapshot, and the bytes of their files.
    pub manifests: u64,
    pub manifest_bytes: u64,
}

/// An Iceberg table that a listing of its catalog found.
#[derive(Debug, Clone)]
pub struct ListedTable {
    /// The catalog, the levels of the database and the table, as the catalog names them.
    pub name: Vec<String>,
    /// The table's properties.
    pub properties: HashMap<String, String>,
}

/// The deepest database that [`list_iceberg_tables`] looks into.
const MAX_DATABASE_DEPTH: usize = 8;

/// Lists the Iceberg tables of every database of `catalog`, with their properties. A table
/// whose properties cannot be read is left out, with a warning.
pub async fn list_iceberg_tables(ctx: &SessionContext, catalog: &str) -> Result<Vec<ListedTable>> {
    let manager = ctx.extension::<CatalogManager>()?;
    let mut databases: Vec<Vec<String>> = vec![];
    let mut seen = HashSet::new();
    let mut pending = vec![vec![catalog.to_string()]];
    while let Some(prefix) = pending.pop() {
        let listed = match manager.list_databases(&prefix, None).await {
            Ok(listed) => listed,
            // A catalog whose databases do not nest, or a database dropped meanwhile.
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
            // A listing names tables. Their properties are in their metadata.
            let properties = if properties.is_empty() {
                match manager.get_table(&name).await {
                    Ok(TableStatus {
                        kind: TableKind::Table { properties, .. },
                        ..
                    }) => properties,
                    Ok(_) | Err(CatalogError::NotFound(..)) => continue,
                    Err(error) => {
                        log::warn!("cannot read the properties of {}: {error}", name.join("."));
                        continue;
                    }
                }
            } else {
                properties
            };
            tables.push(ListedTable {
                name,
                properties: properties.into_iter().collect(),
            });
        }
    }
    Ok(tables)
}

/// Reads the Iceberg table `table`, a name that resolves as in SQL against the session's
/// current catalog and database, from its catalog as a write does before it commits: not from
/// the table state that the server holds for reads. `None` when the catalog has no such
/// table, or has a view or a table of another format under the name.
pub async fn load_live_table(ctx: &SessionContext, table: &[String]) -> Result<Option<LiveTable>> {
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
        return Ok(None);
    };
    if !format.eq_ignore_ascii_case("iceberg") {
        return Ok(None);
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
        purpose: TableAccessPurpose::MetadataRead,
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
    let state = ctx.state();
    let (loaded, options) =
        load_iceberg_read_table(&state, info, IcebergReadPurpose::DataScan).await?;
    let metadata = loaded.shared_metadata();
    let mut live = LiveTable {
        name,
        metadata,
        data_files: vec![],
        delete_files: 0,
        manifests: 0,
        manifest_bytes: 0,
    };
    if live.metadata.current_snapshot().is_none() {
        return Ok(Some(live));
    }
    let scan = loaded.new_scan(&options)?;
    let tasks = scan.rewrite_candidates(&state, &[]).await?;
    live.data_files = tasks
        .iter()
        .map(|task| LiveDataFile {
            file: Arc::clone(&task.data_file),
            data_sequence_number: task.data_sequence_number,
            delete_files: task.delete_files() as u64,
            deleted_records: task.deleted_records(),
        })
        .collect();
    let Some(manifests) = scan.manifest_list(&state).await? else {
        return plan_err!(
            "the snapshot of {} has no manifest list",
            live.name.join(".")
        );
    };
    for manifest in manifests.entries() {
        live.manifests += 1;
        live.manifest_bytes += u64::try_from(manifest.manifest_length).unwrap_or(0);
        if manifest.content == ManifestContentType::Deletes {
            let files = manifest.added_files_count.unwrap_or(0)
                + manifest.existing_files_count.unwrap_or(0);
            live.delete_files += u64::try_from(files).unwrap_or(0);
        }
    }
    Ok(Some(live))
}
