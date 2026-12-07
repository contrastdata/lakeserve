//! Direct Iceberg table access for server subsystems (buffered ingest and background maintenance):
//! listing tables, loading current metadata and live scan tasks, and planning direct appends,
//! rewrites and snapshot expiry without SQL round-trips.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::execution::TaskContext;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::SessionContext;
use datafusion_common::{Result, plan_err};
use datafusion_expr::{Extension, LogicalPlan};
use lakeserve_catalog::error::CatalogError;
use lakeserve_catalog::lakehouse::{
    BeginTableAccessRequest, ResolveLakehouseTableRequest, TableAccessPurpose,
};
use lakeserve_catalog::manager::CatalogManager;
use lakeserve_common_datafusion::catalog::{
    LakehouseExecutionContext, LakehouseFormat, LakehouseOperation, TableKind, TableStatus,
};
use lakeserve_common_datafusion::command::CommandOutput;
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
use lakeserve_source::datasource::{OptionLayer, SinkMode, SourceInfo};
use url::Url;
use uuid::Uuid;

use crate::datasource::scan::{IcebergFileScanTask, IcebergScan};
use crate::lake_source::{IcebergLakeSource, IcebergReadPurpose, load_iceberg_read_table};
use crate::physical_plan::{IcebergCommitExec, PropertySwap};
pub use crate::procedure::expire_snapshots::{
    ExpireOutcome, count_expirable_snapshots, expire_snapshots_direct,
};
use crate::procedure::rewrite_data_files::{RewriteDataFilesNode, RewriteWrite};
use crate::procedure::table::load_current_metadata;
use crate::spec::{ManifestContentType, TableMetadata};
use crate::utils::external_error;
use crate::{IcebergWriteNode, IcebergWriteNodeOptions};

/// The state of an Iceberg table that an ingest commit would build on.
#[derive(Clone, Debug)]
pub struct CurrentTable {
    /// The catalog, the levels of the database and the table, as the catalog names them.
    pub name: Vec<String>,
    pub uuid: Option<Uuid>,
    /// The table's schema as an append into it takes its rows.
    pub schema: SchemaRef,
    pub properties: HashMap<String, String>,
}

/// An Iceberg table at its current snapshot, ready for maintenance policy assessment and direct
/// rewrite or snapshot expiry execution without re-parsing SQL or re-scanning manifests.
#[derive(Clone)]
pub struct LiveTable {
    pub name: Vec<String>,
    pub path: String,
    pub table_url: Url,
    pub table_properties: Vec<(String, String)>,
    pub lakehouse_table: LakehouseExecutionContext,
    pub metadata_location: String,
    pub metadata: Arc<TableMetadata>,
    pub scan: Option<Arc<IcebergScan>>,
    pub tasks: Vec<IcebergFileScanTask>,
    /// Delete files of the current snapshot, whether or not they apply to a live data file.
    pub delete_files: u64,
    pub manifests: u64,
    pub manifest_bytes: u64,
}

/// An Iceberg table that a listing of its catalog found.
#[derive(Debug, Clone)]
pub struct ListedTable {
    pub name: Vec<String>,
    pub properties: HashMap<String, String>,
}

struct ResolvedTable {
    name: Vec<String>,
    location: String,
    properties: Vec<(String, String)>,
    context: LakehouseExecutionContext,
}

/// Resolves `table` from the session's `CatalogManager` as a commit/maintenance caller sees it.
/// When `strict_format` is true, views and non-Iceberg tables return an error; otherwise `None`.
async fn resolve_table(
    ctx: &SessionContext,
    table: &[String],
    purpose: TableAccessPurpose,
    strict_format: bool,
) -> Result<Option<ResolvedTable>> {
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
        return if strict_format {
            plan_err!("{} is a view", table.join("."))
        } else {
            Ok(None)
        };
    };
    if !format.eq_ignore_ascii_case("iceberg") {
        return if strict_format {
            plan_err!(
                "{} is a {format} table, not an Iceberg table",
                table.join(".")
            )
        } else {
            Ok(None)
        };
    }
    let Some(location) = location else {
        return plan_err!("Iceberg table {} has no location", table.join("."));
    };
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
        purpose,
    };
    let context = match manager.begin_table_access(&name, access).await {
        Ok(session) => session.context,
        Err(CatalogError::NotSupported(_) | CatalogError::UnsupportedCapability(_)) => {
            resolved.execution
        }
        Err(error) => return Err(external_error(error)),
    };
    Ok(Some(ResolvedTable {
        name,
        location,
        properties,
        context,
    }))
}

fn read_source_info(resolved: &ResolvedTable) -> SourceInfo {
    SourceInfo {
        paths: vec![resolved.location.clone()],
        lakehouse_table: Some(
            resolved
                .context
                .clone()
                .for_operation(LakehouseOperation::WritePrecondition),
        ),
        schema: None,
        constraints: Default::default(),
        partition_by: vec![],
        bucket_by: None,
        sort_order: vec![],
        options: vec![OptionLayer::TablePropertyList {
            items: resolved.properties.clone(),
        }],
        read_case_sensitive: false,
    }
}

/// Reads the Iceberg table `table` from its catalog as a writer does before committing.
pub async fn load_current_table(
    ctx: &SessionContext,
    table: &[String],
) -> Result<Option<CurrentTable>> {
    let Some(resolved) = resolve_table(ctx, table, TableAccessPurpose::DataWrite, true).await?
    else {
        return Ok(None);
    };
    let (loaded, options) = load_iceberg_read_table(
        &ctx.state(),
        read_source_info(&resolved),
        IcebergReadPurpose::DataScan,
    )
    .await?;
    let metadata = loaded.metadata();
    Ok(Some(CurrentTable {
        name: resolved.name,
        uuid: metadata.table_uuid,
        schema: loaded.new_scan(&options)?.schema(),
        properties: metadata.properties.clone(),
    }))
}

/// Plans an Iceberg append directly from in-memory `RecordBatch`es (backed by `MemTable`, with
/// no Arrow IPC re-encoding) and attaches `swap` to the commit operator.
pub async fn plan_direct_append(
    ctx: &SessionContext,
    table: &[String],
    batches: Vec<RecordBatch>,
    swap: PropertySwap,
) -> Result<Arc<dyn ExecutionPlan>> {
    let Some(resolved) = resolve_table(ctx, table, TableAccessPurpose::DataWrite, true).await?
    else {
        return plan_err!("Iceberg table does not exist: {}", table.join("."));
    };
    let input = ctx.read_batches(batches)?.into_unoptimized_plan();
    let write_node = IcebergWriteNode::new(
        Arc::new(input),
        IcebergWriteNodeOptions {
            output: CommandOutput::Count,
            path: resolved.location,
            mode: SinkMode::Append,
            partition_by: vec![],
            bucket_by: None,
            sort_order: vec![],
            options: vec![OptionLayer::TablePropertyList {
                items: resolved.properties,
            }],
            lakehouse_table: Some(resolved.context.for_operation(LakehouseOperation::Write)),
            planned_metadata_location: None,
            defer_commit: false,
            target_file_size: None,
            preserve_input_partitions: false,
        },
    )?;
    let logical = LogicalPlan::Extension(Extension {
        node: Arc::new(write_node),
    });
    let plan = ctx.state().create_physical_plan(&logical).await?;
    let mut commits = 0;
    let plan = plan
        .transform_down(|node| {
            let Some(found) = node.downcast_ref::<IcebergCommitExec>() else {
                return Ok(Transformed::no(node));
            };
            commits += 1;
            let commit = found.clone().with_property_swap(Some(swap.clone()));
            Ok(Transformed::yes(Arc::new(commit) as Arc<dyn ExecutionPlan>))
        })?
        .data;
    match commits {
        1 => Ok(plan),
        _ => plan_err!(
            "direct Iceberg append to {} planned {commits} commit operators",
            resolved.name.join(".")
        ),
    }
}

/// The deepest database that [`list_iceberg_tables`] looks into.
const MAX_DATABASE_DEPTH: usize = 8;

/// Lists the Iceberg tables of every database of `catalog`, with their properties.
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

/// Reads the Iceberg table `table` at its current snapshot with its live data file scan tasks.
pub async fn load_live_table(ctx: &SessionContext, table: &[String]) -> Result<Option<LiveTable>> {
    let Some(resolved) = resolve_table(ctx, table, TableAccessPurpose::MetadataRead, false).await?
    else {
        return Ok(None);
    };
    let state = ctx.state();
    let table_url = IcebergLakeSource::parse_table_url(vec![resolved.location.clone()]).await?;
    let (loaded, options) = load_iceberg_read_table(
        &state,
        read_source_info(&resolved),
        IcebergReadPurpose::DataScan,
    )
    .await?;
    let metadata = loaded.shared_metadata();
    let metadata_location = loaded.metadata_location().to_string();
    let mut live = LiveTable {
        name: resolved.name,
        path: resolved.location,
        table_url,
        table_properties: resolved.properties,
        lakehouse_table: resolved.context.for_operation(LakehouseOperation::Write),
        metadata_location,
        metadata,
        scan: None,
        tasks: vec![],
        delete_files: 0,
        manifests: 0,
        manifest_bytes: 0,
    };
    if live.metadata.current_snapshot().is_none() {
        return Ok(Some(live));
    }
    let string_views = state
        .config()
        .options()
        .execution
        .parquet
        .schema_force_view_types;
    let scan = loaded.new_scan(&options)?.with_string_views(string_views);
    live.tasks = scan.rewrite_candidates(&state, &[]).await?;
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
    live.scan = Some(Arc::new(scan));
    Ok(Some(live))
}

/// Plans a direct data-file rewrite over an exact set of scan tasks from `live`, bypassing SQL
/// formatting, `WHERE` parsing and manifest re-scanning. Returns the physical plan and the
/// committed snapshot ID, or `None` if `tasks` is empty or the table has no current snapshot.
pub async fn plan_direct_rewrite(
    ctx: &SessionContext,
    live: &LiveTable,
    tasks: Vec<IcebergFileScanTask>,
    target_file_size: u64,
    min_file_size: u64,
    sort: bool,
    remove_dangling_deletes: bool,
) -> Result<Option<(Arc<dyn ExecutionPlan>, i64)>> {
    let (Some(scan), Some(snapshot)) = (&live.scan, live.metadata.current_snapshot()) else {
        return Ok(None);
    };
    if tasks.is_empty() {
        return Ok(None);
    }
    let sort_order = if sort {
        live.metadata
            .sort_orders
            .iter()
            .find(|order| {
                Some(order.order_id) == live.metadata.default_sort_order_id.map(i64::from)
            })
            .filter(|order| !order.is_unsorted())
            .cloned()
    } else {
        None
    };
    let target_file_size = target_file_size.max(2);
    let min_file_size = min_file_size.min(target_file_size - 1);
    let removed_data_file_paths = tasks
        .iter()
        .map(|task| task.data_file.file_path.clone())
        .collect();
    let snapshot_id = crate::utils::snapshot_id::generate_snapshot_id();
    let node = RewriteDataFilesNode::new(
        Arc::clone(scan),
        vec![tasks],
        RewriteWrite {
            path: live.path.clone(),
            options: vec![OptionLayer::TablePropertyList {
                items: live.table_properties.clone(),
            }],
            lakehouse_table: Some(live.lakehouse_table.clone()),
            metadata_location: live.metadata_location.clone(),
            target_file_size,
            min_file_size,
            sort_order,
            snapshot_id,
            starting_snapshot_id: snapshot.snapshot_id(),
            removed_data_file_paths,
            remove_dangling_deletes,
        },
    )?;
    let logical = LogicalPlan::Extension(Extension {
        node: Arc::new(node),
    });
    let plan = ctx.state().create_physical_plan(&logical).await?;
    Ok(Some((plan, snapshot_id)))
}

/// Reads how many data files and delete files a committed rewrite snapshot added/removed.
pub async fn rewrite_snapshot_counts(
    ctx: &TaskContext,
    live: &LiveTable,
    snapshot_id: i64,
) -> Result<(u64, u64)> {
    let metadata = load_current_metadata(
        ctx,
        &live.table_url,
        &live.table_properties,
        Some(&live.lakehouse_table),
    )
    .await?;
    let Some(snapshot) = metadata
        .snapshots
        .iter()
        .find(|snapshot| snapshot.snapshot_id() == snapshot_id)
    else {
        return Ok((0, 0));
    };
    let count = |key: &str| {
        snapshot
            .summary()
            .additional_properties
            .get(key)
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(0)
    };
    Ok((count("added-data-files"), count("removed-delete-files")))
}
