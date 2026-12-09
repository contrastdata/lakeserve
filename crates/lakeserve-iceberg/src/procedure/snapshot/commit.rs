use std::future::Future;

use datafusion::arrow::array::RecordBatch;
use datafusion::common::{DataFusionError, Result, plan_err};
use datafusion::execution::TaskContext;
use lakeserve_catalog::manager::CatalogManager;
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
use object_store::ObjectStoreExt;

use super::operation::{PreparedSnapshotOperation, SnapshotOperation};
use crate::catalog_support::commit::{
    CatalogCommitOutcome, CatalogTableInfo, IcebergCatalogCommitCoordinator,
    IcebergCatalogCommitMode, catalog_requirements,
};
use crate::io::StoreContext;
use crate::lake_source::{
    catalog_managed_iceberg_from_properties, metadata_location_from_properties,
    resolve_iceberg_metadata_location,
};
use crate::operations::commit_retry::commit_turn;
use crate::operations::metadata_commit::{
    MetadataFileCommit, MetadataFileStyle, MetadataWriteOutcome, PreviousMetadataFile,
    apply_snapshot_updates, delete_removed_metadata_files,
};
use crate::operations::purge::is_not_found;
use crate::spec::{TableMetadata, TableUpdate};
use crate::table::metadata_file_gone;
use crate::table::metadata_loader::{
    load_metadata_file_bytes, metadata_file_version_from_path,
    metadata_location_to_object_path_string,
};
use crate::utils::external_error;
use crate::utils::metadata::metadata_files_for_version;

const MAX_PROCEDURE_COMMIT_RETRIES: usize = 5;

/// A procedure operation that the table's catalog or file system has published.
pub(crate) struct CommittedOperation<T> {
    /// The table metadata the published changes were prepared from.
    pub(crate) base: TableMetadata,
    pub(crate) output: T,
}

pub(crate) async fn commit_snapshot_operation(
    ctx: &TaskContext,
    table_url: &url::Url,
    table_properties: &[(String, String)],
    lakehouse_table: Option<&lakeserve_common_datafusion::catalog::LakehouseExecutionContext>,
    operation: SnapshotOperation,
    output_schema: datafusion::arrow::datatypes::SchemaRef,
) -> Result<RecordBatch> {
    let committed = commit_prepared_operation(
        ctx,
        table_url,
        table_properties,
        lakehouse_table,
        false,
        None,
        |metadata| std::future::ready(operation.prepare(&metadata, output_schema.clone())),
    )
    .await?;
    Ok(committed.output)
}

/// Commits the changes `prepare` derives from the table's current metadata, preparing them
/// again from the metadata a concurrent commit leaves.
pub(crate) async fn commit_prepared_operation<T, F, Fut>(
    ctx: &TaskContext,
    table_url: &url::Url,
    table_properties: &[(String, String)],
    lakehouse_table: Option<&lakeserve_common_datafusion::catalog::LakehouseExecutionContext>,
    require_exact_base: bool,
    expected_uuid: Option<uuid::Uuid>,
    mut prepare: F,
) -> Result<CommittedOperation<T>>
where
    F: FnMut(TableMetadata) -> Fut,
    Fut: Future<Output = Result<PreparedSnapshotOperation<T>>>,
{
    let object_store = ctx
        .runtime_env()
        .object_store_registry
        .get_store(table_url)
        .map_err(external_error)?;
    let store_context = StoreContext::new(object_store.clone(), table_url)?
        .with_metadata_cache(crate::cache::IcebergMetadataCache::of(ctx.session_config()).ok());
    let catalog_table = lakehouse_table.map(|context| context.catalog_table().to_vec());

    for attempt in 1..=MAX_PROCEDURE_COMMIT_RETRIES {
        let _turn = commit_turn(ctx.session_config(), table_url.as_str()).await;
        let catalog_info = match catalog_table.as_ref() {
            Some(table) => IcebergCatalogCommitCoordinator::load_table_info(ctx, table).await?,
            None => CatalogTableInfo::default(),
        };
        let commit_mode =
            IcebergCatalogCommitMode::resolve(lakehouse_table, &catalog_info, table_properties)?;
        let recorded_metadata_location = catalog_info
            .metadata_location
            .clone()
            .or_else(|| metadata_location_from_properties(table_properties));
        let metadata_location = resolve_iceberg_metadata_location(
            lakehouse_table,
            recorded_metadata_location.clone(),
            catalog_info.is_catalog_managed_iceberg_table
                || catalog_managed_iceberg_from_properties(table_properties),
        )?;
        let metadata_file = match metadata_location.as_deref() {
            Some(location) => metadata_location_to_object_path_string(location)?,
            None => crate::table::find_latest_metadata_file(&object_store, table_url).await?,
        };
        let bytes = match load_metadata_file_bytes(&object_store, &metadata_file).await {
            Ok(bytes) => bytes,
            // Later commits replaced the version found and their clean-up deleted its file.
            Err(error) if is_not_found(&error) && attempt < MAX_PROCEDURE_COMMIT_RETRIES => {
                continue;
            }
            Err(error) if is_not_found(&error) => {
                return Err(metadata_file_gone(
                    metadata_location.as_deref().unwrap_or(&metadata_file),
                ));
            }
            Err(error) => return Err(error),
        };
        let base = TableMetadata::from_json(&bytes).map_err(external_error)?;
        crate::catalog_tables::check_base(ctx, &base, expected_uuid)?;
        let prepared = prepare(base.clone()).await?;
        if !prepared.changed {
            return Ok(CommittedOperation {
                base,
                output: prepared.output,
            });
        }

        let requirements = catalog_requirements(&base, &prepared.requirements, &[]);
        for (path, bytes) in &prepared.manifests {
            store_context
                .prefixed
                .put_opts(
                    &object_store::path::Path::from(path.as_str()),
                    bytes.clone().into(),
                    object_store::PutOptions {
                        mode: object_store::PutMode::Create,
                        ..Default::default()
                    },
                )
                .await?;
        }
        let mut use_metadata_location_fallback = commit_mode.uses_metadata_location_update();
        if commit_mode.uses_catalog_commit() {
            let table = catalog_table.as_ref().ok_or_else(|| {
                DataFusionError::Internal(
                    "missing catalog table for Iceberg procedure commit".to_string(),
                )
            })?;
            let context = lakehouse_table.ok_or_else(|| {
                DataFusionError::Internal(
                    "missing lakehouse context for Iceberg procedure commit".to_string(),
                )
            })?;
            let mut updates = prepared.updates.clone();
            if require_exact_base
                && updates
                    .iter()
                    .any(|update| matches!(update, TableUpdate::SetStatistics { .. }))
                && !ctx
                    .extension::<CatalogManager>()?
                    .supports_exact_iceberg_commit_base(table)
                    .map_err(external_error)?
            {
                crate::procedure::expire_snapshots::copy_carried_statistics(
                    &store_context,
                    table_url,
                    &mut updates,
                )
                .await?
                .hand_on();
            }
            match IcebergCatalogCommitCoordinator::new(ctx, table)
                .commit(
                    context,
                    requirements,
                    updates,
                    metadata_location.clone().filter(|_| require_exact_base),
                )
                .await?
            {
                CatalogCommitOutcome::Committed(committed) => {
                    if require_exact_base {
                        crate::procedure::expire_snapshots::verify_expiry_predecessor(
                            ctx,
                            table_url,
                            metadata_location.as_deref(),
                            committed.payload(),
                            &prepared.updates,
                        )
                        .await?;
                    }
                    return Ok(CommittedOperation {
                        base,
                        output: prepared.output,
                    });
                }
                CatalogCommitOutcome::Conflict => {
                    remove_uncommitted_manifests(&store_context, &prepared.manifests).await?;
                    if attempt < MAX_PROCEDURE_COMMIT_RETRIES {
                        continue;
                    }
                    return Err(procedure_commit_conflict());
                }
                CatalogCommitOutcome::NotSupported
                    if matches!(
                        commit_mode,
                        IcebergCatalogCommitMode::CompatibilityCatalogCommit
                    ) =>
                {
                    use_metadata_location_fallback = true;
                }
                CatalogCommitOutcome::NotSupported => {
                    remove_uncommitted_manifests(&store_context, &prepared.manifests).await?;
                    return plan_err!(
                        "Iceberg catalog commit is not supported by the resolved catalog authority"
                    );
                }
            }
        }

        let current_version = metadata_file_version_from_path(&metadata_file).unwrap_or(0);
        let next_version = current_version + 1;
        if !use_metadata_location_fallback {
            let existing = metadata_files_for_version(&store_context, next_version).await?;
            if !existing.is_empty() {
                remove_uncommitted_manifests(&store_context, &prepared.manifests).await?;
                if attempt < MAX_PROCEDURE_COMMIT_RETRIES {
                    continue;
                }
                return Err(procedure_commit_conflict());
            }
        }
        let mut metadata = base.clone();
        let removed_metadata_log = apply_snapshot_updates(
            table_url,
            &mut metadata,
            &prepared.updates,
            metadata_location.as_deref().map_or(
                PreviousMetadataFile::ObjectPath(&metadata_file),
                PreviousMetadataFile::CatalogLocation,
            ),
        )?;
        let style = if use_metadata_location_fallback {
            MetadataFileStyle::Unique
        } else {
            MetadataFileStyle::Versioned
        };
        let prepared_metadata =
            MetadataFileCommit::prepare(table_url, &metadata, next_version, style)?;
        match prepared_metadata.write(&store_context).await? {
            MetadataWriteOutcome::Written => {
                if let Ok(cache) = crate::cache::IcebergMetadataCache::of(ctx.session_config()) {
                    prepared_metadata.remember(&cache);
                }
            }
            MetadataWriteOutcome::Conflict => {
                remove_uncommitted_manifests(&store_context, &prepared.manifests).await?;
                if attempt < MAX_PROCEDURE_COMMIT_RETRIES {
                    continue;
                }
                return Err(procedure_commit_conflict());
            }
        }
        if let Some(table) = catalog_table.as_ref()
            && (use_metadata_location_fallback
                || matches!(commit_mode, IcebergCatalogCommitMode::Filesystem))
        {
            let recorded = IcebergCatalogCommitCoordinator::new(ctx, table)
                .update_metadata_location(
                    table_properties,
                    recorded_metadata_location.as_deref(),
                    prepared_metadata.location(),
                )
                .await;
            match recorded {
                Ok(()) => {}
                // A path table's metadata directory made the commit current already: the
                // catalog only records it, and failing to must not report the procedure as
                // failed when it took effect.
                Err(error) if !use_metadata_location_fallback => log::warn!(
                    "committed {} but cannot record it in the catalog entry of {}: {error}",
                    prepared_metadata.location(),
                    table.join(".")
                ),
                Err(error) => return Err(error),
            }
        }
        prepared_metadata.write_hint(&store_context).await;
        delete_removed_metadata_files(&object_store, &metadata, &removed_metadata_log).await;
        return Ok(CommittedOperation {
            base,
            output: prepared.output,
        });
    }
    Err(procedure_commit_conflict())
}

fn procedure_commit_conflict() -> DataFusionError {
    DataFusionError::Execution(format!(
        "Iceberg procedure commit failed after {MAX_PROCEDURE_COMMIT_RETRIES} retries due to concurrent metadata updates"
    ))
}

async fn remove_uncommitted_manifests(
    store: &StoreContext,
    manifests: &[(String, Vec<u8>)],
) -> Result<()> {
    for (path, _) in manifests {
        match store
            .prefixed
            .delete(&object_store::path::Path::from(path.as_str()))
            .await
        {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
            Err(error) => return Err(error.into()),
        }
    }
    Ok(())
}
