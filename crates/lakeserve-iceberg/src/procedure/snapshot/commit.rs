use std::future::Future;

use datafusion::arrow::array::RecordBatch;
use datafusion::common::{DataFusionError, Result, plan_err};
use datafusion::execution::TaskContext;
use lakeserve_catalog::error::CatalogError;
use lakeserve_catalog::lakehouse::LakehouseCapability;
use lakeserve_catalog::manager::CatalogManager;
use lakeserve_common_datafusion::catalog::{LakehouseExecutionContext, PublishDeadline};
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;

use super::operation::{PreparedSnapshotOperation, SnapshotOperation};
use crate::catalog_support::commit::{
    CatalogCommitOutcome, CatalogTableInfo, IcebergCatalogCommitCoordinator,
    IcebergCatalogCommitMode, catalog_requirements, is_catalog_conflict,
};
use crate::io::StoreContext;
use crate::lake_source::{
    catalog_managed_iceberg_from_properties, metadata_location_from_properties,
    resolve_iceberg_metadata_location,
};
use crate::operations::commit_retry::{CommitAttempts, CommitRetryPolicy, commit_turn};
use crate::operations::metadata_commit::{
    MetadataFileCommit, MetadataFileStyle, MetadataWriteOutcome, PreviousMetadataFile,
    apply_snapshot_updates, delete_removed_metadata_files,
};
use crate::operations::purge::is_not_found;
use crate::operations::write::uncommitted::UncommittedFiles;
use crate::spec::{TableMetadata, TableUpdate};
use crate::table::metadata_file_gone;
use crate::table::metadata_loader::{
    load_metadata_file_bytes, metadata_file_version_from_path,
    metadata_location_to_object_path_string,
};
use crate::utils::external_error;
use crate::utils::metadata::metadata_files_for_version;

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
    lakehouse_table: Option<&LakehouseExecutionContext>,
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
        (PublishDeadline::start(), UncommittedFiles::default()),
        |metadata| std::future::ready(operation.prepare(&metadata, output_schema.clone())),
    )
    .await?;
    Ok(committed.output)
}

/// Commits the changes `prepare` derives from the table's current metadata, preparing them
/// again from the metadata a concurrent commit leaves. Files staged by
/// `prepare` belong to that attempt. A known conflict discards only those
/// files and keeps the inputs staged before the first attempt.
pub(crate) async fn commit_prepared_operation<T, F, Fut>(
    ctx: &TaskContext,
    table_url: &url::Url,
    table_properties: &[(String, String)],
    lakehouse_table: Option<&LakehouseExecutionContext>,
    require_exact_base: bool,
    expected_uuid: Option<uuid::Uuid>,
    (deadline, mut uploads): (PublishDeadline, UncommittedFiles),
    mut prepare: F,
) -> Result<CommittedOperation<T>>
where
    F: FnMut(TableMetadata) -> Fut,
    Fut: Future<Output = Result<PreparedSnapshotOperation<T>>>,
{
    let deadline = lakehouse_table
        .and_then(|table| table.publish_deadline)
        .map_or(deadline, |existing| existing.min(deadline));
    let object_store = ctx
        .runtime_env()
        .object_store_registry
        .get_store(table_url)
        .map_err(external_error)?;
    let store_context = StoreContext::new(object_store.clone(), table_url)?
        .with_metadata_cache(crate::cache::IcebergMetadataCache::of(ctx.session_config()).ok());
    let catalog_table = lakehouse_table.map(|context| context.catalog_table().to_vec());

    let mut attempts = CommitRetryPolicy::default().start();
    loop {
        let turn = commit_turn(ctx.session_config(), table_url.as_str()).await;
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
            Err(error) if is_not_found(&error) => {
                drop(turn);
                if attempts.retry().await {
                    continue;
                }
                return Err(metadata_file_gone(
                    metadata_location.as_deref().unwrap_or(&metadata_file),
                ));
            }
            Err(error) => return Err(error),
        };
        let base = TableMetadata::from_json(&bytes).map_err(external_error)?;
        attempts.follow(
            CommitRetryPolicy::from_properties(&base.properties).map_err(DataFusionError::Plan)?,
        );
        crate::catalog_tables::check_base(ctx, &base, expected_uuid)?;
        let mut prepared = prepare(base.clone()).await?;
        if !prepared.changed {
            return Ok(CommittedOperation {
                base,
                output: prepared.output,
            });
        }

        let requirements = catalog_requirements(&base, &prepared.requirements, &[]);
        let checkpoint = uploads.checkpoint();
        uploads.append(prepared.staged);
        for (path, bytes) in &prepared.manifests {
            let path = object_store::path::Path::from(path.as_str());
            uploads
                .create(&store_context.prefixed, path, bytes.clone().into())
                .await?;
        }
        let use_metadata_location_fallback = commit_mode.uses_metadata_location_update();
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
            if require_exact_base
                && prepared
                    .updates
                    .iter()
                    .any(|update| matches!(update, TableUpdate::SetStatistics { .. }))
                && !ctx
                    .extension::<CatalogManager>()?
                    .has_lakehouse_capability(table, LakehouseCapability::ExactIcebergCommitBase)
                    .map_err(external_error)?
            {
                crate::procedure::expire_snapshots::copy_carried_statistics(
                    &store_context,
                    table_url,
                    &mut prepared.updates,
                    &mut uploads,
                )
                .await?;
            }
            let result = IcebergCatalogCommitCoordinator::new(ctx, table)
                .commit(
                    context,
                    requirements,
                    prepared.updates.clone(),
                    metadata_location.clone().filter(|_| require_exact_base),
                    deadline,
                    &mut uploads.submitted,
                )
                .await;
            if result
                .as_ref()
                .is_err_and(crate::catalog_support::commit::definitely_rejected)
            {
                uploads.submitted = false;
            }
            match result? {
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
                    if uploads.checkpoint() != 0
                        && upload_published(ctx, table, &store_context, &prepared.updates)
                            .await
                            .map_err(|error| {
                                external_error(CatalogError::CommitStateUnknown(
                                    format!(
                                        "cannot confirm a refused Iceberg procedure commit: {error}"
                                    )
                                    .into(),
                                ))
                            })?
                    {
                        if require_exact_base {
                            return plan_err!(
                                "Expiry may have committed on an unconfirmed predecessor; no files deleted"
                            );
                        }
                        return Ok(CommittedOperation {
                            base,
                            output: prepared.output,
                        });
                    }
                    uploads.submitted = false;
                    uploads.discard_after(checkpoint).await;
                    drop(turn);
                    if attempts.retry().await {
                        continue;
                    }
                    return Err(procedure_commit_conflict(&attempts));
                }
                CatalogCommitOutcome::NotSupported => {
                    uploads.submitted = false;
                    if commit_mode != IcebergCatalogCommitMode::CompatibilityCatalogCommit {
                        return plan_err!(
                            "Iceberg catalog commit is not supported by the resolved catalog authority"
                        );
                    }
                }
            }
        }

        let current_version = metadata_file_version_from_path(&metadata_file).unwrap_or(0);
        let next_version = current_version + 1;
        if !use_metadata_location_fallback {
            let existing = metadata_files_for_version(&store_context, next_version).await?;
            if !existing.is_empty() {
                uploads.discard_after(checkpoint).await;
                drop(turn);
                if attempts.retry().await {
                    continue;
                }
                return Err(procedure_commit_conflict(&attempts));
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
        deadline.check()?;
        uploads.submitted = !use_metadata_location_fallback;
        match prepared_metadata.write(&store_context).await? {
            MetadataWriteOutcome::Written => {
                if use_metadata_location_fallback {
                    let (store, path) = store_context.resolve(prepared_metadata.location())?;
                    uploads.push(store, path);
                }
                if let Ok(cache) = crate::cache::IcebergMetadataCache::of(ctx.session_config()) {
                    prepared_metadata.remember(&cache);
                }
            }
            MetadataWriteOutcome::Conflict => {
                uploads.submitted = false;
                uploads.discard_after(checkpoint).await;
                drop(turn);
                if attempts.retry().await {
                    continue;
                }
                return Err(procedure_commit_conflict(&attempts));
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
                    deadline,
                    &mut uploads.submitted,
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
                // A versioned pointer swap (e.g. Glue UpdateTable) can lose
                // to a concurrent append. Retry only if the catalog confirms
                // it did not publish. A lost reply must keep every upload.
                Err(error) if !uploads.submitted && is_catalog_conflict(&error) => {
                    uploads.discard_after(checkpoint).await;
                    drop(turn);
                    if attempts.retry().await {
                        continue;
                    }
                    return Err(procedure_commit_conflict(&attempts));
                }
                Err(error) => {
                    if crate::catalog_support::commit::definitely_rejected(&error) {
                        uploads.submitted = false;
                    }
                    return Err(error);
                }
            }
        }
        prepared_metadata.write_hint(&store_context).await;
        delete_removed_metadata_files(&object_store, &metadata, &removed_metadata_log).await;
        return Ok(CommittedOperation {
            base,
            output: prepared.output,
        });
    }
}

fn procedure_commit_conflict(attempts: &CommitAttempts) -> DataFusionError {
    DataFusionError::Execution(format!(
        "Iceberg procedure commit failed after {} attempts due to concurrent metadata updates",
        attempts.failed()
    ))
}

async fn upload_published(
    ctx: &TaskContext,
    table: &[String],
    store: &StoreContext,
    updates: &[TableUpdate],
) -> Result<bool> {
    let Some(location) =
        IcebergCatalogCommitCoordinator::load_current_metadata_location(ctx, table).await?
    else {
        return Ok(false);
    };
    let path = metadata_location_to_object_path_string(&location)?;
    let bytes = load_metadata_file_bytes(&store.base, &path).await?;
    let current = TableMetadata::from_json(&bytes).map_err(external_error)?;
    Ok(updates.iter().any(|update| match update {
        TableUpdate::SetStatistics { statistics } => current
            .statistics
            .iter()
            .any(|s| s.statistics_path == statistics.statistics_path),
        TableUpdate::AddSnapshot { snapshot } => current
            .snapshots
            .iter()
            .any(|s| s.snapshot_id() == snapshot.snapshot_id()),
        _ => false,
    }))
}

#[cfg(test)]
mod tests;
