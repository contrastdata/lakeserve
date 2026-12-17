//! Reads table metadata through the server's object stores to recover recorded schema casing
//! and warm manifests when catalog revalidation publishes a changed head.

use std::sync::Arc;

use datafusion::execution::object_store::ObjectStoreRegistry;
use lakeserve_catalog::error::{CatalogError, CatalogResult};
use lakeserve_common::storage_credentials::is_storage_option_key;
use lakeserve_iceberg::cache::IcebergMetadataCache;
use lakeserve_iceberg::spec::{FormatVersion, Schema};
use lakeserve_iceberg::table::load_table_metadata;
use lakeserve_iceberg::table::metadata_loader::metadata_location_to_object_path_string;
use lakeserve_iceberg::utils::{file_url_from_absolute_path, parse_absolute_url};

use crate::r#gen::{LoadTableResult, TableMetadata};

/// Reads tables' metadata files, each once, through the server's object stores.
pub struct TableMetadataFiles {
    /// Whether background catalog revalidation warms a changed snapshot.
    pub prefetch_on_refresh: bool,
    pub object_stores: Arc<dyn ObjectStoreRegistry>,
    pub cache: Arc<IcebergMetadataCache>,
}

impl std::fmt::Debug for TableMetadataFiles {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TableMetadataFiles").finish_non_exhaustive()
    }
}

fn current_manifest_list(metadata: &TableMetadata) -> Option<&str> {
    let id = metadata.current_snapshot_id?;
    metadata
        .snapshots
        .as_ref()?
        .iter()
        .rev()
        .find(|snapshot| snapshot.snapshot_id == id)
        .map(|snapshot| snapshot.manifest_list.as_str())
}

impl TableMetadataFiles {
    /// Schedule reads only after publication and only into the cache used by scans with
    /// the server's storage credentials.
    pub(crate) fn prefetch_changed_snapshot(
        &self,
        previous: &TableMetadata,
        result: &LoadTableResult,
    ) -> CatalogResult<()> {
        let metadata = &result.metadata;
        let Some(list) = current_manifest_list(metadata) else {
            return Ok(());
        };
        if (previous.location == metadata.location && current_manifest_list(previous) == Some(list))
            || result
                .storage_credentials
                .as_ref()
                .is_some_and(|items| !items.is_empty())
            || result
                .config
                .as_ref()
                .is_some_and(|config| config.keys().any(|key| is_storage_option_key(key)))
        {
            return Ok(());
        }
        let Some(location) = metadata.location.as_deref() else {
            return Ok(());
        };
        let url = parse_absolute_url(location)
            .or_else(|| file_url_from_absolute_path(location))
            .ok_or_else(|| {
                CatalogError::InvalidArgument("invalid Iceberg table location".into())
            })?;
        let store = self.object_stores.get_store(&url)?;
        let version = match metadata.format_version {
            1 => FormatVersion::V1,
            2 => FormatVersion::V2,
            3 => FormatVersion::V3,
            v => {
                return Err(CatalogError::NotSupported(format!(
                    "Iceberg format version {v}"
                )));
            }
        };
        let schemas = metadata
            .schemas
            .iter()
            .flatten()
            .cloned()
            .map(Schema::try_from)
            .collect::<CatalogResult<Vec<_>>>()?;
        self.cache.prefetch_refreshed_snapshot_with_schema(
            url,
            store,
            list,
            version,
            schemas.into(),
            metadata.current_schema_id,
        )?;
        Ok(())
    }

    /// Replaces the schemas of `metadata` with those of the metadata file at `location`; on a
    /// failure, the catalog's schemas stay.
    pub(crate) async fn apply(&self, location: &str, metadata: &mut TableMetadata) {
        if let Err(error) = self.try_apply(location, metadata).await {
            log::warn!("cannot read the schemas of Iceberg metadata file {location}: {error}");
        }
    }

    async fn try_apply(&self, location: &str, metadata: &mut TableMetadata) -> Result<(), String> {
        let recorded = self.load(location).await?;
        // The file is the table's metadata: its schemas replace the catalog's copy of them.
        metadata.schemas = Some(
            recorded
                .schemas
                .iter()
                .map(|schema| serde_json::to_value(schema).and_then(serde_json::from_value))
                .collect::<Result<_, _>>()
                .map_err(|error| error.to_string())?,
        );
        metadata.current_schema_id = Some(recorded.current_schema_id);
        Ok(())
    }

    pub(crate) async fn load(
        &self,
        location: &str,
    ) -> Result<Arc<lakeserve_iceberg::spec::TableMetadata>, String> {
        let url = url::Url::parse(location).map_err(|error| error.to_string())?;
        let store = self
            .object_stores
            .get_store(&url)
            .map_err(|error| error.to_string())?;
        let file = metadata_location_to_object_path_string(location).map_err(|e| e.to_string())?;
        load_table_metadata(&store, &self.cache, location, &file)
            .await
            .map_err(|error| error.to_string())
    }

    /// Applies the metadata file's schemas to a load result that has a metadata location.
    pub(crate) async fn apply_to_result(&self, result: &mut LoadTableResult) {
        if let Some(location) = result.metadata_location.clone() {
            self.apply(&location, &mut result.metadata).await;
        }
    }
}
