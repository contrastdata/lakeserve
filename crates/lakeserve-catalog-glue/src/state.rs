//! Glue tables held in the catalogs' shared table state (see [`lakeserve_catalog::table_state`]):
//! what a version of a Glue table is, and how one is fetched. Glue's table version, with the
//! metadata file the table points at, is the validator: an unchanged table needs no read of the
//! metadata file.

use std::sync::Arc;

use datafusion::execution::object_store::ObjectStoreRegistry;
use datafusion::object_store::ObjectStore;
use lakeserve_catalog::error::{CatalogError, CatalogObject, CatalogResult};
use lakeserve_catalog::table_state::{FetchError, Fetched, TableKey, TableVersion};
use lakeserve_iceberg::cache::IcebergMetadataCache;
use lakeserve_iceberg::spec::TableMetadata;
use lakeserve_iceberg::table::metadata_loader::metadata_location_to_object_path_string;
use lakeserve_iceberg::table::{load_present_table_metadata, load_table_metadata};
use lakeserve_iceberg::utils::{file_url_from_absolute_path, parse_absolute_url};

use crate::client::{GlueClient, GlueError, Table};
use crate::provider::{qualified, table_error};
use crate::table_input::{is_iceberg, metadata_location};

/// A Glue table's state: Glue's answer, the metadata file it points at, and that file's
/// metadata.
#[derive(Debug)]
pub(crate) struct HeldTable {
    pub glue: Table,
    pub location: String,
    pub metadata: Arc<TableMetadata>,
}

impl TableVersion for HeldTable {
    fn same_table(&self, other: &Self) -> bool {
        self.metadata.table_uuid == other.metadata.table_uuid
    }

    fn metadata_location(&self) -> Option<&str> {
        Some(&self.location)
    }

    fn follows(&self, location: &str) -> bool {
        self.metadata
            .metadata_log
            .iter()
            .any(|entry| entry.metadata_file == location)
    }

    fn sequence(&self) -> (Option<i64>, Option<i64>) {
        (
            Some(self.metadata.last_sequence_number),
            Some(self.metadata.last_updated_ms),
        )
    }

    fn contains_snapshot(&self, id: i64) -> bool {
        self.metadata.snapshots.iter().any(|s| s.snapshot_id == id)
    }
}

/// Warms the manifest list, and the manifests, of `next`'s current snapshot when a background
/// revalidation finds it changed from `previous`'s, as Iceberg catalogs do: the next query of
/// the table then finds them read.
pub(crate) fn prefetch_changed_snapshot(
    object_stores: &Arc<dyn ObjectStoreRegistry>,
    metadata_cache: &Arc<IcebergMetadataCache>,
    previous: &HeldTable,
    next: &HeldTable,
) -> CatalogResult<()> {
    let (previous, metadata) = (&previous.metadata, &next.metadata);
    let Some(list) = metadata.current_snapshot().map(|s| s.manifest_list()) else {
        return Ok(());
    };
    if previous.location == metadata.location
        && previous.current_snapshot().map(|s| s.manifest_list()) == Some(list)
    {
        return Ok(());
    }
    let url = parse_absolute_url(&metadata.location)
        .or_else(|| file_url_from_absolute_path(&metadata.location))
        .ok_or_else(|| CatalogError::InvalidArgument("invalid Iceberg table location".into()))?;
    let store = object_stores.get_store(&url)?;
    metadata_cache.prefetch_refreshed_snapshot_with_schema(
        url,
        store,
        list,
        metadata.format_version,
        metadata.schemas.clone().into(),
        Some(metadata.current_schema_id),
    )?;
    Ok(())
}

/// The key of a Glue table's held state.
pub(crate) fn table_key(database: &str, table: &str) -> TableKey {
    TableKey {
        namespace: database.to_string(),
        table: table.to_string(),
        data_access: None,
    }
}

/// What fetching a Glue table takes, to run in a background revalidation.
#[derive(Clone)]
pub(crate) struct Fetch {
    pub client: Arc<GlueClient>,
    /// Glue's answers of the last moment, which a commit swaps against.
    pub recent: moka::sync::Cache<(String, String), Table>,
    /// Tables Glue answered it does not have, within the last moment.
    pub absent: moka::sync::Cache<(String, String), ()>,
    pub object_stores: Arc<dyn ObjectStoreRegistry>,
    pub metadata_cache: Arc<IcebergMetadataCache>,
    pub database: String,
    pub table: String,
}

impl Fetch {
    /// The table as Glue has it now, or that it has not changed from the version `etag`
    /// names.
    pub async fn fetch(self, etag: Option<String>) -> Result<Fetched<HeldTable>, FetchError> {
        let (database, table) = (self.database.as_str(), self.table.as_str());
        let key = (self.database.clone(), self.table.clone());
        if self.absent.contains_key(&key) {
            return Err(FetchError::Gone(CatalogError::NotFound(
                CatalogObject::Table,
                qualified(database, table),
            )));
        }
        let glue = match self.client.get_table(database, table).await {
            Ok(glue) => glue,
            Err(e) => {
                if e.is_not_found() {
                    self.absent.insert(key, ());
                }
                return Err(fetch_error(database, table, e));
            }
        };
        self.recent.insert(key, glue.clone());
        // A table that is no longer an Iceberg table is gone for this catalog.
        let (glue, location) = iceberg_location(database, table, glue).map_err(FetchError::Gone)?;
        let validator = validator(&glue, &location);
        if etag.is_some() && etag == validator {
            return Ok(Fetched::NotModified);
        }
        let (store, file) =
            metadata_file(&self.object_stores, &location).map_err(FetchError::Failed)?;
        let metadata = load_present_table_metadata(&store, &self.metadata_cache, &location, &file)
            .await
            .map_err(|e| {
                FetchError::Unavailable(CatalogError::External(format!(
                    "cannot read {location}: {e}"
                )))
            })?
            // Glue points the table at a file that does not exist: that lasts until the table
            // is pointed elsewhere, so it is reported rather than covered by held state.
            .ok_or_else(|| {
                FetchError::Failed(CatalogError::External(format!(
                    "Glue table {} points at metadata file {location}, which does not exist",
                    qualified(database, table)
                )))
            })?;
        Ok(Fetched::Loaded {
            result: HeldTable {
                glue,
                location,
                metadata,
            },
            etag: validator,
        })
    }
}

/// What tells that a Glue table has not changed: its version, which Glue raises on every
/// update, and the metadata file it points at, since a table created again under the name
/// numbers its versions anew.
fn validator(glue: &Table, location: &str) -> Option<String> {
    glue.version_id
        .as_ref()
        .map(|version| format!("{version}\n{location}"))
}

/// Glue's error, classified for the held state: a table that is gone or no longer readable is
/// forgotten, and held state outlasts what a retry may cure.
fn fetch_error(database: &str, table: &str, error: GlueError) -> FetchError {
    let gone = error.is_not_found() || error.is("AccessDeniedException");
    let retryable = error.retryable();
    let error = table_error(database, table, error);
    if gone {
        FetchError::Gone(error)
    } else if retryable {
        FetchError::Unavailable(error)
    } else {
        FetchError::Failed(error)
    }
}

/// The metadata location of a Glue table that is an Iceberg table.
pub(crate) fn iceberg_location(
    database: &str,
    table: &str,
    glue: Table,
) -> CatalogResult<(Table, String)> {
    if !is_iceberg(&glue) {
        return Err(CatalogError::NotSupported(format!(
            "{} is not an Iceberg table",
            qualified(database, table)
        )));
    }
    let location = metadata_location(&glue)
        .ok_or_else(|| {
            CatalogError::External(format!(
                "Glue table {} has no metadata_location",
                qualified(database, table)
            ))
        })?
        .to_string();
    Ok((glue, location))
}

/// The store that holds the metadata file at `location`, and the file's path in it.
fn metadata_file(
    object_stores: &Arc<dyn ObjectStoreRegistry>,
    location: &str,
) -> CatalogResult<(Arc<dyn ObjectStore>, String)> {
    let url = url::Url::parse(location)
        .map_err(|e| CatalogError::External(format!("metadata location {location}: {e}")))?;
    let store = object_stores
        .get_store(&url)
        .map_err(|e| CatalogError::External(e.to_string()))?;
    let file = metadata_location_to_object_path_string(location)
        .map_err(|e| CatalogError::External(e.to_string()))?;
    Ok((store, file))
}

/// The metadata in the file at `location`.
pub(crate) async fn load_metadata(
    object_stores: &Arc<dyn ObjectStoreRegistry>,
    metadata_cache: &Arc<IcebergMetadataCache>,
    location: &str,
) -> CatalogResult<Arc<TableMetadata>> {
    let (store, file) = metadata_file(object_stores, location)?;
    load_table_metadata(&store, metadata_cache, location, &file)
        .await
        .map_err(|e| CatalogError::External(format!("cannot read {location}: {e}")))
}
