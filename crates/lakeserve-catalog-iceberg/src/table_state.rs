//! Iceberg `loadTable` results held across queries in the catalogs' shared table state (see
//! [`lakeserve_catalog::table_state`]), revalidated with `If-None-Match` by REST catalogs and
//! by the metadata file's object tag by local ones.

use std::sync::Arc;

use lakeserve_catalog::error::CatalogResult;
use lakeserve_catalog::provider::Namespace;
use lakeserve_catalog::table_state::{self, TableVersion};
pub(crate) use lakeserve_catalog::table_state::{FetchError, TableKey, TableStateOptions};
use lakeserve_common_datafusion::catalog::TableStatus;

use crate::TableMetadataFiles;
use crate::r#gen::{LoadTableResult, TableMetadata};
use crate::provider::IcebergRestCatalogProvider;

pub(crate) type Fetched = table_state::Fetched<LoadTableResult>;
pub(crate) type TableStates = table_state::TableStates<LoadTableResult>;

/// Cache the status used by writes separately. A cache hit must not copy the
/// historical statistics JSON only to discard it before planning the insert.
#[derive(Clone)]
pub(crate) struct TableStatuses {
    display: table_state::TableStatuses<LoadTableResult>,
    commit: table_state::TableStatuses<LoadTableResult>,
}

impl TableStatuses {
    pub(crate) fn new(max_tables: u64) -> Self {
        Self {
            display: table_state::TableStatuses::new(max_tables),
            commit: table_state::TableStatuses::new(max_tables),
        }
    }

    pub(crate) fn get(
        &self,
        catalog: &str,
        database: &Namespace,
        table: &str,
        result: &Arc<LoadTableResult>,
        for_commit: bool,
    ) -> CatalogResult<TableStatus> {
        let cache = if for_commit {
            &self.commit
        } else {
            &self.display
        };
        cache.get(database, table, result, |result| {
            IcebergRestCatalogProvider::table_status(catalog, database, table, result, for_commit)
        })
    }
}

impl TableVersion for LoadTableResult {
    fn same_table(&self, other: &Self) -> bool {
        self.metadata.table_uuid == other.metadata.table_uuid
    }

    fn metadata_location(&self) -> Option<&str> {
        self.metadata_location.as_deref()
    }

    fn follows(&self, location: &str) -> bool {
        self.metadata
            .metadata_log
            .as_ref()
            .is_some_and(|log| log.0.iter().any(|entry| entry.metadata_file == location))
    }

    fn sequence(&self) -> (Option<i64>, Option<i64>) {
        (
            self.metadata.last_sequence_number,
            self.metadata.last_updated_ms,
        )
    }

    fn contains_snapshot(&self, id: i64) -> bool {
        self.metadata
            .snapshots
            .iter()
            .flatten()
            .rev()
            .any(|s| s.snapshot_id == id)
    }
}

/// Table state that warms the snapshot a background revalidation finds published, when
/// `files` asks for it.
pub(crate) fn table_states(
    options: TableStateOptions,
    files: Option<Arc<TableMetadataFiles>>,
) -> TableStates {
    let states = TableStates::new(options);
    match files.filter(|files| files.prefetch_on_refresh) {
        Some(files) => states.with_on_change(move |previous, next| {
            if let Err(error) = files.prefetch_changed_snapshot(&previous.metadata, next) {
                log::warn!("cannot warm refreshed Iceberg snapshot: {error}");
            }
        }),
        None => states,
    }
}

/// Holds the metadata a successful commit returned as fresh state, with what else the held
/// load result carries (its configuration and credentials), so that later queries see the
/// commit without a request. Without held state, nothing is held: the commit's answer lacks
/// what a load sends.
pub(crate) fn hold_commit(
    states: &TableStates,
    key: &TableKey,
    metadata_location: &str,
    metadata: &TableMetadata,
    etag: Option<String>,
) {
    states.committed(key, etag, |previous| {
        // Carry over the access state without cloning the previous snapshot history.
        let previous = previous?;
        Some(LoadTableResult {
            config: previous.config.clone(),
            storage_credentials: previous.storage_credentials.clone(),
            metadata_location: Some(metadata_location.to_string()),
            metadata: Box::new(metadata.clone()),
        })
    });
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests;
