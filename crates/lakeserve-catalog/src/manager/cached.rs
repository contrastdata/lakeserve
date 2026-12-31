//! The tables and views that a session asked to cache.
//!
//! The server decides by itself what it holds in memory, so that the request changes no read. It is
//! kept for `spark.catalog.isCached`.

use std::collections::HashSet;
use std::sync::MutexGuard;

use lakeserve_common_datafusion::catalog::TableStatus;

use crate::error::{CatalogError, CatalogResult};
use crate::manager::CatalogManager;

/// Tables and views by their catalog, database and name, in lower case.
pub(super) type CachedTables = HashSet<Vec<String>>;

fn key(table: TableStatus) -> Vec<String> {
    let TableStatus {
        catalog,
        database,
        name,
        kind: _,
    } = table;
    catalog
        .into_iter()
        .chain(database)
        .chain([name])
        .map(|part| part.to_lowercase())
        .collect()
}

impl CatalogManager {
    fn cached_tables(&self) -> CatalogResult<MutexGuard<'_, CachedTables>> {
        self.cached_tables
            .lock()
            .map_err(|e| CatalogError::Internal(e.to_string()))
    }

    pub async fn cache_table<T: AsRef<str>>(&self, table: &[T]) -> CatalogResult<()> {
        let table = key(self.get_table_or_view(table).await?);
        self.cached_tables()?.insert(table);
        Ok(())
    }

    pub async fn uncache_table<T: AsRef<str>>(&self, table: &[T]) -> CatalogResult<()> {
        let table = key(self.get_table_or_view(table).await?);
        self.cached_tables()?.remove(&table);
        Ok(())
    }

    pub async fn is_table_cached<T: AsRef<str>>(&self, table: &[T]) -> CatalogResult<bool> {
        let table = key(self.get_table_or_view(table).await?);
        Ok(self.cached_tables()?.contains(&table))
    }

    pub fn clear_cached_tables(&self) -> CatalogResult<()> {
        self.cached_tables()?.clear();
        Ok(())
    }

    /// Forgets a table that is about to be dropped. It looks the table up only if the session
    /// cached any.
    pub async fn forget_cached_table<T: AsRef<str>>(&self, table: &[T]) -> CatalogResult<()> {
        if self.cached_tables()?.is_empty() {
            return Ok(());
        }
        match self.uncache_table(table).await {
            Err(CatalogError::NotFound(_, _)) => Ok(()),
            result => result,
        }
    }
}
