//! The tables, views and queries that a session asked to cache.
//!
//! The server decides by itself what it holds in memory, so that the request changes no read. It is
//! kept for `spark.catalog.isCached` and `DataFrame.storageLevel`.

use std::collections::HashMap;
use std::sync::MutexGuard;

use lakeserve_common::spec::StorageLevel;
use lakeserve_common_datafusion::catalog::TableStatus;

use crate::error::{CatalogError, CatalogResult};
use crate::manager::CatalogManager;

/// What a session asked to cache, with the storage level that it asked for.
pub(super) type Cached = HashMap<CacheKey, StorageLevel>;

/// Something that a session can cache.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum CacheKey {
    /// A table or view by its catalog, database and name, in lower case.
    Table(Vec<String>),
    /// A query by the fingerprint of its rows.
    Query([u8; 16]),
}

impl From<TableStatus> for CacheKey {
    fn from(table: TableStatus) -> Self {
        let TableStatus {
            catalog,
            database,
            name,
            kind: _,
        } = table;
        let parts = catalog.into_iter().chain(database).chain([name]);
        Self::Table(parts.map(|part| part.to_lowercase()).collect())
    }
}

impl CatalogManager {
    fn cached(&self) -> CatalogResult<MutexGuard<'_, Cached>> {
        self.cached
            .lock()
            .map_err(|e| CatalogError::Internal(e.to_string()))
    }

    /// The key of a table or view, which must exist.
    pub async fn cache_key_of_table<T: AsRef<str>>(&self, table: &[T]) -> CatalogResult<CacheKey> {
        Ok(self.get_table_or_view(table).await?.into())
    }

    /// Caches at `level`, unless it is cached at another.
    pub fn cache(&self, key: CacheKey, level: StorageLevel) -> CatalogResult<()> {
        self.cached()?.entry(key).or_insert(level);
        Ok(())
    }

    pub fn uncache(&self, key: &CacheKey) -> CatalogResult<()> {
        self.cached()?.remove(key);
        Ok(())
    }

    /// The level at which something is cached, if it is.
    pub fn cached_level(&self, key: &CacheKey) -> CatalogResult<Option<StorageLevel>> {
        Ok(self.cached()?.get(key).cloned())
    }

    pub fn clear_cache(&self) -> CatalogResult<()> {
        self.cached()?.clear();
        Ok(())
    }

    /// Forgets a table that is about to be dropped. It looks the table up only if the session
    /// cached any.
    pub async fn forget_cached_table<T: AsRef<str>>(&self, table: &[T]) -> CatalogResult<()> {
        if self.cached()?.is_empty() {
            return Ok(());
        }
        match self.cache_key_of_table(table).await {
            Ok(key) => self.uncache(&key),
            Err(CatalogError::NotFound(_, _)) => Ok(()),
            Err(error) => Err(error),
        }
    }
}
