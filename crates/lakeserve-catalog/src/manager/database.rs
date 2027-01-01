use std::sync::{Arc, PoisonError};

use lakeserve_common_datafusion::catalog::{DatabaseStatus, StoredFunction};
use tokio::time::Instant;

use crate::error::{CatalogError, CatalogResult};
use crate::manager::CatalogManager;
use crate::provider::{
    AlterDatabaseOptions, CreateDatabaseOptions, DropDatabaseOptions, Namespace,
};
use crate::utils::{match_pattern, quote_names_if_needed, quote_namespace_if_needed};

impl CatalogManager {
    pub fn default_database(&self) -> CatalogResult<Namespace> {
        Ok(self.state()?.default_database.clone())
    }

    /// Sets the default database for the current session.
    /// An error is returned if the database does not exist in the default catalog.
    /// Even if this succeeds, the default database may still become invalid if the database is
    /// dropped externally. Subsequent calls that refer to it then return an error.
    pub async fn set_default_database<T: Into<Arc<str>>>(
        &self,
        database: Vec<T>,
    ) -> CatalogResult<()> {
        let database: Namespace = database.try_into()?;
        // The state is locked twice, first to get the default catalog provider,
        // and then to set the default database.
        // We do not hold the lock while validating the existence of the default database
        // via an async method call to the catalog provider.
        // This logic is not atomic, but it is acceptable since the database may be
        // modified externally anyway.
        // (We do not use the Tokio mutex since the ability to hold the lock
        // across await points is mostly not needed for the catalog manager.)
        //
        // We could have set the default database without validating its existence,
        // since subsequent calls that refer to the default database will report the error
        // anyway if the database does not exist. But Spark detects a non-existing default
        // database immediately, and so does this.
        let provider = {
            let state = self.state()?;
            let default_catalog = state.default_catalog.clone();
            state.get_catalog(&default_catalog)?
        };
        let _ = provider.get_database(&database).await?;
        self.state()?.default_database = database;
        Ok(())
    }

    pub async fn get_database<T: AsRef<str>>(
        &self,
        database: &[T],
    ) -> CatalogResult<DatabaseStatus> {
        let (provider, database) = self.resolve_database(database)?;
        provider.get_database(&database).await
    }

    /// Gets the database status for a given qualifier.
    /// The qualifier is the table name parts except the last part (the table name itself).
    /// If the qualifier is empty, the default database is used.
    pub async fn get_database_by_qualifier<T: AsRef<str>>(
        &self,
        qualifier: &[T],
    ) -> CatalogResult<DatabaseStatus> {
        let (provider, database) = self.resolve_database_by_qualifier(qualifier)?;
        provider.get_database(&database).await
    }

    pub async fn list_databases<T: AsRef<str>>(
        &self,
        qualifier: &[T],
        pattern: Option<&str>,
    ) -> CatalogResult<Vec<DatabaseStatus>> {
        let (provider, prefix) = self.resolve_optional_database(qualifier)?;
        Ok(provider
            .list_databases(prefix.as_ref())
            .await?
            .into_iter()
            .filter(|x| match_pattern(quote_names_if_needed(&x.database).as_str(), pattern))
            .collect())
    }

    pub async fn create_database<T: AsRef<str>>(
        &self,
        database: &[T],
        options: CreateDatabaseOptions,
    ) -> CatalogResult<DatabaseStatus> {
        // TODO: Add options["owner"] = current user name
        //  https://github.com/apache/spark/blob/3d18fe1927f140b7f2429c7b88e5156a6e9155d7/core/src/main/scala/org/apache/spark/util/Utils.scala#L2429-L2443
        let (provider, database) = self.resolve_database(database)?;
        provider.create_database(&database, options).await
    }

    pub async fn alter_database<T: AsRef<str>>(
        &self,
        database: &[T],
        options: AlterDatabaseOptions,
    ) -> CatalogResult<()> {
        let (provider, database) = self.resolve_database(database)?;
        provider.alter_database(&database, options).await
    }

    pub async fn drop_database<T: AsRef<str>>(
        &self,
        database: &[T],
        options: DropDatabaseOptions,
    ) -> CatalogResult<()> {
        let (provider, database) = self.resolve_database(database)?;
        // The catalog does not know that the functions of a database are among its properties.
        if !options.cascade {
            let status = match provider.get_database(&database).await {
                Err(CatalogError::NotFound(..)) => None,
                status => Some(status?),
            };
            let mut properties = status.iter().flat_map(|status| &status.properties);
            if properties.any(|(key, _)| StoredFunction::name_of(key).is_some()) {
                return Err(CatalogError::SchemaNotEmpty(quote_namespace_if_needed(
                    &database,
                )));
            }
        }
        let dropped = provider.drop_database(&database, options).await;
        // Its tables went with it, if it had any: no session reads a state of one any longer,
        // whether or not the catalog got to dropping them all.
        let catalog = provider.get_name();
        self.table_pins
            .forget_database(catalog, &database, Instant::now());
        self.changed_tables
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .forget_database(catalog, &database);
        dropped
    }
}
