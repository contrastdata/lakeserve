mod cache;
mod namespace;
mod options;
mod runtime;

pub use cache::*;
use datafusion::arrow::datatypes::SchemaRef;
use lakeserve_common_datafusion::catalog::{DatabaseStatus, TableStatus};
pub use namespace::*;
pub use options::*;
pub use runtime::*;

use crate::error::{CatalogError, CatalogResult};
use crate::lakehouse::{
    BeginTableAccessRequest, LakehouseCapability, LakehouseCommitOutcome, LakehouseCommitRequest,
    LakehouseCreatePlan, LakehouseCreateRequest, LakehouseResolvedTable,
    LakehouseScanPlanningRequest, LakehouseScanPlanningResponse, ResolveLakehouseTableRequest,
    TableAccessSession, plan_lakehouse_create_from_requirement, resolve_lakehouse_table_status,
};

/// Holds a provider's publication locks until a destructive orphan sweep finishes.
pub type TableGcGuard = Box<dyn Send + Sync>;

/// A trait that defines the interface for a catalog.
/// A catalog contains *databases*, where each database has a multi-level name
/// that represents a *namespace*.
/// A database contains *objects* such as *tables* and *views*.
#[async_trait::async_trait]
pub trait CatalogProvider: Send + Sync {
    /// The name of the catalog in the session. The same catalog can be registered under
    /// different names in different sessions.
    fn get_name(&self) -> &str;

    /// Prepares the catalog to answer its first request, such as by connecting to a remote
    /// service. A server calls it once when it starts.
    async fn prepare(&self) -> CatalogResult<()> {
        Ok(())
    }

    /// Whether the catalog belongs to one session, so that no other session has its tables.
    fn is_of_one_session(&self) -> bool {
        false
    }

    /// The namespace used for unqualified objects when this is not the current catalog.
    fn default_namespace(&self) -> Namespace {
        Namespace {
            head: "default".into(),
            tail: vec![],
        }
    }

    /// Creates a new database in the catalog.
    async fn create_database(
        &self,
        database: &Namespace,
        options: CreateDatabaseOptions,
    ) -> CatalogResult<DatabaseStatus>;

    /// Gets the status of a database in the catalog.
    async fn get_database(&self, database: &Namespace) -> CatalogResult<DatabaseStatus>;

    /// Lists all databases in the catalog.
    /// If `prefix` is provided, only databases whose namespace starts with the prefix
    /// are returned.
    async fn list_databases(
        &self,
        prefix: Option<&Namespace>,
    ) -> CatalogResult<Vec<DatabaseStatus>>;

    /// Changes the comment, the location or the properties of a database.
    async fn alter_database(
        &self,
        _database: &Namespace,
        _options: AlterDatabaseOptions,
    ) -> CatalogResult<()> {
        Err(CatalogError::NotSupported(format!(
            "ALTER DATABASE for catalog {}",
            self.get_name()
        )))
    }

    /// Drops a database in the catalog.
    async fn drop_database(
        &self,
        database: &Namespace,
        options: DropDatabaseOptions,
    ) -> CatalogResult<()>;

    /// Creates a table in the catalog.
    async fn create_table(
        &self,
        database: &Namespace,
        table: &str,
        options: CreateTableOptions,
    ) -> CatalogResult<TableStatus>;

    /// Whether catalog `CREATE TABLE` needs the lake source to create storage metadata before
    /// registering the catalog object. Providers that can reject create options should do so here
    /// before storage metadata is materialized.
    // TODO: Remove this compatibility hook after LakehouseCreatePlan owns all
    // create/register paths.
    fn create_table_metadata_requirement(
        &self,
        options: &CreateTableOptions,
    ) -> CatalogResult<CreateTableMetadataRequirement> {
        let _ = options;
        Ok(CreateTableMetadataRequirement::None)
    }

    fn lakehouse_capabilities(&self) -> Vec<LakehouseCapability> {
        Vec::new()
    }

    /// What this catalog chooses for a table that a statement creates without saying.
    fn table_creation_defaults(&self) -> TableCreationDefaults {
        TableCreationDefaults::default()
    }

    /// Whether `drop_table` with `purge` leaves deleting the table's files to the catalog.
    /// Otherwise the caller deletes the files the table's metadata reaches once it is dropped.
    fn purges_dropped_tables(&self) -> bool {
        true
    }

    async fn lock_table_for_gc(
        &self,
        _database: &Namespace,
        _table: &str,
    ) -> CatalogResult<Option<TableGcGuard>> {
        Ok(None)
    }

    async fn resolve_lakehouse_table(
        &self,
        database: &Namespace,
        table: &str,
        request: ResolveLakehouseTableRequest,
    ) -> CatalogResult<LakehouseResolvedTable> {
        let status = self.get_table(database, table).await?;
        Ok(resolve_lakehouse_table_status(
            self.get_name(),
            request.catalog_table,
            &status,
            request.operation,
            &self.lakehouse_capabilities(),
        ))
    }

    async fn plan_lakehouse_create(
        &self,
        database: &Namespace,
        table: &str,
        request: LakehouseCreateRequest,
    ) -> CatalogResult<LakehouseCreatePlan> {
        let _ = (database, table);
        let requirement = self.create_table_metadata_requirement(&request.options)?;
        Ok(plan_lakehouse_create_from_requirement(
            self.get_name(),
            request.catalog_table,
            &request.options,
            requirement,
            &self.lakehouse_capabilities(),
        ))
    }

    async fn begin_table_access(
        &self,
        database: &Namespace,
        table: &str,
        request: BeginTableAccessRequest,
    ) -> CatalogResult<TableAccessSession> {
        let _ = (database, table, request);
        Err(CatalogError::UnsupportedCapability(
            "table access sessions".to_string(),
        ))
    }

    async fn plan_lakehouse_scan(
        &self,
        database: &Namespace,
        table: &str,
        request: LakehouseScanPlanningRequest,
    ) -> CatalogResult<LakehouseScanPlanningResponse> {
        let _ = (database, table, request);
        Err(CatalogError::UnsupportedCapability(
            "lakehouse scan planning".to_string(),
        ))
    }

    async fn commit_lakehouse_table(
        &self,
        database: &Namespace,
        table: &str,
        request: LakehouseCommitRequest,
    ) -> CatalogResult<LakehouseCommitOutcome> {
        let _ = (database, table, request);
        Err(CatalogError::UnsupportedCapability(
            "lakehouse table commits".to_string(),
        ))
    }

    /// Gets the status of a table in the catalog.
    async fn get_table(&self, database: &Namespace, table: &str) -> CatalogResult<TableStatus>;

    /// Gets table status for an explicit snapshot, allowing a caching catalog to revalidate a miss.
    async fn get_table_for_snapshot(
        &self,
        database: &Namespace,
        table: &str,
        _snapshot_id: i64,
    ) -> CatalogResult<TableStatus> {
        self.get_table(database, table).await
    }

    /// Gets the status of a table that a write and its commit build on: the catalog's current
    /// state, not state held for reads.
    async fn get_table_for_commit(
        &self,
        database: &Namespace,
        table: &str,
    ) -> CatalogResult<TableStatus> {
        self.get_table(database, table).await
    }

    /// Lists all tables in a database in the catalog.
    async fn list_tables(&self, database: &Namespace) -> CatalogResult<Vec<TableStatus>>;

    /// Drops what the provider holds of a table, so that its next use reads the catalog.
    async fn refresh_table(&self, _database: &Namespace, _table: &str) -> CatalogResult<()> {
        Ok(())
    }

    /// Drops a table in the catalog.
    async fn drop_table(
        &self,
        database: &Namespace,
        table: &str,
        options: DropTableOptions,
    ) -> CatalogResult<()>;

    async fn rename_table(
        &self,
        _database: &Namespace,
        _table: &str,
        _destination_database: &Namespace,
        _destination_table: &str,
    ) -> CatalogResult<()> {
        Err(CatalogError::NotSupported(format!(
            "RENAME TABLE for catalog {}",
            self.get_name()
        )))
    }

    /// Validates catalog restrictions before lakehouse storage metadata is changed.
    fn validate_alter_table(&self, _options: &AlterTableOptions) -> CatalogResult<()> {
        Ok(())
    }

    /// Alters a table in the catalog.
    async fn alter_table(
        &self,
        database: &Namespace,
        table: &str,
        options: AlterTableOptions,
    ) -> CatalogResult<()>;

    /// Synchronizes a lakehouse alteration with its committed storage schema.
    /// Catalogs that cache columns should reconcile them before applying the options.
    async fn alter_table_with_schema(
        &self,
        database: &Namespace,
        table: &str,
        options: AlterTableOptions,
        _schema: SchemaRef,
    ) -> CatalogResult<()> {
        self.alter_table(database, table, options).await
    }

    /// Applies all changes in one catalog mutation, including metadata-pointer preconditions.
    async fn alter_table_atomically(
        &self,
        _database: &Namespace,
        _table: &str,
        _options: Vec<AlterTableOptions>,
    ) -> CatalogResult<()> {
        Err(CatalogError::NotSupported(
            "Atomic table alterations are not supported by this catalog".to_string(),
        ))
    }

    /// Creates a view in the catalog.
    async fn create_view(
        &self,
        database: &Namespace,
        view: &str,
        options: CreateViewOptions,
    ) -> CatalogResult<TableStatus>;

    /// Gets the status of a view in the catalog.
    async fn get_view(&self, database: &Namespace, view: &str) -> CatalogResult<TableStatus>;

    /// Lists all views in a database in the catalog.
    async fn list_views(&self, database: &Namespace) -> CatalogResult<Vec<TableStatus>>;

    /// Drops a view in the catalog.
    async fn drop_view(
        &self,
        database: &Namespace,
        view: &str,
        options: DropViewOptions,
    ) -> CatalogResult<()>;
}
