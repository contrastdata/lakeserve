use std::sync::{Arc, PoisonError};
use std::time::Duration;

use datafusion::arrow::datatypes::SchemaRef;
use lakeserve_common_datafusion::catalog::managed::metadata_location_value;
use lakeserve_common_datafusion::catalog::{LakehouseOperation, TableKind, TableStatus};
use tokio::time::Instant;

use crate::error::{CatalogError, CatalogObject, CatalogResult};
use crate::lakehouse::{
    BeginTableAccessRequest, LakehouseCommitOutcome, LakehouseCommitRequest, LakehouseCreatePlan,
    LakehouseCreateRequest, LakehouseResolvedTable, LakehouseScanPlanningRequest,
    LakehouseScanPlanningResponse, ResolveLakehouseTableRequest, TableAccessSession,
    resolve_lakehouse_table_status,
};
use crate::manager::CatalogManager;
use crate::manager::pins::PinnedTable;
use crate::provider::{
    AlterTableOptions, CatalogProvider, CreateTableMetadataRequirement, CreateTableOptions,
    DropTableOptions, Namespace, TableCreationDefaults, TableGcGuard,
};
use crate::utils::match_pattern;

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct ResolvedCatalogTableReference {
    catalog: Arc<str>,
    database: Namespace,
    table: Arc<str>,
}

impl ResolvedCatalogTableReference {
    pub fn catalog(&self) -> &str {
        &self.catalog
    }

    /// The full name: the catalog, the database and the table.
    pub fn parts(&self) -> Vec<String> {
        let catalog = std::iter::once(self.catalog.to_string());
        let database = Vec::<String>::from(self.database.clone());
        catalog
            .chain(database)
            .chain([self.table.to_string()])
            .collect()
    }
}

/// What a session did to a table.
#[derive(Clone, Copy, PartialEq, Eq)]
enum TableChange {
    /// It wrote rows or changed what the catalog holds of the table: the states that other
    /// sessions read of the table stay valid, as its earlier snapshots do.
    Written,
    /// It created, dropped, replaced or renamed the table, or ran a procedure on it that may
    /// delete files of its earlier snapshots: the files of the states that sessions read of it
    /// may be gone.
    Replaced,
}

/// Whether `status` names the files of its table: the catalog holds the metadata file of the
/// table, which lists them.
fn names_its_files(status: &TableStatus) -> bool {
    let TableKind::Table { properties, .. } = &status.kind else {
        return false;
    };
    let properties = properties
        .iter()
        .map(|(key, value)| (key.as_str(), value.as_str()));
    metadata_location_value(properties).is_some()
}

impl CatalogManager {
    /// Notes that the session changed `table` of `provider`, whether or not the change went
    /// through: from now on the session reads the table as its catalog has it, and not a state
    /// taken before.
    fn table_changed(
        &self,
        provider: &Arc<dyn CatalogProvider>,
        database: &Namespace,
        table: &str,
        change: TableChange,
    ) {
        let table = PinnedTable {
            catalog: provider.get_name().to_string(),
            database: database.clone(),
            table: table.to_string(),
        };
        let now = Instant::now();
        if change == TableChange::Replaced {
            self.table_pins.forget(&table, now);
        }
        self.changed_tables
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .note(&table, now, &self.table_pins);
    }

    /// Notes that a write of the session to `table`, made elsewhere on its behalf, ended,
    /// committed or not: the session reads what it wrote from now on.
    pub fn table_written<T: AsRef<str>>(&self, table: &[T]) -> CatalogResult<()> {
        let (provider, database, table) = self.resolve_object(table)?;
        self.table_changed(&provider, &database, &table, TableChange::Written);
        Ok(())
    }

    /// The status of a table as a query of a session that allows `max_staleness` reads it:
    /// with none, as [`Self::get_table`] returns it. With a staleness of zero, as the catalog
    /// has it now. Otherwise the state that the sessions of the server which allow that
    /// staleness read (see [`TablePins`](crate::manager::pins::TablePins)), taken from the
    /// catalog when the last one ran out, if the catalog holds the metadata file of the table;
    /// if it does not, as [`Self::get_table`] returns it.
    async fn get_table_within<T: AsRef<str>>(
        &self,
        table: &[T],
        max_staleness: Option<Duration>,
    ) -> CatalogResult<TableStatus> {
        let (provider, database, table) = self.resolve_object(table)?;
        let Some(staleness) = max_staleness else {
            return provider.get_table(&database, &table).await;
        };
        if staleness.is_zero() {
            return provider.get_table_for_commit(&database, &table).await;
        }
        let pinned = PinnedTable {
            catalog: provider.get_name().to_string(),
            database: database.clone(),
            table: table.to_string(),
        };
        let changed = self
            .changed_tables
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .of(&pinned);
        let pins = &self.table_pins;
        // The catalog answers with a state that the table had at some time after it was asked,
        // and may take a while to: the state lacks nothing written before this, and may lack
        // anything written since.
        let asked = Instant::now();
        if let Some(status) = pins.get(&pinned, staleness, changed, asked) {
            return Ok(status);
        }
        // A table of which no state is held is read as a session that allows no staleness
        // reads it, without asking its catalog for it as it is each time.
        if pins.is_not_held(&pinned, asked) {
            return provider.get_table(&database, &table).await;
        }
        let current = provider.get_table_for_commit(&database, &table).await?;
        // What is held is a state that the table had only if it names the files of the table,
        // as the metadata file of an Iceberg table does. Of a table whose files are found by
        // listing them, it would be the columns the table had, over the files it has now.
        if !names_its_files(&current) {
            pins.not_held(&pinned, asked, Instant::now());
            return Ok(current);
        }
        Ok(pins.pin(pinned, staleness, changed, current, asked, Instant::now()))
    }

    pub async fn rename_table(
        &self,
        table: &[String],
        destination: &[String],
    ) -> CatalogResult<()> {
        let (provider, database, name) = self.resolve_object(table)?;
        let (target_provider, target_database, target_name) = match destination {
            [] => {
                return Err(CatalogError::InvalidArgument(
                    "Empty rename destination".into(),
                ));
            }
            [name] => (provider.clone(), database.clone(), name.as_str().into()),
            [first, ..] if self.state()?.catalogs.contains_key(first.as_str()) => {
                self.resolve_object(destination)?
            }
            [namespace @ .., name] => (
                provider.clone(),
                crate::provider::Namespace::try_from(namespace)?,
                name.as_str().into(),
            ),
        };
        if provider.get_name() != target_provider.get_name() {
            return Err(CatalogError::NotSupported(
                "Cannot rename a table across catalogs".into(),
            ));
        }
        let renamed = provider
            .rename_table(&database, &name, &target_database, &target_name)
            .await;
        self.table_changed(&provider, &database, &name, TableChange::Replaced);
        self.table_changed(
            &provider,
            &target_database,
            &target_name,
            TableChange::Replaced,
        );
        renamed
    }

    pub async fn create_table<T: AsRef<str>>(
        &self,
        table: &[T],
        options: CreateTableOptions,
    ) -> CatalogResult<TableStatus> {
        let (provider, database, table) = self.resolve_object(table)?;
        let created = provider.create_table(&database, &table, options).await;
        self.table_changed(&provider, &database, &table, TableChange::Replaced);
        created
    }

    pub fn create_table_metadata_requirement<T: AsRef<str>>(
        &self,
        table: &[T],
        options: &CreateTableOptions,
    ) -> CatalogResult<CreateTableMetadataRequirement> {
        let (provider, _, _) = self.resolve_object(table)?;
        provider.create_table_metadata_requirement(options)
    }

    /// What the catalog of `table` chooses for it when a statement creating it does not say.
    pub fn table_creation_defaults<T: AsRef<str>>(
        &self,
        table: &[T],
    ) -> CatalogResult<TableCreationDefaults> {
        let (provider, _, _) = self.resolve_object(table)?;
        Ok(provider.table_creation_defaults())
    }

    pub fn has_lakehouse_capability<T: AsRef<str>>(
        &self,
        table: &[T],
        capability: crate::lakehouse::LakehouseCapability,
    ) -> CatalogResult<bool> {
        let (provider, _, _) = self.resolve_object(table)?;
        Ok(provider.lakehouse_capabilities().contains(&capability))
    }

    pub fn purges_dropped_tables<T: AsRef<str>>(&self, table: &[T]) -> CatalogResult<bool> {
        let (provider, _, _) = self.resolve_object(table)?;
        Ok(provider.purges_dropped_tables())
    }

    pub async fn get_table<T: AsRef<str>>(&self, table: &[T]) -> CatalogResult<TableStatus> {
        let (provider, database, table) = self.resolve_object(table)?;
        provider.get_table(&database, &table).await
    }

    /// Gets the catalog's current status of a table that a write and its commit build on.
    pub async fn get_table_for_commit<T: AsRef<str>>(
        &self,
        table: &[T],
    ) -> CatalogResult<TableStatus> {
        let (provider, database, table) = self.resolve_object(table)?;
        provider.get_table_for_commit(&database, &table).await
    }

    pub async fn lock_table_for_gc(&self, table: &[String]) -> CatalogResult<Option<TableGcGuard>> {
        let (provider, database, table) = self.resolve_object(table)?;
        provider.lock_table_for_gc(&database, &table).await
    }

    /// Resolves a table reference using `catalog` when no registered catalog is named.
    pub fn resolve_table_reference_with_default_catalog<T: AsRef<str>>(
        &self,
        catalog: &str,
        table: &[T],
    ) -> CatalogResult<ResolvedCatalogTableReference> {
        let state = self.state()?;
        let (catalog, database, table) =
            state.resolve_object_reference_with_default_catalog(catalog, table)?;
        state.get_catalog(&catalog)?;
        Ok(ResolvedCatalogTableReference {
            catalog,
            database,
            table,
        })
    }

    pub async fn get_table_by_reference(
        &self,
        reference: &ResolvedCatalogTableReference,
    ) -> CatalogResult<TableStatus> {
        let provider = self.state()?.get_catalog(&reference.catalog)?;
        provider
            .get_table(&reference.database, &reference.table)
            .await
    }

    pub async fn resolve_lakehouse_table<T: AsRef<str>>(
        &self,
        table: &[T],
        request: ResolveLakehouseTableRequest,
    ) -> CatalogResult<LakehouseResolvedTable> {
        let (provider, database, name) = self.resolve_object(table)?;
        // A procedure resolves its table before it runs, and may then delete files that the
        // states sessions read of the table still name, with or without a commit.
        if request.operation == LakehouseOperation::Maintenance {
            self.table_changed(&provider, &database, &name, TableChange::Replaced);
        }
        provider
            .resolve_lakehouse_table(&database, &name, request)
            .await
    }

    pub async fn resolve_lakehouse_table_status<T: AsRef<str>>(
        &self,
        table: &[T],
        status: &TableStatus,
        operation: LakehouseOperation,
    ) -> CatalogResult<LakehouseResolvedTable> {
        let (provider, _, _) = self.resolve_object(table)?;
        let catalog_table = table
            .iter()
            .map(|part| part.as_ref().to_string())
            .collect::<Vec<_>>();
        Ok(resolve_lakehouse_table_status(
            provider.get_name(),
            catalog_table,
            status,
            operation,
            &provider.lakehouse_capabilities(),
        ))
    }

    pub async fn plan_lakehouse_create<T: AsRef<str>>(
        &self,
        table: &[T],
        request: LakehouseCreateRequest,
    ) -> CatalogResult<LakehouseCreatePlan> {
        let (provider, database, name) = self.resolve_object(table)?;
        provider
            .plan_lakehouse_create(&database, &name, request)
            .await
    }

    pub async fn begin_table_access<T: AsRef<str>>(
        &self,
        table: &[T],
        request: BeginTableAccessRequest,
    ) -> CatalogResult<TableAccessSession> {
        let (provider, database, name) = self.resolve_object(table)?;
        provider.begin_table_access(&database, &name, request).await
    }

    pub async fn plan_lakehouse_scan<T: AsRef<str>>(
        &self,
        table: &[T],
        request: LakehouseScanPlanningRequest,
    ) -> CatalogResult<LakehouseScanPlanningResponse> {
        let (provider, database, name) = self.resolve_object(table)?;
        provider
            .plan_lakehouse_scan(&database, &name, request)
            .await
    }

    pub async fn list_tables<T: AsRef<str>>(
        &self,
        database: &[T],
        pattern: Option<&str>,
    ) -> CatalogResult<Vec<TableStatus>> {
        let (provider, database) = if database.is_empty() {
            self.resolve_default_database()?
        } else {
            self.resolve_database(database)?
        };
        Ok(provider
            .list_tables(&database)
            .await?
            .into_iter()
            .filter(|x| match_pattern(&x.name, pattern))
            .collect())
    }

    pub async fn list_tables_and_views<T: AsRef<str>>(
        &self,
        database: &[T],
        pattern: Option<&str>,
    ) -> CatalogResult<Vec<TableStatus>> {
        // Spark *global* temporary views belong to the "global temporary" database, and are
        // included in the output if the database name matches.
        let mut output = if self.state()?.is_global_temporary_view_database(database) {
            self.list_global_temporary_views(pattern).await?
        } else {
            // Persistent views are stored separately from tables, but Spark's
            // SHOW TABLE EXTENDED includes both tables and views.
            let (tables_res, views_res) = tokio::join!(
                self.list_tables(database, pattern),
                self.list_views(database, pattern),
            );
            let mut tables = tables_res?;
            // Catalogs like OneLake and open-source Unity return NotSupported from
            // list_views; treat that as "no views" so SHOW TABLES still works there.
            let views = match views_res {
                Ok(v) => v,
                Err(CatalogError::NotSupported(_)) | Err(CatalogError::NotFound(_, _)) => vec![],
                Err(e) => return Err(e),
            };
            tables.extend(views);
            tables
        };
        // Spark (local) temporary views are session-scoped and are not associated with a catalog,
        // and are included in the output too.
        output.extend(self.list_temporary_views(pattern).await?);
        Ok(output)
    }

    /// Drops what the catalog holds of `table`, so that its next use reads the catalog.
    pub async fn refresh_table<T: AsRef<str>>(&self, table: &[T]) -> CatalogResult<()> {
        let (provider, database, table) = self.resolve_object(table)?;
        let refreshed = provider.refresh_table(&database, &table).await;
        self.table_changed(&provider, &database, &table, TableChange::Written);
        refreshed
    }

    pub async fn drop_table<T: AsRef<str>>(
        &self,
        table: &[T],
        options: DropTableOptions,
    ) -> CatalogResult<()> {
        let (provider, database, table) = self.resolve_object(table)?;
        let dropped = provider.drop_table(&database, &table, options).await;
        self.table_changed(&provider, &database, &table, TableChange::Replaced);
        dropped
    }

    pub fn validate_alter_table<T: AsRef<str>>(
        &self,
        table: &[T],
        options: &AlterTableOptions,
    ) -> CatalogResult<()> {
        let (provider, _, _) = self.resolve_object(table)?;
        provider.validate_alter_table(options)
    }

    pub async fn alter_table<T: AsRef<str>>(
        &self,
        table: &[T],
        options: AlterTableOptions,
    ) -> CatalogResult<()> {
        let (provider, database, table) = self.resolve_object(table)?;
        let altered = provider.alter_table(&database, &table, options).await;
        self.table_changed(&provider, &database, &table, TableChange::Written);
        altered
    }

    pub async fn alter_table_with_schema<T: AsRef<str>>(
        &self,
        table: &[T],
        options: AlterTableOptions,
        schema: SchemaRef,
    ) -> CatalogResult<()> {
        let (provider, database, table) = self.resolve_object(table)?;
        let altered = provider
            .alter_table_with_schema(&database, &table, options, schema)
            .await;
        self.table_changed(&provider, &database, &table, TableChange::Written);
        altered
    }

    pub async fn alter_table_atomically<T: AsRef<str>>(
        &self,
        table: &[T],
        options: Vec<AlterTableOptions>,
    ) -> CatalogResult<()> {
        let (provider, database, table) = self.resolve_object(table)?;
        let altered = provider
            .alter_table_atomically(&database, &table, options)
            .await;
        self.table_changed(&provider, &database, &table, TableChange::Written);
        altered
    }

    pub async fn commit_lakehouse_table<T: AsRef<str>>(
        &self,
        table: &[T],
        request: LakehouseCommitRequest,
    ) -> CatalogResult<LakehouseCommitOutcome> {
        let (provider, database, table) = self.resolve_object(table)?;
        // What a procedure commits may take snapshots from the table, and their files with them.
        let change = match request.context.operation {
            LakehouseOperation::Maintenance => TableChange::Replaced,
            _ => TableChange::Written,
        };
        let committed = provider
            .commit_lakehouse_table(&database, &table, request)
            .await;
        self.table_changed(&provider, &database, &table, change);
        committed
    }

    pub async fn get_table_or_view<T: AsRef<str>>(
        &self,
        reference: &[T],
    ) -> CatalogResult<TableStatus> {
        self.get_table_or_view_within(reference, None).await
    }

    /// The table or view that a query of a session which allows `max_staleness` reads: a table
    /// of a catalog in the state that [`Self::get_table_within`] returns, and a view as it is.
    pub async fn get_table_or_view_within<T: AsRef<str>>(
        &self,
        reference: &[T],
        max_staleness: Option<Duration>,
    ) -> CatalogResult<TableStatus> {
        self.get_table_or_view_for_snapshot(reference, None, max_staleness)
            .await
    }

    pub async fn get_table_or_view_for_snapshot<T: AsRef<str>>(
        &self,
        reference: &[T],
        snapshot_id: Option<i64>,
        max_staleness: Option<Duration>,
    ) -> CatalogResult<TableStatus> {
        if let [name] = reference {
            match self.get_temporary_view(name.as_ref()).await {
                Ok(x) => return Ok(x),
                Err(CatalogError::NotFound(_, _)) => {}
                Err(e) => return Err(e),
            }
        }
        if let [x @ .., name] = reference
            && self.state()?.is_global_temporary_view_database(x)
        {
            return self.get_global_temporary_view(name.as_ref()).await;
        }
        let result = match snapshot_id {
            Some(id) => {
                let (provider, database, table) = self.resolve_object(reference)?;
                provider.get_table_for_snapshot(&database, &table, id).await
            }
            None => self.get_table_within(reference, max_staleness).await,
        };
        match result {
            Ok(x) => return Ok(x),
            Err(CatalogError::NotFound(_, _)) => {}
            Err(e) => return Err(e),
        }
        match self.get_view(reference).await {
            Ok(x) => Ok(x),
            Err(CatalogError::NotFound(_, name)) => Err(CatalogError::NotFound(
                CatalogObject::Table,
                format!("[TABLE_OR_VIEW_NOT_FOUND] Table or view not found: {name}"),
            )),
            Err(CatalogError::NotSupported(_)) => Err(CatalogError::NotFound(
                CatalogObject::Table,
                format!(
                    "[TABLE_OR_VIEW_NOT_FOUND] Table or view not found: {}",
                    reference.last().map(AsRef::as_ref).unwrap_or("<unknown>")
                ),
            )),
            Err(e) => Err(e),
        }
    }
}
