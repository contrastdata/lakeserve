//! Iceberg tables in the AWS Glue Data Catalog, kept as Iceberg's `GlueCatalog` keeps them.
//!
//! Glue holds each table's current metadata file in the `metadata_location` table parameter.
//! The engine writes metadata files; a commit swaps the parameter from the location the commit
//! started from to the new one, with Glue's table version as the compare-and-swap guard. A
//! table that a write creates appears in Glue only once its metadata, with the written data,
//! exists, so `CREATE TABLE AS SELECT` is atomic.

use std::sync::Arc;

use datafusion::execution::object_store::ObjectStoreRegistry;
use lakeserve_catalog::error::{CatalogError, CatalogObject, CatalogResult};
use lakeserve_catalog::provider::{
    AlterDatabaseOptions, AlterTableOptions, CatalogProvider, CreateDatabaseOptions,
    CreateTableMetadataRequirement, CreateTableOptions, CreateViewOptions, DropDatabaseOptions,
    DropTableOptions, DropViewOptions, LakeSourceCreateMetadataMode, Namespace,
    TableCreationDefaults,
};
use lakeserve_catalog::table_state::{TableStateOptions, TableStates, TableStatuses};
use lakeserve_catalog::utils::{quote_name_if_needed, quote_namespace_if_needed};
use lakeserve_common_datafusion::catalog::managed::{
    metadata_location_update, metadata_location_value, previous_metadata_location_update,
};
use lakeserve_common_datafusion::catalog::{
    DatabaseStatus, PublishDeadline, TableColumnStatus, TableKind, TableStatus,
};
use lakeserve_iceberg::cache::IcebergMetadataCache;
use lakeserve_iceberg::spec::TableMetadata;

use crate::client::{Database, GlueClient, GlueError, Table};
use crate::state::{
    Fetch, HeldTable, iceberg_location, load_metadata, prefetch_changed_snapshot, table_key,
};
use crate::status::table_status;
use crate::table_input::{is_iceberg, metadata_location, renamed_input, table_input};

/// How a Glue catalog is reached and where it creates tables.
#[derive(Clone)]
pub struct GlueCatalogOptions {
    /// Where tables of a database without a location are created.
    pub warehouse: Option<String>,
    /// Whether commits skip archiving the previous table version in Glue.
    pub skip_archive: bool,
    /// How loaded tables' state is held, as every catalog of Iceberg tables holds it: commits
    /// always ask Glue, and this server's own commits replace it.
    pub table_state: TableStateOptions,
    /// Reads metadata files.
    pub object_stores: Arc<dyn ObjectStoreRegistry>,
    pub metadata_cache: Arc<IcebergMetadataCache>,
    /// Whether a background revalidation that finds a new snapshot warms its manifests.
    pub prefetch_on_refresh: bool,
}

impl std::fmt::Debug for GlueCatalogOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GlueCatalogOptions")
            .field("warehouse", &self.warehouse)
            .field("skip_archive", &self.skip_archive)
            .finish_non_exhaustive()
    }
}

pub struct GlueCatalogProvider {
    name: String,
    client: Arc<GlueClient>,
    options: GlueCatalogOptions,
    /// The loaded tables' state.
    tables: TableStates<HeldTable>,
    /// Their statuses, converted once per state.
    statuses: TableStatuses<HeldTable>,
    /// Glue's answers of the last moment, by database and table, which a commit swaps against:
    /// Glue's table version guards the swap, so an answer that has gone stale only costs a
    /// retry. A commit consumes the answer it uses.
    recent: moka::sync::Cache<(String, String), Table>,
    /// Tables Glue answered it does not have, within the last moment, by database and table: a
    /// statement asks more than once before it creates a table, and a create that finds the
    /// table after all fails in Glue.
    absent: moka::sync::Cache<(String, String), ()>,
    /// Database locations, which tables created without a location go under.
    database_locations: moka::sync::Cache<String, Option<String>>,
}

impl std::fmt::Debug for GlueCatalogProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GlueCatalogProvider")
            .field("name", &self.name)
            .field("options", &self.options)
            .finish_non_exhaustive()
    }
}

/// How long a Glue answer serves the commit that follows it.
const RECENT_READ: std::time::Duration = std::time::Duration::from_secs(1);

impl GlueCatalogProvider {
    pub fn new(name: String, client: GlueClient, options: GlueCatalogOptions) -> Self {
        let held = options.table_state.max_tables;
        let recent = moka::sync::Cache::builder()
            .max_capacity(held)
            .time_to_live(RECENT_READ)
            .build();
        let absent = moka::sync::Cache::builder()
            .max_capacity(held)
            .time_to_live(RECENT_READ)
            .build();
        let database_locations = moka::sync::Cache::builder()
            .max_capacity(held)
            .time_to_live(options.table_state.revalidate_after)
            .build();
        let mut tables = TableStates::new(options.table_state);
        if options.prefetch_on_refresh {
            let object_stores = Arc::clone(&options.object_stores);
            let metadata_cache = Arc::clone(&options.metadata_cache);
            tables = tables.with_on_change(move |previous, next| {
                if let Err(error) =
                    prefetch_changed_snapshot(&object_stores, &metadata_cache, previous, next)
                {
                    log::warn!("cannot warm refreshed Glue table snapshot: {error}");
                }
            });
        }
        Self {
            name,
            client: Arc::new(client),
            tables,
            statuses: TableStatuses::new(held),
            options,
            recent,
            absent,
            database_locations,
        }
    }

    fn forget(&self, database: &str, table: &str) {
        let key = (database.to_string(), table.to_string());
        self.tables.invalidate(&table_key(database, table));
        self.recent.invalidate(&key);
        self.absent.invalidate(&key);
    }

    async fn load_metadata(&self, location: &str) -> CatalogResult<Arc<TableMetadata>> {
        load_metadata(
            &self.options.object_stores,
            &self.options.metadata_cache,
            location,
        )
        .await
    }

    /// The table's state: held, or as Glue has it now when `current` or when held state is too
    /// old (see [`TableStates`]).
    pub(crate) async fn held_table(
        &self,
        database: &str,
        table: &str,
        current: bool,
    ) -> CatalogResult<Arc<HeldTable>> {
        let key = table_key(database, table);
        if !current && let Some(held) = self.tables.fresh(&key, None) {
            return Ok(held);
        }
        let fetch = Fetch {
            client: Arc::clone(&self.client),
            recent: self.recent.clone(),
            absent: self.absent.clone(),
            object_stores: Arc::clone(&self.options.object_stores),
            metadata_cache: Arc::clone(&self.options.metadata_cache),
            database: database.to_string(),
            table: table.to_string(),
        };
        let fetch = move |etag: Option<String>| fetch.clone().fetch(etag);
        if current {
            self.tables.current(key, fetch).await
        } else {
            self.tables.get(key, fetch).await
        }
    }

    /// The Glue table `database.table` as Glue has it now, if it is an Iceberg table, without
    /// reading its metadata, and the location of its metadata file.
    async fn glue_table(&self, database: &str, table: &str) -> CatalogResult<(Table, String)> {
        let glue = self
            .client
            .get_table(database, table)
            .await
            .map_err(|e| table_error(database, table, e))?;
        iceberg_location(database, table, glue)
    }

    /// The status of the table's state, held or as Glue has it now (see [`Self::held_table`]).
    async fn status(
        &self,
        database: &Namespace,
        table: &str,
        current: bool,
    ) -> CatalogResult<TableStatus> {
        let name = database_name(database)?;
        let held = self.held_table(&name, table, current).await?;
        self.statuses.get(database, table, &held, |held| {
            table_status(
                &self.name,
                database,
                &held.glue,
                &held.metadata,
                &held.location,
            )
        })
    }

    /// The location of a new table, as Iceberg's Glue catalog chooses it.
    async fn default_table_location(&self, database: &str, table: &str) -> CatalogResult<String> {
        let location = match self.database_locations.get(database) {
            Some(location) => location,
            None => {
                let db = self
                    .client
                    .get_database(database)
                    .await
                    .map_err(|e| database_error(database, e))?;
                let location = db.location_uri.filter(|l| !l.is_empty());
                self.database_locations
                    .insert(database.to_string(), location.clone());
                location
            }
        };
        if let Some(location) = location {
            return Ok(format!("{}/{table}", location.trim_end_matches('/')));
        }
        match &self.options.warehouse {
            Some(warehouse) => Ok(format!(
                "{}/{database}.db/{table}",
                warehouse.trim_end_matches('/')
            )),
            None => Err(CatalogError::InvalidArgument(format!(
                "cannot choose a location for {}: the database has no location and the catalog \
                 has no warehouse; give the table a LOCATION",
                qualified(database, table)
            ))),
        }
    }

    /// Moves the table's metadata pointer from `previous` to `new`: creates the table when
    /// `previous` is `None`. Fails with a conflict when the pointer moved since. The state this
    /// commit made is held as fresh; after any other outcome, the next statement asks Glue.
    async fn swap_metadata_location(
        &self,
        database: &str,
        table: &str,
        previous: Option<&str>,
        new: &str,
        publish_deadline: Option<PublishDeadline>,
    ) -> CatalogResult<()> {
        let key = table_key(database, table);
        match self
            .swap(database, table, previous, new, publish_deadline)
            .await
        {
            Ok(Some(committed)) => {
                self.tables.committed(&key, None, move |_| Some(committed));
                Ok(())
            }
            Ok(None) => {
                self.tables.invalidate(&key);
                Ok(())
            }
            Err(e) => {
                self.tables.invalidate(&key);
                Err(e)
            }
        }
    }

    /// [`Self::swap_metadata_location`], returning the table's state when the commit is known
    /// to have made it.
    async fn swap(
        &self,
        database: &str,
        table: &str,
        previous: Option<&str>,
        new: &str,
        publish_deadline: Option<PublishDeadline>,
    ) -> CatalogResult<Option<HeldTable>> {
        if publish_deadline.is_some() {
            lakeserve_catalog::publication::preparing();
        }
        let key = (database.to_string(), table.to_string());
        let recent = self.recent.remove(&key);
        self.absent.invalidate(&key);
        let metadata = self.load_metadata(new).await?;
        // A create needs no read: Glue refuses a table that exists.
        let current = match (previous, recent) {
            (None, _) => None,
            (Some(_), Some(glue)) => Some(glue),
            (Some(_), None) => match self.client.get_table(database, table).await {
                Ok(glue) => Some(glue),
                Err(e) if e.is_not_found() => None,
                Err(e) => return Err(table_error(database, table, e)),
            },
        };
        let input = match (previous, &current) {
            (None, _) => table_input(table, &metadata, new, None, None),
            (Some(_), None) => {
                return Err(CatalogError::NotFound(
                    CatalogObject::Table,
                    qualified(database, table),
                ));
            }
            (Some(previous), Some(glue)) => {
                let pointer = metadata_location(glue);
                if pointer != Some(previous) {
                    return Err(CatalogError::Conflict(format!(
                        "table {} moved from metadata {previous} to {}",
                        qualified(database, table),
                        pointer.unwrap_or("<none>")
                    )));
                }
                table_input(table, &metadata, new, Some(previous), Some(glue))
            }
        };
        let result = match &current {
            None => {
                self.client
                    .create_table(database, &input, publish_deadline)
                    .await
            }
            Some(glue) => {
                let version = glue
                    .version_id
                    .as_deref()
                    .filter(|v| !v.is_empty())
                    .ok_or_else(|| {
                        CatalogError::CommitRejected(format!(
                            "Glue returned no version for {}",
                            qualified(database, table)
                        ))
                    })?;
                self.client
                    .update_table(
                        database,
                        &input,
                        version,
                        self.options.skip_archive,
                        publish_deadline,
                    )
                    .await
            }
        };
        if let Err(e) = result {
            if e.state_unknown() {
                return self
                    .check_commit(database, table, previous, new, &metadata, e)
                    .await
                    .map(|()| None);
            }
            if publish_deadline.is_some() {
                lakeserve_catalog::publication::preparing_retry();
            }
            if e.is_concurrent_modification() || e.is_already_exists() {
                return Err(CatalogError::Conflict(format!(
                    "{}: {e}",
                    qualified(database, table)
                )));
            }
            return Err(table_error(database, table, e));
        }
        // The table is now what this commit made it: the next statement reads it from here.
        let committed = Table {
            name: input.name,
            database_name: Some(database.to_string()),
            description: input.description,
            table_type: input.table_type,
            parameters: input.parameters,
            storage_descriptor: input.storage_descriptor,
            version_id: None,
        };
        Ok(Some(HeldTable {
            glue: committed,
            location: new.to_string(),
            metadata,
        }))
    }

    /// Resolves a lost answer from the pointer or the same table's retained metadata history.
    /// An absent name or another table at the old name cannot resolve a renamed table's commit.
    async fn check_commit(
        &self,
        database: &str,
        table: &str,
        previous: Option<&str>,
        new: &str,
        proposed: &TableMetadata,
        error: GlueError,
    ) -> CatalogResult<()> {
        let name = qualified(database, table);
        let unknown = |state: &str| {
            Err(CatalogError::CommitStateUnknown(
                format!("commit to {name} may still take effect: {error}; {state}").into(),
            ))
        };
        match self.client.get_table(database, table).await {
            Ok(glue) if metadata_location(&glue) == Some(new) => Ok(()),
            Ok(glue) if previous.is_some() && metadata_location(&glue) == previous => {
                unknown("the table still points at the previous metadata")
            }
            Ok(glue) => {
                if let Some(location) = metadata_location(&glue)
                    && let Ok(head) = self.load_metadata(location).await
                    && proposed.table_uuid.is_some()
                    && head.table_uuid == proposed.table_uuid
                {
                    let retained = |file: &str| {
                        head.metadata_log
                            .iter()
                            .any(|entry| entry.metadata_file == file)
                    };
                    if retained(new) {
                        return Ok(());
                    }
                    if previous.is_some_and(retained) {
                        return Err(CatalogError::Conflict(format!(
                            "another commit advanced {name} from the previous metadata: {error}"
                        )));
                    }
                }
                unknown("the table no longer identifies the attempted commit or its base")
            }
            Err(e) if e.is_not_found() => {
                unknown("the table cannot be found under its original name")
            }
            Err(check) => unknown(&format!("checking failed: {check}")),
        }
    }

    /// A table that a write creates, which Glue learns of when the write commits.
    fn planned_table_status(
        &self,
        database: &Namespace,
        table: &str,
        options: CreateTableOptions,
    ) -> TableStatus {
        let CreateTableOptions {
            columns,
            comment,
            constraints,
            location,
            format,
            partition_by,
            sort_by,
            bucket_by,
            properties,
            is_external,
            ..
        } = options;
        let columns = columns
            .into_iter()
            .map(|column| TableColumnStatus {
                is_partition: partition_by.iter().any(|p| p.column == column.name),
                is_bucket: bucket_by
                    .as_ref()
                    .is_some_and(|b| b.columns.contains(&column.name)),
                is_cluster: false,
                name: column.name,
                data_type: column.data_type,
                nullable: column.nullable,
                comment: column.comment,
                default: column.default,
                generated_always_as: column.generated_always_as,
                identity: column.identity,
            })
            .collect();
        TableStatus {
            catalog: Some(self.name.clone()),
            database: database.clone().into(),
            name: table.to_string(),
            kind: TableKind::Table {
                columns,
                comment,
                constraints,
                location,
                format,
                partition_by,
                sort_by,
                bucket_by,
                properties,
                is_external,
            },
        }
    }
}

#[async_trait::async_trait]
impl CatalogProvider for GlueCatalogProvider {
    fn get_name(&self) -> &str {
        &self.name
    }

    async fn prepare(&self) -> CatalogResult<()> {
        self.client
            .get_databases()
            .await
            .map(|_| ())
            .map_err(|e| CatalogError::External(format!("Glue catalog {}: {e}", self.name)))
    }

    async fn create_database(
        &self,
        database: &Namespace,
        options: CreateDatabaseOptions,
    ) -> CatalogResult<DatabaseStatus> {
        if !database.tail.is_empty() {
            return Err(CatalogError::InvalidArgument(format!(
                "Glue databases have one-part names: {}",
                quote_namespace_if_needed(database)
            )));
        }
        let name = database_name(database)?;
        self.database_locations.invalidate(&name);
        let CreateDatabaseOptions {
            comment,
            location,
            if_not_exists,
            properties,
        } = options;
        let input = Database {
            name: name.clone(),
            description: comment,
            location_uri: location,
            parameters: properties.into_iter().collect(),
        };
        match self.client.create_database(&input).await {
            Ok(()) => {}
            Err(e) if e.is_already_exists() && if_not_exists => {}
            Err(e) if e.is_already_exists() => {
                return Err(CatalogError::AlreadyExists(CatalogObject::Database, name));
            }
            Err(e) => return Err(database_error(&name, e)),
        }
        self.get_database(database).await
    }

    async fn get_database(&self, database: &Namespace) -> CatalogResult<DatabaseStatus> {
        let name = database_name(database)?;
        let db = self
            .client
            .get_database(&name)
            .await
            .map_err(|e| database_error(&name, e))?;
        Ok(self.database_status(db))
    }

    async fn list_databases(
        &self,
        prefix: Option<&Namespace>,
    ) -> CatalogResult<Vec<DatabaseStatus>> {
        let databases = self
            .client
            .get_databases()
            .await
            .map_err(|e| CatalogError::External(e.to_string()))?;
        Ok(databases
            .into_iter()
            .filter(|db| match prefix {
                Some(prefix) => prefix.tail.is_empty() && *prefix.head == *db.name,
                None => true,
            })
            .map(|db| self.database_status(db))
            .collect())
    }

    async fn alter_database(
        &self,
        database: &Namespace,
        options: AlterDatabaseOptions,
    ) -> CatalogResult<()> {
        let name = database_name(database)?;
        let mut input = self
            .client
            .get_database(&name)
            .await
            .map_err(|e| database_error(&name, e))?;
        match options {
            AlterDatabaseOptions::SetComment { comment } => input.description = comment,
            AlterDatabaseOptions::SetLocation { location } => input.location_uri = Some(location),
            AlterDatabaseOptions::SetProperties { properties } => {
                input.parameters.extend(properties);
            }
            AlterDatabaseOptions::UnsetProperties { keys } => {
                input.parameters.retain(|key, _| !keys.contains(key));
            }
        }
        self.database_locations.invalidate(&name);
        let updated = self.client.update_database(&name, &input).await;
        self.database_locations.invalidate(&name);
        updated.map_err(|e| database_error(&name, e))
    }

    async fn drop_database(
        &self,
        database: &Namespace,
        options: DropDatabaseOptions,
    ) -> CatalogResult<()> {
        let name = database_name(database)?;
        self.database_locations.invalidate(&name);
        let DropDatabaseOptions { if_exists, cascade } = options;
        let tables = match self.client.get_tables(&name).await {
            Ok(tables) => tables,
            Err(e) if e.is_not_found() && if_exists => return Ok(()),
            Err(e) => return Err(database_error(&name, e)),
        };
        if !tables.is_empty() && !cascade {
            return Err(CatalogError::InvalidArgument(format!(
                "database {name} is not empty"
            )));
        }
        // Each table is dropped as `DROP TABLE` drops it, with its held state forgotten. A table
        // that a concurrent drop already removed is an acceptable outcome for a cascade.
        for table in tables {
            let options = DropTableOptions {
                if_exists: true,
                purge: false,
            };
            self.drop_table(database, &table.name, options).await?;
        }
        match self.client.delete_database(&name).await {
            Ok(()) => Ok(()),
            Err(e) if e.is_not_found() && if_exists => Ok(()),
            Err(e) => Err(database_error(&name, e)),
        }
    }

    async fn create_table(
        &self,
        database: &Namespace,
        table: &str,
        options: CreateTableOptions,
    ) -> CatalogResult<TableStatus> {
        if !options.format.eq_ignore_ascii_case("iceberg") {
            return Err(CatalogError::NotSupported(format!(
                "Glue catalog {} creates Iceberg tables, not '{}' tables",
                self.name, options.format
            )));
        }
        let location = metadata_location_value(
            options
                .properties
                .iter()
                .map(|(k, v)| (k.as_str(), v.as_str())),
        );
        if !options.is_write_precondition
            && location.is_some()
            && options.publish_deadline.is_some()
        {
            lakeserve_catalog::publication::preparing();
        }
        let name = database_name(database)?;
        if options.mode.ignore_if_exists()
            && let Ok(existing) = self.status(database, table, true).await
        {
            return Ok(existing);
        }
        if options.is_write_precondition {
            // The write's commit creates the table together with its first snapshot.
            return Ok(self.planned_table_status(database, table, options));
        }
        let Some(location) = location else {
            return Err(CatalogError::Internal(
                "a Glue table is created from the metadata file the engine wrote".to_string(),
            ));
        };
        // The table points at the metadata file the statement wrote: a replace swaps the
        // pointer from the metadata it replaced, a create registers it.
        let previous = previous_metadata_location_update(&options.properties);
        if previous.is_none() && options.mode.replace_requires_existing() {
            return Err(CatalogError::NotFound(
                CatalogObject::Table,
                qualified(&name, table),
            ));
        }
        match self
            .swap_metadata_location(&name, table, previous, location, options.publish_deadline)
            .await
        {
            Err(CatalogError::Conflict(_)) if previous.is_none() && !options.mode.is_replace() => {
                if options.mode.ignore_if_exists() {
                    self.forget(&name, table);
                    return self.status(database, table, true).await;
                }
                return Err(CatalogError::AlreadyExists(
                    CatalogObject::Table,
                    qualified(&name, table),
                ));
            }
            result => result?,
        }
        self.status(database, table, false).await
    }

    fn create_table_metadata_requirement(
        &self,
        options: &CreateTableOptions,
    ) -> CatalogResult<CreateTableMetadataRequirement> {
        if !options.format.eq_ignore_ascii_case("iceberg") {
            return Err(CatalogError::NotSupported(format!(
                "Glue catalog {} creates Iceberg tables, not '{}' tables",
                self.name, options.format
            )));
        }
        if options.is_write_precondition {
            return Ok(CreateTableMetadataRequirement::None);
        }
        Ok(CreateTableMetadataRequirement::LakeSource {
            mode: LakeSourceCreateMetadataMode::CatalogCoordinated,
        })
    }

    fn lakehouse_capabilities(&self) -> Vec<lakeserve_catalog::lakehouse::LakehouseCapability> {
        vec![lakeserve_catalog::lakehouse::LakehouseCapability::IcebergMetadataPointer]
    }

    fn table_creation_defaults(&self) -> TableCreationDefaults {
        TableCreationDefaults {
            format: Some("iceberg".to_string()),
            assigns_location: true,
            properties: vec![],
        }
    }

    /// Glue keeps no files: the caller deletes a purged table's files, as Iceberg's catalogs
    /// do with `CatalogUtil.dropTableData`.
    fn purges_dropped_tables(&self) -> bool {
        false
    }

    async fn plan_lakehouse_create(
        &self,
        database: &Namespace,
        table: &str,
        mut request: lakeserve_catalog::lakehouse::LakehouseCreateRequest,
    ) -> CatalogResult<lakeserve_catalog::lakehouse::LakehouseCreatePlan> {
        if request.options.location.is_none() {
            let name = database_name(database)?;
            request.options.location = Some(self.default_table_location(&name, table).await?);
        }
        let requirement = self.create_table_metadata_requirement(&request.options)?;
        Ok(
            lakeserve_catalog::lakehouse::plan_lakehouse_create_from_requirement(
                self.get_name(),
                request.catalog_table,
                &request.options,
                requirement,
                &self.lakehouse_capabilities(),
            ),
        )
    }

    async fn get_table(&self, database: &Namespace, table: &str) -> CatalogResult<TableStatus> {
        self.status(database, table, false).await
    }

    async fn get_table_for_commit(
        &self,
        database: &Namespace,
        table: &str,
    ) -> CatalogResult<TableStatus> {
        self.status(database, table, true).await
    }

    async fn list_tables(&self, database: &Namespace) -> CatalogResult<Vec<TableStatus>> {
        let name = database_name(database)?;
        let tables = self
            .client
            .get_tables(&name)
            .await
            .map_err(|e| database_error(&name, e))?;
        Ok(tables
            .into_iter()
            .filter(is_iceberg)
            .map(|glue| TableStatus {
                catalog: Some(self.name.clone()),
                database: database.clone().into(),
                name: glue.name.clone(),
                kind: TableKind::Table {
                    columns: Vec::new(),
                    comment: glue.description.clone(),
                    constraints: Vec::new(),
                    location: glue
                        .storage_descriptor
                        .as_ref()
                        .and_then(|sd| sd.location.clone()),
                    format: "iceberg".to_string(),
                    partition_by: Vec::new(),
                    sort_by: Vec::new(),
                    bucket_by: None,
                    properties: glue.parameters.clone().into_iter().collect(),
                    is_external: true,
                },
            })
            .collect())
    }

    async fn refresh_table(&self, database: &Namespace, table: &str) -> CatalogResult<()> {
        self.forget(&database_name(database)?, table);
        Ok(())
    }

    async fn drop_table(
        &self,
        database: &Namespace,
        table: &str,
        options: DropTableOptions,
    ) -> CatalogResult<()> {
        let name = database_name(database)?;
        self.forget(&name, table);
        match self.client.delete_table(&name, table).await {
            Ok(()) => Ok(()),
            Err(e) if e.state_unknown() => Err(unknown_table_change(&name, table, e)),
            Err(e) if e.is_not_found() && options.if_exists => Ok(()),
            Err(e) => Err(table_error(&name, table, e)),
        }
    }

    /// Glue cannot rename a table: the table is created under the new name with the same
    /// definition, then the old name is deleted, as Iceberg's Glue catalog renames.
    async fn rename_table(
        &self,
        database: &Namespace,
        table: &str,
        destination_database: &Namespace,
        destination_table: &str,
    ) -> CatalogResult<()> {
        let from = database_name(database)?;
        let to = database_name(destination_database)?;
        self.forget(&from, table);
        self.forget(&to, destination_table);
        let (glue, _) = self.glue_table(&from, table).await?;
        match self
            .client
            .create_table(&to, &renamed_input(&glue, destination_table), None)
            .await
        {
            Ok(()) => {}
            Err(e) if e.state_unknown() => {
                return Err(unknown_table_change(&to, destination_table, e));
            }
            Err(e) if e.is_already_exists() => {
                return Err(CatalogError::AlreadyExists(
                    CatalogObject::Table,
                    qualified(&to, destination_table),
                ));
            }
            // CreateTable names a missing database so.
            Err(e) if e.is_not_found() => return Err(database_error(&to, e)),
            Err(e) => return Err(table_error(&to, destination_table, e)),
        }
        if let Err(e) = self.client.delete_table(&from, table).await {
            if e.state_unknown() {
                return Err(unknown_table_change(&from, table, e));
            }
            // Both names would point at the same files: undo the new one.
            if let Err(undo) = self.client.delete_table(&to, destination_table).await {
                log::error!(
                    "renaming {} left {} behind: {undo}",
                    qualified(&from, table),
                    qualified(&to, destination_table)
                );
            }
            return Err(table_error(&from, table, e));
        }
        Ok(())
    }

    async fn alter_table(
        &self,
        database: &Namespace,
        table: &str,
        options: AlterTableOptions,
    ) -> CatalogResult<()> {
        self.alter_table_atomically(database, table, vec![options])
            .await
    }

    /// Iceberg changes are in the metadata file the options point the table at; the
    /// pointer swap is the only change Glue records.
    async fn alter_table_atomically(
        &self,
        database: &Namespace,
        table: &str,
        options: Vec<AlterTableOptions>,
    ) -> CatalogResult<()> {
        let name = database_name(database)?;
        let publish_deadline = options
            .iter()
            .filter_map(AlterTableOptions::publish_deadline)
            .min();
        let pointer = options.iter().find_map(|option| match option {
            AlterTableOptions::SetTableProperties { properties }
            | AlterTableOptions::PublishMetadataLocation { properties, .. } => {
                metadata_location_update(properties).map(|new| {
                    (
                        new.to_string(),
                        previous_metadata_location_update(properties).map(ToString::to_string),
                    )
                })
            }
            _ => None,
        });
        let Some((new, previous)) = pointer else {
            return Err(CatalogError::NotSupported(format!(
                "ALTER TABLE on Glue table {} without a new Iceberg metadata file",
                qualified(&name, table)
            )));
        };
        self.swap_metadata_location(&name, table, previous.as_deref(), &new, publish_deadline)
            .await
    }

    async fn create_view(
        &self,
        _database: &Namespace,
        view: &str,
        _options: CreateViewOptions,
    ) -> CatalogResult<TableStatus> {
        Err(CatalogError::NotSupported(format!(
            "CREATE VIEW {view} in Glue catalog {}",
            self.name
        )))
    }

    async fn get_view(&self, database: &Namespace, view: &str) -> CatalogResult<TableStatus> {
        Err(CatalogError::NotFound(
            CatalogObject::View,
            format!("{}.{}", quote_namespace_if_needed(database), view),
        ))
    }

    async fn list_views(&self, _database: &Namespace) -> CatalogResult<Vec<TableStatus>> {
        Ok(Vec::new())
    }

    async fn drop_view(
        &self,
        database: &Namespace,
        view: &str,
        options: DropViewOptions,
    ) -> CatalogResult<()> {
        if options.if_exists {
            return Ok(());
        }
        Err(CatalogError::NotFound(
            CatalogObject::View,
            format!("{}.{}", quote_namespace_if_needed(database), view),
        ))
    }
}

impl GlueCatalogProvider {
    fn database_status(&self, db: Database) -> DatabaseStatus {
        DatabaseStatus {
            catalog: self.name.clone(),
            database: vec![db.name],
            comment: db.description,
            location: db.location_uri,
            properties: db.parameters.into_iter().collect(),
        }
    }
}

/// Glue databases have one-part names: no database has a longer one.
fn database_name(database: &Namespace) -> CatalogResult<String> {
    if !database.tail.is_empty() {
        return Err(CatalogError::NotFound(
            CatalogObject::Database,
            quote_namespace_if_needed(database),
        ));
    }
    Ok(database.head.to_string())
}

pub(crate) fn qualified(database: &str, table: &str) -> String {
    format!(
        "{}.{}",
        quote_name_if_needed(database),
        quote_name_if_needed(table)
    )
}

fn database_error(database: &str, error: GlueError) -> CatalogError {
    if error.is_not_found() {
        return CatalogError::NotFound(CatalogObject::Database, quote_name_if_needed(database));
    }
    catalog_error(error)
}

pub(crate) fn table_error(database: &str, table: &str, error: GlueError) -> CatalogError {
    if error.is_not_found() {
        return CatalogError::NotFound(CatalogObject::Table, qualified(database, table));
    }
    catalog_error(error)
}

fn unknown_table_change(database: &str, table: &str, error: GlueError) -> CatalogError {
    CatalogError::CommitStateUnknown(
        format!(
            "change to {} may have succeeded: {error}",
            qualified(database, table)
        )
        .into(),
    )
}

fn catalog_error(error: GlueError) -> CatalogError {
    if let GlueError::CommitRejected(message) = error {
        return CatalogError::CommitRejected(message);
    }
    match error.kind() {
        Some("AccessDeniedException") => CatalogError::Forbidden(error.to_string()),
        Some("ThrottlingException") => CatalogError::RateLimited(error.to_string()),
        Some("InvalidInputException") => CatalogError::InvalidArgument(error.to_string()),
        _ => CatalogError::External(error.to_string()),
    }
}
