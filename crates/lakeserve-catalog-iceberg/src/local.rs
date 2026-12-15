// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! A catalog of Iceberg tables kept in a warehouse in the layout of Iceberg's Hadoop catalog,
//! without a catalog service, so that Spark's `HadoopCatalog` and other engines read the same
//! warehouse.
//!
//! A namespace is a directory of the warehouse and a table is a directory of its namespace, at
//! `<warehouse>/<namespace>/<table>`, whose `metadata/v<N>.metadata.json` files are its versions. The
//! current version is the one in `metadata/version-hint.text` or, without it, the highest listed,
//! followed to the last of the versions written after it, as Iceberg's `HadoopTableOperations`
//! finds it. A commit checks its requirements against the current version, applies its updates
//! and writes the next version only if no other writer has, so that of two commits from one
//! version the second conflicts; the version hint is then updated, and readers do not rely on it.

use std::sync::Arc;

use futures::{StreamExt, TryStreamExt};
use lakeserve_catalog::error::{CatalogError, CatalogObject, CatalogResult};
use lakeserve_catalog::lakehouse::{
    LakehouseCapability, LakehouseCommitOutcome, LakehouseCommitRequest, LakehouseCreatePlan,
    LakehouseCreateRequest, LakehouseResolvedTable, ResolveLakehouseTableRequest,
    plan_lakehouse_create_from_requirement, resolve_lakehouse_table_status,
};
use lakeserve_catalog::provider::{
    AlterTableOptions, CatalogProvider, CreateDatabaseOptions, CreateTableMetadataRequirement,
    CreateTableOptions, CreateViewOptions, DropDatabaseOptions, DropTableOptions, DropViewOptions,
    Namespace, TableCreationDefaults, TableGcGuard,
};
use lakeserve_catalog::publication;
use lakeserve_catalog::utils::{quote_name_if_needed, quote_namespace_if_needed};
use lakeserve_common_datafusion::catalog::managed::metadata_location_value;
use lakeserve_common_datafusion::catalog::{
    DatabaseStatus, LakehouseOperation, PublishDeadline, TableKind, TableStatus,
};
use lakeserve_common_datafusion::utils::object_path::{
    check_local_directory_url, file_url_to_local_path, local_directory_url,
};
use lakeserve_iceberg::io::StoreContext;
use lakeserve_iceberg::operations::commit_retry::CommitRetryPolicy;
use lakeserve_iceberg::operations::metadata_commit::{
    MetadataFileCommit, MetadataFileStyle, MetadataWriteOutcome, apply_table_updates,
    check_requirements, delete_removed_metadata_files,
};
use lakeserve_iceberg::operations::purge::{is_not_found, reachable_files};
use lakeserve_iceberg::operations::staged::StagedTable;
use lakeserve_iceberg::spec::{TableMetadata, TableRequirement, TableUpdate};
use lakeserve_iceberg::table::metadata_loader::{
    load_metadata_file_bytes, metadata_file_version_from_path,
    metadata_location_to_object_path_string, table_metadata_location,
};
use lakeserve_iceberg::table::{load_present_table_metadata, metadata_file_gone};
use lakeserve_iceberg::utils::{
    file_url_from_absolute_path, parse_absolute_url, url_to_object_path,
};
use lakeserve_source::lakesource::delete_files;
use object_store::path::Path;
use object_store::{ObjectMeta, ObjectStore, ObjectStoreExt};
use url::Url;

use crate::r#gen;
use crate::metadata_files::TableMetadataFiles;
use crate::provider::{IcebergRestCatalogProvider, planned_table_status, table_definition};
use crate::table_state::{
    FetchError, Fetched, TableKey, TableStateOptions, TableStates, TableStatuses, hold_commit,
    table_states,
};

const VERSION_HINT: &str = "version-hint.text";
/// How many times a table directory is deleted again when a writer that has not seen the drop
/// yet adds a file to it meanwhile, which fails the deletion of the file's directory.
const REMOVE_ATTEMPTS: u32 = 5;
const REMOVE_RETRY_DELAY: std::time::Duration = std::time::Duration::from_millis(100);
/// The object that keeps a namespace without tables in an object store, which has no
/// directories.
const NAMESPACE_MARKER: &str = ".namespace";
/// How many files a dropped table deletes at once: its earlier metadata versions, and with
/// `PURGE` its files outside its directory.
const PURGE_DELETE_CONCURRENCY: usize = 64;
/// How many times a table's current metadata is looked up when the file of the version found is
/// gone before it is read.
const CURRENT_METADATA_ATTEMPTS: u32 = 3;

/// Where an `iceberg_local` catalog keeps its tables, and how long it holds their state.
#[derive(Debug, Clone)]
pub struct IcebergLocalCatalogOptions {
    /// The warehouse: a URL, or a local path, which is read as a `file://` URL.
    pub warehouse: String,
    pub table_state: TableStateOptions,
    /// The server's object stores and Iceberg metadata cache, through which the warehouse is
    /// read and written.
    pub files: Arc<TableMetadataFiles>,
}

/// Provider for Iceberg tables kept in a warehouse in the layout of Iceberg's Hadoop catalog.
#[derive(Clone)]
pub struct IcebergLocalCatalogProvider {
    name: String,
    /// The warehouse URL, which ends with a slash.
    warehouse: Url,
    files: Arc<TableMetadataFiles>,
    table_states: TableStates,
    table_statuses: TableStatuses,
    /// The properties of new tables that their statements do not set.
    table_defaults: Vec<(String, String)>,
    #[cfg(test)]
    pause_publication: Option<(bool, Arc<tokio::sync::Barrier>)>,
}

impl IcebergLocalCatalogProvider {
    pub fn try_new(name: String, options: IcebergLocalCatalogOptions) -> CatalogResult<Self> {
        let IcebergLocalCatalogOptions {
            warehouse,
            table_state,
            files,
        } = options;
        Ok(Self {
            name,
            warehouse: warehouse_url(&warehouse)?,
            table_states: table_states(table_state, Some(Arc::clone(&files))),
            files,
            table_statuses: TableStatuses::new(table_state.max_tables),
            table_defaults: vec![],
            #[cfg(test)]
            pause_publication: None,
        })
    }

    /// This catalog, giving new tables the properties `defaults` that their statements do not
    /// set.
    pub fn with_table_defaults(mut self, defaults: Vec<(String, String)>) -> Self {
        self.table_defaults = defaults;
        self
    }

    fn store(&self) -> CatalogResult<Arc<dyn ObjectStore>> {
        self.files
            .object_stores
            .get_store(&self.warehouse)
            .map_err(|e| {
                CatalogError::External(format!(
                    "cannot access the warehouse {}: {e}",
                    self.warehouse
                ))
            })
    }

    /// The directory of a namespace: `<warehouse>/<namespace parts...>/`.
    fn namespace_url(&self, database: &Namespace) -> CatalogResult<Url> {
        Vec::<String>::from(database.clone())
            .iter()
            .try_fold(self.warehouse.clone(), |url, name| {
                subdirectory_url(&url, directory_name(name)?)
            })
    }

    /// The directory of a table: `<warehouse>/<namespace parts...>/<table>/`.
    fn table_url(&self, database: &Namespace, table: &str) -> CatalogResult<Url> {
        subdirectory_url(&self.namespace_url(database)?, directory_name(table)?)
    }

    fn table_key(database: &Namespace, table: &str) -> TableKey {
        TableKey {
            namespace: Vec::<String>::from(database.clone()).join("\x1F"),
            table: table.to_string(),
            data_access: None,
        }
    }

    fn writable_root(&self) -> CatalogResult<std::path::PathBuf> {
        local_path(&self.warehouse)?.ok_or_else(|| {
            CatalogError::ReadOnly("object-storage iceberg_local warehouse; use an Iceberg REST or Glue catalog for writes".into())
        })
    }

    async fn publication_locks(
        &self,
        table: Option<&Url>,
    ) -> CatalogResult<(std::fs::File, Option<std::fs::File>)> {
        let root = self.writable_root()?;
        tokio::fs::create_dir_all(&root).await.map_err(|e| {
            CatalogError::External(format!("cannot open warehouse {}: {e}", root.display()))
        })?;
        let gate = lock_file(&root.join(".lakeserve-warehouse.lock"), table.is_none()).await?;
        let writer = match table {
            Some(url) => {
                let path = file_url_to_local_path(url)?;
                let relative = path
                    .strip_prefix(&root)
                    .map_err(|e| CatalogError::Internal(e.to_string()))?;
                Some(lock_file(&root.join(table_lock_name(relative)), true).await?)
            }
            None => None,
        };
        Ok((gate, writer))
    }

    async fn locked<T: Send + 'static>(
        &self,
        table: Option<&Url>,
        write: impl Future<Output = CatalogResult<T>> + Send + 'static,
    ) -> CatalogResult<T> {
        Self::run_locked(self.publication_locks(table).await?, write).await
    }

    async fn run_locked<T: Send + 'static>(
        locks: (std::fs::File, Option<std::fs::File>),
        write: impl Future<Output = CatalogResult<T>> + Send + 'static,
    ) -> CatalogResult<T> {
        tokio::spawn(publication::inheriting(async move {
            let _locks = locks;
            write.await
        }))
        .await
        .map_err(|e| CatalogError::External(format!("warehouse write task failed: {e}")))?
    }

    /// Loads a table through the held table state (see [`TableStates`]), so that queries within
    /// the staleness window read nothing; a load for a commit always reads the current version.
    async fn load_table_result(
        &self,
        database: &Namespace,
        table: &str,
        for_commit: bool,
    ) -> CatalogResult<Arc<r#gen::LoadTableResult>> {
        let key = Self::table_key(database, table);
        if !for_commit && let Some(result) = self.table_states.fresh(&key, None) {
            return Ok(result);
        }
        let table_url = self.table_url(database, table)?;
        let store = self.store()?;
        let files = Arc::clone(&self.files);
        let display = display_table(database, table);
        let fetch = move |etag: Option<String>| {
            let table_url = table_url.clone();
            let store = Arc::clone(&store);
            let files = Arc::clone(&files);
            let display = display.clone();
            async move { fetch_table(&files, store, &table_url, etag, display).await }
        };
        if for_commit {
            self.table_states.current(key, fetch).await
        } else {
            self.table_states.get(key, fetch).await
        }
    }

    async fn get_table_status(
        &self,
        database: &Namespace,
        table: &str,
        for_commit: bool,
    ) -> CatalogResult<TableStatus> {
        let result = self.load_table_result(database, table, for_commit).await?;
        self.table_statuses.get(database, table, &result, |result| {
            IcebergRestCatalogProvider::load_table_result_to_status(
                &self.name, database, table, result,
            )
        })
    }

    /// The table's current metadata and the location of its file, or `None` without a table.
    async fn current_metadata(
        &self,
        database: &Namespace,
        table: &str,
    ) -> CatalogResult<Option<(String, Arc<TableMetadata>)>> {
        // The file of the version found may be gone by the time it is read, when later commits
        // replaced it and their clean-up deleted it: the table is then looked up again.
        let mut attempt = 1;
        loop {
            let result = match self.load_table_result(database, table, true).await {
                Ok(result) => result,
                Err(CatalogError::NotFound(..)) => return Ok(None),
                Err(e) => return Err(e),
            };
            let location = result.metadata_location.clone().ok_or_else(|| {
                CatalogError::Internal(format!(
                    "{} has no metadata location",
                    display_table(database, table)
                ))
            })?;
            let file = metadata_location_to_object_path_string(&location)?;
            match load_present_table_metadata(&self.store()?, &self.files.cache, &location, &file)
                .await?
            {
                Some(metadata) => return Ok(Some((location, metadata))),
                None if attempt < CURRENT_METADATA_ATTEMPTS => attempt += 1,
                None => return Err(metadata_file_gone(&location).into()),
            }
        }
    }

    /// Commits `updates` to the table if `base`, its metadata and the location of its file, or
    /// `None` for a table that does not exist, meets `requirements`: the next version of the table
    /// is written unless another writer has written it, in which case the commit conflicts.
    async fn commit(
        &self,
        database: &Namespace,
        table: &str,
        base: Option<(String, Arc<TableMetadata>)>,
        requirements: &[TableRequirement],
        updates: &[TableUpdate],
        deadline: Option<PublishDeadline>,
    ) -> CatalogResult<r#gen::LoadTableResult> {
        #[cfg(test)]
        if let Some((false, barrier)) = &self.pause_publication {
            barrier.wait().await;
            barrier.wait().await;
        }
        let table_url = self.table_url(database, table)?;
        let locks = self.publication_locks(Some(&table_url)).await?;
        let display = display_table(database, table);
        let current = self.read_head(&table_url).await?;
        match (&base, &current) {
            (Some(_), None) => return Err(CatalogError::NotFound(CatalogObject::Table, display)),
            (Some((old, metadata)), Some((new, head)))
                if old == new && metadata.table_uuid == head.table_uuid => {}
            (None, None) => {}
            _ => {
                return Err(CatalogError::Conflict(format!(
                    "the head of {display} changed before publication"
                )));
            }
        }
        check_requirements(
            base.as_ref().map(|(_, metadata)| metadata.as_ref()),
            requirements,
        )
        .map_err(|e| CatalogError::Conflict(format!("commit to {display}: {e}")))?;
        let version = match &base {
            Some((location, _)) => metadata_file_version_from_path(location).ok_or_else(|| {
                CatalogError::Internal(format!("{location} is not a versioned metadata file"))
            })?,
            None if requirements.contains(&TableRequirement::NotExist) => {
                if !self.namespace_exists(database).await? {
                    return Err(CatalogError::NotFound(
                        CatalogObject::Namespace,
                        quote_namespace_if_needed(database),
                    ));
                }
                0
            }
            None => return Err(CatalogError::NotFound(CatalogObject::Table, display)),
        };
        let (metadata, removed_metadata_log) = apply_table_updates(
            base.as_ref()
                .map(|(location, metadata)| (metadata.as_ref(), location.as_str())),
            updates,
        )
        .map_err(|e| CatalogError::CommitRejected(format!("commit to {display}: {e}")))?;
        let moved = match &base {
            Some((_, base)) => metadata.location != base.location,
            None => !same_location(&metadata.location, &table_url),
        };
        if moved {
            return Err(CatalogError::NotSupported(format!(
                "location {} for {display}: an iceberg_local catalog keeps a table at {}",
                metadata.location,
                table_location(&table_url)
            )));
        }
        let store = self.store()?;
        let next = version.checked_add(1).ok_or_else(|| {
            CatalogError::CommitRejected(format!("metadata versions of {display} are exhausted"))
        })?;
        let file =
            MetadataFileCommit::prepare(&table_url, &metadata, next, MetadataFileStyle::Versioned)?;
        let store_context = StoreContext::new(Arc::clone(&store), &table_url)?;
        let key = Self::table_key(database, table);
        let catalog = self.clone();
        Self::run_locked(locks, async move {
            #[cfg(test)]
            if let Some((true, barrier)) = &catalog.pause_publication {
                barrier.wait().await;
                barrier.wait().await;
            }
            if let Some(deadline) = deadline {
                deadline
                    .check()
                    .map_err(|e| CatalogError::CommitRejected(e.to_string()))?;
                publication::submitting()?;
            }
            match file.write(&store_context).await {
                Ok(MetadataWriteOutcome::Written) => {}
                Ok(MetadataWriteOutcome::Conflict) => {
                    return Err(CatalogError::Conflict(format!(
                        "another commit wrote version {next} of {display} first"
                    )));
                }
                Err(e) => {
                    return Err(CatalogError::CommitStateUnknown(
                        format!(
                            "writing version {next} of {display} failed, and the commit may have succeeded: {e}. Check the table state before retrying"
                        )
                        .into(),
                    ));
                }
            }
            let hint = Path::from("metadata").join(VERSION_HINT);
            match store_context.prefixed.put(&hint, next.to_string().into()).await {
                Ok(_) => delete_removed_metadata_files(&store, &metadata, &removed_metadata_log).await,
                Err(e) => log::warn!("cannot advance the hint for {display}; retaining earlier metadata: {e}"),
            }
            let location = file.location().to_string();
            let tag = match store
                .head(&Path::from(metadata_location_to_object_path_string(
                    &location,
                )?))
                .await
            {
                Ok(object) => Some(object_tag(&object)),
                Err(e) => {
                    log::debug!("cannot read the version of {location}: {e}");
                    None
                }
            };
            let result = load_table_result(&location, &metadata)?;
            catalog.files.cache.insert_table_metadata(
                location.clone(),
                Arc::new(metadata),
                file.json_bytes(),
            );
            hold_commit(&catalog.table_states, &key, &location, &result.metadata, tag);
            Ok(result)
        })
        .await
    }

    async fn read_head(&self, url: &Url) -> CatalogResult<Option<(String, Arc<TableMetadata>)>> {
        let store = self.store()?;
        let Some(head) = current_metadata_file(store.as_ref(), &url_to_object_path(url)?)
            .await
            .map_err(|e| CatalogError::External(format!("cannot read the head of {url}: {e}")))?
        else {
            return Ok(None);
        };
        let location = table_metadata_location(url, head.location.as_ref())?;
        let bytes = load_metadata_file_bytes(&store, head.location.as_ref()).await?;
        let metadata = self.files.cache.decode_table_metadata(&location, &bytes)?;
        Ok(Some((location, metadata)))
    }

    async fn create_database_locked(
        &self,
        database: &Namespace,
        options: CreateDatabaseOptions,
    ) -> CatalogResult<DatabaseStatus> {
        let CreateDatabaseOptions {
            if_not_exists,
            comment,
            location,
            properties,
        } = options;
        let url = self.namespace_url(database)?;
        if comment.is_some()
            || !properties.is_empty()
            || location.is_some_and(|location| !same_location(&location, &url))
        {
            return Err(CatalogError::NotSupported(format!(
                "comments, properties and locations of namespaces in an iceberg_local catalog, which keeps {} at {}",
                quote_namespace_if_needed(database),
                table_location(&url)
            )));
        }
        if self.namespace_exists(database).await? {
            return if if_not_exists {
                self.database_status(database)
            } else {
                Err(CatalogError::AlreadyExists(
                    CatalogObject::Namespace,
                    quote_namespace_if_needed(database),
                ))
            };
        }
        if self.is_table(&url).await? {
            return Err(CatalogError::AlreadyExists(
                CatalogObject::Table,
                quote_namespace_if_needed(database),
            ));
        }
        tokio::fs::create_dir_all(file_url_to_local_path(&url)?)
            .await
            .map_err(|e| CatalogError::External(format!("cannot create {url}: {e}")))?;
        self.database_status(database)
    }

    async fn drop_database_locked(
        &self,
        database: &Namespace,
        options: DropDatabaseOptions,
    ) -> CatalogResult<()> {
        let DropDatabaseOptions { if_exists, cascade } = options;
        if !self.namespace_exists(database).await? {
            return if if_exists {
                Ok(())
            } else {
                Err(CatalogError::NotFound(
                    CatalogObject::Namespace,
                    quote_namespace_if_needed(database),
                ))
            };
        }
        let url = self.namespace_url(database)?;
        if cascade {
            // Each table is dropped as `DROP TABLE` drops it: its directory is deleted, and with
            // it everything in the namespace's directory.
            for table in self.list_tables(database).await? {
                let options = DropTableOptions {
                    if_exists: true,
                    purge: false,
                };
                self.drop_table_locked(database, &table.name, options)
                    .await?;
            }
            for child in self.list_databases(Some(database)).await? {
                let options = DropDatabaseOptions {
                    if_exists: true,
                    cascade: true,
                };
                Box::pin(self.drop_database_locked(&child.database.try_into()?, options)).await?;
            }
        } else {
            let listed = self
                .store()?
                .list_with_delimiter(Some(&url_to_object_path(&url)?))
                .await
                .map_err(|e| CatalogError::External(format!("cannot list {url}: {e}")))?;
            if !listed.common_prefixes.is_empty()
                || listed
                    .objects
                    .iter()
                    .any(|object| object.location.filename() != Some(NAMESPACE_MARKER))
            {
                return Err(CatalogError::InvalidArgument(format!(
                    "Cannot drop non-empty namespace '{}', use CASCADE",
                    quote_namespace_if_needed(database)
                )));
            }
        }
        self.remove_directory(&url).await
    }

    async fn drop_table_locked(
        &self,
        database: &Namespace,
        table: &str,
        options: DropTableOptions,
    ) -> CatalogResult<()> {
        let DropTableOptions { if_exists, purge } = options;
        let table_url = self.table_url(database, table)?;
        let Some((location, metadata)) = self.read_head(&table_url).await? else {
            return if if_exists {
                Ok(())
            } else {
                Err(CatalogError::NotFound(
                    CatalogObject::Table,
                    display_table(database, table),
                ))
            };
        };
        let purged = match purge {
            true => self.purged_files(&table_url, &location, &metadata).await?,
            false => Vec::new(),
        };
        let result = self.remove_table_directory(&table_url).await;
        self.table_states
            .invalidate(&Self::table_key(database, table));
        // A deletion that failed before the table's metadata was gone leaves the table, and its
        // files with it. Once the metadata is gone the table is dropped, and the files listed
        // for the purge can only be deleted now.
        if result.is_err() && !matches!(self.read_head(&table_url).await, Ok(None)) {
            return result;
        }
        self.delete_purged_files(&table_url, purged).await;
        result
    }

    /// The names of the directories in `url`, a directory of the warehouse, that can name a
    /// namespace or table.
    async fn subdirectories(&self, url: &Url) -> CatalogResult<Vec<String>> {
        let listed = match self
            .store()?
            .list_with_delimiter(Some(&url_to_object_path(url)?))
            .await
        {
            Ok(listed) => listed,
            Err(object_store::Error::NotFound { .. }) => return Ok(Vec::new()),
            Err(e) => {
                return Err(CatalogError::External(format!("cannot list {url}: {e}")));
            }
        };
        Ok(listed
            .common_prefixes
            .iter()
            .filter_map(|prefix| prefix.filename())
            .filter(|name| directory_name(name).is_ok())
            .map(ToString::to_string)
            .collect())
    }

    /// Whether a directory of the warehouse holds a table: a version hint, or else a metadata
    /// file, as Iceberg's Hadoop catalog tells tables from namespaces.
    async fn is_table(&self, url: &Url) -> CatalogResult<bool> {
        let store = self.store()?;
        let metadata = url_to_object_path(url)?.join("metadata");
        let error =
            |e: object_store::Error| CatalogError::External(format!("cannot read {url}: {e}"));
        match store.head(&metadata.clone().join(VERSION_HINT)).await {
            Ok(_) => return Ok(true),
            Err(object_store::Error::NotFound { .. }) => {}
            Err(e) => return Err(error(e)),
        }
        Ok(newest_listed_metadata_file(store.as_ref(), &metadata)
            .await
            .map_err(error)?
            .is_some())
    }

    async fn namespace_exists(&self, database: &Namespace) -> CatalogResult<bool> {
        let url = self.namespace_url(database)?;
        let parent = match database.tail.is_empty() {
            true => self.warehouse.clone(),
            false => self.namespace_url(&Namespace {
                head: Arc::clone(&database.head),
                tail: database.tail[..database.tail.len() - 1].to_vec(),
            })?,
        };
        let name = database.tail.last().unwrap_or(&database.head);
        Ok(self
            .subdirectories(&parent)
            .await?
            .iter()
            .any(|child| child.as_str() == name.as_ref())
            && !self.is_table(&url).await?)
    }

    fn database_status(&self, database: &Namespace) -> CatalogResult<DatabaseStatus> {
        Ok(DatabaseStatus {
            catalog: self.name.clone(),
            database: database.clone().into(),
            comment: None,
            location: Some(table_location(&self.namespace_url(database)?)),
            properties: Vec::new(),
        })
    }

    async fn remove_directory(&self, url: &Url) -> CatalogResult<()> {
        let path = file_url_to_local_path(url)?;
        let mut attempts = 0;
        loop {
            match tokio::fs::remove_dir_all(&path).await {
                Err(e)
                    if e.kind() == std::io::ErrorKind::DirectoryNotEmpty
                        && attempts < REMOVE_ATTEMPTS =>
                {
                    attempts += 1;
                    tokio::time::sleep(REMOVE_RETRY_DELAY).await;
                }
                Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
                    return Err(CatalogError::External(format!(
                        "cannot delete {}: {e}",
                        path.display()
                    )));
                }
                _ => return Ok(()),
            }
        }
    }

    /// Deletes the directory of a table: its version hint first, then its earlier metadata
    /// versions, then the current one, then the rest. A deletion that fails partway leaves the
    /// table at its current version, or a directory that holds no table, and never an earlier
    /// version of the table.
    async fn remove_table_directory(&self, table_url: &Url) -> CatalogResult<()> {
        let store = self.store()?;
        let metadata = url_to_object_path(table_url)?.join("metadata");
        let error = |e: object_store::Error| {
            CatalogError::External(format!("cannot delete {table_url}: {e}"))
        };
        let mut versions = match store.list_with_delimiter(Some(&metadata)).await {
            Ok(listed) => listed
                .objects
                .into_iter()
                .filter_map(|object| {
                    let name = object.location.filename()?;
                    let version =
                        metadata_file_version_from_path(name).filter(|_| name.starts_with('v'))?;
                    Some((version, object.location))
                })
                .collect::<Vec<_>>(),
            Err(object_store::Error::NotFound { .. }) => Vec::new(),
            Err(e) => return Err(error(e)),
        };
        versions.sort_by_key(|(version, _)| *version);
        let delete = |file: Path| {
            let store = Arc::clone(&store);
            async move {
                match store.delete(&file).await {
                    Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
                    Err(e) => Err(e),
                }
            }
        };
        delete(metadata.join(VERSION_HINT)).await.map_err(error)?;
        let current = versions.pop();
        futures::stream::iter(versions.into_iter().map(|(_, file)| delete(file)))
            .buffer_unordered(PURGE_DELETE_CONCURRENCY)
            .try_collect::<Vec<_>>()
            .await
            .map_err(error)?;
        if let Some((_, file)) = current {
            delete(file).await.map_err(error)?;
        }
        self.remove_directory(table_url).await
    }

    /// The files that purging the table in `table_url`, whose current metadata file is at
    /// `location`, deletes: every file its metadata versions reach. A table whose `gc.enabled`
    /// property is false cannot be purged, as Spark's Iceberg catalog refuses to.
    async fn purged_files(
        &self,
        table_url: &Url,
        location: &str,
        metadata: &TableMetadata,
    ) -> CatalogResult<Vec<String>> {
        if metadata
            .properties
            .get("gc.enabled")
            .is_some_and(|value| !value.trim().eq_ignore_ascii_case("true"))
        {
            return Err(CatalogError::InvalidArgument(
                "Cannot purge table: GC is disabled (deleting files may corrupt other tables)"
                    .to_string(),
            ));
        }
        reachable_files(table_url, &self.store()?, location)
            .await
            .map_err(CatalogError::DataFusionError)
    }

    /// Deletes the files of a purged table that are outside its directory, which deleting the
    /// directory has not deleted, leaving and logging those that cannot be deleted.
    async fn delete_purged_files(&self, table_url: &Url, files: Vec<String>) {
        let outside = files
            .into_iter()
            .filter(|file| !file.starts_with(table_url.as_str()))
            .collect();
        let purged = delete_files(self.files.object_stores.as_ref(), outside).await;
        log::debug!("purged {table_url}: {purged} outside the table directory");
    }
}

#[async_trait::async_trait]
impl CatalogProvider for IcebergLocalCatalogProvider {
    fn get_name(&self) -> &str {
        &self.name
    }

    /// Commits are requirements and updates, as for Iceberg REST catalogs, which this catalog
    /// applies itself.
    fn lakehouse_capabilities(&self) -> Vec<LakehouseCapability> {
        vec![
            LakehouseCapability::IcebergRestCommit,
            LakehouseCapability::ExactIcebergCommitBase,
            LakehouseCapability::HadoopMetadataHistory,
        ]
    }

    fn table_creation_defaults(&self) -> TableCreationDefaults {
        TableCreationDefaults {
            format: Some("iceberg".to_string()),
            assigns_location: true,
            properties: self.table_defaults.clone(),
        }
    }

    /// The catalog deletes a purged table's files itself, since it lists them before it deletes
    /// the table's directory, which holds its metadata (see `drop_table`).
    fn purges_dropped_tables(&self) -> bool {
        true
    }

    async fn lock_table_for_gc(
        &self,
        database: &Namespace,
        table: &str,
    ) -> CatalogResult<Option<TableGcGuard>> {
        let url = self.table_url(database, table)?;
        Ok(Some(Box::new(self.publication_locks(Some(&url)).await?)))
    }

    async fn resolve_lakehouse_table(
        &self,
        database: &Namespace,
        table: &str,
        request: ResolveLakehouseTableRequest,
    ) -> CatalogResult<LakehouseResolvedTable> {
        if request.operation != LakehouseOperation::Read {
            self.writable_root()?;
        }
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
        mut request: LakehouseCreateRequest,
    ) -> CatalogResult<LakehouseCreatePlan> {
        if request.options.location.is_none() {
            request.options.location = Some(table_location(&self.table_url(database, table)?));
        }
        let requirement = self.create_table_metadata_requirement(&request.options)?;
        Ok(plan_lakehouse_create_from_requirement(
            self.get_name(),
            request.catalog_table,
            &request.options,
            requirement,
            &self.lakehouse_capabilities(),
        ))
    }

    fn create_table_metadata_requirement(
        &self,
        options: &CreateTableOptions,
    ) -> CatalogResult<CreateTableMetadataRequirement> {
        self.writable_root()?;
        if !options.format.eq_ignore_ascii_case("iceberg") {
            return Err(CatalogError::NotSupported(format!(
                "Iceberg local catalog cannot create '{}' tables",
                options.format
            )));
        }
        Ok(CreateTableMetadataRequirement::None)
    }

    async fn create_database(
        &self,
        database: &Namespace,
        options: CreateDatabaseOptions,
    ) -> CatalogResult<DatabaseStatus> {
        let catalog = self.clone();
        let database = database.clone();
        self.locked(None, async move {
            catalog.create_database_locked(&database, options).await
        })
        .await
    }

    async fn get_database(&self, database: &Namespace) -> CatalogResult<DatabaseStatus> {
        if !self.namespace_exists(database).await? {
            return Err(CatalogError::NotFound(
                CatalogObject::Namespace,
                quote_namespace_if_needed(database),
            ));
        }
        self.database_status(database)
    }

    async fn list_databases(
        &self,
        prefix: Option<&Namespace>,
    ) -> CatalogResult<Vec<DatabaseStatus>> {
        let parent = match prefix {
            Some(prefix) => {
                let status = self.get_database(prefix).await?;
                (status.database, self.namespace_url(prefix)?)
            }
            None => (Vec::new(), self.warehouse.clone()),
        };
        let (parts, url) = parent;
        let mut databases = Vec::new();
        for name in self.subdirectories(&url).await? {
            if self.is_table(&subdirectory_url(&url, &name)?).await? {
                continue;
            }
            let mut database = parts.clone();
            database.push(name);
            databases.push(self.database_status(&database.try_into()?)?);
        }
        Ok(databases)
    }

    async fn drop_database(
        &self,
        database: &Namespace,
        options: DropDatabaseOptions,
    ) -> CatalogResult<()> {
        let catalog = self.clone();
        let database = database.clone();
        self.locked(None, async move {
            catalog.drop_database_locked(&database, options).await
        })
        .await
    }

    async fn create_table(
        &self,
        database: &Namespace,
        table: &str,
        mut options: CreateTableOptions,
    ) -> CatalogResult<TableStatus> {
        if options.publish_deadline.is_some() && !options.is_write_precondition {
            publication::preparing();
        }
        self.create_table_metadata_requirement(&options)?;
        let display = display_table(database, table);
        let table_url = self.table_url(database, table)?;
        let location = table_location(&table_url);
        if let Some(requested) = &options.location
            && !same_location(requested, &table_url)
        {
            return Err(CatalogError::InvalidArgument(format!(
                "an iceberg_local catalog keeps {display} at {location}, not {requested}"
            )));
        }
        if metadata_location_value(
            options
                .properties
                .iter()
                .map(|(key, value)| (key.as_str(), value.as_str())),
        )
        .is_some()
        {
            return Err(CatalogError::NotSupported(
                "registering an existing Iceberg table in an iceberg_local catalog".to_string(),
            ));
        }
        options.location = Some(location.clone());
        if options.mode.ignore_if_exists()
            && let Ok(existing) = self.get_table(database, table).await
        {
            return Ok(existing);
        }
        if options.is_write_precondition {
            return Ok(planned_table_status(&self.name, database, table, options));
        }
        let base = match options.mode.is_replace() {
            true => self.current_metadata(database, table).await?,
            false => None,
        };
        if base.is_none() && options.mode.replace_requires_existing() {
            return Err(CatalogError::NotFound(CatalogObject::Table, display));
        }
        let definition = table_definition(&options, location)?;
        let staged = match &base {
            Some((_, base)) => StagedTable::replace(base, definition),
            None => StagedTable::create(definition),
        }
        .map_err(|e| CatalogError::InvalidArgument(e.to_string()))?;
        let result = match self
            .commit(
                database,
                table,
                base,
                &staged.requirements,
                &staged.updates,
                options.publish_deadline,
            )
            .await
        {
            Err(CatalogError::Conflict(_)) if staged.creates_table() => {
                if options.mode.ignore_if_exists() {
                    return self.get_table_for_commit(database, table).await;
                }
                return Err(CatalogError::AlreadyExists(CatalogObject::Table, display));
            }
            result => result?,
        };
        IcebergRestCatalogProvider::load_table_result_to_status(
            &self.name, database, table, &result,
        )
    }

    async fn get_table(&self, database: &Namespace, table: &str) -> CatalogResult<TableStatus> {
        self.get_table_status(database, table, false).await
    }

    async fn get_table_for_commit(
        &self,
        database: &Namespace,
        table: &str,
    ) -> CatalogResult<TableStatus> {
        self.get_table_status(database, table, true)
            .await
            .map(crate::table_state::commit_status)
    }

    async fn list_tables(&self, database: &Namespace) -> CatalogResult<Vec<TableStatus>> {
        self.get_database(database).await?;
        let url = self.namespace_url(database)?;
        let mut tables = Vec::new();
        for name in self.subdirectories(&url).await? {
            if !self.is_table(&subdirectory_url(&url, &name)?).await? {
                continue;
            }
            tables.push(TableStatus {
                catalog: Some(self.name.clone()),
                database: database.clone().into(),
                kind: TableKind::Table {
                    columns: Vec::new(),
                    comment: None,
                    constraints: Vec::new(),
                    location: Some(table_location(&self.table_url(database, &name)?)),
                    format: "iceberg".to_string(),
                    partition_by: Vec::new(),
                    sort_by: Vec::new(),
                    bucket_by: None,
                    properties: Vec::new(),
                    is_external: true,
                },
                name,
            });
        }
        Ok(tables)
    }

    async fn refresh_table(&self, database: &Namespace, table: &str) -> CatalogResult<()> {
        self.table_states
            .invalidate(&Self::table_key(database, table));
        Ok(())
    }

    /// Drops a table by deleting its directory, which is the table's entry in this catalog, as
    /// Iceberg's `HadoopCatalog.dropTable` does: with or without `PURGE`, everything in the
    /// directory is deleted, data files included, whatever `gc.enabled` says. Nothing outside
    /// the directory is deleted without `PURGE`.
    ///
    /// With `PURGE`, the files that the table's metadata reaches are listed first and those
    /// outside the directory (such as data files under a `write.data.path` elsewhere) are
    /// deleted once the table's metadata is gone, also when deleting the rest of the directory
    /// fails; a table whose `gc.enabled` property is false, or whose files cannot be listed, is
    /// not dropped.
    async fn drop_table(
        &self,
        database: &Namespace,
        table: &str,
        options: DropTableOptions,
    ) -> CatalogResult<()> {
        let catalog = self.clone();
        let database = database.clone();
        let url = self.table_url(&database, table)?;
        let table = table.to_string();
        self.locked(Some(&url), async move {
            catalog.drop_table_locked(&database, &table, options).await
        })
        .await
    }

    /// Tables cannot be renamed, as in Iceberg's Hadoop catalog: a table is the directory that
    /// its metadata and manifests name.
    async fn rename_table(
        &self,
        _database: &Namespace,
        _table: &str,
        _destination_database: &Namespace,
        _destination_table: &str,
    ) -> CatalogResult<()> {
        Err(CatalogError::NotSupported(
            "RENAME TABLE in an iceberg_local catalog, whose tables are the directories their metadata names"
                .to_string(),
        ))
    }

    /// Commits the change with requirements and updates derived from the table's current
    /// metadata, deriving them again from the current metadata after a conflict.
    async fn alter_table(
        &self,
        database: &Namespace,
        table: &str,
        options: AlterTableOptions,
    ) -> CatalogResult<()> {
        let operation = (&options).into();
        let mut attempts = None;
        loop {
            let Some((location, metadata)) = self.current_metadata(database, table).await? else {
                return Err(CatalogError::NotFound(
                    CatalogObject::Table,
                    display_table(database, table),
                ));
            };
            let attempts = match &mut attempts {
                Some(attempts) => attempts,
                None => attempts.insert(
                    CommitRetryPolicy::from_properties(&metadata.properties)
                        .map_err(CatalogError::InvalidArgument)?
                        .start(),
                ),
            };
            let (requirements, updates) =
                lakeserve_iceberg::ddl::catalog_alter_updates(&metadata, &operation)?;
            if updates.is_empty() {
                return Ok(());
            }
            let base = Some((location, metadata));
            let conflict = match self
                .commit(database, table, base, &requirements, &updates, None)
                .await
            {
                Ok(_) => return Ok(()),
                Err(CatalogError::Conflict(message)) => message,
                Err(e) => return Err(e),
            };
            if !attempts.retry().await {
                return Err(CatalogError::Conflict(format!(
                    "{conflict} (after {} attempts)",
                    attempts.failed()
                )));
            }
            log::debug!("retrying ALTER TABLE after a commit conflict: {conflict}");
        }
    }

    async fn commit_lakehouse_table(
        &self,
        database: &Namespace,
        table: &str,
        request: LakehouseCommitRequest,
    ) -> CatalogResult<LakehouseCommitOutcome> {
        if request.context.publish_deadline.is_some() {
            publication::preparing();
        }
        let LakehouseCommitRequest {
            context,
            format,
            expected_local_metadata_location,
            requirements,
            updates,
            payload,
        } = request;
        if !format.eq_ignore_ascii_case("iceberg") {
            return Err(CatalogError::NotSupported(format!(
                "Iceberg local catalog cannot commit '{format}' tables",
            )));
        }
        let requirements = requirements
            .into_iter()
            .map(serde_json::from_value)
            .collect::<Result<Vec<TableRequirement>, _>>()
            .map_err(|e| {
                CatalogError::External(format!("Failed to parse Iceberg commit requirements: {e}"))
            })?;
        let updates = updates
            .into_iter()
            .map(serde_json::from_value)
            .collect::<Result<Vec<TableUpdate>, _>>()
            .map_err(|e| {
                CatalogError::External(format!("Failed to parse Iceberg commit updates: {e}"))
            })?;
        let base = self.current_metadata(database, table).await?;
        if let Some(expected) = &expected_local_metadata_location
            && base.as_ref().map(|(location, _)| location) != Some(expected)
        {
            return Err(CatalogError::Conflict(format!(
                "metadata of {} changed since expiry was prepared at {expected}",
                display_table(database, table)
            )));
        }
        let result = self
            .commit(
                database,
                table,
                base,
                &requirements,
                &updates,
                context.publish_deadline,
            )
            .await?;
        let payload = match payload {
            Some(payload) => payload,
            None => serde_json::to_value(r#gen::CommitTableResponse {
                metadata_location: result.metadata_location.unwrap_or_default(),
                metadata: result.metadata,
            })
            .map_err(|e| {
                CatalogError::External(format!("Failed to serialize commit response: {e}"))
            })?,
        };
        Ok(LakehouseCommitOutcome::Committed {
            context,
            payload: Some(payload),
        })
    }

    async fn create_view(
        &self,
        _database: &Namespace,
        _view: &str,
        _options: CreateViewOptions,
    ) -> CatalogResult<TableStatus> {
        Err(CatalogError::NotSupported(
            "views in an iceberg_local catalog".to_string(),
        ))
    }

    async fn get_view(&self, database: &Namespace, view: &str) -> CatalogResult<TableStatus> {
        Err(CatalogError::NotFound(
            CatalogObject::View,
            display_table(database, view),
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
        let DropViewOptions { if_exists } = options;
        if if_exists {
            return Ok(());
        }
        Err(CatalogError::NotFound(
            CatalogObject::View,
            display_table(database, view),
        ))
    }
}

/// The URL of a warehouse given as a URL or as a local path, ending with a slash.
fn warehouse_url(warehouse: &str) -> CatalogResult<Url> {
    let invalid = |e: String| {
        CatalogError::InvalidArgument(format!(
            "invalid iceberg_local warehouse '{warehouse}': {e}"
        ))
    };
    let mut url = match parse_absolute_url(warehouse) {
        Some(url) if url.scheme() == "file" => {
            check_local_directory_url(&url)
                .map_err(|e| invalid(format!("{e}; choose another directory")))?;
            url
        }
        Some(url) => url,
        None => {
            let path = std::path::absolute(warehouse).map_err(|e| invalid(e.to_string()))?;
            local_directory_url(&path)
                .map_err(|e| invalid(format!("{e}; choose another directory")))?
        }
    };
    if !url.path().ends_with('/') {
        url.set_path(&format!("{}/", url.path()));
    }
    Ok(url)
}

/// The URL of the directory `name` in the directory `url`.
fn subdirectory_url(url: &Url, name: &str) -> CatalogResult<Url> {
    url.join(&format!("{name}/"))
        .map_err(|e| CatalogError::InvalidArgument(format!("cannot name {name} in {url}: {e}")))
}

/// A namespace or table name, which names a directory of the warehouse as it is.
fn directory_name(name: &str) -> CatalogResult<&str> {
    if !name.is_empty()
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
    {
        return Ok(name);
    }
    Err(CatalogError::InvalidArgument(format!(
        "'{name}' cannot name a namespace or table of an iceberg_local catalog, whose names have only letters, digits, '_' and '-'"
    )))
}

/// The location of a directory of the warehouse, without a trailing slash, as Iceberg records
/// table locations.
fn table_location(url: &Url) -> String {
    url.as_str().trim_end_matches('/').to_string()
}

/// Whether `location`, a URL or a local path, is the directory `url`.
fn same_location(location: &str, url: &Url) -> bool {
    parse_absolute_url(location)
        .or_else(|| file_url_from_absolute_path(location))
        .is_some_and(|location| table_location(&location) == table_location(url))
}

fn local_path(url: &Url) -> CatalogResult<Option<std::path::PathBuf>> {
    (url.scheme() == "file")
        .then(|| file_url_to_local_path(url))
        .transpose()
        .map_err(|e| CatalogError::InvalidArgument(format!("{url} is not a local path: {e}")))
}

fn table_lock_name(relative: &std::path::Path) -> String {
    let hash = relative
        .as_os_str()
        .as_encoded_bytes()
        .iter()
        .fold(0xcbf29ce484222325u64, |hash, byte| {
            (hash ^ u64::from(byte.to_ascii_lowercase())).wrapping_mul(0x100000001b3)
        });
    format!(".lakeserve-table-{:02x}.lock", hash as u8)
}

/// Maximum time a local catalog operation waits to acquire an OS file lock before failing with a
/// retryable [`CatalogError::Unavailable`].
const LOCK_WAIT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

async fn lock_file(path: &std::path::Path, exclusive: bool) -> CatalogResult<std::fs::File> {
    lock_file_with_timeout(path, exclusive, LOCK_WAIT_TIMEOUT).await
}

async fn lock_file_with_timeout(
    path: &std::path::Path,
    exclusive: bool,
    timeout: std::time::Duration,
) -> CatalogResult<std::fs::File> {
    let failed =
        |e: std::io::Error| CatalogError::External(format!("cannot lock {}: {e}", path.display()));
    let file = tokio::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(path)
        .await
        .map_err(failed)?
        .into_std()
        .await;
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let lock = if exclusive {
            file.try_lock()
        } else {
            file.try_lock_shared()
        };
        match lock {
            Ok(()) => return Ok(file),
            Err(std::fs::TryLockError::WouldBlock) => {
                let now = tokio::time::Instant::now();
                if now >= deadline {
                    return Err(CatalogError::Unavailable(format!(
                        "timed out waiting {}ms for local catalog lock {}: retry later",
                        timeout.as_millis(),
                        path.display()
                    )));
                }
                let step = std::time::Duration::from_millis(10).min(deadline - now);
                tokio::time::sleep(step).await;
            }
            Err(std::fs::TryLockError::Error(e)) => return Err(failed(e)),
        }
    }
}

fn display_table(database: &Namespace, table: &str) -> String {
    format!(
        "{}.{}",
        quote_namespace_if_needed(database),
        quote_name_if_needed(table)
    )
}

/// The ETag of a metadata file: its location and its version of the object, so that a table
/// dropped and created again at the same version is read again.
fn object_tag(object: &ObjectMeta) -> String {
    match &object.e_tag {
        Some(e_tag) => format!("{}#{e_tag}", object.location),
        None => format!(
            "{}#{}-{}",
            object.location, object.last_modified, object.size
        ),
    }
}

/// The names the metadata file of a version may have, as Iceberg's Hadoop catalog looks for
/// them: uncompressed, then compressed with gzip in the current and the earlier naming.
fn metadata_file_names(version: i32) -> [String; 3] {
    [
        format!("v{version}.metadata.json"),
        format!("v{version}.gz.metadata.json"),
        format!("v{version}.metadata.json.gz"),
    ]
}

/// The metadata file of `version` in `metadata`, the metadata directory of a table.
async fn metadata_file(
    store: &dyn ObjectStore,
    metadata: &Path,
    version: i32,
) -> object_store::Result<Option<ObjectMeta>> {
    let paths = metadata_file_names(version).map(|name| metadata.clone().join(name));
    for head in futures::future::join_all(paths.iter().map(|path| store.head(path))).await {
        match head {
            Ok(object) => return Ok(Some(object)),
            Err(object_store::Error::NotFound { .. }) => {}
            Err(e) => return Err(e),
        }
    }
    Ok(None)
}

/// The listed metadata file of the highest version in `metadata`, the metadata directory of a
/// table.
async fn newest_listed_metadata_file(
    store: &dyn ObjectStore,
    metadata: &Path,
) -> object_store::Result<Option<(i32, ObjectMeta)>> {
    let listed = match store.list_with_delimiter(Some(metadata)).await {
        Ok(listed) => listed,
        Err(object_store::Error::NotFound { .. }) => return Ok(None),
        Err(e) => return Err(e),
    };
    Ok(listed
        .objects
        .into_iter()
        .filter_map(|object| {
            let name = object.location.filename()?;
            let version =
                metadata_file_version_from_path(name).filter(|_| name.starts_with('v'))?;
            Some((version, object))
        })
        .max_by_key(|(version, _)| *version))
}

/// The current metadata file of the table in `table`: that of the hinted version, or else the
/// newest listed, followed to the last version written after it.
async fn current_metadata_file(
    store: &dyn ObjectStore,
    table: &Path,
) -> object_store::Result<Option<ObjectMeta>> {
    let metadata = table.clone().join("metadata");
    let hinted = match store.get(&metadata.clone().join(VERSION_HINT)).await {
        Ok(hint) => String::from_utf8_lossy(&hint.bytes().await?)
            .trim()
            .parse::<i32>()
            .ok(),
        Err(object_store::Error::NotFound { .. }) => None,
        Err(e) => return Err(e),
    };
    let hinted = match hinted {
        Some(version) => metadata_file(store, &metadata, version)
            .await?
            .map(|object| (version, object)),
        None => None,
    };
    let current = match hinted {
        Some(current) => Some(current),
        None => newest_listed_metadata_file(store, &metadata).await?,
    };
    let Some((mut version, mut current)) = current else {
        return Ok(None);
    };
    while version < i32::MAX
        && let Some(next) = metadata_file(store, &metadata, version + 1).await?
    {
        version += 1;
        current = next;
    }
    Ok(Some(current))
}

/// The load result of the metadata file at `location`, as a REST catalog would return it.
fn load_table_result(
    location: &str,
    metadata: &TableMetadata,
) -> CatalogResult<r#gen::LoadTableResult> {
    let json = metadata
        .to_json()
        .map_err(|e| CatalogError::External(format!("Invalid Iceberg table metadata: {e}")))?;
    let metadata = serde_json::from_slice(&json)
        .map_err(|e| CatalogError::External(format!("Invalid Iceberg table metadata: {e}")))?;
    Ok(r#gen::LoadTableResult {
        config: None,
        metadata: Box::new(metadata),
        metadata_location: Some(location.to_string()),
        storage_credentials: None,
    })
}

/// Reads the current metadata of the table in `table_url` unless its file is the one `etag`
/// names, and classifies the outcome for [`TableStates`]. A file that is read replaces what the
/// metadata cache holds for its location.
async fn fetch_table(
    files: &TableMetadataFiles,
    store: Arc<dyn ObjectStore>,
    table_url: &Url,
    etag: Option<String>,
    display: String,
) -> Result<Fetched, FetchError> {
    let failed = |e: String| CatalogError::External(format!("Failed to load table {display}: {e}"));
    let table =
        url_to_object_path(table_url).map_err(|e| FetchError::Failed(failed(e.to_string())))?;
    let current = async || match current_metadata_file(store.as_ref(), &table).await {
        Ok(Some(file)) => Ok(file),
        Ok(None) => Err(FetchError::Gone(CatalogError::NotFound(
            CatalogObject::Table,
            display.clone(),
        ))),
        Err(
            e @ (object_store::Error::PermissionDenied { .. }
            | object_store::Error::Unauthenticated { .. }),
        ) => Err(FetchError::Gone(failed(e.to_string()))),
        Err(e) => Err(FetchError::Unavailable(failed(e.to_string()))),
    };
    let mut attempt = 1;
    let (location, tag, bytes) = loop {
        let file = current().await?;
        let tag = object_tag(&file);
        if etag.as_deref() == Some(tag.as_str()) {
            return Ok(Fetched::NotModified);
        }
        let location = table_metadata_location(table_url, file.location.as_ref())
            .map_err(|e| FetchError::Failed(failed(e.to_string())))?;
        match load_metadata_file_bytes(&store, file.location.as_ref()).await {
            Ok(bytes) => break (location, tag, bytes),
            Err(e) if is_not_found(&e) && attempt < CURRENT_METADATA_ATTEMPTS => attempt += 1,
            Err(e) if is_not_found(&e) => {
                return Err(FetchError::Failed(metadata_file_gone(&location).into()));
            }
            Err(e) => return Err(FetchError::Unavailable(failed(e.to_string()))),
        }
    };
    let metadata = files
        .cache
        .decode_table_metadata(&location, &bytes)
        .map_err(|e| FetchError::Unavailable(failed(e.to_string())))?;
    let result = load_table_result(&location, &metadata).map_err(FetchError::Failed)?;
    Ok(Fetched::Loaded {
        result,
        etag: Some(tag),
    })
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests;
