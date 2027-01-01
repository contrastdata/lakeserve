//! The states of tables that the sessions of a server read, over a catalog that can be made to
//! answer late.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use lakeserve_common_datafusion::catalog::{
    DatabaseStatus, LakehouseOperation, TableKind, TableStatus,
};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::advance;

use crate::error::{CatalogError, CatalogObject, CatalogResult};
use crate::lakehouse::{
    LakehouseCommitOutcome, LakehouseCommitRequest, ResolveLakehouseTableRequest,
};
use crate::manager::pins::{NOT_HELD_FOR, TablePins};
use crate::manager::{CatalogManager, CatalogManagerOptions};
use crate::provider::{
    AlterTableOptions, CatalogProvider, CreateDatabaseOptions, CreateTableOptions,
    CreateTablePhase, CreateViewOptions, DropDatabaseOptions, DropTableOptions, DropViewOptions,
    Namespace,
};

const HOUR: Duration = Duration::from_secs(3600);
const SECOND: Duration = Duration::from_secs(1);

/// A catalog whose tables are each at a version, which every change to a table raises.
#[derive(Default)]
struct VersionedCatalog {
    tables: Mutex<HashMap<(Vec<String>, String), u64>>,
    /// The changes made to the tables of the catalog so far.
    changes: AtomicU64,
    /// The times the catalog was asked for a table as it is, and as it holds the table for
    /// reads.
    asked_as_it_is: AtomicU64,
    asked_for_reads: AtomicU64,
    /// Whether names that differ in case alone name one table, as they do in Glue.
    folds_case: bool,
    /// Whether the catalog holds the columns of its tables and not their metadata files, as a
    /// catalog of tables whose files are found by listing them does.
    lists_files: bool,
    /// What the next answer about a table tells that it was taken, and what it then waits for.
    held_answer: Mutex<Option<(oneshot::Sender<()>, oneshot::Receiver<()>)>>,
}

impl VersionedCatalog {
    fn key(&self, database: &Namespace, table: &str) -> (Vec<String>, String) {
        let database = Vec::<String>::from(database.clone());
        if self.folds_case {
            let database = database.iter().map(|name| name.to_lowercase()).collect();
            (database, table.to_lowercase())
        } else {
            (database, table.to_string())
        }
    }

    /// Creates the table, or changes it if it is there.
    fn change(&self, database: &Namespace, table: &str) {
        let version = self.changes.fetch_add(1, Ordering::Relaxed) + 1;
        let mut tables = self.tables.lock().unwrap();
        tables.insert(self.key(database, table), version);
    }

    fn remove(&self, database: &Namespace, table: &str) -> CatalogResult<()> {
        let removed = self
            .tables
            .lock()
            .unwrap()
            .remove(&self.key(database, table));
        removed.map(|_| ()).ok_or_else(|| not_found(table))
    }

    /// The times the catalog was asked for a table as it is, and as it holds the table for
    /// reads.
    fn asked(&self) -> (u64, u64) {
        let as_it_is = self.asked_as_it_is.load(Ordering::Relaxed);
        (as_it_is, self.asked_for_reads.load(Ordering::Relaxed))
    }

    async fn status(&self, database: &Namespace, table: &str) -> CatalogResult<TableStatus> {
        let version = self
            .tables
            .lock()
            .unwrap()
            .get(&self.key(database, table))
            .copied();
        let held = self.held_answer.lock().unwrap().take();
        if let Some((taken, released)) = held {
            let _ = taken.send(());
            let _ = released.await;
        }
        let version = version.ok_or_else(|| not_found(table))?;
        let property = match self.lists_files {
            true => "version",
            false => "metadata_location",
        };
        Ok(TableStatus {
            catalog: Some("c".to_string()),
            database: database.clone().into(),
            name: table.to_string(),
            kind: TableKind::Table {
                columns: vec![],
                comment: None,
                constraints: vec![],
                location: None,
                format: "iceberg".to_string(),
                partition_by: vec![],
                sort_by: vec![],
                bucket_by: None,
                properties: vec![(property.to_string(), version.to_string())],
                is_external: true,
            },
        })
    }

    /// Makes the next answer about a table wait once the catalog has taken it: the first of
    /// what is returned tells that it has, and the answer is given when the second is sent to.
    fn hold_next_answer(&self) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (taken, is_taken) = oneshot::channel();
        let (release, released) = oneshot::channel();
        *self.held_answer.lock().unwrap() = Some((taken, released));
        (is_taken, release)
    }
}

fn not_found(table: &str) -> CatalogError {
    CatalogError::NotFound(CatalogObject::Table, table.to_string())
}

#[async_trait::async_trait]
impl CatalogProvider for VersionedCatalog {
    fn get_name(&self) -> &str {
        "c"
    }

    async fn create_database(
        &self,
        _database: &Namespace,
        _options: CreateDatabaseOptions,
    ) -> CatalogResult<DatabaseStatus> {
        unreachable!()
    }

    async fn get_database(&self, _database: &Namespace) -> CatalogResult<DatabaseStatus> {
        unreachable!()
    }

    async fn list_databases(
        &self,
        _prefix: Option<&Namespace>,
    ) -> CatalogResult<Vec<DatabaseStatus>> {
        unreachable!()
    }

    async fn drop_database(
        &self,
        database: &Namespace,
        _options: DropDatabaseOptions,
    ) -> CatalogResult<()> {
        let (database, _) = self.key(database, "");
        let mut tables = self.tables.lock().unwrap();
        tables.retain(|(of, _), _| !of.starts_with(&database));
        Ok(())
    }

    async fn create_table(
        &self,
        database: &Namespace,
        table: &str,
        _options: CreateTableOptions,
    ) -> CatalogResult<TableStatus> {
        self.change(database, table);
        self.status(database, table).await
    }

    async fn get_table(&self, database: &Namespace, table: &str) -> CatalogResult<TableStatus> {
        self.asked_for_reads.fetch_add(1, Ordering::Relaxed);
        self.status(database, table).await
    }

    async fn get_table_for_commit(
        &self,
        database: &Namespace,
        table: &str,
    ) -> CatalogResult<TableStatus> {
        self.asked_as_it_is.fetch_add(1, Ordering::Relaxed);
        self.status(database, table).await
    }

    async fn list_tables(&self, _database: &Namespace) -> CatalogResult<Vec<TableStatus>> {
        unreachable!()
    }

    async fn drop_table(
        &self,
        database: &Namespace,
        table: &str,
        _options: DropTableOptions,
    ) -> CatalogResult<()> {
        self.remove(database, table)
    }

    async fn rename_table(
        &self,
        database: &Namespace,
        table: &str,
        destination_database: &Namespace,
        destination_table: &str,
    ) -> CatalogResult<()> {
        let mut tables = self.tables.lock().unwrap();
        let version = tables.remove(&self.key(database, table));
        let version = version.ok_or_else(|| not_found(table))?;
        tables.insert(self.key(destination_database, destination_table), version);
        Ok(())
    }

    async fn alter_table(
        &self,
        database: &Namespace,
        table: &str,
        _options: AlterTableOptions,
    ) -> CatalogResult<()> {
        self.change(database, table);
        Ok(())
    }

    async fn commit_lakehouse_table(
        &self,
        database: &Namespace,
        table: &str,
        request: LakehouseCommitRequest,
    ) -> CatalogResult<LakehouseCommitOutcome> {
        self.change(database, table);
        Ok(LakehouseCommitOutcome::Noop {
            context: request.context,
        })
    }

    async fn create_view(
        &self,
        _database: &Namespace,
        _view: &str,
        _options: CreateViewOptions,
    ) -> CatalogResult<TableStatus> {
        unreachable!()
    }

    async fn get_view(&self, _database: &Namespace, view: &str) -> CatalogResult<TableStatus> {
        Err(CatalogError::NotFound(
            CatalogObject::View,
            view.to_string(),
        ))
    }

    async fn list_views(&self, _database: &Namespace) -> CatalogResult<Vec<TableStatus>> {
        unreachable!()
    }

    async fn drop_view(
        &self,
        _database: &Namespace,
        _view: &str,
        _options: DropViewOptions,
    ) -> CatalogResult<()> {
        unreachable!()
    }
}

/// A server over the catalog, which has table `t` of database `d` at version 1.
struct Server {
    catalog: Arc<VersionedCatalog>,
    pins: Arc<TablePins>,
}

impl Server {
    fn new() -> Self {
        Self::over(VersionedCatalog::default())
    }

    fn over(catalog: VersionedCatalog) -> Self {
        let server = Self {
            catalog: Arc::new(catalog),
            pins: Arc::default(),
        };
        server.change("t");
        server
    }

    /// Changes the table in the catalog, as something other than the server does.
    fn change(&self, table: &str) {
        let database = vec!["d".to_string()].try_into().unwrap();
        self.catalog.change(&database, table);
    }

    fn session(&self) -> Arc<CatalogManager> {
        let catalog: Arc<dyn CatalogProvider> = self.catalog.clone();
        let options = CatalogManagerOptions {
            catalogs: HashMap::from([("c".to_string(), catalog)]),
            default_catalog: "c".to_string(),
            default_database: vec!["d".to_string()],
            global_temporary_database: vec!["global_temp".to_string()],
            global_temporary_views: Arc::default(),
        };
        let manager = CatalogManager::try_new(options).unwrap();
        Arc::new(manager.with_table_pins(Arc::clone(&self.pins)))
    }

    /// Starts a read of `t` by `session`, and returns once the catalog has taken its answer,
    /// which it gives when what is returned with the read is sent to.
    async fn read_held(
        &self,
        session: &Arc<CatalogManager>,
    ) -> (JoinHandle<Option<u64>>, oneshot::Sender<()>) {
        let (is_taken, release) = self.catalog.hold_next_answer();
        let session = Arc::clone(session);
        let read = tokio::spawn(async move { read(&session, "t").await });
        is_taken.await.unwrap();
        (read, release)
    }
}

/// The version of the table that a query of a session which allows an hour's staleness reads,
/// if the session finds the table.
async fn read(session: &CatalogManager, table: &str) -> Option<u64> {
    match session.get_table_or_view_within(&[table], Some(HOUR)).await {
        Ok(status) => match status.kind {
            TableKind::Table { properties, .. } => Some(properties[0].1.parse().unwrap()),
            _ => unreachable!(),
        },
        Err(CatalogError::NotFound(_, _)) => None,
        Err(error) => unreachable!("{error}"),
    }
}

fn alteration() -> AlterTableOptions {
    AlterTableOptions::SetPartitioning {
        partition_by: vec![],
    }
}

fn replacement() -> CreateTableOptions {
    CreateTableOptions {
        columns: vec![],
        comment: None,
        constraints: vec![],
        location: None,
        format: "iceberg".to_string(),
        partition_by: vec![],
        sort_by: vec![],
        bucket_by: None,
        mode: Default::default(),
        properties: vec![],
        is_external: true,
        phase: CreateTablePhase::Statement,
        publish_deadline: None,
    }
}

fn dropping() -> DropTableOptions {
    DropTableOptions {
        if_exists: false,
        purge: false,
    }
}

#[tokio::test(start_paused = true)]
async fn a_state_taken_before_a_commit_is_not_read_by_the_session_that_committed() {
    let server = Server::new();
    let (reader, writer, other) = (server.session(), server.session(), server.session());
    // The catalog takes its answer to the reader, the writer commits, and the answer arrives.
    let (answer, release) = server.read_held(&reader).await;
    advance(SECOND).await;
    writer.alter_table(&["t"], alteration()).await.unwrap();
    advance(SECOND).await;
    release.send(()).unwrap();
    assert_eq!(answer.await.unwrap(), Some(1));
    // The state lacks what the writer wrote: the sessions that wrote nothing read it.
    assert_eq!(read(&writer, "t").await, Some(2));
    assert_eq!(read(&other, "t").await, Some(1));
    assert_eq!(read(&reader, "t").await, Some(1));
}

#[tokio::test(start_paused = true)]
async fn a_session_that_writes_as_it_reads_reads_what_it_wrote() {
    let server = Server::new();
    let session = server.session();
    let (answer, release) = server.read_held(&session).await;
    advance(SECOND).await;
    session.alter_table(&["t"], alteration()).await.unwrap();
    advance(SECOND).await;
    release.send(()).unwrap();
    assert_eq!(answer.await.unwrap(), Some(1));
    assert_eq!(read(&session, "t").await, Some(2));
}

#[tokio::test(start_paused = true)]
async fn a_state_taken_before_its_table_was_dropped_is_read_by_no_other_query() {
    let server = Server::new();
    let (reader, writer, other) = (server.session(), server.session(), server.session());
    let (answer, release) = server.read_held(&reader).await;
    advance(SECOND).await;
    writer.drop_table(&["t"], dropping()).await.unwrap();
    advance(SECOND).await;
    release.send(()).unwrap();
    // The query that asked while the table was there reads it, as it would with no staleness.
    assert_eq!(answer.await.unwrap(), Some(1));
    assert_eq!(read(&other, "t").await, None);
    assert_eq!(read(&reader, "t").await, None);
    assert_eq!(read(&writer, "t").await, None);
}

#[tokio::test(start_paused = true)]
async fn a_state_taken_before_its_table_was_replaced_is_read_by_no_other_query() {
    let server = Server::new();
    let (reader, writer, other) = (server.session(), server.session(), server.session());
    let (answer, release) = server.read_held(&reader).await;
    advance(SECOND).await;
    writer.create_table(&["t"], replacement()).await.unwrap();
    advance(SECOND).await;
    release.send(()).unwrap();
    assert_eq!(answer.await.unwrap(), Some(1));
    assert_eq!(read(&other, "t").await, Some(2));
    // The state of the table that replaced it is held from then on.
    server.change("t");
    assert_eq!(read(&reader, "t").await, Some(2));
    assert_eq!(read(&writer, "t").await, Some(2));
}

#[tokio::test(start_paused = true)]
async fn a_table_is_one_under_every_spelling_that_differs_in_case_alone() {
    let server = Server::over(VersionedCatalog {
        folds_case: true,
        ..Default::default()
    });
    let (reader, writer) = (server.session(), server.session());
    assert_eq!(read(&reader, "t").await, Some(1));
    advance(SECOND).await;
    writer.alter_table(&["T"], alteration()).await.unwrap();
    advance(SECOND).await;
    // The writer reads what it wrote by the other spelling, and the reader the state held.
    assert_eq!(read(&writer, "t").await, Some(2));
    assert_eq!(read(&reader, "t").await, Some(1));
    // Each spelling has a state of its own, taken when a query first spelled the table so.
    assert_eq!(read(&reader, "T").await, Some(2));
    server.change("t");
    assert_eq!(read(&reader, "T").await, Some(2));
    assert_eq!(read(&reader, "t").await, Some(1));
    // A table dropped by one spelling is gone by all of them.
    writer.drop_table(&["T"], dropping()).await.unwrap();
    assert_eq!(read(&reader, "t").await, None);
    assert_eq!(read(&reader, "T").await, None);
}

#[tokio::test(start_paused = true)]
async fn a_table_that_was_renamed_is_not_read_by_the_name_it_had() {
    let server = Server::new();
    let (reader, writer) = (server.session(), server.session());
    assert_eq!(read(&reader, "t").await, Some(1));
    advance(SECOND).await;
    let renamed = ["t".to_string()];
    writer
        .rename_table(&renamed, &["u".to_string()])
        .await
        .unwrap();
    assert_eq!(read(&reader, "t").await, None);
    assert_eq!(read(&reader, "u").await, Some(1));
    // Nor is a table that takes the name read as the table that had it.
    server.change("t");
    writer
        .rename_table(&["u".to_string()], &renamed)
        .await
        .unwrap();
    assert_eq!(read(&reader, "u").await, None);
    assert_eq!(read(&reader, "t").await, Some(1));
}

#[tokio::test(start_paused = true)]
async fn a_table_whose_catalog_does_not_name_its_files_is_read_as_it_is() {
    let server = Server::over(VersionedCatalog {
        lists_files: true,
        ..Default::default()
    });
    let (reader, writer) = (server.session(), server.session());
    assert_eq!(read(&reader, "t").await, Some(1));
    server.change("t");
    assert_eq!(read(&reader, "t").await, Some(2));
    // The catalog is asked once for the table as it is, which tells that it does not name the
    // files of the table: the sessions then ask as those that allow no staleness do.
    for _ in 0..10 {
        assert_eq!(read(&writer, "t").await, Some(2));
    }
    assert_eq!(server.catalog.asked(), (1, 11));
    // And once again after a while, as the table may have come to be one whose files the
    // catalog names.
    advance(NOT_HELD_FOR).await;
    assert_eq!(read(&reader, "t").await, Some(2));
    assert_eq!(read(&reader, "t").await, Some(2));
    assert_eq!(server.catalog.asked(), (2, 12));
    // As may a table that replaces it.
    writer.create_table(&["t"], replacement()).await.unwrap();
    advance(SECOND).await;
    assert_eq!(read(&reader, "t").await, Some(3));
    assert_eq!(read(&reader, "t").await, Some(3));
    assert_eq!(server.catalog.asked(), (3, 13));
}

#[tokio::test(start_paused = true)]
async fn the_tables_of_a_database_that_was_dropped_are_missing() {
    let server = Server::new();
    let (reader, writer) = (server.session(), server.session());
    assert_eq!(read(&reader, "t").await, Some(1));
    advance(SECOND).await;
    writer.alter_table(&["t"], alteration()).await.unwrap();
    assert_eq!(read(&reader, "t").await, Some(1));
    let options = DropDatabaseOptions {
        if_exists: false,
        cascade: true,
    };
    writer.drop_database(&["d"], options).await.unwrap();
    assert_eq!(read(&reader, "t").await, None);
    assert_eq!(read(&writer, "t").await, None);
    // A table of that name in a database of that name is another table.
    advance(SECOND).await;
    server.change("t");
    assert_eq!(read(&reader, "t").await, Some(3));
    server.change("t");
    assert_eq!(read(&writer, "t").await, Some(3));
}

#[tokio::test(start_paused = true)]
async fn a_state_is_not_read_once_a_procedure_may_have_deleted_its_files() {
    let server = Server::new();
    let (reader, writer) = (server.session(), server.session());
    let request = |operation| ResolveLakehouseTableRequest {
        catalog_table: vec!["c".to_string(), "d".to_string(), "t".to_string()],
        operation,
        requested_format: None,
        options: vec![],
    };
    let commit = |context| LakehouseCommitRequest {
        context,
        format: "iceberg".to_string(),
        requirements: vec![],
        updates: vec![],
        expected_local_metadata_location: None,
        metadata_location_only: false,
        payload: None,
    };
    assert_eq!(read(&reader, "t").await, Some(1));
    advance(SECOND).await;
    // A write leaves the files of the state that the reader reads.
    let write = request(LakehouseOperation::Write);
    let resolved = writer.resolve_lakehouse_table(&["t"], write).await.unwrap();
    let written = commit(resolved.execution);
    writer
        .commit_lakehouse_table(&["t"], written)
        .await
        .unwrap();
    assert_eq!(read(&reader, "t").await, Some(1));
    // A procedure may delete them when it starts, as one that removes files does without a
    // commit.
    advance(SECOND).await;
    let maintenance = request(LakehouseOperation::Maintenance);
    let resolved = writer
        .resolve_lakehouse_table(&["t"], maintenance)
        .await
        .unwrap();
    assert_eq!(read(&reader, "t").await, Some(2));
    // Or when it commits, as one that expires snapshots does: a state taken while it ran is
    // of the snapshots from before.
    advance(SECOND).await;
    let expired = commit(resolved.execution);
    writer
        .commit_lakehouse_table(&["t"], expired)
        .await
        .unwrap();
    assert_eq!(read(&reader, "t").await, Some(3));
}
