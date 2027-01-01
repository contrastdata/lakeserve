use std::future::Future;
use std::sync::Arc;
use std::task::Poll;

use datafusion::arrow::datatypes::SchemaRef;
use lakeserve_common_datafusion::catalog::{DatabaseStatus, TableStatus};
use tokio::runtime::Handle;

use super::{
    AlterDatabaseOptions, AlterTableOptions, CatalogProvider, CreateDatabaseOptions,
    CreateTableMetadataRequirement, CreateTableOptions, CreateViewOptions, DropDatabaseOptions,
    DropTableOptions, DropViewOptions, Namespace, TableCreationDefaults, TableGcGuard,
};
use crate::error::{CatalogError, CatalogResult};
use crate::lakehouse::{
    BeginTableAccessRequest, LakehouseCapability, LakehouseCommitOutcome, LakehouseCommitRequest,
    LakehouseCreatePlan, LakehouseCreateRequest, LakehouseResolvedTable,
    LakehouseScanPlanningRequest, LakehouseScanPlanningResponse, ResolveLakehouseTableRequest,
    TableAccessSession,
};

pub struct RuntimeAwareCatalogProvider<P: CatalogProvider> {
    inner: Arc<P>,
    handle: Handle,
}

impl<P: CatalogProvider> RuntimeAwareCatalogProvider<P> {
    pub fn try_new<F>(initializer: F, handle: Handle) -> CatalogResult<Self>
    where
        F: FnOnce() -> CatalogResult<P>,
    {
        let _guard = handle.enter();
        let inner = Arc::new(initializer()?);
        Ok(Self { inner, handle })
    }

    async fn run<T: Send + 'static>(
        &self,
        name: &str,
        operation: impl Future<Output = CatalogResult<T>> + Send + 'static,
    ) -> CatalogResult<T> {
        run_in(&self.handle, name, operation).await
    }
}

/// Runs `operation`, named `name`, in the context of the runtime of `handle`: in place until it
/// first waits, which an answer from held state never does, and then as a task of that runtime,
/// so that what it waits on is driven there.
async fn run_in<T: Send + 'static>(
    handle: &Handle,
    name: &str,
    operation: impl Future<Output = CatalogResult<T>> + Send + 'static,
) -> CatalogResult<T> {
    let mut operation = Box::pin(operation);
    let first = std::future::poll_fn(|cx| {
        let _guard = handle.enter();
        Poll::Ready(operation.as_mut().poll(cx))
    })
    .await;
    match first {
        Poll::Ready(result) => result,
        Poll::Pending => handle
            .spawn(crate::publication::inheriting(operation))
            .await
            .map_err(|e| CatalogError::External(format!("Failed to execute {name}: {e}")))?,
    }
}

#[async_trait::async_trait]
impl<P: CatalogProvider + 'static> CatalogProvider for RuntimeAwareCatalogProvider<P> {
    fn get_name(&self) -> &str {
        self.inner.get_name()
    }

    async fn prepare(&self) -> CatalogResult<()> {
        let inner = self.inner.clone();
        self.run("prepare", async move { inner.prepare().await })
            .await
    }

    async fn create_database(
        &self,
        database: &Namespace,
        options: CreateDatabaseOptions,
    ) -> CatalogResult<DatabaseStatus> {
        let inner = self.inner.clone();
        let database = database.clone();
        self.run("create_database", async move {
            inner.create_database(&database, options).await
        })
        .await
    }

    async fn get_database(&self, database: &Namespace) -> CatalogResult<DatabaseStatus> {
        let inner = self.inner.clone();
        let database = database.clone();
        self.run("get_database", async move {
            inner.get_database(&database).await
        })
        .await
    }

    async fn list_databases(
        &self,
        prefix: Option<&Namespace>,
    ) -> CatalogResult<Vec<DatabaseStatus>> {
        let inner = self.inner.clone();
        let prefix = prefix.cloned();
        self.run("list_databases", async move {
            inner.list_databases(prefix.as_ref()).await
        })
        .await
    }

    async fn alter_database(
        &self,
        database: &Namespace,
        options: AlterDatabaseOptions,
    ) -> CatalogResult<()> {
        let inner = self.inner.clone();
        let database = database.clone();
        self.run("alter_database", async move {
            inner.alter_database(&database, options).await
        })
        .await
    }

    async fn drop_database(
        &self,
        database: &Namespace,
        options: DropDatabaseOptions,
    ) -> CatalogResult<()> {
        let inner = self.inner.clone();
        let database = database.clone();
        self.run("drop_database", async move {
            inner.drop_database(&database, options).await
        })
        .await
    }

    async fn create_table(
        &self,
        database: &Namespace,
        table: &str,
        options: CreateTableOptions,
    ) -> CatalogResult<TableStatus> {
        let inner = self.inner.clone();
        let database = database.clone();
        let table = table.to_string();
        self.run("create_table", async move {
            inner.create_table(&database, &table, options).await
        })
        .await
    }

    fn create_table_metadata_requirement(
        &self,
        options: &CreateTableOptions,
    ) -> CatalogResult<CreateTableMetadataRequirement> {
        self.inner.create_table_metadata_requirement(options)
    }

    fn lakehouse_capabilities(&self) -> Vec<LakehouseCapability> {
        self.inner.lakehouse_capabilities()
    }

    fn table_creation_defaults(&self) -> TableCreationDefaults {
        self.inner.table_creation_defaults()
    }

    fn purges_dropped_tables(&self) -> bool {
        self.inner.purges_dropped_tables()
    }

    async fn lock_table_for_gc(
        &self,
        database: &Namespace,
        table: &str,
    ) -> CatalogResult<Option<TableGcGuard>> {
        let inner = self.inner.clone();
        let database = database.clone();
        let table = table.to_string();
        self.run("lock_table_for_gc", async move {
            inner.lock_table_for_gc(&database, &table).await
        })
        .await
    }

    async fn resolve_lakehouse_table(
        &self,
        database: &Namespace,
        table: &str,
        request: ResolveLakehouseTableRequest,
    ) -> CatalogResult<LakehouseResolvedTable> {
        let inner = self.inner.clone();
        let database = database.clone();
        let table = table.to_string();
        self.run("resolve_lakehouse_table", async move {
            inner
                .resolve_lakehouse_table(&database, &table, request)
                .await
        })
        .await
    }

    async fn plan_lakehouse_create(
        &self,
        database: &Namespace,
        table: &str,
        request: LakehouseCreateRequest,
    ) -> CatalogResult<LakehouseCreatePlan> {
        let inner = self.inner.clone();
        let database = database.clone();
        let table = table.to_string();
        self.run("plan_lakehouse_create", async move {
            inner
                .plan_lakehouse_create(&database, &table, request)
                .await
        })
        .await
    }

    async fn begin_table_access(
        &self,
        database: &Namespace,
        table: &str,
        request: BeginTableAccessRequest,
    ) -> CatalogResult<TableAccessSession> {
        let inner = self.inner.clone();
        let database = database.clone();
        let table = table.to_string();
        self.run("begin_table_access", async move {
            inner.begin_table_access(&database, &table, request).await
        })
        .await
    }

    async fn plan_lakehouse_scan(
        &self,
        database: &Namespace,
        table: &str,
        request: LakehouseScanPlanningRequest,
    ) -> CatalogResult<LakehouseScanPlanningResponse> {
        let inner = self.inner.clone();
        let database = database.clone();
        let table = table.to_string();
        self.run("plan_lakehouse_scan", async move {
            inner.plan_lakehouse_scan(&database, &table, request).await
        })
        .await
    }

    async fn commit_lakehouse_table(
        &self,
        database: &Namespace,
        table: &str,
        request: LakehouseCommitRequest,
    ) -> CatalogResult<LakehouseCommitOutcome> {
        let inner = self.inner.clone();
        let database = database.clone();
        let table = table.to_string();
        self.run("commit_lakehouse_table", async move {
            inner
                .commit_lakehouse_table(&database, &table, request)
                .await
        })
        .await
    }

    async fn get_table_for_snapshot(
        &self,
        database: &Namespace,
        table: &str,
        snapshot_id: i64,
    ) -> CatalogResult<TableStatus> {
        let inner = self.inner.clone();
        let database = database.clone();
        let table = table.to_owned();
        self.run("get_table_for_snapshot", async move {
            inner
                .get_table_for_snapshot(&database, &table, snapshot_id)
                .await
        })
        .await
    }

    async fn get_table(&self, database: &Namespace, table: &str) -> CatalogResult<TableStatus> {
        let inner = self.inner.clone();
        let database = database.clone();
        let table = table.to_string();
        self.run("get_table", async move {
            inner.get_table(&database, &table).await
        })
        .await
    }

    async fn get_table_for_commit(
        &self,
        database: &Namespace,
        table: &str,
    ) -> CatalogResult<TableStatus> {
        let inner = self.inner.clone();
        let database = database.clone();
        let table = table.to_string();
        self.run("get_table_for_commit", async move {
            inner.get_table_for_commit(&database, &table).await
        })
        .await
    }

    async fn list_tables(&self, database: &Namespace) -> CatalogResult<Vec<TableStatus>> {
        let inner = self.inner.clone();
        let database = database.clone();
        self.run(
            "list_tables",
            async move { inner.list_tables(&database).await },
        )
        .await
    }

    async fn refresh_table(&self, database: &Namespace, table: &str) -> CatalogResult<()> {
        let inner = self.inner.clone();
        let database = database.clone();
        let table = table.to_string();
        self.handle
            .spawn(async move { inner.refresh_table(&database, &table).await })
            .await
            .map_err(|e| CatalogError::External(format!("Failed to execute refresh_table: {e}")))?
    }

    async fn drop_table(
        &self,
        database: &Namespace,
        table: &str,
        options: DropTableOptions,
    ) -> CatalogResult<()> {
        let inner = self.inner.clone();
        let database = database.clone();
        let table = table.to_string();
        self.run("drop_table", async move {
            inner.drop_table(&database, &table, options).await
        })
        .await
    }

    fn validate_alter_table(&self, options: &AlterTableOptions) -> CatalogResult<()> {
        self.inner.validate_alter_table(options)
    }

    async fn rename_table(
        &self,
        database: &Namespace,
        table: &str,
        destination_database: &Namespace,
        destination_table: &str,
    ) -> CatalogResult<()> {
        let inner = self.inner.clone();
        let database = database.clone();
        let table = table.to_string();
        let destination_database = destination_database.clone();
        let destination_table = destination_table.to_string();
        self.run("rename_table", async move {
            inner
                .rename_table(&database, &table, &destination_database, &destination_table)
                .await
        })
        .await
    }

    async fn alter_table(
        &self,
        database: &Namespace,
        table: &str,
        options: AlterTableOptions,
    ) -> CatalogResult<()> {
        let inner = self.inner.clone();
        let database = database.clone();
        let table = table.to_string();
        self.run("alter_table", async move {
            inner.alter_table(&database, &table, options).await
        })
        .await
    }

    async fn alter_table_with_schema(
        &self,
        database: &Namespace,
        table: &str,
        options: AlterTableOptions,
        schema: SchemaRef,
    ) -> CatalogResult<()> {
        let inner = self.inner.clone();
        let database = database.clone();
        let table = table.to_string();
        self.run("alter_table_with_schema", async move {
            inner
                .alter_table_with_schema(&database, &table, options, schema)
                .await
        })
        .await
    }

    async fn alter_table_atomically(
        &self,
        database: &Namespace,
        table: &str,
        options: Vec<AlterTableOptions>,
    ) -> CatalogResult<()> {
        let inner = self.inner.clone();
        let database = database.clone();
        let table = table.to_string();
        self.run("alter_table_atomically", async move {
            inner
                .alter_table_atomically(&database, &table, options)
                .await
        })
        .await
    }

    async fn create_view(
        &self,
        database: &Namespace,
        view: &str,
        options: CreateViewOptions,
    ) -> CatalogResult<TableStatus> {
        let inner = self.inner.clone();
        let database = database.clone();
        let view = view.to_string();
        self.run("create_view", async move {
            inner.create_view(&database, &view, options).await
        })
        .await
    }

    async fn get_view(&self, database: &Namespace, view: &str) -> CatalogResult<TableStatus> {
        let inner = self.inner.clone();
        let database = database.clone();
        let view = view.to_string();
        self.run(
            "get_view",
            async move { inner.get_view(&database, &view).await },
        )
        .await
    }

    async fn list_views(&self, database: &Namespace) -> CatalogResult<Vec<TableStatus>> {
        let inner = self.inner.clone();
        let database = database.clone();
        self.run(
            "list_views",
            async move { inner.list_views(&database).await },
        )
        .await
    }

    async fn drop_view(
        &self,
        database: &Namespace,
        view: &str,
        options: DropViewOptions,
    ) -> CatalogResult<()> {
        let inner = self.inner.clone();
        let database = database.clone();
        let view = view.to_string();
        self.run("drop_view", async move {
            inner.drop_view(&database, &view, options).await
        })
        .await
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::thread;
    use std::time::Duration;

    use tokio::runtime::{Builder, Runtime};

    use super::*;

    fn catalog_runtime() -> Runtime {
        Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap()
    }

    #[test]
    fn an_answer_from_held_state_comes_in_place_in_the_catalog_runtime() {
        let catalog = catalog_runtime();
        let caller = Builder::new_current_thread().build().unwrap();
        let (ran_on, runtime) = caller
            .block_on(run_in(catalog.handle(), "answer", async {
                Ok((thread::current().id(), Handle::current().id()))
            }))
            .unwrap();
        assert_eq!(ran_on, thread::current().id());
        assert_eq!(runtime, catalog.handle().id());
    }

    #[test]
    fn an_operation_that_waits_is_driven_by_the_catalog_runtime() {
        let catalog = catalog_runtime();
        let caller = Builder::new_current_thread().build().unwrap();
        let runtime = caller
            .block_on(run_in(catalog.handle(), "wait", async {
                tokio::time::sleep(Duration::from_millis(10)).await;
                Ok(Handle::current().id())
            }))
            .unwrap();
        assert_eq!(runtime, catalog.handle().id());
    }

    #[test]
    fn an_operation_that_fails_after_waiting_returns_its_error() {
        let catalog = catalog_runtime();
        let caller = Builder::new_current_thread().build().unwrap();
        let result: CatalogResult<()> = caller.block_on(run_in(catalog.handle(), "fail", async {
            tokio::task::yield_now().await;
            Err(CatalogError::Internal("failed after waiting".to_string()))
        }));
        assert!(
            matches!(result, Err(CatalogError::Internal(message)) if message == "failed after waiting")
        );
    }

    #[tokio::test]
    async fn cancelling_a_detached_catalog_attempt_only_reclaims_before_its_send() {
        use tokio::sync::oneshot;

        use crate::publication;

        for (tracked, sent, rejected) in [
            (false, false, false),
            (true, false, false),
            (true, true, false),
            (true, true, true),
        ] {
            let (waiting, entered) = oneshot::channel();
            let (release, resume) = oneshot::channel();
            let (finished, outcome) = oneshot::channel();
            let mut submitted = false;
            let handle = Handle::current();
            let work = run_in(&handle, "publish", async move {
                if tracked {
                    publication::preparing();
                }
                if sent {
                    publication::submitting()?;
                }
                if rejected {
                    publication::preparing_retry();
                }
                waiting.send(()).unwrap();
                resume.await.unwrap();
                finished
                    .send(!tracked || publication::submitting().is_ok())
                    .unwrap();
                Ok(())
            });
            let mut call = Box::pin(publication::track(&mut submitted, work));
            tokio::select! {
                result = &mut call => unreachable!("publish returned early: {result:?}"),
                result = entered => result.unwrap(),
            }
            drop(call);
            assert_eq!(submitted, !tracked || (sent && !rejected));
            release.send(()).unwrap();
            assert_eq!(outcome.await.unwrap(), !tracked);
        }
    }
}
