//! A standalone CREATE writes a unique Iceberg metadata file before registering its pointer.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use lakeserve_catalog::error::{CatalogError, CatalogResult};
use lakeserve_catalog::lakehouse::LakehouseCapability;
use lakeserve_catalog::provider::{
    AlterTableOptions, CatalogProvider, CreateDatabaseOptions, CreateTableMetadataRequirement,
    CreateTableOptions, CreateViewOptions, DropDatabaseOptions, DropTableOptions, DropViewOptions,
    LakeSourceCreateMetadataMode, Namespace, RuntimeAwareCatalogProvider,
};
use lakeserve_catalog::publication;
use lakeserve_common_datafusion::catalog::managed::metadata_location_update;
use lakeserve_common_datafusion::catalog::{DatabaseStatus, TableKind, TableStatus};
use lakeserve_common_datafusion::error::CommitStateUnknownError;
use lakeserve_iceberg::spec::TableMetadata;
use object_store::ObjectStoreExt;
use object_store::memory::InMemory;
use object_store::path::Path;
use tokio::sync::{Notify, oneshot};

use super::{Result, Tables};
use crate::tests::memory_catalog;

const CREATE: &str = "CREATE TABLE t (id BIGINT) USING iceberg LOCATION 's3://bucket/t'";
const IF_ABSENT: &str =
    "CREATE TABLE IF NOT EXISTS t (other STRING) USING iceberg LOCATION 's3://bucket/t'";

#[derive(Default)]
struct Gate {
    release: Notify,
    finished: Notify,
}

/// Like Glue, holds only the pointer, and may find that a competing creator already registered
/// its table while this request was preparing. No fixture code writes or deletes metadata.
struct PointerCatalog {
    catalog: Arc<dyn CatalogProvider>,
    prepared: Mutex<Option<oneshot::Sender<String>>>,
    gate: Arc<Gate>,
    lose_reply: bool,
}

#[async_trait::async_trait]
impl CatalogProvider for PointerCatalog {
    fn get_name(&self) -> &str {
        self.catalog.get_name()
    }

    fn lakehouse_capabilities(&self) -> Vec<LakehouseCapability> {
        vec![LakehouseCapability::IcebergMetadataPointer]
    }

    fn create_table_metadata_requirement(
        &self,
        _: &CreateTableOptions,
    ) -> CatalogResult<CreateTableMetadataRequirement> {
        Ok(CreateTableMetadataRequirement::LakeSource {
            mode: LakeSourceCreateMetadataMode::CatalogCoordinated,
        })
    }

    async fn create_table(
        &self,
        db: &Namespace,
        table: &str,
        options: CreateTableOptions,
    ) -> CatalogResult<TableStatus> {
        publication::preparing();
        let prepared = self
            .prepared
            .lock()
            .map_err(|e| CatalogError::Internal(e.to_string()))?
            .take();
        if let Some(prepared) = prepared {
            let uri = metadata_location_update(&options.properties)
                .ok_or_else(|| CatalogError::Internal("no staged metadata".into()))?;
            prepared
                .send(uri.to_owned())
                .map_err(|_| CatalogError::Internal("statement abandoned".into()))?;
            self.gate.release.notified().await;
        }
        let result = async {
            if options.mode.ignore_if_exists()
                && let Ok(existing) = self.catalog.get_table(db, table).await
            {
                return Ok(existing);
            }
            publication::submitting()?;
            let status = self.catalog.create_table(db, table, options).await?;
            if self.lose_reply {
                return Err(CommitStateUnknownError("lost CREATE reply".into()).into());
            }
            Ok(status)
        }
        .await;
        self.gate.finished.notify_one();
        result
    }

    async fn get_table(&self, db: &Namespace, table: &str) -> CatalogResult<TableStatus> {
        self.catalog.get_table(db, table).await
    }
    async fn get_view(&self, db: &Namespace, view: &str) -> CatalogResult<TableStatus> {
        self.catalog.get_view(db, view).await
    }
    async fn get_database(&self, db: &Namespace) -> CatalogResult<DatabaseStatus> {
        self.catalog.get_database(db).await
    }
    async fn create_database(
        &self,
        db: &Namespace,
        options: CreateDatabaseOptions,
    ) -> CatalogResult<DatabaseStatus> {
        self.catalog.create_database(db, options).await
    }
    async fn list_databases(&self, db: Option<&Namespace>) -> CatalogResult<Vec<DatabaseStatus>> {
        self.catalog.list_databases(db).await
    }
    async fn drop_database(
        &self,
        db: &Namespace,
        options: DropDatabaseOptions,
    ) -> CatalogResult<()> {
        self.catalog.drop_database(db, options).await
    }
    async fn list_tables(&self, db: &Namespace) -> CatalogResult<Vec<TableStatus>> {
        self.catalog.list_tables(db).await
    }
    async fn drop_table(
        &self,
        db: &Namespace,
        table: &str,
        options: DropTableOptions,
    ) -> CatalogResult<()> {
        self.catalog.drop_table(db, table, options).await
    }
    async fn alter_table(
        &self,
        db: &Namespace,
        table: &str,
        options: AlterTableOptions,
    ) -> CatalogResult<()> {
        self.catalog.alter_table(db, table, options).await
    }
    async fn create_view(
        &self,
        db: &Namespace,
        view: &str,
        options: CreateViewOptions,
    ) -> CatalogResult<TableStatus> {
        self.catalog.create_view(db, view, options).await
    }
    async fn list_views(&self, db: &Namespace) -> CatalogResult<Vec<TableStatus>> {
        self.catalog.list_views(db).await
    }
    async fn drop_view(
        &self,
        db: &Namespace,
        view: &str,
        options: DropViewOptions,
    ) -> CatalogResult<()> {
        self.catalog.drop_view(db, view, options).await
    }
}

struct Fixture {
    tables: Tables,
    store: Arc<InMemory>,
    gate: Arc<Gate>,
}

impl Fixture {
    fn new(lose_reply: bool) -> Result<(Self, oneshot::Receiver<String>)> {
        let gate = Arc::new(Gate::default());
        let (tx, rx) = oneshot::channel();
        let provider = PointerCatalog {
            catalog: memory_catalog()?,
            prepared: Mutex::new(Some(tx)),
            gate: Arc::clone(&gate),
            lose_reply,
        };
        let provider = RuntimeAwareCatalogProvider::try_new(
            || Ok(provider),
            tokio::runtime::Handle::current(),
        )?;
        let tables = Tables::sharing(Arc::new(provider), Arc::default())?;
        let store = Arc::new(InMemory::new());
        tables
            .session
            .runtime_env()
            .register_object_store(&url::Url::parse("s3://bucket")?, store.clone());
        Ok((
            Self {
                tables,
                store,
                gate,
            },
            rx,
        ))
    }

    async fn head(&self) -> Result<Option<Path>> {
        self.table_head("t").await
    }

    async fn table_head(&self, name: &str) -> Result<Option<Path>> {
        let catalog = &self.tables.catalog;
        match catalog.get_table(&catalog.default_namespace(), name).await {
            Ok(TableStatus {
                kind: TableKind::Table { properties, .. },
                ..
            }) => {
                let uri = metadata_location_update(&properties).ok_or("head has no pointer")?;
                Ok(Some(path(uri)?))
            }
            Err(CatalogError::NotFound(..)) => Ok(None),
            other => Err(format!("unexpected catalog lookup: {other:?}").into()),
        }
    }

    async fn metadata(&self, path: &Path) -> Result<TableMetadata> {
        let bytes = self.store.get(path).await?.bytes().await?;
        Ok(TableMetadata::from_json(&bytes)?)
    }

    async fn assert_removed(&self, path: &Path) -> Result<()> {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                match self.store.head(path).await {
                    Err(object_store::Error::NotFound { .. }) => return Ok(()),
                    Err(err) => return Err(err.into()),
                    Ok(_) => tokio::time::sleep(Duration::from_millis(10)).await,
                }
            }
        })
        .await
        .map_err(|_| format!("standalone CREATE leaked {path}"))?
    }
}

fn path(uri: &str) -> Result<Path> {
    Ok(Path::parse(
        uri.strip_prefix("s3://bucket/")
            .ok_or("unexpected metadata URI")?,
    )?)
}

async fn staged<T>(
    prepared: oneshot::Receiver<String>,
    query: impl Future<Output = Result<T>>,
) -> Result<Path> {
    tokio::select! {
        uri = prepared => path(&uri?),
        result = query => { result?; Err("CREATE returned without staging metadata".into()) }
    }
}

#[tokio::test]
async fn cancelled_before_submission() -> Result<()> {
    let (f, prepared) = Fixture::new(false)?;
    let mut create = Box::pin(f.tables.sql(CREATE));
    let file = staged(prepared, &mut create).await?;
    f.metadata(&file).await?;
    assert_eq!(f.head().await?, None);
    drop(create);
    f.gate.release.notify_one();
    tokio::time::timeout(Duration::from_secs(5), f.gate.finished.notified()).await?;
    assert_eq!(f.head().await?, None, "cancelled CREATE published");
    tokio::time::pause();
    f.assert_removed(&file).await
}

#[tokio::test]
async fn if_not_exists_race_discards_only_the_loser() -> Result<()> {
    let (f, prepared) = Fixture::new(false)?;
    let mut create = Box::pin(f.tables.sql(IF_ABSENT));
    let loser = staged(prepared, &mut create).await?;
    let loser_id = f.metadata(&loser).await?.table_uuid;
    f.tables.sql(CREATE).await?;
    let winner = f.head().await?.ok_or("competitor did not create t")?;
    let winner_id = f.metadata(&winner).await?.table_uuid;
    assert_ne!(winner, loser);
    assert_ne!(winner_id, loser_id);
    f.gate.release.notify_one();
    create.await?;
    tokio::time::pause();
    f.assert_removed(&loser).await?;
    assert_eq!(f.head().await?, Some(winner.clone()));
    assert_eq!(f.metadata(&winner).await?.table_uuid, winner_id);
    Ok(())
}

#[tokio::test]
async fn a_schema_less_competitor_cannot_adopt_prepared_catalog_metadata() -> Result<()> {
    let (f, prepared) = Fixture::new(false)?;
    let mut create = Box::pin(f.tables.sql(IF_ABSENT));
    let file = staged(prepared, &mut create).await?;
    let id = f.metadata(&file).await?.table_uuid;
    assert_eq!(f.head().await?, None);

    let error = f
        .tables
        .sql("CREATE TABLE t USING iceberg LOCATION 's3://bucket/t'")
        .await
        .err()
        .ok_or("schema-less CREATE adopted a pending table")?
        .to_string();
    assert!(error.contains("requires at least one column"), "{error}");
    assert_eq!(f.head().await?, None);
    f.gate.release.notify_one();
    create.await?;

    tokio::time::pause();
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(f.head().await?, Some(file.clone()));
    assert_eq!(f.metadata(&file).await?.table_uuid, id);
    Ok(())
}

#[tokio::test]
async fn schema_less_registration_still_accepts_hadoop_and_uuid_metadata() -> Result<()> {
    let (f, prepared) = Fixture::new(false)?;
    let mut create = Box::pin(f.tables.sql(CREATE));
    let seed = staged(prepared, &mut create).await?;
    f.gate.release.notify_one();
    create.await?;
    for (alias, name) in [
        ("hadoop", "v1.metadata.json"),
        (
            "uuid",
            "00002-d478181c-bdab-4769-81ed-f19a44ad18df.metadata.json",
        ),
    ] {
        let direct = Path::from(format!("t/metadata/{name}"));
        f.store.copy(&seed, &direct).await?;
        f.tables
            .sql(&format!(
                "CREATE TABLE {alias} USING iceberg LOCATION 's3://bucket/t'"
            ))
            .await?;
        assert_eq!(f.table_head(alias).await?, Some(direct));
    }
    Ok(())
}

#[tokio::test]
async fn catalog_creation_keeps_the_version_and_codec_of_its_explicit_metadata() -> Result<()> {
    use lakeserve_iceberg::table::metadata_loader::{
        load_metadata_file_bytes, metadata_file_version_from_path,
    };

    let (f, prepared) = Fixture::new(false)?;
    let sql = format!("{CREATE} TBLPROPERTIES ('write.metadata.compression-codec'='gzip')");
    let mut create = Box::pin(f.tables.sql(&sql));
    let file = staged(prepared, &mut create).await?;
    f.gate.release.notify_one();
    create.await?;
    assert_eq!(f.head().await?, Some(file.clone()));
    assert_eq!(metadata_file_version_from_path(file.as_ref()), Some(0));
    assert!(file.as_ref().ends_with(".gz.metadata.json"));
    let store: Arc<dyn object_store::ObjectStore> = f.store;
    let bytes = load_metadata_file_bytes(&store, file.as_ref()).await?;
    assert!(TableMetadata::from_json(&bytes)?.table_uuid.is_some());
    Ok(())
}

#[tokio::test]
async fn ambiguous_send_preserves_the_published_object() -> Result<()> {
    let (f, prepared) = Fixture::new(true)?;
    let mut create = Box::pin(f.tables.sql(CREATE));
    let file = staged(prepared, &mut create).await?;
    let id = f.metadata(&file).await?.table_uuid;
    f.gate.release.notify_one();
    let err = create
        .await
        .err()
        .ok_or("CREATE unexpectedly succeeded")?
        .to_string();
    assert!(err.contains("lost CREATE reply"), "{err}");
    tokio::time::pause();
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(f.head().await?, Some(file.clone()));
    assert_eq!(f.metadata(&file).await?.table_uuid, id);
    Ok(())
}
