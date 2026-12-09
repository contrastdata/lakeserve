use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use futures::stream::BoxStream;
use lakeserve_catalog::credentials::EmptyCatalogCredentials;
use lakeserve_catalog_iceberg::{IcebergRestCatalogOptions, IcebergRestCatalogProvider};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use tokio::sync::{Notify, mpsc};
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

use super::{FAR_FUTURE, Result, Tables, local, local_file, metadata};

#[derive(Debug)]
struct LateCopy {
    store: Arc<InMemory>,
    copying: mpsc::UnboundedSender<(Path, Path)>,
    release: Arc<Notify>,
    landed: mpsc::UnboundedSender<bool>,
}

impl fmt::Display for LateCopy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("late copy")
    }
}

#[async_trait::async_trait]
impl ObjectStore for LateCopy {
    async fn put_opts(
        &self,
        path: &Path,
        bytes: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.store.put_opts(path, bytes, opts).await
    }

    async fn put_multipart_opts(
        &self,
        path: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.store.put_multipart_opts(path, opts).await
    }

    async fn get_opts(&self, path: &Path, opts: GetOptions) -> object_store::Result<GetResult> {
        self.store.get_opts(path, opts).await
    }

    fn delete_stream(
        &self,
        paths: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.store.delete_stream(paths)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.store.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.store.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        opts: CopyOptions,
    ) -> object_store::Result<()> {
        let (from, to) = (from.clone(), to.clone());
        let _ = self.copying.send((from.clone(), to.clone()));
        let (store, release, landed) = (
            Arc::clone(&self.store),
            Arc::clone(&self.release),
            self.landed.clone(),
        );
        tokio::spawn(async move {
            release.notified().await;
            let copied = store.copy_opts(&from, &to, opts).await;
            let _ = landed.send(copied.is_ok());
            copied
        })
        .await?
    }
}

#[tokio::test]
async fn a_cancelled_rest_expiry_removes_a_carried_puffin_that_lands_late() -> Result<()> {
    let seed = local().await?;
    seed.sql("CREATE TABLE t (id BIGINT) USING iceberg TBLPROPERTIES ('write.delete.mode' = 'copy-on-write')").await?;
    seed.sql("INSERT INTO t VALUES (1), (2)").await?;
    seed.sql("DELETE FROM t WHERE id = 2").await?;
    let mut head = metadata(&seed, "default/t")?;
    assert_eq!(head.statistics.len(), 1);
    let stats = &mut head.statistics[0];
    assert_ne!(Some(stats.snapshot_id), head.current_snapshot_id);
    let puffin = std::fs::read(local_file(&stats.statistics_path)?)?;
    stats.statistics_path = "s3://bucket/t/metadata/original.stats".into();
    head.location = "s3://bucket/t".into();
    let bytes = head.to_json()?;
    let rest = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/v1/config"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(serde_json::json!({"defaults": {}, "overrides": {}})),
        )
        .mount(&rest)
        .await;
    Mock::given(method("GET"))
        .and(path("/v1/namespaces/default/tables/t"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "metadata-location": "s3://bucket/t/metadata/v1.metadata.json",
            "metadata": serde_json::from_slice::<serde_json::Value>(&bytes)?
        })))
        .mount(&rest)
        .await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(500))
        .expect(0)
        .mount(&rest)
        .await;
    let catalog = IcebergRestCatalogProvider::try_new(
        "spark_catalog".into(),
        IcebergRestCatalogOptions {
            credentials: Arc::new(EmptyCatalogCredentials),
            properties: [("uri".into(), rest.uri())].into(),
            sigv4: None,
            table_state: Default::default(),
            metadata_files: None,
            warehouse_location: None,
            gzip: false,
            vended_credentials: false,
        },
    )?;
    let tables = Tables::sharing(Arc::new(catalog), Arc::default())?;
    let memory = Arc::new(InMemory::new());
    let original = Path::from("t/metadata/original.stats");
    memory.put(&original, puffin.clone().into()).await?;
    memory
        .put(&Path::from("t/metadata/v1.metadata.json"), bytes.into())
        .await?;
    let (copying, mut started) = mpsc::unbounded_channel();
    let (landed, mut finished) = mpsc::unbounded_channel();
    let store = Arc::new(LateCopy {
        store: Arc::clone(&memory),
        copying,
        release: Arc::default(),
        landed,
    });
    tables
        .session
        .runtime_env()
        .register_object_store(&url::Url::parse("s3://bucket")?, store.clone());
    let call = format!(
        "CALL spark_catalog.system.expire_snapshots(table => 't', older_than => {FAR_FUTURE}, retain_last => 1)"
    );
    let mut expiry = Box::pin(tables.sql(&call));
    let (source, dest) = tokio::select! {
        result = &mut expiry => return Err(format!("expiry returned before COPY: {result:?}").into()),
        paths = started.recv() => paths.ok_or("no statistics COPY")?,
    };
    assert_eq!(source, original);
    assert_ne!(source, dest);
    tokio::time::pause();
    drop(expiry);
    tokio::time::sleep(Duration::from_secs(24 * 3600)).await;
    store.release.notify_one();
    assert_eq!(finished.recv().await, Some(true));
    let removed = tokio::time::timeout(Duration::from_secs(10), async {
        while memory.head(&dest).await.is_ok() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .is_ok();
    assert!(removed, "cancelled REST expiry leaked {dest}");
    assert_eq!(memory.get(&original).await?.bytes().await?.as_ref(), puffin);
    Ok(())
}
