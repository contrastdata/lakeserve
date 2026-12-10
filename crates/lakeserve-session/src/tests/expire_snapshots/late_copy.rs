use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use futures::stream::BoxStream;
use lakeserve_catalog::credentials::{
    CatalogCredentials, EmptyCatalogCredentials, FileCatalogCredentials,
};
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

struct RestTable {
    tables: Tables,
    rest: MockServer,
    memory: Arc<InMemory>,
    original: Path,
    puffin: Vec<u8>,
    call: String,
}

async fn rest_table(credentials: Arc<dyn CatalogCredentials>) -> Result<RestTable> {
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
    let catalog = IcebergRestCatalogProvider::try_new(
        "spark_catalog".into(),
        IcebergRestCatalogOptions {
            credentials,
            properties: [("uri".into(), rest.uri())].into(),
            sigv4: None,
            table_state: Default::default(),
            metadata_files: None,
            warehouse_location: None,
            gzip: false,
            vended_credentials: false,
        },
    )?;
    let catalog = lakeserve_catalog::provider::RuntimeAwareCatalogProvider::try_new(
        || Ok(catalog),
        tokio::runtime::Handle::current(),
    )?;
    let tables = Tables::sharing(Arc::new(catalog), Arc::default())?;
    let memory = Arc::new(InMemory::new());
    let original = Path::from("t/metadata/original.stats");
    memory.put(&original, puffin.clone().into()).await?;
    memory
        .put(&Path::from("t/metadata/v1.metadata.json"), bytes.into())
        .await?;
    tables.session.runtime_env().register_object_store(
        &url::Url::parse("s3://bucket")?,
        Arc::clone(&memory) as Arc<dyn ObjectStore>,
    );
    let call = format!(
        "CALL spark_catalog.system.expire_snapshots(table => 't', older_than => {FAR_FUTURE}, retain_last => 1)"
    );
    Ok(RestTable {
        tables,
        rest,
        memory,
        original,
        puffin,
        call,
    })
}

#[tokio::test]
async fn a_cancelled_rest_expiry_removes_a_carried_puffin_that_lands_late() -> Result<()> {
    check_unsubmitted_copy(None, None).await
}

#[tokio::test]
async fn a_rest_expiry_that_cannot_read_its_submit_credentials_discards_its_copy() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let token = dir.path().join("token");
    std::fs::write(&token, b"fixture")?;
    check_unsubmitted_copy(Some(&token), None).await
}

#[derive(Debug, Default)]
struct BlockedCredentials {
    hold: AtomicBool,
    entered: Notify,
    release: Notify,
}

#[async_trait::async_trait]
impl CatalogCredentials for BlockedCredentials {
    async fn retrieve(&self) -> lakeserve_catalog::error::CatalogResult<Option<String>> {
        if self.hold.load(Ordering::SeqCst) {
            self.entered.notify_one();
            self.release.notified().await;
        }
        Ok(None)
    }
}

#[tokio::test]
async fn cancellation_during_rest_submit_credentials_discards_the_unsubmitted_copy() -> Result<()> {
    check_unsubmitted_copy(None, Some(Arc::default())).await
}

async fn check_unsubmitted_copy(
    token: Option<&std::path::Path>,
    blocked: Option<Arc<BlockedCredentials>>,
) -> Result<()> {
    let credentials: Arc<dyn CatalogCredentials> = match (token, &blocked) {
        (Some(token), _) => Arc::new(FileCatalogCredentials::new(token)),
        (_, Some(gate)) => gate.clone(),
        _ => Arc::new(EmptyCatalogCredentials),
    };
    let RestTable {
        tables,
        rest,
        memory,
        original,
        puffin,
        call,
    } = rest_table(credentials).await?;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(500))
        .expect(0)
        .mount(&rest)
        .await;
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
    let mut expiry = Box::pin(tables.sql(&call));
    let (source, dest) = tokio::select! {
        result = &mut expiry => return Err(format!("expiry returned before COPY: {result:?}").into()),
        paths = started.recv() => paths.ok_or("no statistics COPY")?,
    };
    assert_eq!(source, original);
    assert_ne!(source, dest);
    if let Some(gate) = blocked {
        gate.hold.store(true, Ordering::SeqCst);
        store.release.notify_one();
        tokio::select! {
            result = &mut expiry => return Err(format!("expiry returned before submit: {result:?}").into()),
            () = gate.entered.notified() => {}
        }
        drop(expiry);
        gate.release.notify_one();
        tokio::time::pause();
    } else if let Some(token) = token {
        std::fs::remove_file(token)?;
        store.release.notify_one();
        let error = expiry
            .await
            .err()
            .ok_or("unexpected publication")?
            .to_string();
        assert!(error.contains("failed to read token file"), "{error}");
        tokio::time::pause();
    } else {
        tokio::time::pause();
        drop(expiry);
        tokio::time::sleep(Duration::from_secs(24 * 3600)).await;
        store.release.notify_one();
    }
    assert_eq!(finished.recv().await, Some(true));
    rest.verify().await;
    let removed = tokio::time::timeout(Duration::from_secs(10), async {
        while memory.head(&dest).await.is_ok() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .is_ok();
    assert!(removed, "unsubmitted REST expiry leaked {dest}");
    assert_eq!(memory.get(&original).await?.bytes().await?.as_ref(), puffin);
    Ok(())
}

#[tokio::test]
async fn a_reconciled_rest_conflict_discards_each_unsuccessful_puffin_copy() -> Result<()> {
    check_submitted_copies(409, false).await
}

#[tokio::test]
async fn a_forbidden_rest_expiry_discards_its_rejected_puffin_copy() -> Result<()> {
    check_submitted_copies(403, false).await
}

#[tokio::test]
async fn a_rest_expiry_with_an_unknown_outcome_keeps_its_submitted_puffin_copy() -> Result<()> {
    check_submitted_copies(500, false).await
}

#[tokio::test]
async fn cancellation_after_the_rest_post_keeps_its_submitted_copy() -> Result<()> {
    check_submitted_copies(500, true).await
}

async fn check_submitted_copies(status: u16, cancel_after_post: bool) -> Result<()> {
    let fixture = rest_table(Arc::new(EmptyCatalogCredentials)).await?;
    let received = Arc::new(Notify::new());
    let posted = Arc::clone(&received);
    Mock::given(method("POST"))
        .and(path("/v1/namespaces/default/tables/t"))
        .respond_with(move |_: &wiremock::Request| {
            posted.notify_one();
            let response = ResponseTemplate::new(status).set_body_json(serde_json::json!({
                "error": {"code": status, "message": "injected commit response", "type": "CatalogException"}
            }));
            if cancel_after_post {
                response.set_delay(Duration::from_secs(3600))
            } else {
                response
            }
        })
        .mount(&fixture.rest)
        .await;
    let mut expiry = Box::pin(fixture.tables.sql(&fixture.call));
    if cancel_after_post {
        tokio::select! {
            result = &mut expiry => return Err(format!("expiry returned before delayed reply: {result:?}").into()),
            () = received.notified() => {}
        }
        drop(expiry);
    } else {
        let error = expiry
            .await
            .err()
            .ok_or("expiry unexpectedly published")?
            .to_string();
        assert!(
            error.contains(match status {
                403 => "403",
                409 => "concurrent metadata updates",
                _ => "may have succeeded",
            }),
            "{error}"
        );
    }
    let requests = fixture
        .rest
        .received_requests()
        .await
        .ok_or("request recording disabled")?;
    let mut copies = std::collections::BTreeSet::new();
    for post in requests
        .iter()
        .filter(|request| request.method.as_str() == "POST")
    {
        let body: serde_json::Value = post.body_json()?;
        let path = body["updates"]
            .as_array()
            .ok_or("missing updates")?
            .iter()
            .find(|u| u["action"] == "set-statistics")
            .and_then(|u| u["statistics"]["statistics-path"].as_str())
            .ok_or("commit did not carry statistics")?;
        let copy = Path::from_url_path(url::Url::parse(path)?.path())?;
        assert_ne!(copy, fixture.original);
        assert!(
            copies.insert(copy),
            "retried expiry reused a statistics path"
        );
    }
    assert!(!copies.is_empty(), "expiry never submitted a copy");
    tokio::time::pause();
    tokio::time::sleep(Duration::from_secs(24 * 3600)).await;
    if status == 500 {
        assert_eq!(copies.len(), 1, "ambiguous publication was retried");
    }
    for copy in copies {
        if status != 500 {
            assert!(
                matches!(
                    fixture.memory.head(&copy).await,
                    Err(object_store::Error::NotFound { .. })
                ),
                "rejected expiry retained {copy}"
            );
        } else {
            assert_eq!(
                fixture.memory.get(&copy).await?.bytes().await?.as_ref(),
                fixture.puffin
            );
        }
    }
    assert_eq!(
        fixture
            .memory
            .get(&fixture.original)
            .await?
            .bytes()
            .await?
            .as_ref(),
        fixture.puffin
    );
    Ok(())
}
