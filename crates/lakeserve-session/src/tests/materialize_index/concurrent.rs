//! Block the first companion upload so the other commit lands after selection.
//! The rebase must run even on a single-threaded scheduler.
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use futures::TryStreamExt;
use futures::stream::BoxStream;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use tokio::sync::Notify;
use tokio::time::timeout;

use super::{
    BUILD, FILES, Result, Tables, VERIFY, WORK, report, report_batches, rows_of, snapshots,
};

#[derive(Debug, Default)]
struct PauseUpload {
    store: InMemory,
    paused: AtomicBool,
    started: Notify,
    release: Notify,
}

fn companion(path: &Path) -> bool {
    path.filename()
        .is_some_and(|name| name.starts_with("ls-index-"))
}

impl fmt::Display for PauseUpload {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("pause one index upload")
    }
}

#[async_trait::async_trait]
impl ObjectStore for PauseUpload {
    async fn put_opts(
        &self,
        path: &Path,
        bytes: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        if companion(path) && !self.paused.swap(true, Ordering::Relaxed) {
            self.started.notify_one();
            self.release.notified().await;
        }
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
        self.store.copy_opts(from, to, opts).await
    }
}

async fn overlap(sql: &str, built: usize) -> Result<Tables> {
    let tables = Tables::new()?;
    tables.set_text_indexes(true);
    let gate = Arc::new(PauseUpload::default());
    tables
        .session
        .runtime_env()
        .register_object_store(&url::Url::parse("s3://fixture")?, gate.clone());
    tables.sql("CREATE TABLE logs (id BIGINT, body STRING) USING iceberg LOCATION 's3://fixture/logs' \
        TBLPROPERTIES ('commit.manifest.min-count-to-merge' = '2', 'write.delete.mode' = 'copy-on-write')").await?;
    tables.sql("INSERT INTO logs VALUES (1, 'old one')").await?;
    tables.sql("INSERT INTO logs VALUES (2, 'old two')").await?;
    tables
        .sql("CREATE INDEX words ON logs USING text (body)")
        .await?;

    let other = async {
        gate.started.notified().await;
        tables.sql(sql).await?;
        let objects = gate.list(None).try_collect::<Vec<_>>().await?;
        let count = snapshots(&tables).await?.len();
        gate.release.notify_one();
        Ok::<_, Box<dyn std::error::Error>>((objects, count))
    };
    let (output, (before, count)) = timeout(Duration::from_secs(30), async {
        tokio::try_join!(tables.sql(BUILD), other)
    })
    .await??;
    assert_eq!(
        report_batches(&output, WORK)?,
        [format!("2|{built}|0|0|{}", 2 - built)]
    );
    let after = snapshots(&tables).await?;
    assert_eq!(after.len(), count + usize::from(built > 0));
    let ids = report_batches(&output, &["snapshot_id"])?;
    if built == 0 {
        assert_eq!(ids, [""]);
    } else {
        let summaries = tables.sql(&format!(
            "SELECT summary['lakeserve.materialized-index-rebased-manifests'], \
             summary['lakeserve.materialized-index-files'] FROM logs.snapshots WHERE snapshot_id = {}", ids[0]
        )).await?;
        assert_eq!(rows_of(&summaries)?, [format!("1|{built}")]);
    }

    // No obsolete staged manifests or rejected attachments. A no-op's
    // upload guard cleans up asynchronously. Keep all retained snapshots.
    let expected = built + if built == 0 { 0 } else { 2 };
    let added = timeout(Duration::from_secs(5), async {
        loop {
            let all = gate.list(None).try_collect::<Vec<_>>().await?;
            let added = all
                .iter()
                .filter(|file| {
                    let path = &file.location;
                    (companion(path) || path.extension() == Some("avro"))
                        && !before.iter().any(|old| old.location == *path)
                })
                .collect::<Vec<_>>();
            if added.len() <= expected {
                let indexes = added.iter().filter(|file| companion(&file.location));
                assert_eq!(indexes.clone().count(), built);
                assert_eq!(added.len(), expected);
                return Ok::<_, object_store::Error>(indexes.map(|file| file.size).sum::<u64>());
            }
            tokio::task::yield_now().await;
        }
    })
    .await??;
    assert_eq!(
        report_batches(&output, &["written_index_bytes"])?,
        [added.to_string()]
    );
    Ok(tables)
}

#[tokio::test]
async fn materializing_while_an_append_merges_manifests_keeps_every_receipt() -> Result<()> {
    let tables = overlap("INSERT INTO logs VALUES (3, 'new three')", 2).await?;
    assert_eq!(
        report(&tables, VERIFY, FILES).await?,
        ["words|body|3|3|0|0"]
    );
    let hits =
        "SELECT id FROM logs WHERE has_token(body, 'two') OR has_token(body, 'three') ORDER BY id";
    assert_eq!(rows_of(&tables.sql(hits).await?)?, ["2", "3"]);
    Ok(())
}

#[tokio::test]
async fn concurrent_materialization_keeps_the_first_receipt_for_each_file() -> Result<()> {
    for (sql, built) in [
        ("ALTER TABLE logs MATERIALIZE INDEX words LIMIT 1", 1),
        (BUILD, 0),
    ] {
        let tables = overlap(sql, built).await?;
        assert_eq!(
            report(&tables, VERIFY, FILES).await?,
            ["words|body|2|2|0|0"]
        );
        assert_eq!(report(&tables, BUILD, WORK).await?, ["0|0|0|0|0"]);
    }
    Ok(())
}

#[tokio::test]
async fn deleted_files_are_never_reattached() -> Result<()> {
    let tables = overlap("DELETE FROM logs WHERE id <= 2", 0).await?;
    assert_eq!(
        report(&tables, VERIFY, FILES).await?,
        ["words|body|0|0|0|0"]
    );
    assert_eq!(
        rows_of(&tables.sql("SELECT count(*) FROM logs").await?)?,
        ["0"]
    );
    Ok(())
}
