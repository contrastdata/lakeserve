use lakeserve_maintenance::PartitionFiles;

use super::*;

#[tokio::test]
async fn delayed_catalog_response_does_not_regress_the_counts()
-> Result<(), Box<dyn std::error::Error>> {
    delayed_catalog_response(false).await
}

#[tokio::test]
async fn delayed_catalog_response_after_a_cache_hit_does_not_regress_the_counts()
-> Result<(), Box<dyn std::error::Error>> {
    delayed_catalog_response(true).await
}

async fn delayed_catalog_response(warm_cache: bool) -> Result<(), Box<dyn std::error::Error>> {
    use futures::FutureExt;

    let ctx = SessionContext::new();
    let runtime = ctx.runtime_env();
    let cache = crate::cache::IcebergMetadataCache::new(&Default::default());
    let url = url::Url::parse("file:///t/")?;
    let mut meta = metadata()?;
    meta.table_uuid = Some(Uuid::nil());
    meta.snapshots.clear();
    meta.current_snapshot_id = None;
    for version in ["old", "new"] {
        meta.properties.insert("version".into(), version.into());
        cache.insert_table_metadata(
            format!("{url}{version}.metadata.json"),
            Arc::new(meta.clone()),
            0,
        );
    }
    let load = |version| {
        Table::load_with_metadata_location(
            &runtime,
            &cache,
            url.clone(),
            Some(format!("{url}{version}.metadata.json")),
        )
    };
    let counts = FileCounts::new();
    if warm_cache {
        counts
            .refresh_with(&[], || async { load("new").await.map(Some) })
            .await?;
    }
    let (resume, pause) = tokio::sync::oneshot::channel();
    let mut pause = Some(pause);
    let mut delayed = Box::pin(counts.refresh_with(&[], || {
        let pause = pause.take();
        let table = load(if pause.is_some() { "old" } else { "new" });
        async move {
            let table = table.await?;
            if let Some(pause) = pause {
                let _ = pause.await;
            }
            Ok(Some(table))
        }
    }));
    assert!((&mut delayed).now_or_never().is_none());
    let new = counts
        .refresh_with(&[], || async { load("new").await.map(Some) })
        .await?;
    let _ = resume.send(());
    assert_eq!(delayed.await?, new);
    assert_eq!(counts.get(&Uuid::nil()), new);
    Ok(())
}

fn metadata() -> serde_json::Result<TableMetadata> {
    serde_json::from_value(serde_json::json!({
        "format-version": 2, "location": "s3://b/t", "last-updated-ms": 1,
        "last-column-id": 0, "schemas": [], "current-schema-id": 0, "current-snapshot-id": 2,
        "snapshots": [{"snapshot-id": 2, "parent-snapshot-id": 1, "timestamp-ms": 1, "summary": {"operation": "append"}}]
    }))
}

#[test]
fn expired_parent_requires_a_full_reload() -> serde_json::Result<()> {
    assert_eq!(new_snapshots(&metadata()?, Some(1)), None);
    Ok(())
}

#[test]
fn records_do_not_require_optional_snapshot_totals() -> Result<(), Box<dyn std::error::Error>> {
    let mut counts = TableFileCounts::default();
    counts.partitions.insert_mut(
        PartitionId {
            spec_id: 0,
            key: vec![],
        },
        PartitionFiles {
            records: 3,
            ..Default::default()
        },
    );
    describe(
        &mut counts,
        &metadata()?,
        &[],
        Uuid::nil(),
        &Policy::default(),
    );
    assert_eq!(counts.records, 3);
    Ok(())
}
