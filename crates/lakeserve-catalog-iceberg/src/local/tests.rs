use std::collections::HashMap;
use std::time::Duration;

use arrow::datatypes::DataType;
use datafusion::execution::object_store::DefaultObjectStoreRegistry;
use lakeserve_catalog::provider::{CreateTableColumnOptions, CreateTablePhase, PartitionTransform};
use lakeserve_common::spec::CreateTableMode;
use lakeserve_common_datafusion::catalog::{
    CatalogPartitionField, CatalogProviderId, CatalogTableIdentity, LakehouseAuthority,
    LakehouseExecutionContext, LakehouseFormat, LakehouseOperation, ScanAuthority,
};
use lakeserve_iceberg::cache::IcebergMetadataCache;
use object_store::local::LocalFileSystem;
use tempfile::TempDir;

use super::*;

fn catalog(warehouse: &TempDir) -> IcebergLocalCatalogProvider {
    catalog_at(warehouse.path())
}

fn catalog_at(warehouse: &std::path::Path) -> IcebergLocalCatalogProvider {
    IcebergLocalCatalogProvider::try_new(
        "local".to_string(),
        IcebergLocalCatalogOptions {
            warehouse: warehouse.to_string_lossy().into_owned(),
            table_state: TableStateOptions {
                revalidate_after: Duration::from_secs(3600),
                max_staleness: Duration::from_secs(3600),
                ..Default::default()
            },
            files: Arc::new(TableMetadataFiles {
                prefetch_on_refresh: true,
                object_stores: Arc::new(DefaultObjectStoreRegistry::new()),
                cache: Arc::new(IcebergMetadataCache::new(&Default::default())),
            }),
        },
    )
    .unwrap()
}

fn namespace(parts: &[&str]) -> Namespace {
    parts.to_vec().try_into().unwrap()
}

fn create_options(properties: Vec<(String, String)>) -> CreateTableOptions {
    CreateTableOptions {
        columns: vec![CreateTableColumnOptions {
            name: "id".to_string(),
            data_type: DataType::Int64,
            type_metadata: Default::default(),
            nullable: false,
            comment: None,
            default: None,
            generated_always_as: None,
            identity: None,
        }],
        comment: None,
        constraints: vec![],
        location: None,
        format: "iceberg".to_string(),
        partition_by: vec![CatalogPartitionField {
            column: "id".to_string(),
            transform: Some(PartitionTransform::Bucket(4)),
        }],
        sort_by: vec![],
        bucket_by: None,
        mode: CreateTableMode::Create,
        properties,
        is_external: false,
        phase: CreateTablePhase::Statement,
        publish_deadline: None,
    }
}

async fn create_namespace(catalog: &IcebergLocalCatalogProvider, parts: &[&str]) {
    catalog
        .create_database(
            &namespace(parts),
            CreateDatabaseOptions {
                if_not_exists: false,
                comment: None,
                location: None,
                properties: vec![],
            },
        )
        .await
        .unwrap();
}

fn metadata_location(status: &TableStatus) -> String {
    let TableKind::Table { properties, .. } = &status.kind else {
        return String::new();
    };
    properties
        .iter()
        .find(|(key, _)| key == "metadata-location")
        .map(|(_, value)| value.clone())
        .unwrap_or_default()
}

fn property(status: &TableStatus, name: &str) -> Option<String> {
    let TableKind::Table { properties, .. } = &status.kind else {
        return None;
    };
    properties
        .iter()
        .find(|(key, _)| key == name)
        .map(|(_, value)| value.clone())
}

fn set_property(key: &str, value: &str) -> Vec<TableUpdate> {
    vec![TableUpdate::SetProperties {
        updates: HashMap::from([(key.to_string(), value.to_string())]),
    }]
}

fn commit_request(
    requirements: Vec<TableRequirement>,
    updates: Vec<TableUpdate>,
) -> LakehouseCommitRequest {
    LakehouseCommitRequest {
        context: LakehouseExecutionContext::catalog_table_context(
            CatalogProviderId("local".to_string()),
            vec!["local".to_string(), "db".to_string(), "t".to_string()],
            CatalogTableIdentity {
                table_id: None,
                table_uri: None,
            },
            LakehouseOperation::Write,
            LakehouseFormat::Iceberg,
            LakehouseAuthority::PathManaged,
            ScanAuthority::ClientLakeSource,
        ),
        format: "iceberg".to_string(),
        requirements: requirements
            .into_iter()
            .map(|r| serde_json::to_value(r).unwrap())
            .collect(),
        updates: updates
            .into_iter()
            .map(|u| serde_json::to_value(u).unwrap())
            .collect(),
        expected_local_metadata_location: None,
        metadata_location_only: false,
        payload: None,
    }
}

async fn write(path: &std::path::Path, contents: &str) {
    tokio::fs::create_dir_all(path.parent().unwrap())
        .await
        .unwrap();
    tokio::fs::write(path, contents).await.unwrap();
}

async fn current_version(dir: &TempDir) -> Option<String> {
    let table = Path::from_filesystem_path(dir.path()).unwrap();
    current_metadata_file(&LocalFileSystem::new(), &table)
        .await
        .unwrap()
        .map(|file| file.location.filename().unwrap().to_string())
}

#[test]
fn a_local_path_names_a_file_url() {
    assert_eq!(
        warehouse_url("/tmp/warehouse").unwrap().as_str(),
        "file:///tmp/warehouse/"
    );
    assert_eq!(
        warehouse_url("file:///tmp/warehouse/").unwrap().as_str(),
        "file:///tmp/warehouse/"
    );
    assert_eq!(
        warehouse_url("s3://bucket/prefix").unwrap().as_str(),
        "s3://bucket/prefix/"
    );
    let relative = warehouse_url("warehouse").unwrap();
    assert_eq!(relative.scheme(), "file");
    assert!(relative.path().ends_with("/warehouse/"));
    assert!(warehouse_url("").is_err());
    let spaced = warehouse_url("/tmp/my warehouse").unwrap();
    assert_eq!(spaced.as_str(), "file:///tmp/my%20warehouse/");
    assert_eq!(
        local_path(&subdirectory_url(&spaced, "default").unwrap()).unwrap(),
        Some(std::path::PathBuf::from("/tmp/my warehouse/default"))
    );
    for path in ["/tmp/caf\u{e9}", "/tmp/100%", "/tmp/a#b", "/tmp/a%20b"] {
        assert!(
            matches!(warehouse_url(path), Err(CatalogError::InvalidArgument(_))),
            "{path}"
        );
    }
    // A `file` URL may escape a space and nothing else, as a path may contain only a space
    // of the characters a URL escapes.
    assert_eq!(warehouse_url("file:///tmp/my%20warehouse").unwrap(), spaced);
    for url in [
        "file:///tmp/caf%C3%A9/",
        "file:///tmp/caf\u{e9}/",
        "file:///tmp/100%25/",
        "file:///tmp/100%/",
        "file:///tmp/a%23b/",
        "file:///tmp/a%2520b/",
    ] {
        let error = warehouse_url(url).unwrap_err();
        assert!(
            matches!(&error, CatalogError::InvalidArgument(message)
                if message.contains("a character that a URL escapes")),
            "{url}: {error}"
        );
    }
}

#[test]
fn names_are_directory_names() {
    assert!(directory_name("sales_2024-v1").is_ok());
    for name in ["", ".", "..", "a/b", "a b", "a.b", "café"] {
        assert!(directory_name(name).is_err(), "{name}");
    }
}

#[tokio::test]
async fn review_table_churn_uses_bounded_warehouse_lock_files() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = catalog(&dir);
    for i in 0..512 {
        let url = catalog
            .table_url(&namespace(&["db"]), &format!("t{i}"))
            .unwrap();
        drop(catalog.publication_locks(Some(&url)).await.unwrap());
    }
    assert!(std::fs::read_dir(dir.path()).unwrap().count() <= 257);
}

#[tokio::test]
async fn review_a_local_create_checks_its_publication_deadline() {
    let dir = TempDir::new().unwrap();
    let catalog = catalog(&dir);
    let db = namespace(&["db"]);
    create_namespace(&catalog, &["db"]).await;
    let mut options = create_options(vec![]);
    options.publish_deadline = Some(PublishDeadline::from_unix_millis(0));
    let result = catalog.create_table(&db, "t", options).await;
    assert!(
        matches!(result, Err(CatalogError::CommitRejected(_))),
        "{result:?}"
    );
    assert!(!dir.path().join("db/t/metadata/v1.metadata.json").exists());
}

#[tokio::test]
async fn review_last_hadoop_metadata_version_is_readable_but_cannot_advance() {
    let dir = TempDir::new().unwrap();
    let catalog = catalog(&dir);
    let db = namespace(&["db"]);
    create_namespace(&catalog, &["db"]).await;
    catalog
        .create_table(&db, "t", create_options(vec![]))
        .await
        .unwrap();
    let meta = dir.path().join("db/t/metadata");
    std::fs::rename(
        meta.join("v1.metadata.json"),
        meta.join("v2147483647.metadata.json"),
    )
    .unwrap();
    std::fs::write(meta.join("version-hint.text"), "2147483647").unwrap();
    assert!(
        catalog
            .current_metadata(&db, "t")
            .await
            .unwrap()
            .unwrap()
            .0
            .ends_with("v2147483647.metadata.json")
    );
    let result = catalog
        .commit_lakehouse_table(&db, "t", commit_request(vec![], set_property("k", "v")))
        .await;
    assert!(
        matches!(result, Err(CatalogError::CommitRejected(_))),
        "{result:?}"
    );
}

#[tokio::test]
async fn the_current_version_follows_the_hint_to_the_last_version() {
    let dir = TempDir::new().unwrap();
    let metadata = dir.path().join("metadata");
    assert_eq!(current_version(&dir).await, None);
    for version in 1..=3 {
        write(&metadata.join(format!("v{version}.metadata.json")), "{}").await;
    }
    write(&metadata.join("00007-uuid.metadata.json"), "{}").await;
    assert_eq!(
        current_version(&dir).await.as_deref(),
        Some("v3.metadata.json")
    );
    write(&metadata.join("version-hint.text"), "1\n").await;
    assert_eq!(
        current_version(&dir).await.as_deref(),
        Some("v3.metadata.json")
    );
    write(&metadata.join("version-hint.text"), "9").await;
    assert_eq!(
        current_version(&dir).await.as_deref(),
        Some("v3.metadata.json")
    );
    write(&metadata.join("version-hint.text"), "not a version").await;
    assert_eq!(
        current_version(&dir).await.as_deref(),
        Some("v3.metadata.json")
    );
    write(&metadata.join("v4.gz.metadata.json"), "{}").await;
    write(&metadata.join("v5.metadata.json.gz"), "{}").await;
    write(&metadata.join("version-hint.text"), "3").await;
    assert_eq!(
        current_version(&dir).await.as_deref(),
        Some("v5.metadata.json.gz")
    );
}

#[tokio::test]
async fn tables_are_written_in_the_hadoop_layout() {
    let dir = TempDir::new().unwrap();
    let catalog = catalog(&dir);
    create_namespace(&catalog, &["db"]).await;
    let status = catalog
        .create_table(&namespace(&["db"]), "t", create_options(vec![]))
        .await
        .unwrap();
    let table = dir.path().join("db").join("t");
    let location = Url::from_file_path(table.join("metadata/v1.metadata.json")).unwrap();
    assert_eq!(metadata_location(&status), location.as_str());
    assert_eq!(
        std::fs::read_to_string(table.join("metadata/version-hint.text")).unwrap(),
        "1"
    );
    let metadata =
        TableMetadata::from_json(&std::fs::read(table.join("metadata/v1.metadata.json")).unwrap())
            .unwrap();
    assert_eq!(
        metadata.location,
        Url::from_directory_path(&table)
            .unwrap()
            .as_str()
            .trim_end_matches('/')
    );
    assert_eq!(metadata.partition_specs[0].fields()[0].name, "id_bucket");
    assert!(matches!(
        catalog
            .create_table(&namespace(&["db"]), "t", create_options(vec![]))
            .await,
        Err(CatalogError::AlreadyExists(..))
    ));
    let mut elsewhere = create_options(vec![]);
    elsewhere.location = Some("/tmp/elsewhere".to_string());
    assert!(matches!(
        catalog
            .create_table(&namespace(&["db"]), "u", elsewhere)
            .await,
        Err(CatalogError::InvalidArgument(..))
    ));
    assert!(matches!(
        catalog
            .create_table(&namespace(&["missing"]), "t", create_options(vec![]))
            .await,
        Err(CatalogError::NotFound(CatalogObject::Namespace, _))
    ));
}

#[tokio::test]
async fn review_a_failed_hint_update_must_not_disconnect_the_published_head() {
    let dir = TempDir::new().unwrap();
    let mut writer = catalog(&dir);
    let db = namespace(&["db"]);
    create_namespace(&writer, &["db"]).await;
    writer
        .create_table(
            &db,
            "t",
            create_options(vec![(
                "write.metadata.previous-versions-max".into(),
                "1".into(),
            )]),
        )
        .await
        .unwrap();
    for value in ["v2", "v3"] {
        writer
            .commit_lakehouse_table(&db, "t", commit_request(vec![], set_property("k", value)))
            .await
            .unwrap();
    }
    let hint = dir.path().join("db/t/metadata/version-hint.text");
    std::fs::write(&hint, "1").unwrap();
    let original = dir.path().join("original-hint");
    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    writer.pause_publication = Some((true, Arc::clone(&barrier)));
    let request = commit_request(
        vec![],
        set_property("write.metadata.delete-after-commit.enabled", "true"),
    );
    let (result, ()) = tokio::join!(writer.commit_lakehouse_table(&db, "t", request), async {
        barrier.wait().await;
        std::fs::rename(&hint, &original).unwrap();
        std::fs::create_dir(&hint).unwrap();
        barrier.wait().await;
    });
    result.unwrap();
    std::fs::remove_dir(&hint).unwrap();
    std::fs::rename(&original, &hint).unwrap();
    let (head, _) = catalog(&dir)
        .current_metadata(&db, "t")
        .await
        .unwrap()
        .unwrap();
    assert!(head.ends_with("/v4.metadata.json"), "{head}");
}

#[tokio::test]
async fn commits_keep_previous_metadata_files_as_the_table_properties_say() {
    let dir = TempDir::new().unwrap();
    let catalog = catalog(&dir);
    let db = namespace(&["db"]);
    create_namespace(&catalog, &["db"]).await;
    let properties = vec![
        (
            "write.metadata.previous-versions-max".to_string(),
            "2".to_string(),
        ),
        (
            "write.metadata.delete-after-commit.enabled".to_string(),
            "true".to_string(),
        ),
    ];
    catalog
        .create_table(&db, "t", create_options(properties))
        .await
        .unwrap();
    for value in ["a", "b", "c", "d"] {
        catalog
            .commit_lakehouse_table(&db, "t", commit_request(vec![], set_property("k", value)))
            .await
            .unwrap();
    }
    let metadata = dir.path().join("db/t/metadata");
    let mut files = std::fs::read_dir(&metadata)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect::<Vec<_>>();
    files.sort();
    assert_eq!(
        files,
        [
            "v3.metadata.json",
            "v4.metadata.json",
            "v5.metadata.json",
            "version-hint.text"
        ]
    );
    let current =
        TableMetadata::from_json(&std::fs::read(metadata.join("v5.metadata.json")).unwrap())
            .unwrap();
    assert_eq!(
        current
            .metadata_log
            .iter()
            .map(|entry| entry.metadata_file.rsplit('/').next().unwrap())
            .collect::<Vec<_>>(),
        ["v3.metadata.json", "v4.metadata.json"]
    );
}

#[tokio::test]
async fn location_only_is_opt_in_and_still_publishes_the_full_table() {
    let dir = TempDir::new().unwrap();
    let catalog = catalog(&dir);
    let db = namespace(&["db"]);
    create_namespace(&catalog, &["db"]).await;
    catalog
        .create_table(&db, "t", create_options(vec![]))
        .await
        .unwrap();
    for (value, compact) in [("one", true), ("two", false)] {
        let mut request = commit_request(vec![], set_property("k", value));
        request.metadata_location_only = compact;
        let LakehouseCommitOutcome::Committed {
            payload: Some(reply),
            ..
        } = catalog
            .commit_lakehouse_table(&db, "t", request)
            .await
            .unwrap()
        else {
            unreachable!()
        };
        let status = catalog.get_table(&db, "t").await.unwrap();
        assert_eq!(reply["metadata-location"], metadata_location(&status));
        assert_eq!(property(&status, "k").as_deref(), Some(value));
        assert_eq!(reply.get("metadata").is_none(), compact);
        if !compact {
            assert_eq!(reply["metadata"]["properties"]["k"], value);
        }
        let path = url::Url::parse(&metadata_location(&status))
            .unwrap()
            .to_file_path()
            .unwrap();
        let disk = TableMetadata::from_json(&std::fs::read(path).unwrap()).unwrap();
        assert_eq!(disk.properties["k"], value);
    }
}

#[tokio::test]
async fn a_commit_is_seen_without_reading_the_table_again() {
    let dir = TempDir::new().unwrap();
    let catalog = catalog(&dir);
    let db = namespace(&["db"]);
    create_namespace(&catalog, &["db"]).await;
    catalog
        .create_table(&db, "t", create_options(vec![]))
        .await
        .unwrap();
    let before = catalog.get_table(&db, "t").await.unwrap();
    let outcome = catalog
        .commit_lakehouse_table(&db, "t", commit_request(vec![], set_property("k", "v")))
        .await
        .unwrap();
    let LakehouseCommitOutcome::Committed { payload, .. } = outcome else {
        unreachable!()
    };
    let committed = payload.unwrap()["metadata-location"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(committed.ends_with("/db/t/metadata/v2.metadata.json"));
    let after = catalog.get_table(&db, "t").await.unwrap();
    assert_ne!(metadata_location(&before), metadata_location(&after));
    assert_eq!(metadata_location(&after), committed);
    assert_eq!(property(&after, "k").as_deref(), Some("v"));
    let metadata = TableMetadata::from_json(
        &std::fs::read(dir.path().join("db/t/metadata/v2.metadata.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(metadata.metadata_log.len(), 1);
    assert_eq!(
        metadata.metadata_log[0].metadata_file,
        metadata_location(&before)
    );
}

#[tokio::test]
async fn another_writer_is_seen_once_the_state_is_revalidated() {
    let dir = TempDir::new().unwrap();
    let catalog = catalog(&dir);
    let db = namespace(&["db"]);
    create_namespace(&catalog, &["db"]).await;
    catalog
        .create_table(&db, "t", create_options(vec![]))
        .await
        .unwrap();
    catalog.get_table(&db, "t").await.unwrap();
    let other = catalog_with_shared_files(&dir, &catalog);
    other
        .commit_lakehouse_table(&db, "t", commit_request(vec![], set_property("k", "v")))
        .await
        .unwrap();
    assert_eq!(
        property(&catalog.get_table(&db, "t").await.unwrap(), "k"),
        None
    );
    let current = catalog.get_table_for_commit(&db, "t").await.unwrap();
    assert_eq!(property(&current, "k").as_deref(), Some("v"));
}

#[tokio::test]
async fn refresh_table_reads_another_writer_at_once() {
    let dir = TempDir::new().unwrap();
    let catalog = catalog(&dir);
    let db = namespace(&["db"]);
    create_namespace(&catalog, &["db"]).await;
    catalog
        .create_table(&db, "t", create_options(vec![]))
        .await
        .unwrap();
    catalog.get_table(&db, "t").await.unwrap();
    catalog_with_shared_files(&dir, &catalog)
        .commit_lakehouse_table(&db, "t", commit_request(vec![], set_property("k", "v")))
        .await
        .unwrap();
    assert_eq!(
        property(&catalog.get_table(&db, "t").await.unwrap(), "k"),
        None
    );
    catalog.refresh_table(&db, "t").await.unwrap();
    assert_eq!(
        property(&catalog.get_table(&db, "t").await.unwrap(), "k").as_deref(),
        Some("v")
    );
}

fn catalog_with_shared_files(
    dir: &TempDir,
    catalog: &IcebergLocalCatalogProvider,
) -> IcebergLocalCatalogProvider {
    IcebergLocalCatalogProvider::try_new(
        "other".to_string(),
        IcebergLocalCatalogOptions {
            warehouse: dir.path().to_string_lossy().into_owned(),
            table_state: TableStateOptions::default(),
            files: Arc::clone(&catalog.files),
        },
    )
    .unwrap()
}

#[tokio::test]
async fn review_cancelled_local_commit_cannot_publish_after_its_uploads_are_reclaimed() {
    let dir = TempDir::new().unwrap();
    let mut writer = catalog(&dir);
    let db = namespace(&["db"]);
    create_namespace(&writer, &["db"]).await;
    writer
        .create_table(&db, "t", create_options(vec![]))
        .await
        .unwrap();
    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    writer.pause_publication = Some((true, Arc::clone(&barrier)));
    let mut request = commit_request(vec![], set_property("k", "cancelled"));
    request.context.publish_deadline = Some(PublishDeadline::start());
    let mut submitted = false;
    let mut write = Box::pin(lakeserve_catalog::publication::track(
        &mut submitted,
        writer.commit_lakehouse_table(&db, "t", request),
    ));
    tokio::select! {
        _ = &mut write => unreachable!(),
        _ = barrier.wait() => {}
    }
    drop(write);
    barrier.wait().await;
    let _lock = writer.lock_table_for_gc(&db, "t").await.unwrap();
    assert!(!dir.path().join("db/t/metadata/v2.metadata.json").exists());
    assert!(!submitted);
}

#[tokio::test]
async fn review_create_if_absent_returns_the_table_that_won_publication() {
    let dir = TempDir::new().unwrap();
    let mut writer = catalog(&dir);
    let db = namespace(&["db"]);
    create_namespace(&writer, &["db"]).await;
    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    writer.pause_publication = Some((false, Arc::clone(&barrier)));
    let mut options = create_options(vec![]);
    options.mode = CreateTableMode::CreateIfNotExists;
    let (result, ()) = tokio::join!(writer.create_table(&db, "t", options), async {
        barrier.wait().await;
        catalog(&dir)
            .create_table(
                &db,
                "t",
                create_options(vec![("winner".into(), "yes".into())]),
            )
            .await
            .unwrap();
        barrier.wait().await;
    });
    assert_eq!(property(&result.unwrap(), "winner").as_deref(), Some("yes"));
}

#[tokio::test]
async fn a_write_that_started_uploading_hours_ago_still_publishes_within_a_day() {
    use std::time::{SystemTime, UNIX_EPOCH};

    let dir = TempDir::new().unwrap();
    let writer = catalog(&dir);
    create_namespace(&writer, &["db"]).await;
    let db = namespace(&["db"]);
    writer
        .create_table(&db, "t", create_options(vec![]))
        .await
        .unwrap();
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let first_upload = now - Duration::from_secs(2 * 60 * 60);
    assert!(first_upload + Duration::from_secs(60 * 60) < now);
    let deadline = first_upload + PublishDeadline::MAX_AGE;
    let mut request = commit_request(vec![], set_property("k", "long"));
    request.context.publish_deadline = Some(PublishDeadline::from_unix_millis(
        deadline.as_millis() as i64,
    ));
    writer
        .commit_lakehouse_table(&db, "t", request)
        .await
        .unwrap();
    assert!(dir.path().join("db/t/metadata/v2.metadata.json").exists());
}

#[tokio::test]
async fn gc_guard_stale_publication_paused_before_the_lock_is_refused() {
    use std::time::{SystemTime, UNIX_EPOCH};

    use lakeserve_common_datafusion::catalog::PublishDeadline;

    let dir = TempDir::new().unwrap();
    let mut writer = catalog(&dir);
    create_namespace(&writer, &["db"]).await;
    let db = namespace(&["db"]);
    writer
        .create_table(&db, "t", create_options(vec![]))
        .await
        .unwrap();

    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    writer.pause_publication = Some((false, Arc::clone(&barrier)));
    let mut request = commit_request(vec![], set_property("k", "stale"));
    let expires = SystemTime::now() + Duration::from_millis(100);
    let epoch_ms = expires.duration_since(UNIX_EPOCH).unwrap().as_millis();
    request.context.publish_deadline = Some(PublishDeadline::from_unix_millis(epoch_ms as i64));
    let (commit, ()) = tokio::join!(writer.commit_lakehouse_table(&db, "t", request), async {
        barrier.wait().await;
        tokio::time::sleep(
            expires
                .duration_since(SystemTime::now())
                .unwrap_or_default(),
        )
        .await;
        barrier.wait().await;
    });
    assert!(
        matches!(commit, Err(CatalogError::CommitRejected(_))),
        "{commit:?}"
    );
    assert!(!dir.path().join("db/t/metadata/v2.metadata.json").exists());
}

#[tokio::test]
async fn gc_guard_waits_for_a_publication_even_if_its_caller_is_cancelled() {
    use lakeserve_catalog::manager::{CatalogManager, CatalogManagerOptions};
    use lakeserve_catalog::provider::{CachingCatalogProvider, RuntimeAwareCatalogProvider};

    let dir = TempDir::new().unwrap();
    let mut writer = catalog(&dir);
    let reader = RuntimeAwareCatalogProvider::try_new(
        || Ok(catalog(&dir)),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    let reader = CachingCatalogProvider::new(Arc::new(reader), Default::default(), None);
    let manager = CatalogManager::try_new(CatalogManagerOptions {
        catalogs: HashMap::from([("local".into(), Arc::new(reader) as Arc<dyn CatalogProvider>)]),
        default_catalog: "local".into(),
        default_database: vec!["db".into()],
        global_temporary_database: vec!["global_temp".into()],
        global_temporary_views: Default::default(),
    })
    .unwrap();
    create_namespace(&writer, &["db"]).await;
    let db = namespace(&["db"]);
    writer
        .create_table(&db, "t", create_options(vec![]))
        .await
        .unwrap();

    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    writer.pause_publication = Some((true, Arc::clone(&barrier)));
    let commit = tokio::spawn(async move {
        writer
            .commit_lakehouse_table(&db, "t", commit_request(vec![], set_property("k", "new")))
            .await
    });
    barrier.wait().await;
    commit.abort();
    assert!(commit.await.unwrap_err().is_cancelled());

    let name = ["local".into(), "db".into(), "t".into()];
    let mut locking = std::pin::pin!(manager.lock_table_for_gc(&name));
    assert!(futures::poll!(&mut locking).is_pending());
    barrier.wait().await;
    let guard = locking.await.unwrap().unwrap();
    let warehouse = std::fs::File::open(dir.path().join(".lakeserve-warehouse.lock")).unwrap();
    let table = std::fs::File::open(dir.path().join(table_lock_name("db/t".as_ref()))).unwrap();
    assert!(matches!(
        warehouse.try_lock(),
        Err(std::fs::TryLockError::WouldBlock)
    ));
    warehouse.try_lock_shared().unwrap();
    warehouse.unlock().unwrap();
    assert!(matches!(
        table.try_lock_shared(),
        Err(std::fs::TryLockError::WouldBlock)
    ));
    let head = manager.get_table_for_commit(&name).await.unwrap();
    assert_eq!(property(&head, "k").as_deref(), Some("new"));
    drop(guard);
    warehouse.try_lock().unwrap();
    table.try_lock().unwrap();
}

#[tokio::test]
async fn expiry_prepared_before_a_new_tag_conflicts_at_publication() {
    let dir = TempDir::new().unwrap();
    let catalog = catalog(&dir);
    let db = namespace(&["db"]);
    create_namespace(&catalog, &["db"]).await;
    catalog
        .create_table(&db, "t", create_options(vec![]))
        .await
        .unwrap();
    let snapshot = serde_json::from_value(serde_json::json!({
        "action": "add-snapshot", "snapshot": {
            "snapshot-id": 10, "sequence-number": 1, "timestamp-ms": 100,
            "manifest-list": "file:///list.avro", "summary": {"operation": "append"},
            "schema-id": 0
        }
    }))
    .unwrap();
    catalog
        .commit_lakehouse_table(&db, "t", commit_request(vec![], vec![snapshot]))
        .await
        .unwrap();
    let (base, _) = catalog.current_metadata(&db, "t").await.unwrap().unwrap();
    let mut expiry = commit_request(
        vec![],
        vec![TableUpdate::RemoveSnapshots {
            snapshot_ids: vec![10],
        }],
    );
    expiry.expected_local_metadata_location = Some(base);
    let tag = serde_json::from_value(serde_json::json!({
        "action": "set-snapshot-ref", "ref-name": "keep", "snapshot-id": 10, "type": "tag"
    }))
    .unwrap();
    catalog
        .commit_lakehouse_table(&db, "t", commit_request(vec![], vec![tag]))
        .await
        .unwrap();
    let result = catalog.commit_lakehouse_table(&db, "t", expiry).await;
    assert!(
        matches!(result, Err(CatalogError::Conflict(_))),
        "{result:?}"
    );
    let (_, current) = catalog.current_metadata(&db, "t").await.unwrap().unwrap();
    assert_eq!(current.refs.get("keep").map(|r| r.snapshot_id), Some(10));
}

#[tokio::test]
async fn of_two_commits_from_one_version_the_second_conflicts() {
    let dir = TempDir::new().unwrap();
    let catalog = catalog(&dir);
    let db = namespace(&["db"]);
    create_namespace(&catalog, &["db"]).await;
    catalog
        .create_table(&db, "t", create_options(vec![]))
        .await
        .unwrap();
    let base = catalog.current_metadata(&db, "t").await.unwrap();
    let first = catalog
        .commit(&db, "t", base.clone(), &[], &set_property("a", "1"), None)
        .await
        .unwrap();
    assert!(
        first
            .metadata_location
            .unwrap()
            .ends_with("v2.metadata.json")
    );
    let second = catalog
        .commit(&db, "t", base, &[], &set_property("b", "2"), None)
        .await;
    assert!(
        matches!(second, Err(CatalogError::Conflict(_))),
        "{second:?}"
    );
    let current = catalog.get_table_for_commit(&db, "t").await.unwrap();
    assert_eq!(property(&current, "a").as_deref(), Some("1"));
    assert_eq!(property(&current, "b"), None);
    assert!(!dir.path().join("db/t/metadata/v3.metadata.json").exists());
}

#[tokio::test]
async fn concurrent_commits_conflict_and_retried_alterations_all_succeed() {
    let dir = TempDir::new().unwrap();
    let catalog = Arc::new(catalog(&dir));
    let db = namespace(&["db"]);
    create_namespace(&catalog, &["db"]).await;
    let retries = vec![
        ("commit.retry.num-retries".to_string(), "50".to_string()),
        ("commit.retry.min-wait-ms".to_string(), "1".to_string()),
        ("commit.retry.max-wait-ms".to_string(), "20".to_string()),
    ];
    catalog
        .create_table(&db, "t", create_options(retries))
        .await
        .unwrap();
    let commits = (0..8).map(|i| {
        let catalog = Arc::clone(&catalog);
        let db = db.clone();
        tokio::spawn(async move {
            let request = commit_request(vec![], set_property(&format!("c{i}"), "v"));
            catalog.commit_lakehouse_table(&db, "t", request).await
        })
    });
    let mut committed = 0;
    for result in futures::future::join_all(commits).await {
        match result.unwrap() {
            Ok(LakehouseCommitOutcome::Committed { .. }) => committed += 1,
            Err(CatalogError::Conflict(_)) => {}
            other => unreachable!("{other:?}"),
        }
    }
    assert!(committed >= 1);
    let alterations = (0..8).map(|i| {
        let catalog = Arc::clone(&catalog);
        let db = db.clone();
        tokio::spawn(async move {
            let options = AlterTableOptions::SetTableProperties {
                properties: vec![(format!("a{i}"), "v".to_string())],
            };
            catalog.alter_table(&db, "t", options).await
        })
    });
    for result in futures::future::join_all(alterations).await {
        result.unwrap().unwrap();
    }
    let current = catalog.get_table_for_commit(&db, "t").await.unwrap();
    for i in 0..8 {
        assert_eq!(property(&current, &format!("a{i}")).as_deref(), Some("v"));
    }
    let version = 1 + committed + 8;
    assert!(metadata_location(&current).ends_with(&format!("/v{version}.metadata.json")));
}

#[tokio::test]
async fn requirements_are_checked_against_the_current_version() {
    let dir = TempDir::new().unwrap();
    let catalog = catalog(&dir);
    let db = namespace(&["db"]);
    create_namespace(&catalog, &["db"]).await;
    catalog
        .create_table(&db, "t", create_options(vec![]))
        .await
        .unwrap();
    let (_, metadata) = catalog.current_metadata(&db, "t").await.unwrap().unwrap();
    for requirement in [
        TableRequirement::NotExist,
        TableRequirement::UuidMatch {
            uuid: uuid::Uuid::new_v4(),
        },
        TableRequirement::RefSnapshotIdMatch {
            r#ref: "main".to_string(),
            snapshot_id: Some(1),
        },
        TableRequirement::CurrentSchemaIdMatch {
            current_schema_id: metadata.current_schema_id + 1,
        },
    ] {
        let request = commit_request(vec![requirement], set_property("k", "v"));
        let outcome = catalog.commit_lakehouse_table(&db, "t", request).await;
        assert!(
            matches!(outcome, Err(CatalogError::Conflict(_))),
            "{outcome:?}"
        );
    }
    let request = commit_request(
        vec![
            TableRequirement::UuidMatch {
                uuid: metadata.table_uuid.unwrap(),
            },
            TableRequirement::RefSnapshotIdMatch {
                r#ref: "main".to_string(),
                snapshot_id: None,
            },
        ],
        set_property("k", "v"),
    );
    catalog
        .commit_lakehouse_table(&db, "t", request)
        .await
        .unwrap();
    let request = commit_request(vec![], set_property("k", "v"));
    assert!(matches!(
        catalog
            .commit_lakehouse_table(&db, "missing", request)
            .await,
        Err(CatalogError::NotFound(CatalogObject::Table, _))
    ));
    let mut moved = set_property("k", "v");
    moved.push(TableUpdate::SetLocation {
        location: "file:///tmp/elsewhere".to_string(),
    });
    assert!(matches!(
        catalog
            .commit_lakehouse_table(&db, "t", commit_request(vec![], moved))
            .await,
        Err(CatalogError::NotSupported(_))
    ));
}

#[tokio::test]
async fn namespaces_and_tables_are_directories() {
    assert_eq!(
        table_lock_name(std::path::Path::new("A/T")),
        table_lock_name(std::path::Path::new("a/t"))
    );
    let dir = TempDir::new().unwrap();
    let catalog = catalog(&dir);
    assert!(catalog.list_databases(None).await.unwrap().is_empty());
    create_namespace(&catalog, &["a"]).await;
    create_namespace(&catalog, &["a", "b"]).await;
    create_namespace(&catalog, &["c"]).await;
    std::fs::create_dir_all(dir.path().join("spark_made")).unwrap();
    std::fs::create_dir_all(dir.path().join(".hidden")).unwrap();
    catalog
        .create_table(&namespace(&["a"]), "t", create_options(vec![]))
        .await
        .unwrap();
    let mut directories: Vec<_> = std::fs::read_dir(dir.path())
        .unwrap()
        .map(|entry| entry.unwrap())
        .filter(|entry| entry.file_type().unwrap().is_dir())
        .map(|entry| entry.file_name())
        .collect();
    directories.sort();
    assert_eq!(directories, [".hidden", "a", "c", "spark_made"]);
    let names = |databases: Vec<DatabaseStatus>| {
        let mut names = databases
            .into_iter()
            .map(|database| database.database.join("."))
            .collect::<Vec<_>>();
        names.sort();
        names
    };
    assert_eq!(
        names(catalog.list_databases(None).await.unwrap()),
        ["a", "c", "spark_made"]
    );
    assert_eq!(
        names(
            catalog
                .list_databases(Some(&namespace(&["a"])))
                .await
                .unwrap()
        ),
        ["a.b"]
    );
    let tables = catalog.list_tables(&namespace(&["a"])).await.unwrap();
    assert_eq!(
        tables.iter().map(|t| t.name.as_str()).collect::<Vec<_>>(),
        ["t"]
    );
    assert!(
        catalog
            .list_tables(&namespace(&["c"]))
            .await
            .unwrap()
            .is_empty()
    );
    assert!(matches!(
        catalog.get_database(&namespace(&["a", "t"])).await,
        Err(CatalogError::NotFound(..))
    ));
    assert!(matches!(
        catalog.list_tables(&namespace(&["missing"])).await,
        Err(CatalogError::NotFound(..))
    ));
    let status = catalog.get_database(&namespace(&["a", "b"])).await.unwrap();
    assert_eq!(
        status.location.unwrap(),
        Url::from_directory_path(dir.path().join("a/b"))
            .unwrap()
            .as_str()
            .trim_end_matches('/')
    );
    assert!(matches!(
        catalog
            .create_database(
                &namespace(&["a"]),
                CreateDatabaseOptions {
                    if_not_exists: false,
                    comment: None,
                    location: None,
                    properties: vec![],
                },
            )
            .await,
        Err(CatalogError::AlreadyExists(..))
    ));
    assert!(matches!(
        catalog
            .create_database(
                &namespace(&["d"]),
                CreateDatabaseOptions {
                    if_not_exists: false,
                    comment: Some("comment".to_string()),
                    location: None,
                    properties: vec![],
                },
            )
            .await,
        Err(CatalogError::NotSupported(_))
    ));
}

#[tokio::test]
async fn drops_delete_directories_and_renames_are_not_supported() {
    let dir = TempDir::new().unwrap();
    let catalog = catalog(&dir);
    let a = namespace(&["a"]);
    create_namespace(&catalog, &["a"]).await;
    create_namespace(&catalog, &["a", "b"]).await;
    catalog
        .create_table(&a, "t", create_options(vec![]))
        .await
        .unwrap();
    catalog
        .create_table(&namespace(&["a", "b"]), "u", create_options(vec![]))
        .await
        .unwrap();
    assert!(matches!(
        catalog.rename_table(&a, "t", &a, "v").await,
        Err(CatalogError::NotSupported(_))
    ));
    let keep = DropDatabaseOptions {
        if_exists: false,
        cascade: false,
    };
    assert!(matches!(
        catalog.drop_database(&a, keep.clone()).await,
        Err(CatalogError::SchemaNotEmpty(_))
    ));
    let drop = DropTableOptions {
        if_exists: false,
        purge: false,
    };
    catalog.get_table(&a, "t").await.unwrap();
    catalog.drop_table(&a, "t", drop.clone()).await.unwrap();
    assert!(!dir.path().join("a/t").exists());
    assert!(matches!(
        catalog.get_table(&a, "t").await,
        Err(CatalogError::NotFound(..))
    ));
    assert!(matches!(
        catalog.drop_table(&a, "t", drop).await,
        Err(CatalogError::NotFound(..))
    ));
    let drop_if_exists = DropTableOptions {
        if_exists: true,
        purge: false,
    };
    catalog.drop_table(&a, "t", drop_if_exists).await.unwrap();
    assert_eq!(catalog.list_databases(None).await.unwrap().len(), 1);
    let status = catalog
        .create_table(&a, "t", create_options(vec![]))
        .await
        .unwrap();
    assert!(metadata_location(&status).ends_with("/a/t/metadata/v1.metadata.json"));
    let cascade = DropDatabaseOptions {
        if_exists: false,
        cascade: true,
    };
    catalog.drop_database(&a, cascade).await.unwrap();
    assert!(!dir.path().join("a").exists());
    assert!(matches!(
        catalog.drop_database(&a, keep).await,
        Err(CatalogError::NotFound(..))
    ));
}

#[tokio::test]
async fn a_drop_deletes_the_table_directory_and_nothing_outside_it() {
    let dir = TempDir::new().unwrap();
    let catalog = catalog(&dir);
    let db = namespace(&["db"]);
    create_namespace(&catalog, &["db"]).await;
    for table in ["t", "t2"] {
        catalog
            .create_table(&db, table, create_options(vec![]))
            .await
            .unwrap();
    }
    write(&dir.path().join("db/t/data/a.parquet"), "").await;
    write(&dir.path().join("db/notes.txt"), "").await;
    write(&dir.path().join("elsewhere/b.parquet"), "").await;
    let drop = DropTableOptions {
        if_exists: false,
        purge: false,
    };
    catalog.drop_table(&db, "t", drop).await.unwrap();
    assert!(!dir.path().join("db/t").exists());
    assert!(dir.path().join("db/notes.txt").exists());
    assert!(dir.path().join("elsewhere/b.parquet").exists());
    assert!(dir.path().join("db/t2/metadata/v1.metadata.json").exists());
    let tables = catalog.list_tables(&db).await.unwrap();
    assert_eq!(
        tables.iter().map(|t| t.name.as_str()).collect::<Vec<_>>(),
        ["t2"]
    );
    assert!(catalog.list_databases(Some(&db)).await.unwrap().is_empty());
}

#[tokio::test]
async fn a_purge_is_refused_for_a_table_whose_gc_is_disabled() {
    let dir = TempDir::new().unwrap();
    let catalog = catalog(&dir);
    let db = namespace(&["db"]);
    create_namespace(&catalog, &["db"]).await;
    let gc = vec![("gc.enabled".to_string(), "false".to_string())];
    catalog
        .create_table(&db, "t", create_options(gc))
        .await
        .unwrap();
    catalog
        .create_table(&db, "u", create_options(vec![]))
        .await
        .unwrap();
    let purge = DropTableOptions {
        if_exists: false,
        purge: true,
    };
    assert!(matches!(
        catalog.drop_table(&db, "t", purge.clone()).await,
        Err(CatalogError::InvalidArgument(_))
    ));
    assert!(dir.path().join("db/t/metadata/v1.metadata.json").exists());
    catalog.get_table_for_commit(&db, "t").await.unwrap();
    catalog.drop_table(&db, "u", purge).await.unwrap();
    assert!(!dir.path().join("db/u").exists());
    let drop = DropTableOptions {
        if_exists: false,
        purge: false,
    };
    catalog.drop_table(&db, "t", drop).await.unwrap();
    assert!(!dir.path().join("db/t").exists());
}

#[cfg(unix)]
#[tokio::test]
async fn a_drop_that_fails_partway_leaves_no_table() {
    use std::os::unix::fs::PermissionsExt;

    let dir = TempDir::new().unwrap();
    let catalog = catalog(&dir);
    let db = namespace(&["db"]);
    create_namespace(&catalog, &["db"]).await;
    catalog
        .create_table(&db, "t", create_options(vec![]))
        .await
        .unwrap();
    for value in ["a", "b"] {
        catalog
            .commit_lakehouse_table(&db, "t", commit_request(vec![], set_property("k", value)))
            .await
            .unwrap();
    }
    let data = dir.path().join("db/t/data");
    write(&data.join("a.parquet"), "").await;
    std::fs::set_permissions(&data, std::fs::Permissions::from_mode(0o555)).unwrap();
    // A user whom permissions do not bind can delete the file, and no deletion fails.
    let bound = std::fs::write(data.join("probe"), "").is_err();
    let drop = DropTableOptions {
        if_exists: false,
        purge: false,
    };
    let dropped = catalog.drop_table(&db, "t", drop).await;
    // The directory is gone when nothing stopped the deletion.
    std::fs::set_permissions(&data, std::fs::Permissions::from_mode(0o755)).ok();
    if !bound {
        return;
    }
    assert!(matches!(dropped, Err(CatalogError::External(_))));
    assert!(data.join("a.parquet").exists());
    assert!(matches!(
        catalog.get_table_for_commit(&db, "t").await,
        Err(CatalogError::NotFound(..))
    ));
    assert!(catalog.list_tables(&db).await.unwrap().is_empty());
}

/// A commit that read the table before a drop and writes the next version after it fails
/// instead of bringing the table back as that version alone, whose manifests the drop deleted.
#[tokio::test]
async fn a_commit_onto_a_table_dropped_meanwhile_does_not_bring_it_back() {
    let dir = TempDir::new().unwrap();
    let mut catalog = catalog(&dir);
    let db = namespace(&["db"]);
    create_namespace(&catalog, &["db"]).await;
    catalog
        .create_table(&db, "t", create_options(vec![]))
        .await
        .unwrap();
    catalog
        .commit_lakehouse_table(&db, "t", commit_request(vec![], set_property("k", "a")))
        .await
        .unwrap();
    let base = catalog.current_metadata(&db, "t").await.unwrap();
    let drop = DropTableOptions {
        if_exists: false,
        purge: false,
    };
    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    catalog.pause_publication = Some((false, Arc::clone(&barrier)));
    let updates = set_property("k", "b");
    let (committed, ()) =
        tokio::join!(catalog.commit(&db, "t", base, &[], &updates, None), async {
            barrier.wait().await;
            catalog.drop_table(&db, "t", drop).await.unwrap();
            barrier.wait().await;
        });
    catalog.pause_publication = None;
    assert!(
        matches!(committed, Err(CatalogError::NotFound(..))),
        "{committed:?}"
    );
    assert!(!dir.path().join("db/t/metadata/v3.metadata.json").exists());
    assert!(matches!(
        catalog.get_table_for_commit(&db, "t").await,
        Err(CatalogError::NotFound(..))
    ));
    assert!(catalog.list_tables(&db).await.unwrap().is_empty());
    catalog
        .create_table(&db, "t", create_options(vec![]))
        .await
        .unwrap();
    catalog.get_table_for_commit(&db, "t").await.unwrap();
}

/// A commit whose base a later commit's clean-up of old metadata files deleted is not a drop.
#[tokio::test]
async fn a_commit_whose_base_was_cleaned_up_after_a_later_commit_stands() {
    let dir = TempDir::new().unwrap();
    let mut catalog = catalog(&dir);
    let db = namespace(&["db"]);
    create_namespace(&catalog, &["db"]).await;
    catalog
        .create_table(&db, "t", create_options(vec![]))
        .await
        .unwrap();
    let base = catalog.current_metadata(&db, "t").await.unwrap();
    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    catalog.pause_publication = Some((true, Arc::clone(&barrier)));
    let updates = set_property("k", "b");
    let (committed, ()) =
        tokio::join!(catalog.commit(&db, "t", base, &[], &updates, None), async {
            barrier.wait().await;
            let competing = std::fs::File::open(
                dir.path()
                    .join(table_lock_name(std::path::Path::new("db/t"))),
            )
            .unwrap();
            assert!(matches!(
                competing.try_lock(),
                Err(std::fs::TryLockError::WouldBlock)
            ));
            std::fs::remove_file(dir.path().join("db/t/metadata/v1.metadata.json")).unwrap();
            barrier.wait().await;
        });
    let committed = committed.unwrap();
    assert!(
        committed
            .metadata_location
            .is_some_and(|location| location.ends_with("/v2.metadata.json"))
    );
    catalog.get_table_for_commit(&db, "t").await.unwrap();
}

#[tokio::test]
async fn review_stale_local_commit_cannot_reuse_cleaned_version_numbers() {
    let dir = TempDir::new().unwrap();
    let catalog = catalog(&dir);
    let db = namespace(&["db"]);
    create_namespace(&catalog, &["db"]).await;
    let properties = vec![
        ("write.metadata.previous-versions-max".into(), "1".into()),
        (
            "write.metadata.delete-after-commit.enabled".into(),
            "true".into(),
        ),
    ];
    catalog
        .create_table(&db, "t", create_options(properties))
        .await
        .unwrap();
    let base = catalog.current_metadata(&db, "t").await.unwrap();
    for v in ["a", "b", "c", "d"] {
        catalog
            .commit_lakehouse_table(&db, "t", commit_request(vec![], set_property("k", v)))
            .await
            .unwrap();
    }
    let committed = catalog
        .commit(&db, "t", base, &[], &set_property("stale", "true"), None)
        .await;
    assert!(
        matches!(committed, Err(CatalogError::Conflict(_))),
        "{committed:?}"
    );
    let (location, metadata) = catalog.current_metadata(&db, "t").await.unwrap().unwrap();
    assert!(location.ends_with("/v5.metadata.json"));
    assert_eq!(metadata.properties["k"], "d");
    assert!(!dir.path().join("db/t/metadata/v2.metadata.json").exists());
}

#[tokio::test]
async fn review_local_fetch_retries_when_the_selected_version_disappears() {
    use object_store::memory::InMemory;
    use object_store::throttle::{ThrottleConfig, ThrottledStore};

    let dir = TempDir::new().unwrap();
    let catalog = catalog(&dir);
    let db = namespace(&["db"]);
    create_namespace(&catalog, &["db"]).await;
    catalog
        .create_table(&db, "t", create_options(vec![]))
        .await
        .unwrap();
    let bytes = std::fs::read(dir.path().join("db/t/metadata/v1.metadata.json")).unwrap();
    let store = Arc::new(InMemory::new());
    let old = Path::from("t/metadata/v1.metadata.json");
    store.put(&old, bytes.clone().into()).await.unwrap();
    let throttle = ThrottleConfig {
        wait_get_per_call: Duration::from_secs(1),
        ..Default::default()
    };
    let reader = Arc::new(ThrottledStore::new(Arc::clone(&store), throttle));
    let url = Url::parse("memory:///t/").unwrap();
    tokio::time::pause();
    let refresh = fetch_table(&catalog.files, reader, &url, None, "db.t".into());
    let replace = async {
        tokio::time::sleep(Duration::from_millis(2500)).await;
        store
            .put(&Path::from("t/metadata/v2.metadata.json"), bytes.into())
            .await
            .unwrap();
        store.delete(&old).await.unwrap();
    };
    let (result, _) = tokio::join!(refresh, replace);
    assert!(
        matches!(result, Ok(Fetched::Loaded { result, .. }) if result.metadata_location.as_deref().is_some_and(|p| p.ends_with("/v2.metadata.json")))
    );
}

#[tokio::test]
async fn review_stale_commit_leaves_the_latest_local_version_current() {
    let dir = TempDir::new().unwrap();
    let catalog = catalog(&dir);
    let db = namespace(&["db"]);
    create_namespace(&catalog, &["db"]).await;
    let properties = vec![
        (
            "write.metadata.previous-versions-max".to_string(),
            "1".to_string(),
        ),
        (
            "write.metadata.delete-after-commit.enabled".to_string(),
            "true".to_string(),
        ),
    ];
    catalog
        .create_table(&db, "t", create_options(properties))
        .await
        .unwrap();
    let base = catalog.current_metadata(&db, "t").await.unwrap();
    for v in ["a", "b", "c", "d"] {
        catalog
            .commit_lakehouse_table(&db, "t", commit_request(vec![], set_property("k", v)))
            .await
            .unwrap();
    }
    let committed = catalog
        .commit(&db, "t", base, &[], &set_property("stale", "true"), None)
        .await;
    let table = Path::from_filesystem_path(dir.path().join("db/t")).unwrap();
    let current = current_metadata_file(&LocalFileSystem::new(), &table)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        current.location.filename(),
        Some("v5.metadata.json"),
        "commit accepted: {}",
        committed.is_ok()
    );
}

#[tokio::test]
async fn review_stale_local_commit_cannot_replace_a_recreated_table() {
    let dir = TempDir::new().unwrap();
    let catalog = catalog(&dir);
    let db = namespace(&["db"]);
    create_namespace(&catalog, &["db"]).await;
    catalog
        .create_table(&db, "t", create_options(vec![]))
        .await
        .unwrap();
    let base = catalog.current_metadata(&db, "t").await.unwrap();
    catalog
        .drop_table(
            &db,
            "t",
            DropTableOptions {
                if_exists: false,
                purge: false,
            },
        )
        .await
        .unwrap();
    catalog
        .create_table(&db, "t", create_options(vec![]))
        .await
        .unwrap();
    let (_, new_table) = catalog.current_metadata(&db, "t").await.unwrap().unwrap();
    assert_ne!(base.as_ref().unwrap().1.table_uuid, new_table.table_uuid);
    let committed = catalog
        .commit(&db, "t", base, &[], &set_property("stale", "true"), None)
        .await;
    let (_, current) = catalog.current_metadata(&db, "t").await.unwrap().unwrap();
    assert_eq!(
        current.table_uuid,
        new_table.table_uuid,
        "commit accepted: {}",
        committed.is_ok()
    );
}

#[tokio::test]
async fn another_process_can_recreate_the_table_before_publication() {
    interleaved_publish("recreate", 1).await;
}

#[tokio::test]
async fn another_process_can_advance_the_table_before_publication() {
    interleaved_publish("advance", 5).await;
}

async fn interleaved_publish(name: &str, expected_version: usize) {
    const WAREHOUSE: &str = "LAKESERVE_PUBLICATION_TEST_WAREHOUSE";

    let db = namespace(&["db"]);
    if let Ok(path) = std::env::var(WAREHOUSE) {
        let other = catalog_at(std::path::Path::new(&path));
        if name == "recreate" {
            other
                .drop_table(
                    &db,
                    name,
                    DropTableOptions {
                        if_exists: false,
                        purge: false,
                    },
                )
                .await
                .unwrap();
            other
                .create_table(&db, name, create_options(vec![]))
                .await
                .unwrap();
        } else {
            for value in ["a", "b", "c", "d"] {
                other
                    .commit_lakehouse_table(
                        &db,
                        name,
                        commit_request(vec![], set_property("k", value)),
                    )
                    .await
                    .unwrap();
            }
        }
        other
            .locked::<()>(Some(&other.table_url(&db, name).unwrap()), async {
                std::process::exit(0);
            })
            .await
            .unwrap();
        unreachable!();
    }
    let dir = TempDir::new().unwrap();
    let mut writer = catalog(&dir);
    create_namespace(&writer, &["db"]).await;
    {
        writer
            .create_table(
                &db,
                name,
                create_options(vec![
                    ("write.metadata.previous-versions-max".into(), "1".into()),
                    (
                        "write.metadata.delete-after-commit.enabled".into(),
                        "true".into(),
                    ),
                ]),
            )
            .await
            .unwrap();
        let base = writer.current_metadata(&db, name).await.unwrap();
        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        writer.pause_publication = Some((false, Arc::clone(&barrier)));
        let updates = set_property("stale", "true");
        let stale = writer.commit(&db, name, base, &[], &updates, None);
        let replace = async {
            barrier.wait().await;
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", std::thread::current().name().unwrap()])
                .env(WAREHOUSE, dir.path())
                .output()
                .unwrap();
            assert!(output.status.success(), "{output:?}");
            let head = writer.current_metadata(&db, name).await.unwrap().unwrap();
            barrier.wait().await;
            head
        };
        let (committed, (expected, metadata)) = tokio::join!(stale, replace);
        assert!(expected.ends_with(&format!("/v{expected_version}.metadata.json")));
        assert!(
            matches!(committed, Err(CatalogError::Conflict(_))),
            "{name}: {committed:?}"
        );
        let (head, current) = writer.current_metadata(&db, name).await.unwrap().unwrap();
        assert_eq!(head, expected);
        assert_eq!(current.table_uuid, metadata.table_uuid);
        assert!(!current.properties.contains_key("stale"));
        assert!(
            !dir.path()
                .join(format!("db/{name}/metadata/v2.metadata.json"))
                .exists()
        );
    }
}

#[tokio::test]
async fn an_object_store_without_a_warehouse_lock_is_read_only() {
    let dir = TempDir::new().unwrap();
    let mut reader = catalog(&dir);
    let db = namespace(&["db"]);
    create_namespace(&reader, &["db"]).await;
    reader
        .create_table(&db, "t", create_options(vec![]))
        .await
        .unwrap();
    let bytes = std::fs::read(dir.path().join("db/t/metadata/v1.metadata.json")).unwrap();
    reader.warehouse = warehouse_url("memory://warehouse/").unwrap();
    let store = Arc::new(object_store::memory::InMemory::new());
    reader
        .files
        .object_stores
        .register_store(&reader.warehouse, store.clone());
    store
        .put(&Path::from("db/t/metadata/v1.metadata.json"), bytes.into())
        .await
        .unwrap();
    reader.get_table_for_commit(&db, "t").await.unwrap();
    assert!(matches!(
        reader.lock_table_for_gc(&db, "t").await,
        Err(CatalogError::ReadOnly(_))
    ));
    let mut request = ResolveLakehouseTableRequest {
        catalog_table: vec!["local".into(), "db".into(), "t".into()],
        operation: LakehouseOperation::Read,
        requested_format: None,
        options: vec![],
    };
    reader
        .resolve_lakehouse_table(&db, "t", request.clone())
        .await
        .unwrap();
    request.operation = LakehouseOperation::Write;
    assert!(matches!(
        reader.resolve_lakehouse_table(&db, "t", request).await,
        Err(CatalogError::ReadOnly(_))
    ));
    let result = reader
        .commit_lakehouse_table(&db, "t", commit_request(vec![], set_property("k", "v")))
        .await;
    assert!(
        matches!(result, Err(CatalogError::ReadOnly(_))),
        "{result:?}"
    );
    assert!(matches!(
        reader
            .drop_table(
                &db,
                "t",
                DropTableOptions {
                    if_exists: false,
                    purge: false
                }
            )
            .await,
        Err(CatalogError::ReadOnly(_))
    ));
    assert!(matches!(
        reader.create_table(&db, "s", create_options(vec![])).await,
        Err(CatalogError::ReadOnly(_))
    ));
    let files = store.list(None).try_collect::<Vec<_>>().await.unwrap();
    assert_eq!(files.len(), 1);
    assert_eq!(files[0].location.as_ref(), "db/t/metadata/v1.metadata.json");
}

#[tokio::test]
async fn create_or_replace_keeps_the_table_uuid() {
    let dir = TempDir::new().unwrap();
    let catalog = catalog(&dir);
    let db = namespace(&["db"]);
    create_namespace(&catalog, &["db"]).await;
    let created = catalog
        .create_table(&db, "t", create_options(vec![]))
        .await
        .unwrap();
    let mut options = create_options(vec![]);
    options.mode = CreateTableMode::CreateOrReplace;
    options.partition_by = vec![];
    let replaced = catalog.create_table(&db, "t", options).await.unwrap();
    assert_eq!(
        property(&created, "metadata.table-uuid"),
        property(&replaced, "metadata.table-uuid")
    );
    assert!(metadata_location(&replaced).ends_with("/v2.metadata.json"));
    let TableKind::Table { partition_by, .. } = &replaced.kind else {
        unreachable!()
    };
    assert!(partition_by.is_empty());
}

#[tokio::test]
async fn lock_file_times_out_with_retryable_unavailable_error() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join(".lakeserve-table-00.lock");
    let held = lock_file_with_timeout(&path, true, std::time::Duration::from_secs(1))
        .await
        .unwrap();
    let started = std::time::Instant::now();
    let error = lock_file_with_timeout(&path, true, std::time::Duration::from_millis(50))
        .await
        .unwrap_err();
    assert!(
        matches!(error, CatalogError::Unavailable(_)),
        "expected retryable CatalogError::Unavailable, got {error:?}"
    );
    assert!(
        started.elapsed() < std::time::Duration::from_secs(2),
        "lock wait should have timed out promptly"
    );
    drop(held);
    // Once released, acquiring the lock succeeds immediately.
    let acquired = lock_file_with_timeout(&path, true, std::time::Duration::from_secs(1))
        .await
        .unwrap();
    drop(acquired);
}
