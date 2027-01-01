#![expect(clippy::unwrap_used, clippy::panic)]

use std::sync::Arc;

use aws_credential_types::Credentials;
use aws_smithy_runtime_api::client::identity::Identity;
use datafusion::execution::object_store::{DefaultObjectStoreRegistry, ObjectStoreRegistry};
use datafusion::object_store::ObjectStore;
use lakeserve_catalog::error::CatalogError;
use lakeserve_catalog::provider::{
    AlterDatabaseOptions, AlterTableOptions, CatalogProvider, CreateTablePhase,
    DropDatabaseOptions, Namespace,
};
use lakeserve_catalog::table_state::TableStateOptions;
use lakeserve_common_datafusion::catalog::{PublishDeadline, TableKind};
use wiremock::matchers::{header, method};
use wiremock::{Mock, MockServer, Request, ResponseTemplate};

use crate::client::{GlueClient, GlueClientOptions, GlueCredentials, GlueResult};
use crate::provider::{GlueCatalogOptions, GlueCatalogProvider};

#[derive(Debug)]
struct StaticCredentials;

#[async_trait::async_trait]
impl GlueCredentials for StaticCredentials {
    async fn identity(&self) -> GlueResult<Identity> {
        Ok(Credentials::new("AKID", "secret", None, None, "test").into())
    }
}

fn metadata_json(location: &str, column: &str) -> String {
    serde_json::json!({
        "format-version": 2,
        "table-uuid": "2b974367-972e-436e-a89b-f0cb8f03ebce",
        "location": location,
        "last-sequence-number": 0,
        "last-updated-ms": 1,
        "last-column-id": 2,
        "current-schema-id": 0,
        "schemas": [{"type": "struct", "schema-id": 0, "fields": [
            {"id": 1, "name": column, "required": true, "type": "long"},
            {"id": 2, "name": "St", "required": false, "type":
                {"type": "struct", "fields": [{"id": 3, "name": "Aa", "required": false, "type": "int"}]}},
        ]}],
        "default-spec-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": []}],
        "last-partition-id": 999,
        "default-sort-order-id": 0,
        "sort-orders": [{"order-id": 0, "fields": []}],
        "properties": {"comment": "a table"},
        "current-snapshot-id": -1,
        "snapshots": [],
        "snapshot-log": [],
        "metadata-log": [],
        "refs": {},
    })
    .to_string()
}

/// A table directory with two metadata files, and the URLs of both.
fn table_files(dir: &tempfile::TempDir) -> (String, String, String) {
    let location = format!("file://{}/t", dir.path().display());
    let metadata = dir.path().join("t/metadata");
    std::fs::create_dir_all(&metadata).unwrap();
    let first = metadata.join("00000-a.metadata.json");
    let second = metadata.join("00001-b.metadata.json");
    std::fs::write(&first, metadata_json(&location, "Grp")).unwrap();
    std::fs::write(&second, metadata_json(&location, "Grp")).unwrap();
    (
        location,
        format!("file://{}", first.display()),
        format!("file://{}", second.display()),
    )
}

fn provider(server: &MockServer) -> GlueCatalogProvider {
    provider_with(server, Arc::new(StaticCredentials), REVALIDATE)
}

/// Held table states are revalidated past this, as by default.
const REVALIDATE: std::time::Duration = std::time::Duration::from_secs(10);

fn provider_with_credentials(
    server: &MockServer,
    credentials: Arc<dyn GlueCredentials>,
) -> GlueCatalogProvider {
    provider_with(server, credentials, REVALIDATE)
}

/// A provider whose held table states are revalidated past `revalidate`.
fn provider_revalidating(
    server: &MockServer,
    revalidate: std::time::Duration,
) -> GlueCatalogProvider {
    provider_with(server, Arc::new(StaticCredentials), revalidate)
}

fn provider_with(
    server: &MockServer,
    credentials: Arc<dyn GlueCredentials>,
    revalidate: std::time::Duration,
) -> GlueCatalogProvider {
    provider_reading(
        server,
        credentials,
        revalidate,
        Arc::new(DefaultObjectStoreRegistry::new()),
        true,
    )
}

/// A provider that reads files through `object_stores`, and warms changed snapshots when
/// `prefetch_on_refresh`.
fn provider_reading(
    server: &MockServer,
    credentials: Arc<dyn GlueCredentials>,
    revalidate: std::time::Duration,
    object_stores: Arc<dyn ObjectStoreRegistry>,
    prefetch_on_refresh: bool,
) -> GlueCatalogProvider {
    let client = GlueClient::new(
        GlueClientOptions {
            region: "us-west-2".to_string(),
            catalog_id: Some("123".to_string()),
            endpoint: Some(server.uri()),
        },
        credentials,
    )
    .unwrap();
    GlueCatalogProvider::new(
        "glue".to_string(),
        client,
        GlueCatalogOptions {
            warehouse: Some("s3://bucket/warehouse".to_string()),
            skip_archive: true,
            table_state: TableStateOptions {
                revalidate_after: revalidate,
                ..TableStateOptions::default()
            },
            object_stores,
            metadata_cache: Arc::new(lakeserve_iceberg::cache::IcebergMetadataCache::new(
                &Default::default(),
            )),
            prefetch_on_refresh,
        },
    )
}

fn target(operation: &str) -> wiremock::matchers::HeaderExactMatcher {
    header("x-amz-target", format!("AWSGlue.{operation}").as_str())
}

fn glue_error(kind: &str) -> ResponseTemplate {
    ResponseTemplate::new(400).set_body_json(serde_json::json!({"__type": kind, "Message": "nope"}))
}

fn glue_table(metadata_location: &str, version: &str) -> serde_json::Value {
    serde_json::json!({"Table": {
        "Name": "t",
        "DatabaseName": "db",
        "TableType": "EXTERNAL_TABLE",
        "Parameters": {"table_type": "ICEBERG", "metadata_location": metadata_location, "owner": "x"},
        "StorageDescriptor": {"Location": "s3://bucket/t"},
        "VersionId": version,
    }})
}

fn body(request: &Request) -> serde_json::Value {
    serde_json::from_slice(&request.body).unwrap()
}

fn db() -> Namespace {
    Namespace::try_from(vec!["db".to_string()]).unwrap()
}

fn pointer_update(new: &str, previous: Option<&str>) -> AlterTableOptions {
    let mut properties = vec![("metadata_location".to_string(), new.to_string())];
    if let Some(previous) = previous {
        properties.push((
            "previous_metadata_location".to_string(),
            previous.to_string(),
        ));
    }
    AlterTableOptions::SetTableProperties { properties }
}

async fn requests(server: &MockServer, operation: &str) -> Vec<serde_json::Value> {
    server
        .received_requests()
        .await
        .unwrap()
        .iter()
        .filter(|r| {
            r.headers
                .get("x-amz-target")
                .is_some_and(|v| v.to_str().unwrap() == format!("AWSGlue.{operation}"))
        })
        .map(body)
        .collect()
}

#[tokio::test]
async fn alter_database_keeps_what_it_does_not_change() {
    let server = MockServer::start().await;
    Mock::given(target("GetDatabase"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "Database": {
                "Name": "db",
                "Description": "before",
                "LocationUri": "s3://bucket/db",
                "Parameters": { "a": "1", "b": "2" },
            }
        })))
        .mount(&server)
        .await;
    Mock::given(target("UpdateDatabase"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&server)
        .await;
    let catalog = provider(&server);
    for options in [
        AlterDatabaseOptions::SetComment { comment: None },
        AlterDatabaseOptions::SetProperties {
            properties: vec![("b".into(), "3".into())],
        },
        AlterDatabaseOptions::UnsetProperties {
            keys: vec!["a".into(), "c".into()],
        },
    ] {
        catalog.alter_database(&db(), options).await.unwrap();
    }
    let inputs: Vec<_> = requests(&server, "UpdateDatabase")
        .await
        .into_iter()
        .map(|request| request["DatabaseInput"].clone())
        .collect();
    assert_eq!(
        inputs,
        [
            serde_json::json!({
                "Name": "db",
                "LocationUri": "s3://bucket/db",
                "Parameters": { "a": "1", "b": "2" },
            }),
            serde_json::json!({
                "Name": "db",
                "Description": "before",
                "LocationUri": "s3://bucket/db",
                "Parameters": { "a": "1", "b": "3" },
            }),
            serde_json::json!({
                "Name": "db",
                "Description": "before",
                "LocationUri": "s3://bucket/db",
                "Parameters": { "b": "2" },
            }),
        ]
    );
}

#[tokio::test]
async fn publish_deadline_rejects_registration_without_sending_create_table() {
    let dir = tempfile::tempdir().unwrap();
    let (_, first, _) = table_files(&dir);
    let server = MockServer::start().await;
    let mut options = create_options();
    options.properties.push(("metadata_location".into(), first));
    options.phase = CreateTablePhase::Statement;
    options.publish_deadline = Some(PublishDeadline::from_unix_millis(0));
    let err = provider(&server)
        .create_table(&db(), "t", options)
        .await
        .unwrap_err();
    assert!(matches!(err, CatalogError::CommitRejected(_)), "{err}");
    assert!(requests(&server, "CreateTable").await.is_empty());
}

#[tokio::test]
async fn review_replace_prepared_against_absence_cannot_overwrite_a_new_glue_table() {
    let dir = tempfile::tempdir().unwrap();
    let (_, staged, winner) = table_files(&dir);
    let server = MockServer::start().await;
    let catalog = provider(&server);
    Mock::given(target("GetTable"))
        .respond_with(glue_error("EntityNotFoundException"))
        .up_to_n_times(1)
        .mount(&server)
        .await;
    assert!(matches!(
        catalog.get_table_for_commit(&db(), "t").await,
        Err(CatalogError::NotFound(..))
    ));
    let mut options = create_options();
    options
        .properties
        .push(("metadata_location".into(), staged));
    options.mode = lakeserve_common::spec::CreateTableMode::CreateOrReplace;
    options.phase = CreateTablePhase::Statement;
    options.publish_deadline = Some(PublishDeadline::start());
    Mock::given(target("GetTable"))
        .respond_with(ResponseTemplate::new(200).set_body_json(glue_table(&winner, "9")))
        .mount(&server)
        .await;
    Mock::given(target("UpdateTable"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&server)
        .await;
    Mock::given(target("CreateTable"))
        .respond_with(glue_error("AlreadyExistsException"))
        .mount(&server)
        .await;
    catalog.refresh_table(&db(), "t").await.unwrap();
    let result = catalog.create_table(&db(), "t", options).await;
    assert!(
        requests(&server, "UpdateTable").await.is_empty(),
        "{result:?}"
    );
    assert!(matches!(result, Err(CatalogError::Conflict(_))));
    assert_eq!(requests(&server, "CreateTable").await.len(), 1);
}

#[tokio::test]
async fn staged_create_if_not_exists_uses_the_attempt_outcome_not_the_current_pointer() {
    let dir = tempfile::tempdir().unwrap();
    let (location, first, advanced) = table_files(&dir);
    for (already_visible, lost_answer) in [(true, false), (false, false), (false, true)] {
        if lost_answer {
            let mut head: serde_json::Value =
                serde_json::from_str(&metadata_json(&location, "Grp")).unwrap();
            head["metadata-log"] =
                serde_json::json!([{ "timestamp-ms": 1, "metadata-file": first }]);
            std::fs::write(
                dir.path().join("t/metadata/00001-b.metadata.json"),
                head.to_string(),
            )
            .unwrap();
        }
        let server = MockServer::start().await;
        if !already_visible {
            Mock::given(target("GetTable"))
                .respond_with(glue_error("EntityNotFoundException"))
                .up_to_n_times(1)
                .mount(&server)
                .await;
        }
        Mock::given(target("GetTable"))
            .respond_with(ResponseTemplate::new(200).set_body_json(glue_table(&advanced, "2")))
            .mount(&server)
            .await;
        Mock::given(target("CreateTable"))
            .respond_with(if lost_answer {
                ResponseTemplate::new(503)
            } else {
                glue_error("AlreadyExistsException")
            })
            .expect(u64::from(!already_visible))
            .mount(&server)
            .await;
        let mut options = create_options();
        options
            .properties
            .push(("metadata_location".into(), first.clone()));
        options.mode = lakeserve_common::spec::CreateTableMode::CreateIfNotExists;
        options.phase = CreateTablePhase::Statement;
        options.publish_deadline = Some(PublishDeadline::start());
        let mut submitted = false;
        let status = lakeserve_catalog::publication::track(
            &mut submitted,
            provider(&server).create_table(&db(), "t", options),
        )
        .await
        .unwrap();
        let TableKind::Table { properties, .. } = status.kind else {
            panic!("expected table");
        };
        assert!(properties.contains(&("metadata_location".into(), advanced.clone())));
        assert_eq!(submitted, lost_answer);
    }
}

#[tokio::test]
async fn staged_create_clears_only_a_definite_glue_rejection() {
    let dir = tempfile::tempdir().unwrap();
    let (_, first, _) = table_files(&dir);
    for (reply, unknown) in [
        (glue_error("AccessDeniedException"), false),
        (ResponseTemplate::new(503), true),
        (
            ResponseTemplate::new(200).set_body_raw("{", "application/json"),
            true,
        ),
    ] {
        let server = MockServer::start().await;
        Mock::given(target("CreateTable"))
            .respond_with(reply)
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(target("GetTable"))
            .respond_with(glue_error("AccessDeniedException"))
            .expect(u64::from(unknown))
            .mount(&server)
            .await;
        let mut options = create_options();
        options
            .properties
            .push(("metadata_location".into(), first.clone()));
        options.phase = CreateTablePhase::Statement;
        options.publish_deadline = Some(PublishDeadline::start());
        let mut submitted = false;
        let error = lakeserve_catalog::publication::track(
            &mut submitted,
            provider(&server).create_table(&db(), "t", options),
        )
        .await
        .unwrap_err();
        if unknown {
            assert!(
                matches!(error, CatalogError::CommitStateUnknown(_)),
                "{error}"
            );
        } else {
            assert!(matches!(error, CatalogError::Forbidden(_)), "{error}");
        }
        assert_eq!(submitted, unknown);
    }
}

#[tokio::test]
async fn staged_alter_clears_a_denied_update_but_not_a_denied_outcome_check() {
    let dir = tempfile::tempdir().unwrap();
    let (_, previous, new) = table_files(&dir);
    for unknown in [false, true] {
        let server = MockServer::start().await;
        Mock::given(target("GetTable"))
            .respond_with(ResponseTemplate::new(200).set_body_json(glue_table(&previous, "1")))
            .up_to_n_times(1)
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(target("GetTable"))
            .respond_with(glue_error("AccessDeniedException"))
            .expect(u64::from(unknown))
            .mount(&server)
            .await;
        Mock::given(target("UpdateTable"))
            .respond_with(if unknown {
                ResponseTemplate::new(503)
            } else {
                glue_error("AccessDeniedException")
            })
            .expect(1)
            .mount(&server)
            .await;
        let options = AlterTableOptions::PublishMetadataLocation {
            properties: vec![
                ("metadata_location".into(), new.clone()),
                ("previous_metadata_location".into(), previous.clone()),
            ],
            publish_deadline: PublishDeadline::start(),
        };
        let mut submitted = false;
        let error = lakeserve_catalog::publication::track(
            &mut submitted,
            provider(&server).alter_table(&db(), "t", options),
        )
        .await
        .unwrap_err();
        if unknown {
            assert!(
                matches!(error, CatalogError::CommitStateUnknown(_)),
                "{error}"
            );
        } else {
            assert!(matches!(error, CatalogError::Forbidden(_)), "{error}");
        }
        assert_eq!(submitted, unknown);
    }
}

#[tokio::test]
async fn publish_deadline_after_a_swap_attempt_blocks_throttle_retries_but_not_outcome_checks() {
    use std::time::{Duration, SystemTime, UNIX_EPOCH};
    let dir = tempfile::tempdir().unwrap();
    let (_, first, second) = table_files(&dir);
    for throttled in [true, false] {
        let server = MockServer::start().await;
        Mock::given(target("GetTable"))
            .respond_with(ResponseTemplate::new(200).set_body_json(glue_table(&first, "7")))
            .expect(if throttled { 1 } else { 2 })
            .mount(&server)
            .await;
        let response = if throttled {
            glue_error("ThrottlingException")
        } else {
            ResponseTemplate::new(503)
        };
        Mock::given(target("UpdateTable"))
            .respond_with(response.set_delay(Duration::from_secs(1)))
            .expect(1)
            .mount(&server)
            .await;
        let catalog = provider(&server);
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
        let options = AlterTableOptions::PublishMetadataLocation {
            properties: vec![
                ("metadata_location".into(), second.clone()),
                ("previous_metadata_location".into(), first.clone()),
            ],
            publish_deadline: PublishDeadline::from_unix_millis(now.as_millis() as i64 + 1000),
        };
        let err = catalog.alter_table(&db(), "t", options).await.unwrap_err();
        if throttled {
            assert!(matches!(err, CatalogError::CommitRejected(_)), "{err}");
        } else {
            assert!(matches!(err, CatalogError::CommitStateUnknown(_)), "{err}");
        }
    }
}

#[tokio::test]
async fn a_cancelled_glue_swap_cannot_submit_after_signing_resumes() {
    use lakeserve_catalog::provider::RuntimeAwareCatalogProvider;
    use tokio::sync::Notify;

    #[derive(Default, Debug)]
    struct Gate {
        signing: Notify,
        release: Notify,
        finished: Notify,
    }
    #[derive(Debug)]
    struct Credentials(Arc<Gate>);
    #[async_trait::async_trait]
    impl GlueCredentials for Credentials {
        async fn identity(&self) -> GlueResult<Identity> {
            self.0.signing.notify_one();
            self.0.release.notified().await;
            StaticCredentials.identity().await
        }
    }
    impl Drop for Credentials {
        fn drop(&mut self) {
            self.0.finished.notify_one();
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let (_, first, _) = table_files(&dir);
    let server = MockServer::start().await;
    let gate = Arc::new(Gate::default());
    let catalog = RuntimeAwareCatalogProvider::try_new(
        || {
            Ok(provider_with_credentials(
                &server,
                Arc::new(Credentials(Arc::clone(&gate))),
            ))
        },
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    let options = AlterTableOptions::PublishMetadataLocation {
        properties: vec![("metadata_location".into(), first)],
        publish_deadline: PublishDeadline::start(),
    };
    let mut submitted = false;
    let database = db();
    let mut swap = Box::pin(lakeserve_catalog::publication::track(
        &mut submitted,
        catalog.alter_table(&database, "t", options),
    ));
    tokio::select! {
        result = &mut swap => panic!("swap returned before signing: {result:?}"),
        () = gate.signing.notified() => {}
    }
    drop(swap);
    assert!(!submitted);
    drop(catalog);
    gate.release.notify_one();
    gate.finished.notified().await;
    assert!(requests(&server, "CreateTable").await.is_empty());
}

#[tokio::test]
async fn a_first_pointer_creates_the_table_with_its_columns() {
    let dir = tempfile::tempdir().unwrap();
    let (location, first, _) = table_files(&dir);
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(target("GetTable"))
        .respond_with(glue_error("EntityNotFoundException"))
        .mount(&server)
        .await;
    Mock::given(target("CreateTable"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({})))
        .mount(&server)
        .await;
    provider(&server)
        .alter_table(&db(), "t", pointer_update(&first, None))
        .await
        .unwrap();
    let created = requests(&server, "CreateTable").await;
    assert_eq!(created.len(), 1);
    let input = &created[0]["TableInput"];
    assert_eq!(created[0]["CatalogId"], "123");
    assert_eq!(input["Name"], "t");
    assert_eq!(input["TableType"], "EXTERNAL_TABLE");
    assert_eq!(input["Description"], "a table");
    assert_eq!(input["Parameters"]["table_type"], "ICEBERG");
    assert_eq!(input["Parameters"]["metadata_location"], first.as_str());
    assert!(
        input["Parameters"]
            .get("previous_metadata_location")
            .is_none()
    );
    assert_eq!(input["StorageDescriptor"]["Location"], location.as_str());
    let columns = &input["StorageDescriptor"]["Columns"];
    assert_eq!(columns[0]["Name"], "Grp");
    assert_eq!(columns[0]["Type"], "bigint");
    assert_eq!(columns[0]["Parameters"]["iceberg.field.id"], "1");
    assert_eq!(columns[0]["Parameters"]["iceberg.field.optional"], "false");
    assert_eq!(columns[1]["Type"], "struct<Aa:int>");
}

#[tokio::test]
async fn a_swap_updates_the_version_it_read_and_keeps_other_parameters() {
    let dir = tempfile::tempdir().unwrap();
    let (_, first, second) = table_files(&dir);
    let server = MockServer::start().await;
    Mock::given(target("GetTable"))
        .respond_with(ResponseTemplate::new(200).set_body_json(glue_table(&first, "7")))
        .mount(&server)
        .await;
    Mock::given(target("UpdateTable"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({})))
        .mount(&server)
        .await;
    provider(&server)
        .alter_table(&db(), "t", pointer_update(&second, Some(&first)))
        .await
        .unwrap();
    let updates = requests(&server, "UpdateTable").await;
    assert_eq!(updates.len(), 1);
    assert_eq!(updates[0]["VersionId"], "7");
    assert_eq!(updates[0]["SkipArchive"], true);
    let parameters = &updates[0]["TableInput"]["Parameters"];
    assert_eq!(parameters["metadata_location"], second.as_str());
    assert_eq!(parameters["previous_metadata_location"], first.as_str());
    assert_eq!(parameters["owner"], "x");
}

#[tokio::test]
async fn a_moved_pointer_is_a_conflict_without_an_update() {
    let dir = tempfile::tempdir().unwrap();
    let (_, first, second) = table_files(&dir);
    let server = MockServer::start().await;
    Mock::given(target("GetTable"))
        .respond_with(ResponseTemplate::new(200).set_body_json(glue_table(&second, "8")))
        .mount(&server)
        .await;
    let error = provider(&server)
        .alter_table(&db(), "t", pointer_update(&second, Some(&first)))
        .await
        .unwrap_err();
    assert!(matches!(error, CatalogError::Conflict(_)), "{error}");
    assert!(requests(&server, "UpdateTable").await.is_empty());
}

#[tokio::test]
async fn review_missing_version_cannot_send_an_unconditional_update() {
    let dir = tempfile::tempdir().unwrap();
    let (_, first, second) = table_files(&dir);
    let server = MockServer::start().await;
    let mut table = glue_table(&first, "7");
    table["Table"].as_object_mut().unwrap().remove("VersionId");
    Mock::given(target("GetTable"))
        .respond_with(ResponseTemplate::new(200).set_body_json(table))
        .mount(&server)
        .await;
    Mock::given(target("UpdateTable"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&server)
        .await;
    let result = provider(&server)
        .alter_table(&db(), "t", pointer_update(&second, Some(&first)))
        .await;
    assert!(
        matches!(result, Err(CatalogError::CommitRejected(_))),
        "{result:?}"
    );
    assert!(requests(&server, "UpdateTable").await.is_empty());
}

#[tokio::test]
async fn review_glue_does_not_forward_a_signed_update_to_a_redirect() {
    let dir = tempfile::tempdir().unwrap();
    let (_, first, second) = table_files(&dir);
    let server = MockServer::start().await;
    Mock::given(target("GetTable"))
        .respond_with(ResponseTemplate::new(200).set_body_json(glue_table(&first, "7")))
        .mount(&server)
        .await;
    Mock::given(target("UpdateTable"))
        .and(wiremock::matchers::path("/"))
        .respond_with(ResponseTemplate::new(307).insert_header("Location", "/replayed"))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(wiremock::matchers::path("/replayed"))
        .respond_with(ResponseTemplate::new(200))
        .expect(0)
        .mount(&server)
        .await;
    let _ = provider(&server)
        .alter_table(&db(), "t", pointer_update(&second, Some(&first)))
        .await;
}

#[tokio::test]
async fn review_an_ambiguous_glue_drop_is_reported_as_unknown() {
    let server = MockServer::start().await;
    Mock::given(target("DeleteTable"))
        .respond_with(ResponseTemplate::new(503))
        .expect(1)
        .mount(&server)
        .await;
    let error = provider(&server)
        .drop_table(
            &db(),
            "t",
            lakeserve_catalog::provider::DropTableOptions {
                if_exists: false,
                purge: false,
            },
        )
        .await
        .unwrap_err();
    assert!(
        matches!(error, CatalogError::CommitStateUnknown(_)),
        "{error}"
    );
}

#[tokio::test]
async fn review_ambiguous_source_deletion_keeps_the_renamed_table() {
    let server = MockServer::start().await;
    Mock::given(target("GetTable"))
        .respond_with(ResponseTemplate::new(200).set_body_json(glue_table("s3://b/t/1.json", "3")))
        .mount(&server)
        .await;
    Mock::given(target("CreateTable"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&server)
        .await;
    Mock::given(target("DeleteTable"))
        .respond_with(ResponseTemplate::new(503))
        .mount(&server)
        .await;
    let result = provider(&server).rename_table(&db(), "t", &db(), "u").await;
    let deleted = requests(&server, "DeleteTable").await;
    assert_eq!(deleted.len(), 1, "{deleted:?}");
    assert_eq!(deleted[0]["Name"], "t");
    assert!(
        matches!(result, Err(CatalogError::CommitStateUnknown(_))),
        "{result:?}"
    );
}

#[tokio::test]
async fn a_concurrent_glue_update_is_a_conflict() {
    let dir = tempfile::tempdir().unwrap();
    let (_, first, second) = table_files(&dir);
    let server = MockServer::start().await;
    Mock::given(target("GetTable"))
        .respond_with(ResponseTemplate::new(200).set_body_json(glue_table(&first, "7")))
        .mount(&server)
        .await;
    Mock::given(target("UpdateTable"))
        .respond_with(glue_error("ConcurrentModificationException"))
        .mount(&server)
        .await;
    let error = provider(&server)
        .alter_table(&db(), "t", pointer_update(&second, Some(&first)))
        .await
        .unwrap_err();
    assert!(matches!(error, CatalogError::Conflict(_)), "{error}");
}

#[tokio::test]
async fn a_create_that_finds_the_table_is_a_conflict() {
    let dir = tempfile::tempdir().unwrap();
    let (_, _, second) = table_files(&dir);
    let server = MockServer::start().await;
    Mock::given(target("CreateTable"))
        .respond_with(glue_error("AlreadyExistsException"))
        .mount(&server)
        .await;
    let error = provider(&server)
        .alter_table(&db(), "t", pointer_update(&second, None))
        .await
        .unwrap_err();
    assert!(matches!(error, CatalogError::Conflict(_)), "{error}");
    // Glue refuses the duplicate itself: the create reads nothing first.
    assert!(requests(&server, "GetTable").await.is_empty());
}

#[tokio::test]
async fn a_commit_swaps_against_the_answer_it_planned_from() {
    let dir = tempfile::tempdir().unwrap();
    let (_, first, second) = table_files(&dir);
    let server = MockServer::start().await;
    Mock::given(target("GetTable"))
        .respond_with(ResponseTemplate::new(200).set_body_json(glue_table(&first, "7")))
        .mount(&server)
        .await;
    Mock::given(target("UpdateTable"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({})))
        .mount(&server)
        .await;
    let provider = provider(&server);
    provider.get_table_for_commit(&db(), "t").await.unwrap();
    provider
        .alter_table(&db(), "t", pointer_update(&second, Some(&first)))
        .await
        .unwrap();
    assert_eq!(requests(&server, "GetTable").await.len(), 1);
    assert_eq!(requests(&server, "UpdateTable").await[0]["VersionId"], "7");
}

#[tokio::test]
async fn a_lost_answer_counts_when_the_table_points_at_the_new_file() {
    let dir = tempfile::tempdir().unwrap();
    let (_, first, second) = table_files(&dir);
    let server = MockServer::start().await;
    Mock::given(target("GetTable"))
        .respond_with(ResponseTemplate::new(200).set_body_json(glue_table(&first, "7")))
        .up_to_n_times(1)
        .mount(&server)
        .await;
    Mock::given(target("GetTable"))
        .respond_with(ResponseTemplate::new(200).set_body_json(glue_table(&second, "8")))
        .mount(&server)
        .await;
    Mock::given(target("UpdateTable"))
        .respond_with(ResponseTemplate::new(503))
        .mount(&server)
        .await;
    provider(&server)
        .alter_table(&db(), "t", pointer_update(&second, Some(&first)))
        .await
        .unwrap();
}

#[tokio::test]
async fn a_lost_answer_is_unknown_while_the_table_still_points_at_the_previous_file() {
    // The update may still be on its way, and Glue would apply it: its files must stay.
    let dir = tempfile::tempdir().unwrap();
    let (_, first, second) = table_files(&dir);
    let server = MockServer::start().await;
    Mock::given(target("GetTable"))
        .respond_with(ResponseTemplate::new(200).set_body_json(glue_table(&first, "7")))
        .mount(&server)
        .await;
    Mock::given(target("UpdateTable"))
        .respond_with(ResponseTemplate::new(503))
        .mount(&server)
        .await;
    let error = provider(&server)
        .alter_table(&db(), "t", pointer_update(&second, Some(&first)))
        .await
        .unwrap_err();
    assert!(
        matches!(error, CatalogError::CommitStateUnknown(_)),
        "{error}"
    );
}

#[tokio::test]
async fn a_lost_answer_is_a_conflict_once_the_table_points_elsewhere() {
    // Glue refuses the update's version now, so it can no longer take effect.
    let dir = tempfile::tempdir().unwrap();
    let (location, first, second) = table_files(&dir);
    let server = MockServer::start().await;
    Mock::given(target("GetTable"))
        .respond_with(ResponseTemplate::new(200).set_body_json(glue_table(&first, "7")))
        .up_to_n_times(1)
        .mount(&server)
        .await;
    let other = format!("{location}/metadata/00002-c.metadata.json");
    let mut competing: serde_json::Value =
        serde_json::from_str(&metadata_json(&location, "Grp")).unwrap();
    competing["metadata-log"] = serde_json::json!([{ "timestamp-ms": 1, "metadata-file": first }]);
    std::fs::write(
        dir.path().join("t/metadata/00002-c.metadata.json"),
        competing.to_string(),
    )
    .unwrap();
    Mock::given(target("GetTable"))
        .respond_with(ResponseTemplate::new(200).set_body_json(glue_table(&other, "8")))
        .mount(&server)
        .await;
    Mock::given(target("UpdateTable"))
        .respond_with(ResponseTemplate::new(503))
        .mount(&server)
        .await;
    let error = provider(&server)
        .alter_table(&db(), "t", pointer_update(&second, Some(&first)))
        .await
        .unwrap_err();
    assert!(matches!(error, CatalogError::Conflict(_)), "{error}");
}

#[tokio::test]
async fn a_lost_update_of_a_renamed_table_does_not_make_its_files_deletable() {
    let dir = tempfile::tempdir().unwrap();
    let (_, first, second) = table_files(&dir);
    for (replacement, malformed_success) in [(false, false), (true, false), (false, true)] {
        let server = MockServer::start().await;
        Mock::given(target("GetTable"))
            .respond_with(ResponseTemplate::new(200).set_body_json(glue_table(&first, "7")))
            .up_to_n_times(1)
            .mount(&server)
            .await;
        let lookup = if replacement {
            ResponseTemplate::new(200)
                .set_body_json(glue_table("s3://bucket/new-table/metadata/1.json", "1"))
        } else {
            glue_error("EntityNotFoundException")
        };
        Mock::given(target("GetTable"))
            .respond_with(lookup)
            .mount(&server)
            .await;
        let first_answer = if malformed_success {
            ResponseTemplate::new(200).set_body_raw("{", "application/json")
        } else {
            ResponseTemplate::new(503)
        };
        Mock::given(target("UpdateTable"))
            .respond_with(first_answer)
            .up_to_n_times(1)
            .mount(&server)
            .await;
        Mock::given(target("UpdateTable"))
            .respond_with(glue_error("EntityNotFoundException"))
            .mount(&server)
            .await;
        let error = provider(&server)
            .alter_table(&db(), "t", pointer_update(&second, Some(&first)))
            .await
            .unwrap_err();
        assert!(
            matches!(error, CatalogError::CommitStateUnknown(_)),
            "{error}"
        );
    }
}

#[tokio::test]
async fn glue_does_not_replay_a_lost_write_against_a_reused_name() {
    let dir = tempfile::tempdir().unwrap();
    let (_, first, second) = table_files(&dir);
    for ambiguous in [
        ResponseTemplate::new(503),
        glue_error("OperationTimeoutException"),
    ] {
        let server = MockServer::start().await;
        Mock::given(target("GetTable"))
            .respond_with(ResponseTemplate::new(200).set_body_json(glue_table(&first, "7")))
            .up_to_n_times(1)
            .mount(&server)
            .await;
        Mock::given(target("GetTable"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(glue_table("s3://bucket/new/metadata/7.json", "7")),
            )
            .mount(&server)
            .await;
        Mock::given(target("UpdateTable"))
            .respond_with(ambiguous)
            .up_to_n_times(1)
            .mount(&server)
            .await;
        Mock::given(target("UpdateTable"))
            .respond_with(ResponseTemplate::new(200))
            .mount(&server)
            .await;
        let outcome = provider(&server)
            .alter_table(&db(), "t", pointer_update(&second, Some(&first)))
            .await;
        assert!(
            matches!(outcome, Err(CatalogError::CommitStateUnknown(_))),
            "{outcome:?}"
        );
        assert_eq!(requests(&server, "UpdateTable").await.len(), 1);
    }
}

#[tokio::test]
async fn a_retry_refused_because_of_its_own_lost_attempt_commits() {
    // The first UpdateTable applied but its answer was lost; Glue refuses the retry, whose
    // version is now stale. That refusal is the commit's own doing, not another writer's.
    let dir = tempfile::tempdir().unwrap();
    let (_, first, second) = table_files(&dir);
    let server = MockServer::start().await;
    Mock::given(target("GetTable"))
        .respond_with(ResponseTemplate::new(200).set_body_json(glue_table(&first, "7")))
        .up_to_n_times(1)
        .mount(&server)
        .await;
    Mock::given(target("GetTable"))
        .respond_with(ResponseTemplate::new(200).set_body_json(glue_table(&second, "8")))
        .mount(&server)
        .await;
    Mock::given(target("UpdateTable"))
        .respond_with(ResponseTemplate::new(500))
        .up_to_n_times(1)
        .mount(&server)
        .await;
    Mock::given(target("UpdateTable"))
        .respond_with(glue_error("ConcurrentModificationException"))
        .mount(&server)
        .await;
    provider(&server)
        .alter_table(&db(), "t", pointer_update(&second, Some(&first)))
        .await
        .unwrap();
    assert_eq!(requests(&server, "UpdateTable").await.len(), 1);
}

#[tokio::test]
async fn a_table_status_comes_from_its_metadata_file() {
    let dir = tempfile::tempdir().unwrap();
    let (location, first, _) = table_files(&dir);
    let server = MockServer::start().await;
    Mock::given(target("GetTable"))
        .respond_with(ResponseTemplate::new(200).set_body_json(glue_table(&first, "7")))
        .mount(&server)
        .await;
    let status = provider(&server).get_table(&db(), "t").await.unwrap();
    let TableKind::Table {
        columns,
        location: table_location,
        format,
        properties,
        comment,
        ..
    } = status.kind
    else {
        panic!("not a table");
    };
    assert_eq!(columns[0].name, "Grp");
    assert_eq!(table_location.as_deref(), Some(location.as_str()));
    assert_eq!(format, "iceberg");
    assert_eq!(comment.as_deref(), Some("a table"));
    assert!(properties.contains(&("metadata_location".to_string(), first.clone())));
    assert!(properties.contains(&("table_type".to_string(), "ICEBERG".to_string())));
}

#[tokio::test]
async fn other_glue_tables_are_not_iceberg_tables() {
    let server = MockServer::start().await;
    Mock::given(target("GetTable"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(serde_json::json!({"Table": {
                "Name": "t", "Parameters": {"classification": "parquet"}
            }})),
        )
        .mount(&server)
        .await;
    Mock::given(target("GetTables"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"TableList": [
            {"Name": "hive", "Parameters": {"classification": "parquet"}},
            {"Name": "ice", "Parameters": {"table_type": "iceberg", "metadata_location": "s3://b/m.json"}},
        ]})))
        .mount(&server)
        .await;
    let provider = provider(&server);
    let error = provider.get_table(&db(), "t").await.unwrap_err();
    assert!(matches!(error, CatalogError::NotSupported(_)), "{error}");
    let tables = provider.list_tables(&db()).await.unwrap();
    assert_eq!(
        tables.iter().map(|t| t.name.as_str()).collect::<Vec<_>>(),
        ["ice"]
    );
}

#[tokio::test]
async fn a_rename_recreates_the_table_and_undoes_it_if_the_old_name_stays() {
    let server = MockServer::start().await;
    Mock::given(target("GetTable"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(glue_table("s3://b/t/m/00001.json", "3")),
        )
        .mount(&server)
        .await;
    Mock::given(target("GetDatabase"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(serde_json::json!({"Database": {"Name": "db"}})),
        )
        .mount(&server)
        .await;
    Mock::given(target("CreateTable"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({})))
        .mount(&server)
        .await;
    Mock::given(target("DeleteTable"))
        .respond_with(glue_error("AccessDeniedException"))
        .mount(&server)
        .await;
    let error = provider(&server)
        .rename_table(&db(), "t", &db(), "u")
        .await
        .unwrap_err();
    assert!(matches!(error, CatalogError::Forbidden(_)), "{error}");
    let created = requests(&server, "CreateTable").await;
    assert_eq!(created[0]["TableInput"]["Name"], "u");
    assert_eq!(
        created[0]["TableInput"]["Parameters"]["metadata_location"],
        "s3://b/t/m/00001.json"
    );
    let deleted = requests(&server, "DeleteTable").await;
    assert_eq!(
        deleted
            .iter()
            .map(|d| d["Name"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["t", "u"]
    );
}

#[tokio::test]
async fn a_new_table_without_a_database_location_goes_under_the_warehouse() {
    let server = MockServer::start().await;
    Mock::given(target("GetDatabase"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(serde_json::json!({"Database": {"Name": "db"}})),
        )
        .mount(&server)
        .await;
    let plan = provider(&server)
        .plan_lakehouse_create(
            &db(),
            "t",
            lakeserve_catalog::lakehouse::LakehouseCreateRequest {
                catalog_table: vec!["glue".to_string(), "db".to_string(), "t".to_string()],
                options: create_options(),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        plan.table.status.location.as_deref(),
        Some("s3://bucket/warehouse/db.db/t")
    );
}

fn create_options() -> lakeserve_catalog::provider::CreateTableOptions {
    lakeserve_catalog::provider::CreateTableOptions {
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
        is_external: false,
        phase: CreateTablePhase::BeforeCommit,
        publish_deadline: None,
    }
}

#[tokio::test]
async fn multi_part_names_are_not_glue_tables() {
    let server = MockServer::start().await;
    let namespace = Namespace::try_from(vec!["db".to_string(), "t".to_string()]).unwrap();
    let error = provider(&server)
        .get_table(&namespace, "info")
        .await
        .unwrap_err();
    assert!(matches!(error, CatalogError::NotFound(..)), "{error}");
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn a_commit_installs_the_state_it_made() {
    let dir = tempfile::tempdir().unwrap();
    let (_, first, second) = table_files(&dir);
    let server = MockServer::start().await;
    Mock::given(target("GetTable"))
        .respond_with(ResponseTemplate::new(200).set_body_json(glue_table(&first, "7")))
        .mount(&server)
        .await;
    Mock::given(target("UpdateTable"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({})))
        .mount(&server)
        .await;
    let provider = provider(&server);
    provider
        .alter_table(&db(), "t", pointer_update(&second, Some(&first)))
        .await
        .unwrap();
    let status = provider.get_table(&db(), "t").await.unwrap();
    let TableKind::Table { properties, .. } = status.kind else {
        panic!("not a table");
    };
    assert!(properties.contains(&("metadata_location".to_string(), second.clone())));
    assert_eq!(requests(&server, "GetTable").await.len(), 1);
}

#[tokio::test]
async fn a_missing_table_is_asked_for_once_in_a_moment_and_again_after_a_create() {
    let dir = tempfile::tempdir().unwrap();
    let (_, first, _) = table_files(&dir);
    let server = MockServer::start().await;
    Mock::given(target("GetTable"))
        .respond_with(glue_error("EntityNotFoundException"))
        .mount(&server)
        .await;
    Mock::given(target("CreateTable"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({})))
        .mount(&server)
        .await;
    let provider = provider(&server);
    for _ in 0..3 {
        let error = provider.get_table_for_commit(&db(), "t").await.unwrap_err();
        assert!(matches!(error, CatalogError::NotFound(..)), "{error}");
    }
    assert_eq!(requests(&server, "GetTable").await.len(), 1);
    provider
        .alter_table(&db(), "t", pointer_update(&first, None))
        .await
        .unwrap();
    // The create installed the table: it is found without asking Glue.
    provider.get_table(&db(), "t").await.unwrap();
    assert_eq!(requests(&server, "GetTable").await.len(), 1);
}

#[tokio::test]
async fn a_refresh_reads_glue_again() {
    let dir = tempfile::tempdir().unwrap();
    let (_, first, _) = table_files(&dir);
    let server = MockServer::start().await;
    Mock::given(target("GetTable"))
        .respond_with(ResponseTemplate::new(200).set_body_json(glue_table(&first, "7")))
        .mount(&server)
        .await;
    let provider = provider(&server);
    provider.get_table(&db(), "t").await.unwrap();
    provider.get_table(&db(), "t").await.unwrap();
    assert_eq!(requests(&server, "GetTable").await.len(), 1);
    provider.refresh_table(&db(), "t").await.unwrap();
    provider.get_table(&db(), "t").await.unwrap();
    assert_eq!(requests(&server, "GetTable").await.len(), 2);
}

#[tokio::test]
async fn a_cascade_drop_forgets_the_tables_it_drops() {
    let dir = tempfile::tempdir().unwrap();
    let (_, first, _) = table_files(&dir);
    let server = MockServer::start().await;
    Mock::given(target("GetTable"))
        .respond_with(ResponseTemplate::new(200).set_body_json(glue_table(&first, "7")))
        .mount(&server)
        .await;
    Mock::given(target("GetTables"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "TableList": [{"Name": "t", "DatabaseName": "db"}],
        })))
        .mount(&server)
        .await;
    for operation in ["DeleteTable", "DeleteDatabase"] {
        Mock::given(target(operation))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({})))
            .expect(1)
            .mount(&server)
            .await;
    }
    let provider = provider(&server);
    provider.get_table(&db(), "t").await.unwrap();
    provider
        .drop_database(
            &db(),
            DropDatabaseOptions {
                if_exists: false,
                cascade: true,
            },
        )
        .await
        .unwrap();
    // The dropped table is not served from held state: Glue is asked again.
    provider.get_table(&db(), "t").await.unwrap();
    assert_eq!(requests(&server, "GetTable").await.len(), 2);
}

/// The name of the first column of `table` as `provider` reads it.
async fn first_column(provider: &GlueCatalogProvider, table: &str) -> String {
    let status = provider.get_table(&db(), table).await.unwrap();
    let TableKind::Table { columns, .. } = status.kind else {
        panic!("not a table");
    };
    columns[0].name.clone()
}

/// A table whose first metadata file has the column `Grp` and whose second has `Other`, and the
/// URLs of both.
fn renamed_files(dir: &tempfile::TempDir) -> (String, String) {
    let (location, first, _) = table_files(dir);
    let second = dir.path().join("t/metadata/00001-b.metadata.json");
    std::fs::write(&second, metadata_json(&location, "Other")).unwrap();
    (first, format!("file://{}", second.display()))
}

#[tokio::test]
async fn held_state_past_revalidation_is_read_while_glue_is_asked_again() {
    let dir = tempfile::tempdir().unwrap();
    let (first, second) = renamed_files(&dir);
    let server = MockServer::start().await;
    Mock::given(target("GetTable"))
        .respond_with(ResponseTemplate::new(200).set_body_json(glue_table(&first, "7")))
        .up_to_n_times(1)
        .mount(&server)
        .await;
    // Another server committed meanwhile.
    Mock::given(target("GetTable"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(glue_table(&second, "8"))
                .set_delay(std::time::Duration::from_millis(200)),
        )
        .mount(&server)
        .await;
    let provider = provider_revalidating(&server, std::time::Duration::ZERO);
    assert_eq!(first_column(&provider, "t").await, "Grp");
    // Held state is read at once, though Glue answers only later.
    let started = std::time::Instant::now();
    assert_eq!(first_column(&provider, "t").await, "Grp");
    assert!(started.elapsed() < std::time::Duration::from_millis(150));
    // Once Glue answered, the new state is read.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while first_column(&provider, "t").await != "Other" {
        assert!(std::time::Instant::now() < deadline, "never revalidated");
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
}

#[tokio::test]
async fn a_revalidation_from_before_a_refresh_keeps_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let (first, second) = renamed_files(&dir);
    let server = MockServer::start().await;
    Mock::given(target("GetTable"))
        .respond_with(ResponseTemplate::new(200).set_body_json(glue_table(&first, "7")))
        .up_to_n_times(1)
        .mount(&server)
        .await;
    // The revalidation's answer is slow and, by the time it comes, older than what follows.
    Mock::given(target("GetTable"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(glue_table(&second, "8"))
                .set_delay(std::time::Duration::from_millis(300)),
        )
        .up_to_n_times(1)
        .mount(&server)
        .await;
    Mock::given(target("GetTable"))
        .respond_with(ResponseTemplate::new(200).set_body_json(glue_table(&first, "9")))
        .mount(&server)
        .await;
    let provider = provider_revalidating(&server, std::time::Duration::from_millis(50));
    assert_eq!(first_column(&provider, "t").await, "Grp");
    tokio::time::sleep(std::time::Duration::from_millis(60)).await;
    // Past the interval: the held state is read and a revalidation starts.
    assert_eq!(first_column(&provider, "t").await, "Grp");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while requests(&server, "GetTable").await.len() < 2 {
        assert!(std::time::Instant::now() < deadline, "no revalidation");
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    provider.refresh_table(&db(), "t").await.unwrap();
    assert_eq!(first_column(&provider, "t").await, "Grp");
    // The revalidation's answer came meanwhile and was not kept.
    tokio::time::sleep(std::time::Duration::from_millis(400)).await;
    assert_eq!(first_column(&provider, "t").await, "Grp");
    assert!(requests(&server, "GetTable").await.len() >= 3);
}

#[tokio::test]
async fn an_unchanged_glue_version_keeps_the_held_state() {
    let dir = tempfile::tempdir().unwrap();
    let (first, _) = renamed_files(&dir);
    let server = MockServer::start().await;
    Mock::given(target("GetTable"))
        .respond_with(ResponseTemplate::new(200).set_body_json(glue_table(&first, "7")))
        .mount(&server)
        .await;
    let provider = provider_revalidating(&server, std::time::Duration::ZERO);
    let held = provider.held_table("db", "t", false).await.unwrap();
    // A commit asks Glue, which answers the same version: the state held is current.
    let current = provider.held_table("db", "t", true).await.unwrap();
    assert!(Arc::ptr_eq(&held, &current));
    assert_eq!(requests(&server, "GetTable").await.len(), 2);
}

#[tokio::test]
async fn a_table_created_again_with_the_same_glue_version_is_read_anew() {
    let dir = tempfile::tempdir().unwrap();
    let (first, second) = renamed_files(&dir);
    let server = MockServer::start().await;
    Mock::given(target("GetTable"))
        .respond_with(ResponseTemplate::new(200).set_body_json(glue_table(&first, "0")))
        .up_to_n_times(1)
        .mount(&server)
        .await;
    // Dropped and created again elsewhere: Glue numbers the new table's versions anew.
    Mock::given(target("GetTable"))
        .respond_with(ResponseTemplate::new(200).set_body_json(glue_table(&second, "0")))
        .mount(&server)
        .await;
    let provider = provider_revalidating(&server, std::time::Duration::from_secs(10));
    assert_eq!(first_column(&provider, "t").await, "Grp");
    provider.held_table("db", "t", true).await.unwrap();
    assert_eq!(first_column(&provider, "t").await, "Other");
}

/// Object stores that count the requests for the store of `table`, which only warming a
/// snapshot makes: metadata files are read by their own URLs.
#[derive(Debug)]
struct CountingStores {
    stores: DefaultObjectStoreRegistry,
    table: url::Url,
    requests: std::sync::atomic::AtomicUsize,
}

impl ObjectStoreRegistry for CountingStores {
    fn register_store(
        &self,
        url: &url::Url,
        store: Arc<dyn ObjectStore>,
    ) -> Option<Arc<dyn ObjectStore>> {
        self.stores.register_store(url, store)
    }

    fn get_store(&self, url: &url::Url) -> datafusion::common::Result<Arc<dyn ObjectStore>> {
        if *url == self.table {
            self.requests
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        self.stores.get_store(url)
    }
}

/// A metadata file of the table at `location` whose current snapshot reads `manifest_list`.
fn snapshot_metadata_json(location: &str, manifest_list: &str, updated_ms: i64) -> String {
    let mut metadata: serde_json::Value =
        serde_json::from_str(&metadata_json(location, "Grp")).unwrap();
    metadata["last-sequence-number"] = 1.into();
    metadata["last-updated-ms"] = updated_ms.into();
    metadata["current-snapshot-id"] = 1.into();
    metadata["snapshots"] = serde_json::json!([{
        "snapshot-id": 1,
        "sequence-number": 1,
        "timestamp-ms": 1,
        "manifest-list": manifest_list,
        "summary": {"operation": "append"},
        "schema-id": 0,
    }]);
    metadata["refs"] = serde_json::json!({"main": {"snapshot-id": 1, "type": "branch"}});
    metadata.to_string()
}

#[tokio::test]
async fn a_revalidation_that_finds_a_new_snapshot_warms_its_manifests() {
    for enabled in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let location = format!("file://{}/t", dir.path().display());
        let metadata = dir.path().join("t/metadata");
        std::fs::create_dir_all(&metadata).unwrap();
        // The second version changes only a property; the third has a new snapshot.
        let files: Vec<String> = [("list-a", 1), ("list-a", 2), ("list-b", 3)]
            .iter()
            .enumerate()
            .map(|(n, (list, updated))| {
                let file = metadata.join(format!("0000{n}-v.metadata.json"));
                let list = format!("{location}/metadata/{list}.avro");
                std::fs::write(&file, snapshot_metadata_json(&location, &list, *updated)).unwrap();
                format!("file://{}", file.display())
            })
            .collect();
        let server = MockServer::start().await;
        let stores = Arc::new(CountingStores {
            stores: DefaultObjectStoreRegistry::new(),
            table: url::Url::parse(&location).unwrap(),
            requests: Default::default(),
        });
        let provider = provider_reading(
            &server,
            Arc::new(StaticCredentials),
            std::time::Duration::ZERO,
            stores.clone(),
            enabled,
        );
        let warms = || stores.requests.load(std::sync::atomic::Ordering::Relaxed);
        // Glue answers each version in turn; each read past the interval revalidates in the
        // background, so wait for each version to be held.
        for (n, (file, expected)) in files.iter().zip([0, 0, 1]).enumerate() {
            server.reset().await;
            Mock::given(target("GetTable"))
                .respond_with(
                    ResponseTemplate::new(200).set_body_json(glue_table(file, &n.to_string())),
                )
                .mount(&server)
                .await;
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            while provider
                .held_table("db", "t", false)
                .await
                .unwrap()
                .location
                != *file
            {
                assert!(std::time::Instant::now() < deadline, "never revalidated");
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            let expected = if enabled { expected } else { 0 };
            while warms() < expected {
                assert!(std::time::Instant::now() < deadline, "never warmed");
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            assert_eq!(warms(), expected, "{file}");
        }
    }
}

/// Credentials whose first `failures` fetches fail, as an instance or container credential
/// endpoint that does not answer.
#[derive(Debug)]
struct FlakyCredentials {
    failures: usize,
    calls: std::sync::atomic::AtomicUsize,
}

#[async_trait::async_trait]
impl GlueCredentials for FlakyCredentials {
    async fn identity(&self) -> GlueResult<Identity> {
        let call = self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if call < self.failures {
            return Err(crate::client::GlueError::Credentials(
                "the credential endpoint timed out".to_string(),
            ));
        }
        StaticCredentials.identity().await
    }
}

#[tokio::test]
async fn credentials_that_could_not_be_fetched_are_retried_as_an_outage() {
    let dir = tempfile::tempdir().unwrap();
    let (_, first, _) = table_files(&dir);
    let server = MockServer::start().await;
    Mock::given(target("GetTable"))
        .respond_with(ResponseTemplate::new(200).set_body_json(glue_table(&first, "7")))
        .mount(&server)
        .await;
    // A fetch that fails once is retried, as an unreachable Glue is.
    let credentials = Arc::new(FlakyCredentials {
        failures: 1,
        calls: Default::default(),
    });
    let provider = provider_with_credentials(&server, credentials);
    provider.get_table(&db(), "t").await.unwrap();
    // While no credentials can be fetched, the read fails as the catalog being unavailable,
    // which held table state outlasts, not as a request that can never be signed.
    let credentials = Arc::new(FlakyCredentials {
        failures: usize::MAX,
        calls: Default::default(),
    });
    let error = provider_with_credentials(&server, credentials)
        .get_table(&db(), "t")
        .await
        .unwrap_err();
    assert!(matches!(error, CatalogError::Unavailable(_)), "{error}");
}

#[tokio::test]
async fn a_glue_table_pointing_at_a_missing_metadata_file_is_reported() {
    let dir = tempfile::tempdir().unwrap();
    let (_, first, _) = table_files(&dir);
    let missing = first.replace("00000-a", "00009-gone");
    let server = MockServer::start().await;
    Mock::given(target("GetTable"))
        .respond_with(ResponseTemplate::new(200).set_body_json(glue_table(&missing, "7")))
        .mount(&server)
        .await;
    // A file that does not exist lasts until the table is pointed elsewhere: it is not
    // reported as the catalog being unavailable for a while.
    let error = provider(&server).get_table(&db(), "t").await.unwrap_err();
    assert!(!matches!(error, CatalogError::Unavailable(_)), "{error}");
    assert!(error.to_string().contains("does not exist"), "{error}");
    assert!(error.to_string().contains("00009-gone"), "{error}");
}
