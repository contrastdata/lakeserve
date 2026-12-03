//! Temporary views of Iceberg tables that give storage credentials in their options read the
//! table with those credentials alone, against an S3 endpoint served in the test.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::common::assert_batches_sorted_eq;
use futures::TryStreamExt;
use lakeserve_catalog::manager::CatalogManager;
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
use lakeserve_iceberg::cache::{IcebergMetadataCache, IcebergMetadataCacheOptions};
use object_store::memory::InMemory;
use object_store::{ObjectStore, ObjectStoreExt};
use url::Url;
use wiremock::matchers::any;
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

use super::tables::{Result, Tables};

const SECRETS: [&str; 4] = [
    "TOPSECRETVALUE",
    "SESSIONTOKENVALUE",
    "OTHERSECRETVALUE",
    "OTHERSESSIONTOKEN",
];

/// The requests an endpoint served: the access key that signed each, and the object.
type Served = Arc<Mutex<Vec<(String, String)>>>;

/// An S3 endpoint, addressed in path style, that serves the objects of a bucket, honoring
/// ranges, and records the access key that signed each request.
struct S3Bucket {
    bucket: String,
    objects: BTreeMap<String, Vec<u8>>,
    served: Served,
}

impl Respond for S3Bucket {
    fn respond(&self, request: &Request) -> ResponseTemplate {
        let key = request
            .headers
            .get("authorization")
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.split("Credential=").nth(1))
            .and_then(|value| value.split('/').next())
            .unwrap_or_default()
            .to_string();
        let object = request
            .url
            .path()
            .strip_prefix(&format!("/{}/", self.bucket))
            .unwrap_or_default()
            .to_string();
        if let Ok(mut served) = self.served.lock() {
            served.push((key, object.clone()));
        }
        let Some(bytes) = self.objects.get(&object) else {
            return ResponseTemplate::new(404)
                .set_body_string("<Error><Code>NoSuchKey</Code></Error>");
        };
        let template = |status| {
            ResponseTemplate::new(status)
                .insert_header("last-modified", "Wed, 01 Jan 2025 00:00:00 GMT")
                .insert_header("etag", "\"0\"")
        };
        let total = bytes.len();
        let range = request
            .headers
            .get("range")
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.strip_prefix("bytes="))
            .and_then(|value| value.split_once('-'))
            .and_then(|(start, end)| match (start, end) {
                ("", suffix) => Some((total.saturating_sub(suffix.parse().ok()?), total - 1)),
                (start, "") => Some((start.parse().ok()?, total - 1)),
                (start, end) => Some((start.parse().ok()?, end.parse::<usize>().ok()?)),
            });
        match range {
            Some((start, end)) => {
                let end = end.min(total - 1);
                template(206)
                    .insert_header("content-range", format!("bytes {start}-{end}/{total}"))
                    .set_body_bytes(bytes[start..=end].to_vec())
            }
            None => template(200).set_body_bytes(bytes.clone()),
        }
    }
}

/// Tables in a session whose own store for `s3://bucket` is in memory, with a cache of Iceberg
/// metadata that is `cache`.
fn tables_with(host: Arc<dyn ObjectStore>, cache: Arc<IcebergMetadataCache>) -> Result<Tables> {
    // The mock endpoints are on loopback, which only an operator can let views reach.
    lakeserve_object_store::scoped::set_scoped_store_policy(
        lakeserve_object_store::scoped::ScopedStorePolicy {
            max_per_session: 64,
            allowed_endpoint_hosts: vec!["127.0.0.1".to_string()],
        },
    );
    let tables = Tables::new()?;
    tables
        .session
        .state_ref()
        .write()
        .config_mut()
        .set_extension(cache);
    tables
        .session
        .runtime_env()
        .register_object_store(&Url::parse("s3://bucket")?, host);
    Ok(tables)
}

/// Writes table `warehouse/t` of `s3://bucket` through the session's own store and returns its
/// objects, by path, and the path of its current metadata file.
async fn write_table() -> Result<(BTreeMap<String, Vec<u8>>, String)> {
    let host = Arc::new(InMemory::new());
    let tables = tables_with(host.clone(), shared_cache())?;
    tables
        .sql("CREATE TABLE t (id BIGINT, name STRING) USING iceberg LOCATION 's3://bucket/warehouse/t'")
        .await?;
    tables
        .sql("INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, 'c')")
        .await?;
    let mut objects = BTreeMap::new();
    let metas = host.list(None).try_collect::<Vec<_>>().await?;
    for meta in metas {
        let bytes = host.get(&meta.location).await?.bytes().await?;
        objects.insert(meta.location.to_string(), bytes.to_vec());
    }
    let metadata = objects
        .keys()
        .filter(|path| path.ends_with(".metadata.json"))
        .max()
        .ok_or("no metadata file")?
        .clone();
    Ok((objects, metadata))
}

fn shared_cache() -> Arc<IcebergMetadataCache> {
    Arc::new(IcebergMetadataCache::new(
        &IcebergMetadataCacheOptions::default(),
    ))
}

async fn serve(objects: BTreeMap<String, Vec<u8>>) -> (MockServer, Served) {
    let server = MockServer::start().await;
    let served = Served::default();
    Mock::given(any())
        .respond_with(S3Bucket {
            bucket: "bucket".to_string(),
            objects,
            served: Arc::clone(&served),
        })
        .mount(&server)
        .await;
    (server, served)
}

fn view_sql(endpoint: &str, metadata: &str, key: &str, secret: &str, token: &str) -> String {
    format!(
        "CREATE OR REPLACE TEMPORARY VIEW v USING iceberg OPTIONS (\
         path 's3://bucket/warehouse/t', table_type 'ICEBERG', metadata_location 's3://bucket/{metadata}', \
         's3.access-key-id' '{key}', 's3.secret-access-key' '{secret}', \
         's3.session-token' '{token}', 's3.region' 'us-east-1', \
         's3.endpoint' '{endpoint}', 's3.path-style-access' 'true')"
    )
}

fn assert_no_secrets(text: &str) {
    for secret in SECRETS {
        assert!(!text.contains(secret), "{secret} in {text}");
    }
}

const ROWS: [&str; 7] = [
    "+----+------+",
    "| id | name |",
    "+----+------+",
    "| 1  | a    |",
    "| 2  | b    |",
    "| 3  | c    |",
    "+----+------+",
];

#[tokio::test]
async fn views_read_iceberg_tables_with_their_storage_credentials_alone() -> Result<()> {
    let (objects, metadata) = write_table().await?;
    let (server, served) = serve(objects).await;
    // The session's own store has nothing: a read with it would fail.
    let tables = tables_with(Arc::new(InMemory::new()), shared_cache())?;

    tables
        .sql(&view_sql(
            &server.uri(),
            &metadata,
            "AKIAVIEWKEY",
            "TOPSECRETVALUE",
            "SESSIONTOKENVALUE",
        ))
        .await?;
    let rows = tables.sql("SELECT id, name FROM v").await?;
    assert_batches_sorted_eq!(ROWS, &rows);

    let served = served.lock().map_err(|e| e.to_string())?.clone();
    assert!(served.iter().any(|(_, object)| object == &metadata));
    assert!(
        served
            .iter()
            .any(|(_, object)| object.ends_with(".parquet"))
    );
    assert!(
        served.iter().all(|(key, _)| key == "AKIAVIEWKEY"),
        "{served:?}"
    );

    // Nothing shows the credentials: the plan, the view, the session's stores.
    let explain = tables.sql("EXPLAIN SELECT * FROM v").await?;
    assert_no_secrets(&pretty_format_batches(&explain)?.to_string());
    let manager = tables.session.extension::<CatalogManager>()?;
    let view = manager.get_table_or_view(&["v".to_string()]).await?;
    assert_no_secrets(&format!("{view:?}"));
    // The status holds the view's plan, and so its store.
    drop(view);
    let registry = format!("{:?}", tables.session.runtime_env().object_store_registry);
    assert!(registry.contains("+scoped-"), "{registry}");
    assert_no_secrets(&registry);

    // The view is read-only.
    let error = tables
        .sql("INSERT INTO v VALUES (4, 'd')")
        .await
        .err()
        .ok_or("the insert succeeded")?
        .to_string();
    assert_no_secrets(&error);

    // Dropping the view removes its store.
    tables.sql("DROP VIEW v").await?;
    let registry = format!("{:?}", tables.session.runtime_env().object_store_registry);
    assert!(!registry.contains("+scoped-"), "{registry}");
    Ok(())
}

/// Two sessions read the same bucket with credentials of their own: neither uses the other's
/// store, nor finds what the other read in the server's metadata cache.
#[tokio::test]
async fn sessions_read_the_same_table_with_their_own_credentials() -> Result<()> {
    let (objects, metadata) = write_table().await?;
    let (server, served) = serve(objects).await;
    let cache = shared_cache();
    let one = tables_with(Arc::new(InMemory::new()), Arc::clone(&cache))?;
    let two = tables_with(Arc::new(InMemory::new()), Arc::clone(&cache))?;
    let take = || -> Result<Vec<(String, String)>> {
        Ok(std::mem::take(
            &mut *served.lock().map_err(|e| e.to_string())?,
        ))
    };

    one.sql(&view_sql(
        &server.uri(),
        &metadata,
        "AKIAFIRST",
        "TOPSECRETVALUE",
        "SESSIONTOKENVALUE",
    ))
    .await?;
    assert_batches_sorted_eq!(ROWS, &one.sql("SELECT id, name FROM v").await?);
    let first = take()?;
    assert!(first.iter().all(|(key, _)| key == "AKIAFIRST"), "{first:?}");

    two.sql(&view_sql(
        &server.uri(),
        &metadata,
        "AKIASECOND",
        "OTHERSECRETVALUE",
        "OTHERSESSIONTOKEN",
    ))
    .await?;
    assert_batches_sorted_eq!(ROWS, &two.sql("SELECT id, name FROM v").await?);
    let second = take()?;
    assert!(
        second.iter().all(|(key, _)| key == "AKIASECOND"),
        "{second:?}"
    );
    // The second session read the metadata, manifests and data itself.
    for suffix in [".metadata.json", ".avro", ".parquet"] {
        assert!(
            second.iter().any(|(_, object)| object.ends_with(suffix)),
            "{suffix}: {second:?}"
        );
    }

    // The store of the first session's view is not the second session's to use.
    let registry = format!("{:?}", one.session.runtime_env().object_store_registry);
    let scoped = registry
        .split(['"', ' ', ',', '[', ']', '{', '}'])
        .find(|part| part.contains("+scoped-"))
        .ok_or("no scoped store")?;
    let scoped = Url::parse(scoped)?;
    assert!(
        one.session
            .runtime_env()
            .object_store_registry
            .get_store(&scoped)
            .is_ok()
    );
    assert!(
        two.session
            .runtime_env()
            .object_store_registry
            .get_store(&scoped)
            .is_err()
    );
    Ok(())
}

#[tokio::test]
async fn views_reject_storage_options_they_cannot_use() -> Result<()> {
    let tables = tables_with(Arc::new(InMemory::new()), shared_cache())?;
    for (options, expected) in [
        (
            "path 's3://bucket/t', 's3.access-key-id' 'a', 's3.secret' 'TOPSECRETVALUE'",
            "unsupported storage option 's3.secret'",
        ),
        (
            "path 's3://bucket/t', 's3.region' 'us-east-1'",
            "S3 storage options need both",
        ),
        (
            "path 'gs://bucket/t', 's3.access-key-id' 'a', 's3.secret-access-key' 'TOPSECRETVALUE'",
            "s3.* storage options cannot read gs://bucket",
        ),
        (
            "path 's3://bucket/t', table_type 'ICEBERG', metadata_location 's3://other/t/metadata/v1.metadata.json', \
             's3.access-key-id' 'a', 's3.secret-access-key' 'TOPSECRETVALUE'",
            "is not in s3://bucket",
        ),
    ] {
        let error = tables
            .sql(&format!(
                "CREATE TEMPORARY VIEW v USING iceberg OPTIONS ({options})"
            ))
            .await
            .err()
            .ok_or("the view was created")?
            .to_string();
        assert!(error.contains(expected), "{error}");
        assert_no_secrets(&error);
    }
    let error = tables
        .sql(
            "CREATE TEMPORARY VIEW v USING parquet OPTIONS (path 's3://bucket/t', \
             's3.access-key-id' 'a', 's3.secret-access-key' 'TOPSECRETVALUE')",
        )
        .await
        .err()
        .ok_or("the view was created")?
        .to_string();
    assert!(
        error.contains("supported only for Iceberg reads"),
        "{error}"
    );
    assert_no_secrets(&error);
    Ok(())
}

/// The views that only planned a read with storage credentials (explained, or failed after
/// planning their read) hold nothing: neither the session's catalog nor its stores keep them.
#[tokio::test]
async fn views_that_never_run_hold_no_store() -> Result<()> {
    let (objects, metadata) = write_table().await?;
    let (server, _served) = serve(objects).await;
    let tables = tables_with(Arc::new(InMemory::new()), shared_cache())?;
    let manager = tables.session.extension::<CatalogManager>()?;
    let before = manager.tracked_logical_plans()?;
    let create = view_sql(
        &server.uri(),
        &metadata,
        "AKIAVIEWKEY",
        "TOPSECRETVALUE",
        "SESSIONTOKENVALUE",
    );
    let explain = tables.sql(&format!("EXPLAIN {create}")).await?;
    assert_no_secrets(&pretty_format_batches(&explain)?.to_string());
    drop(explain);
    let registry = format!("{:?}", tables.session.runtime_env().object_store_registry);
    assert!(!registry.contains("+scoped-"), "{registry}");
    assert_eq!(manager.tracked_logical_plans()?, before);

    // A view that runs keeps its plan only while it exists.
    tables.sql(&create).await?;
    tables.sql(&create).await?;
    tables.sql("DROP VIEW v").await?;
    assert_eq!(manager.tracked_logical_plans()?, before);
    let registry = format!("{:?}", tables.session.runtime_env().object_store_registry);
    assert!(!registry.contains("+scoped-"), "{registry}");
    Ok(())
}

#[tokio::test]
async fn views_reject_endpoints_and_global_views_they_cannot_use() -> Result<()> {
    let tables = tables_with(Arc::new(InMemory::new()), shared_cache())?;
    for (sql, expected) in [
        (
            view_sql(
                "https://169.254.169.254",
                "warehouse/t/metadata/v1.metadata.json",
                "AKIAVIEWKEY",
                "TOPSECRETVALUE",
                "SESSIONTOKENVALUE",
            ),
            "not public",
        ),
        (
            view_sql(
                "http://s3.example.com",
                "warehouse/t/metadata/v1.metadata.json",
                "AKIAVIEWKEY",
                "TOPSECRETVALUE",
                "SESSIONTOKENVALUE",
            ),
            "must be an https URL",
        ),
        (
            "CREATE GLOBAL TEMPORARY VIEW g USING iceberg OPTIONS (path 's3://bucket/t', \
             's3.access-key-id' 'a', 's3.secret-access-key' 'TOPSECRETVALUE')"
                .to_string(),
            "not supported for global temporary views",
        ),
    ] {
        let error = tables
            .sql(&sql)
            .await
            .err()
            .ok_or("the view was created")?
            .to_string();
        assert!(error.contains(expected), "{error}");
        assert_no_secrets(&error);
    }
    Ok(())
}
