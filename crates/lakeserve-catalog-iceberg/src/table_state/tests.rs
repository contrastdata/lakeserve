use std::cmp::Ordering;
use std::collections::{HashMap, VecDeque};
use std::sync::Mutex;
use std::time::Duration;

use lakeserve_catalog::error::CatalogError;
use lakeserve_catalog::table_state::version_order;
use tokio::time::advance;

use super::*;

const REVALIDATE: Duration = Duration::from_secs(10);

fn options() -> TableStateOptions {
    TableStateOptions {
        revalidate_after: REVALIDATE,
        max_staleness: Duration::from_secs(60),
        request_timeout: Duration::from_secs(5),
        max_tables: 16,
    }
}

fn key() -> TableKey {
    TableKey {
        namespace: "db".to_string(),
        table: "t".to_string(),
        data_access: None,
    }
}

fn result(last_updated_ms: i64, location: &str) -> LoadTableResult {
    serde_json::from_value(serde_json::json!({
        "metadata-location": location,
        "metadata": {
            "format-version": 2,
            "table-uuid": "12345678-1234-1234-1234-123456789012",
            "location": "s3://bucket/table",
            "last-updated-ms": last_updated_ms,
            "current-schema-id": 0,
            "schemas": [{"type": "struct", "schema-id": 0, "fields": []}]
        }
    }))
    .unwrap()
}

fn snapshot_result(id: i64, location: &str) -> Result<Fetched, FetchError> {
    let mut result = result(id, location);
    result.metadata.current_snapshot_id = Some(id);
    result.metadata.snapshots = Some(vec![
        serde_json::from_value(serde_json::json!({
            "snapshot-id": id, "timestamp-ms": id, "manifest-list": location,
            "summary": {"operation": "append"}
        }))
        .unwrap(),
    ]);
    Ok(Fetched::Loaded {
        result,
        etag: Some(location.to_owned()),
    })
}

/// A fetch that answers `script` in turn, then that the catalog is down.
fn scripted(
    script: &Arc<Mutex<VecDeque<Result<Fetched, FetchError>>>>,
) -> impl Fn(Option<String>) -> std::future::Ready<Result<Fetched, FetchError>> + Send + Sync + 'static
{
    let script = Arc::clone(script);
    move |_| {
        std::future::ready(script.lock().unwrap().pop_front().unwrap_or_else(|| {
            Err(FetchError::Unavailable(CatalogError::External(
                "down".to_string(),
            )))
        }))
    }
}

/// Lets a background revalidation, whose fetch is ready at once, finish.
async fn settle() {
    for _ in 0..10 {
        tokio::task::yield_now().await;
    }
}

#[tokio::test(start_paused = true)]
async fn only_a_published_changed_manifest_list_starts_background_reads() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use datafusion::execution::object_store::ObjectStoreRegistry;
    use object_store::ObjectStore;
    use url::Url;

    // A failed store lookup records the attempted warm. Publication must still succeed.
    #[derive(Debug, Default)]
    struct UnavailableStore(AtomicUsize);
    impl ObjectStoreRegistry for UnavailableStore {
        fn register_store(&self, _: &Url, _: Arc<dyn ObjectStore>) -> Option<Arc<dyn ObjectStore>> {
            None
        }

        fn get_store(&self, _: &Url) -> datafusion::common::Result<Arc<dyn ObjectStore>> {
            self.0.fetch_add(1, Ordering::Relaxed);
            datafusion::common::exec_err!("store unavailable")
        }
    }
    for enabled in [true, false] {
        let store = Arc::new(UnavailableStore::default());
        let states = table_states(
            options(),
            Some(Arc::new(TableMetadataFiles {
                prefetch_on_refresh: enabled,
                object_stores: store.clone(),
                cache: Arc::new(lakeserve_iceberg::cache::IcebergMetadataCache::new(
                    &Default::default(),
                )),
            })),
        );
        let script = Arc::new(Mutex::new(VecDeque::from([snapshot_result(1, "list-a")])));
        states.get(key(), scripted(&script)).await.unwrap();
        assert_eq!(store.0.load(Ordering::Relaxed), 0);
        let mut scoped = snapshot_result(4, "list-private");
        if let Ok(Fetched::Loaded { result, .. }) = &mut scoped {
            result.storage_credentials = Some(vec![crate::r#gen::StorageCredential {
                prefix: "s3://bucket/table".into(),
                config: HashMap::new(),
            }]);
        }
        for (response, current, warms) in [
            (Ok(Fetched::NotModified), "list-a", 0),
            (snapshot_result(2, "list-a"), "list-a", 0),
            (snapshot_result(3, "list-b"), "list-b", 1),
            (snapshot_result(1, "older"), "list-b", 1),
            (scoped, "list-private", 1),
        ] {
            advance(REVALIDATE).await;
            script.lock().unwrap().push_back(response);
            states.get(key(), scripted(&script)).await.unwrap();
            settle().await;
            // Held state, which a refused answer leaves past the soft limit.
            let held = states.get(key(), scripted(&Arc::default())).await.unwrap();
            assert_eq!(held.metadata_location.as_deref(), Some(current));
            assert_eq!(
                store.0.load(Ordering::Relaxed),
                if enabled { warms } else { 0 }
            );
        }

        // A table dropped from the held state while its revalidation was out warms nothing.
        advance(REVALIDATE).await;
        script
            .lock()
            .unwrap()
            .push_back(snapshot_result(5, "list-evicted"));
        states.get(key(), scripted(&script)).await.unwrap();
        states.invalidate(&key());
        settle().await;
        assert_eq!(store.0.load(Ordering::Relaxed), usize::from(enabled));
    }
}

#[test]
fn load_results_are_ordered_by_their_metadata_log_then_sequence() {
    let v5 = result(5_000, "v5");
    // v6 names v5 as its predecessor, though its writer's clock put it earlier.
    let mut v6 = result(4_000, "v6");
    v6.metadata.metadata_log = Some(Box::new(
        serde_json::from_value(serde_json::json!([
            {"metadata-file": "v5", "timestamp-ms": 4_000}
        ]))
        .unwrap(),
    ));
    assert_eq!(version_order(&v6, &v5), Ordering::Greater);
    assert_eq!(version_order(&v5, &v6), Ordering::Less);
    assert_eq!(version_order(&v5, &result(1, "v5")), Ordering::Equal);
    assert_eq!(version_order(&result(6_000, "v7"), &v5), Ordering::Greater);
    // A table created again elsewhere is another table, and what the catalog answers is newer.
    let mut created = result(1, "v1-new");
    created.metadata.table_uuid = "87654321-4321-4321-4321-210987654321".to_string();
    assert_eq!(version_order(&created, &v5), Ordering::Greater);
}

#[tokio::test(start_paused = true)]
async fn a_commit_keeps_the_configuration_held_and_needs_held_state() {
    let states = table_states(options(), None);
    // Without held state, a commit holds nothing: its answer lacks what a load sends.
    hold_commit(&states, &key(), "v1", &result(1, "v1").metadata, None);
    assert!(states.fresh(&key(), None).is_none());
    let mut loaded = result(1, "v1");
    loaded.config = Some(HashMap::from([("token".to_string(), "t".to_string())]));
    let script = Arc::new(Mutex::new(VecDeque::from([Ok(Fetched::Loaded {
        result: loaded,
        etag: Some("e1".to_string()),
    })])));
    states.get(key(), scripted(&script)).await.unwrap();
    hold_commit(&states, &key(), "v2", &result(2, "v2").metadata, None);
    let held = states.fresh(&key(), None).unwrap();
    assert_eq!(held.metadata_location.as_deref(), Some("v2"));
    assert!(
        held.config
            .as_ref()
            .is_some_and(|config| config.contains_key("token"))
    );
}

#[path = "../../../lakeserve-iceberg/src/cache/catalog_tests.rs"]
mod catalog_tests;

#[tokio::test]
async fn refresh_uses_the_current_schema_for_the_next_scan() {
    catalog_tests::check_refresh(|object_stores, cache, metadata| {
        let files = TableMetadataFiles {
            prefetch_on_refresh: true,
            object_stores,
            cache,
        };
        let mut next = result(1, "metadata");
        next.metadata = Box::new(serde_json::from_value(metadata).unwrap());
        let mut previous = next.metadata.clone();
        previous.current_snapshot_id = None;
        previous.snapshots = None;
        files.prefetch_changed_snapshot(&previous, &next).unwrap();
    })
    .await;
}
