//! Common check for the Glue and REST catalog refresh hooks.

use std::sync::Arc;

use datafusion::execution::object_store::ObjectStoreRegistry;
use datafusion::logical_expr::TableScanBuilder;
use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion::object_store::ObjectStoreExt;
use datafusion::object_store::memory::InMemory;
use datafusion::object_store::path::Path;
use datafusion::physical_planner::{DefaultPhysicalPlanner, ExtensionPlanner};
use datafusion::prelude::{SessionConfig, SessionContext, col};
use lakeserve_iceberg::cache::IcebergMetadataCache;
use lakeserve_iceberg::spec::manifest_list::{ManifestListWriteContext, ManifestListWriter};
use lakeserve_iceberg::table::Table;
use lakeserve_iceberg::{FormatVersion, IcebergPhysicalPlanner, IcebergTableSource};
use url::Url;

pub async fn check_refresh(
    refresh: impl Fn(Arc<dyn ObjectStoreRegistry>, Arc<IcebergMetadataCache>, serde_json::Value),
) {
    // Exercise both a promotion and a return to the earlier schema. Neither the
    // last array element nor the largest ID is necessarily the current schema.
    for current in [1, 0] {
        let url = Url::parse("memory:///table/").unwrap();
        let store = Arc::new(InMemory::new());
        let list = ManifestListWriter::new()
            .to_bytes_with_context(ManifestListWriteContext {
                version: FormatVersion::V3,
                snapshot_id: 1,
                parent_snapshot_id: None,
                sequence_number: 1,
                first_row_id: Some(0),
            })
            .unwrap();
        let schema = |id: i32, ty: &str| {
            serde_json::json!({
                "type": "struct", "schema-id": id,
                "fields": [{"id": 1, "name": "d", "required": false, "type": ty}]
            })
        };
        let mut schemas = [schema(1, "timestamp"), schema(0, "date")];
        if current == 0 {
            schemas.reverse();
        }
        let metadata = serde_json::json!({
            "format-version": 3, "location": url.as_str(), "last-column-id": 1,
            "table-uuid": "12345678-1234-1234-1234-123456789012",
            "schemas": schemas, "current-schema-id": current,
            "partition-specs": [{"spec-id": 0, "fields": []}],
            "default-spec-id": 0, "last-partition-id": 999,
            "sort-orders": [{"order-id": 0, "fields": []}], "default-sort-order-id": 0,
            "last-sequence-number": 1, "last-updated-ms": 1,
            "next-row-id": 0, "current-snapshot-id": 1,
            "snapshots": [{"snapshot-id": 1, "sequence-number": 1, "timestamp-ms": 1,
                "schema-id": 0,
                "manifest-list": "memory:///table/list.avro", "summary": {"operation": "append"},
                "first-row-id": 0, "added-rows": 0}]
        });
        let path = Path::from("table/list.avro");
        store.put(&path, list.into()).await.unwrap();
        store
            .put(
                &Path::from("table/metadata/v1.metadata.json"),
                metadata.to_string().into(),
            )
            .await
            .unwrap();
        let cache = Arc::new(IcebergMetadataCache::new(&Default::default()));
        let ctx =
            SessionContext::new_with_config(SessionConfig::new().with_extension(cache.clone()));
        ctx.register_object_store(&url, store.clone());
        let table = Table::load(&ctx.state(), url).await.unwrap();
        let scan = table
            .new_scan(&lakeserve_iceberg::options::r#gen::IcebergReadOptions {
                use_ref: None,
                snapshot_id: None,
                timestamp_as_of: None,
                as_of_timestamp: None,
                metadata_as_data_read: false,
            })
            .unwrap();
        let source = Arc::new(IcebergTableSource::new(Arc::new(scan)));
        let scan = TableScanBuilder::new("t", source)
            .with_filters(vec![col("d").is_not_null()])
            .build()
            .unwrap();
        // Wait for the background reader to release its cache handle. Planning must then
        // find the list without another read, even with the current schema listed first.
        let handles = Arc::strong_count(&cache);
        refresh(
            ctx.runtime_env().object_store_registry.clone(),
            cache.clone(),
            metadata,
        );
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while Arc::strong_count(&cache) > handles {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        store.delete(&path).await.unwrap();
        IcebergPhysicalPlanner
            .plan_table_scan(
                &DefaultPhysicalPlanner::default(),
                &scan,
                &ctx.state(),
                &PhysicalPlanningContext::default(),
            )
            .await
            .unwrap()
            .expect("Iceberg scan");
    }
}
