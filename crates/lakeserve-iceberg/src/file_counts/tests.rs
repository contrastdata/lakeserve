use lakeserve_maintenance::PartitionFiles;

use super::*;

fn metadata() -> serde_json::Result<TableMetadata> {
    serde_json::from_value(serde_json::json!({
        "format-version": 2, "location": "s3://b/t", "last-updated-ms": 1,
        "last-column-id": 0, "schemas": [], "current-schema-id": 0, "current-snapshot-id": 2,
        "snapshots": [{"snapshot-id": 2, "parent-snapshot-id": 1, "timestamp-ms": 1, "summary": {"operation": "append"}}]
    }))
}

#[test]
fn records_do_not_require_optional_snapshot_totals() -> Result<(), Box<dyn std::error::Error>> {
    let mut counts = TableFileCounts::default();
    counts.partitions.insert(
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
