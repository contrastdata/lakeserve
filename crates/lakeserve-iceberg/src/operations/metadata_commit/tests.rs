use std::collections::HashMap;
use std::sync::Arc;

use lakeserve_common_datafusion::catalog::{CatalogPartitionField, PartitionTransform};

use super::*;
use crate::operations::staged::{StagedTable, TableDefinition};
use crate::spec::snapshots::SnapshotRetention;
use crate::spec::sort::{NullOrder, SortDirection, SortField};
use crate::spec::types::{NestedField, PrimitiveType, Type};
use crate::spec::{
    FormatVersion, Operation, Snapshot, SnapshotReference, StatisticsFile, Summary, Transform,
};

fn metadata(snapshot_ids: &[i64]) -> TableMetadata {
    TableMetadata {
        format_version: FormatVersion::V2,
        table_uuid: None,
        location: "file:///tmp/table".to_string(),
        last_sequence_number: 0,
        last_updated_ms: 0,
        last_column_id: 0,
        schemas: vec![],
        current_schema_id: 0,
        partition_specs: vec![],
        default_spec_id: 0,
        last_partition_id: 0,
        properties: HashMap::new(),
        current_snapshot_id: snapshot_ids.last().copied(),
        next_row_id: None,
        encryption_keys: vec![],
        snapshots: snapshot_ids
            .iter()
            .map(|snapshot_id| Snapshot {
                snapshot_id: *snapshot_id,
                parent_snapshot_id: None,
                sequence_number: *snapshot_id,
                timestamp_ms: *snapshot_id,
                manifest_list: String::new(),
                manifests: None,
                summary: Summary::new(Operation::Append),
                schema_id: None,
                first_row_id: None,
                added_rows: None,
                key_id: None,
            })
            .collect(),
        snapshot_log: snapshot_ids
            .iter()
            .map(|snapshot_id| SnapshotLog {
                timestamp_ms: *snapshot_id,
                snapshot_id: *snapshot_id,
            })
            .collect(),
        metadata_log: vec![],
        sort_orders: vec![],
        default_sort_order_id: None,
        refs: HashMap::new(),
        statistics: vec![],
        partition_statistics: vec![],
    }
}

fn metadata_log_entry(version: i64) -> MetadataLog {
    MetadataLog {
        timestamp_ms: version,
        metadata_file: format!("file:///tmp/table/metadata/v{version}.metadata.json"),
    }
}

#[test]
fn metadata_log_keeps_the_configured_number_of_previous_files() {
    let mut metadata = metadata(&[]);
    for version in 1..=4 {
        assert!(push_metadata_log(&mut metadata, metadata_log_entry(version)).is_empty());
    }
    metadata
        .properties
        .insert(METADATA_PREVIOUS_VERSIONS_MAX.to_string(), "2".to_string());
    let removed = push_metadata_log(&mut metadata, metadata_log_entry(5));
    assert_eq!(
        removed
            .iter()
            .map(|entry| entry.timestamp_ms)
            .collect::<Vec<_>>(),
        vec![1, 2, 3]
    );
    assert_eq!(
        metadata
            .metadata_log
            .iter()
            .map(|entry| entry.timestamp_ms)
            .collect::<Vec<_>>(),
        vec![4, 5]
    );
    metadata
        .properties
        .insert(METADATA_PREVIOUS_VERSIONS_MAX.to_string(), "0".to_string());
    assert_eq!(
        push_metadata_log(&mut metadata, metadata_log_entry(6)).len(),
        2
    );
    assert_eq!(metadata.metadata_log.len(), 1);
}

#[test]
fn statistics_replace_those_of_their_snapshot() -> Result<()> {
    let mut metadata = metadata(&[1, 2]);
    let statistics = |snapshot_id, name: &str| StatisticsFile {
        snapshot_id,
        statistics_path: format!("file:///tmp/table/metadata/{name}.stats"),
        file_size_in_bytes: 1,
        file_footer_size_in_bytes: 1,
        key_metadata: None,
        blob_metadata: vec![],
    };
    metadata.statistics = vec![statistics(1, "a"), statistics(2, "b")];
    apply_snapshot_updates(
        &Url::parse("file:///tmp/table/").map_err(external_error)?,
        &mut metadata,
        &[TableUpdate::SetStatistics {
            statistics: statistics(2, "c"),
        }],
        PreviousMetadataFile::ObjectPath("tmp/table/metadata/v1.metadata.json"),
    )?;
    let mut paths = metadata
        .statistics
        .iter()
        .map(|file| (file.snapshot_id, file.statistics_path.as_str()))
        .collect::<Vec<_>>();
    paths.sort_unstable();
    assert_eq!(
        paths,
        vec![
            (1, "file:///tmp/table/metadata/a.stats"),
            (2, "file:///tmp/table/metadata/c.stats")
        ]
    );
    assert_eq!(metadata.metadata_log.len(), 1);
    Ok(())
}

#[test]
fn removing_snapshots_drops_their_statistics_refs_and_earlier_history() -> Result<()> {
    let mut metadata = metadata(&[1, 2, 3, 4]);
    let reference = |snapshot_id| SnapshotReference {
        snapshot_id,
        retention: SnapshotRetention::Tag {
            max_ref_age_ms: None,
        },
    };
    metadata.refs.insert("t2".to_string(), reference(2));
    metadata.refs.insert("t3".to_string(), reference(3));
    metadata.statistics = [2, 3]
        .into_iter()
        .map(|snapshot_id| StatisticsFile {
            snapshot_id,
            statistics_path: format!("file:///tmp/table/metadata/{snapshot_id}.stats"),
            file_size_in_bytes: 1,
            file_footer_size_in_bytes: 1,
            key_metadata: None,
            blob_metadata: vec![],
        })
        .collect();
    apply_snapshot_updates(
        &Url::parse("file:///tmp/table/").map_err(external_error)?,
        &mut metadata,
        &[TableUpdate::RemoveSnapshots {
            snapshot_ids: vec![2],
        }],
        PreviousMetadataFile::ObjectPath("tmp/table/metadata/v1.metadata.json"),
    )?;
    assert_eq!(
        metadata
            .snapshots
            .iter()
            .map(Snapshot::snapshot_id)
            .collect::<Vec<_>>(),
        vec![1, 3, 4]
    );
    assert_eq!(
        metadata
            .snapshot_log
            .iter()
            .map(|entry| entry.snapshot_id)
            .collect::<Vec<_>>(),
        vec![3, 4]
    );
    assert_eq!(metadata.refs.keys().collect::<Vec<_>>(), vec!["t3"]);
    assert_eq!(
        metadata
            .statistics
            .iter()
            .map(|file| file.snapshot_id)
            .collect::<Vec<_>>(),
        vec![3]
    );
    assert_eq!(metadata.metadata_log.len(), 1);
    Ok(())
}

#[test]
fn previous_metadata_log_resolves_object_keys() -> Result<(), Box<dyn std::error::Error>> {
    for (table, key, expected) in [
        (
            "file:///tmp/table/",
            "tmp/table/metadata/v1.metadata.json",
            "file:///tmp/table/metadata/v1.metadata.json",
        ),
        (
            "file:///tmp/table/",
            "/tmp/table/metadata/v1.metadata.json",
            "file:///tmp/table/metadata/v1.metadata.json",
        ),
        (
            "s3://bucket/warehouse/table/",
            "warehouse/table/metadata/v1.metadata.json",
            "s3://bucket/warehouse/table/metadata/v1.metadata.json",
        ),
        (
            "s3://bucket/warehouse/table/",
            "metadata/v1.metadata.json",
            "s3://bucket/warehouse/table/metadata/v1.metadata.json",
        ),
        (
            "file:///C:/warehouse/table/",
            "C:/warehouse/table/metadata/v1.metadata.json",
            "file:///C:/warehouse/table/metadata/v1.metadata.json",
        ),
        (
            "file:///C:/warehouse/table/",
            "warehouse/table/metadata/v1.metadata.json",
            "file:///C:/warehouse/table/metadata/v1.metadata.json",
        ),
    ] {
        let entry = previous_metadata_log_entry(
            &Url::parse(table)?,
            PreviousMetadataFile::ObjectPath(key),
            123,
        )?;
        assert_eq!(entry.metadata_file, expected);
        assert_eq!(entry.timestamp_ms, 123);
    }
    Ok(())
}

#[test]
fn previous_metadata_log_preserves_catalog_filesystem_locations()
-> Result<(), Box<dyn std::error::Error>> {
    let table = Url::parse("file:///tmp/table/")?;
    for location in [
        "/tmp/external/old.metadata.json",
        "C:/external/old.metadata.json",
    ] {
        let entry = previous_metadata_log_entry(
            &table,
            PreviousMetadataFile::CatalogLocation(location),
            456,
        )?;
        assert_eq!(entry.metadata_file, location);
        assert_eq!(entry.timestamp_ms, 456);
    }
    Ok(())
}

#[test]
fn previous_metadata_log_preserves_absolute_locations() -> Result<(), Box<dyn std::error::Error>> {
    let table = Url::parse("s3://bucket/warehouse/table/")?;
    for location in [
        "s3://bucket/warehouse/table/metadata/v1.metadata.json",
        "s3://bucket/external-root/metadata/v1.metadata.json",
        "s3://OTHER-BUCKET/external%25/%2f/space%20/hash%23/v1.metadata.json",
        "file:///outside/space name/percent%/v1.metadata.json",
        "file:///C:/outside/metadata/v1.metadata.json",
    ] {
        let entry = previous_metadata_log_entry(
            &table,
            PreviousMetadataFile::CatalogLocation(location),
            456,
        )?;
        assert_eq!(entry.metadata_file, location);
        assert_eq!(entry.timestamp_ms, 456);
    }
    Ok(())
}

#[test]
fn previous_metadata_log_preserves_escaped_key_identity() -> Result<(), Box<dyn std::error::Error>>
{
    for root in ["file:///", "s3://bucket/"] {
        // Object keys preserve URL escapes, except that `%20` in a `file` URL is the space of
        // a local path; decoding the others would change the object identity.
        for directory in ["percent%", "percent%25", "slash%2F", "space%20", "hash%23"] {
            let table = Url::parse(&format!("{root}warehouse/{directory}/"))?;
            let key_directory = match root {
                "file:///" => directory.replace("%20", " "),
                _ => directory.to_string(),
            };
            let key = format!("warehouse/{key_directory}/metadata/v1.metadata.json");
            let entry =
                previous_metadata_log_entry(&table, PreviousMetadataFile::ObjectPath(&key), 789)?;
            assert_eq!(
                entry.metadata_file,
                format!("{root}warehouse/{directory}/metadata/v1.metadata.json")
            );
            assert_eq!(
                crate::utils::url_to_object_path(&Url::parse(&entry.metadata_file)?)?.as_ref(),
                key
            );
        }
    }
    Ok(())
}
fn created() -> Result<StagedTable, Box<dyn std::error::Error>> {
    let schema = Schema::builder()
        .with_fields(vec![Arc::new(NestedField::new(
            7,
            "id",
            Type::Primitive(PrimitiveType::Long),
            true,
        ))])
        .build()?;
    Ok(StagedTable::create(TableDefinition {
        location: "file:///warehouse/db/t".to_string(),
        schema,
        partition_by: vec![CatalogPartitionField {
            column: "id".to_string(),
            transform: Some(PartitionTransform::Bucket(4)),
        }],
        sort_order: SortOrder::unsorted_order(),
        properties: vec![("p".to_string(), "v".to_string())],
    })?)
}

fn snapshot(snapshot_id: i64, sequence_number: i64) -> Result<Snapshot, String> {
    Snapshot::builder()
        .with_snapshot_id(snapshot_id)
        .with_sequence_number(sequence_number)
        .with_timestamp_ms(1)
        .with_manifest_list(format!(
            "file:///warehouse/db/t/metadata/snap-{snapshot_id}.avro"
        ))
        .with_summary(Summary::new(Operation::Append))
        .build()
}

fn set_ref(ref_name: &str, snapshot_id: i64, retention: SnapshotRetention) -> TableUpdate {
    TableUpdate::SetSnapshotRef {
        ref_name: ref_name.to_string(),
        reference: SnapshotReference {
            snapshot_id,
            retention,
        },
    }
}

fn branch() -> SnapshotRetention {
    SnapshotRetention::Branch {
        min_snapshots_to_keep: None,
        max_snapshot_age_ms: None,
        max_ref_age_ms: None,
    }
}

const V1: &str = "file:///warehouse/db/t/metadata/v1.metadata.json";

#[test]
fn a_create_transaction_builds_the_staged_table() -> Result<(), Box<dyn std::error::Error>> {
    let staged = created()?;
    check_requirements(None, &staged.requirements)?;
    let (metadata, _) = apply_table_updates(None, &staged.updates)?;
    let expected = &staged.metadata;
    assert!(check_requirements(Some(&metadata), &staged.requirements).is_err());
    assert_eq!(metadata.format_version, expected.format_version);
    assert_eq!(metadata.table_uuid, expected.table_uuid);
    assert_eq!(metadata.location, expected.location);
    assert_eq!(metadata.current_schema_id, expected.current_schema_id);
    assert_eq!(
        metadata.current_schema().map(Schema::as_struct),
        expected.current_schema().map(Schema::as_struct)
    );
    assert_eq!(metadata.last_column_id, expected.last_column_id);
    assert_eq!(metadata.partition_specs, expected.partition_specs);
    assert_eq!(metadata.default_spec_id, expected.default_spec_id);
    assert_eq!(metadata.last_partition_id, expected.last_partition_id);
    assert_eq!(metadata.sort_orders, expected.sort_orders);
    assert_eq!(
        metadata.default_sort_order_id,
        expected.default_sort_order_id
    );
    assert_eq!(metadata.properties, expected.properties);
    assert!(metadata.current_snapshot().is_none());
    assert!(metadata.metadata_log.is_empty());
    Ok(())
}

#[test]
fn an_added_snapshot_becomes_current_at_its_own_time_and_a_rollback_at_the_commits()
-> Result<(), Box<dyn std::error::Error>> {
    let (base, _) = apply_table_updates(None, &created()?.updates)?;
    let (added, _) = apply_table_updates(
        Some((&base, V1)),
        &[
            TableUpdate::AddSnapshot {
                snapshot: snapshot(10, 1)?,
            },
            set_ref(MAIN_BRANCH, 10, branch()),
            TableUpdate::AddSnapshot {
                snapshot: snapshot(11, 2)?,
            },
            set_ref(MAIN_BRANCH, 11, branch()),
        ],
    )?;
    let log = |metadata: &TableMetadata| {
        metadata
            .snapshot_log
            .iter()
            .map(|entry| (entry.timestamp_ms, entry.snapshot_id))
            .collect::<Vec<_>>()
    };
    // `snapshot` stamps every snapshot with time 1.
    assert_eq!(log(&added), vec![(1, 10), (1, 11)]);
    let (rolled_back, _) =
        apply_table_updates(Some((&added, V1)), &[set_ref(MAIN_BRANCH, 10, branch())])?;
    assert_eq!(
        log(&rolled_back),
        vec![(1, 10), (1, 11), (rolled_back.last_updated_ms, 10)]
    );
    assert!(rolled_back.last_updated_ms > added.last_updated_ms);
    Ok(())
}

#[test]
fn updates_refer_to_what_earlier_updates_of_the_commit_added()
-> Result<(), Box<dyn std::error::Error>> {
    let (base, _) = apply_table_updates(None, &created()?.updates)?;
    let schema = Schema::builder()
        .with_schema_id(42)
        .with_fields(vec![
            Arc::new(NestedField::new(
                1,
                "id",
                Type::Primitive(PrimitiveType::Long),
                true,
            )),
            Arc::new(NestedField::new(
                2,
                "name",
                Type::Primitive(PrimitiveType::String),
                false,
            )),
        ])
        .build()?;
    let order = SortOrder {
        order_id: 9,
        fields: vec![SortField {
            source_id: 2,
            source_ids: vec![],
            transform: Transform::Identity,
            direction: SortDirection::Ascending,
            null_order: NullOrder::First,
        }],
    };
    let (metadata, _) = apply_table_updates(
        Some((&base, V1)),
        &[
            TableUpdate::AddSchema {
                schema: Box::new(schema),
            },
            TableUpdate::SetCurrentSchema { schema_id: -1 },
            TableUpdate::AddSortOrder { sort_order: order },
            TableUpdate::SetDefaultSortOrder { sort_order_id: -1 },
            TableUpdate::AddSnapshot {
                snapshot: snapshot(10, 1)?,
            },
            set_ref(MAIN_BRANCH, 10, branch()),
        ],
    )?;
    assert_eq!(metadata.current_schema_id, 1);
    assert_eq!(metadata.last_column_id, 2);
    assert_eq!(metadata.default_sort_order_id, Some(1));
    assert_eq!(metadata.current_snapshot_id, Some(10));
    assert_eq!(metadata.last_sequence_number, 1);
    assert_eq!(metadata.snapshot_log.len(), 1);
    assert_eq!(metadata.metadata_log.len(), 1);
    assert_eq!(metadata.metadata_log[0].metadata_file, V1);
    assert_eq!(metadata.metadata_log[0].timestamp_ms, base.last_updated_ms);
    assert!(metadata.last_updated_ms > base.last_updated_ms);
    for updates in [
        vec![TableUpdate::SetCurrentSchema { schema_id: -1 }],
        vec![TableUpdate::SetDefaultSpec { spec_id: 7 }],
        vec![set_ref(MAIN_BRANCH, 99, branch())],
        vec![TableUpdate::UpgradeFormatVersion {
            format_version: FormatVersion::V1,
        }],
        vec![TableUpdate::RemoveSchemas {
            schema_ids: vec![base.current_schema_id],
        }],
    ] {
        assert!(apply_table_updates(Some((&base, V1)), &updates).is_err());
    }
    Ok(())
}

#[test]
fn a_catalog_commit_keeps_the_configured_number_of_previous_files()
-> Result<(), Box<dyn std::error::Error>> {
    let (mut metadata, removed) = apply_table_updates(None, &created()?.updates)?;
    assert!(removed.is_empty());
    let set_max = TableUpdate::SetProperties {
        updates: HashMap::from([(METADATA_PREVIOUS_VERSIONS_MAX.to_string(), "2".to_string())]),
    };
    let mut dropped = Vec::new();
    for version in 1..=4 {
        let location = format!("file:///warehouse/db/t/metadata/v{version}.metadata.json");
        let (next, removed) =
            apply_table_updates(Some((&metadata, &location)), std::slice::from_ref(&set_max))?;
        dropped.extend(removed.into_iter().map(|entry| entry.metadata_file));
        metadata = next;
    }
    assert_eq!(
        metadata
            .metadata_log
            .iter()
            .map(|entry| entry.metadata_file.as_str())
            .collect::<Vec<_>>(),
        [
            "file:///warehouse/db/t/metadata/v3.metadata.json",
            "file:///warehouse/db/t/metadata/v4.metadata.json"
        ]
    );
    assert_eq!(
        dropped,
        [
            "file:///warehouse/db/t/metadata/v1.metadata.json",
            "file:///warehouse/db/t/metadata/v2.metadata.json"
        ]
    );
    Ok(())
}

#[test]
fn removed_snapshots_take_their_references_and_history() -> Result<(), Box<dyn std::error::Error>> {
    let (base, _) = apply_table_updates(None, &created()?.updates)?;
    let (two, _) = apply_table_updates(
        Some((&base, V1)),
        &[
            TableUpdate::AddSnapshot {
                snapshot: snapshot(10, 1)?,
            },
            set_ref(MAIN_BRANCH, 10, branch()),
            TableUpdate::AddSnapshot {
                snapshot: snapshot(11, 2)?,
            },
            set_ref(MAIN_BRANCH, 11, branch()),
            set_ref(
                "tag",
                10,
                SnapshotRetention::Tag {
                    max_ref_age_ms: None,
                },
            ),
        ],
    )?;
    let (expired, _) = apply_table_updates(
        Some((&two, V1)),
        &[TableUpdate::RemoveSnapshots {
            snapshot_ids: vec![10],
        }],
    )?;
    let ids = |metadata: &TableMetadata| {
        metadata
            .snapshots
            .iter()
            .map(Snapshot::snapshot_id)
            .collect::<Vec<_>>()
    };
    assert_eq!(ids(&expired), [11]);
    assert!(!expired.refs.contains_key("tag"));
    assert_eq!(expired.current_snapshot_id, Some(11));
    assert_eq!(
        expired
            .snapshot_log
            .iter()
            .map(|entry| entry.snapshot_id)
            .collect::<Vec<_>>(),
        [11]
    );
    let (unpublished, _) = apply_table_updates(
        Some((&expired, V1)),
        &[TableUpdate::RemoveSnapshotRef {
            ref_name: MAIN_BRANCH.to_string(),
        }],
    )?;
    assert!(unpublished.current_snapshot().is_none());
    check_requirements(
        Some(&unpublished),
        &[TableRequirement::RefSnapshotIdMatch {
            r#ref: MAIN_BRANCH.to_string(),
            snapshot_id: None,
        }],
    )?;
    Ok(())
}

#[tokio::test]
async fn hadoop_publication_checks_other_encodings_and_preserves_competitors() -> Result<()> {
    let url = Url::parse("file:///warehouse/db/t/").map_err(external_error)?;
    for (codec, other) in [
        ("none", "v7.gz.metadata.json"),
        ("none", "v7.metadata.json.gz"),
        ("gzip", "v7.metadata.json"),
    ] {
        let store = StoreContext::new(Arc::new(object_store::memory::InMemory::new()), &url)?;
        let competitor = Path::from("metadata").join(other);
        store.prefixed.put(&competitor, "other".into()).await?;
        let mut base = metadata(&[]);
        base.properties
            .insert("write.metadata.compression-codec".into(), codec.into());
        let file = MetadataFileCommit::prepare(&url, &base, 7, MetadataFileStyle::Hadoop)?;
        assert_ne!(file.path, competitor);
        assert_eq!(file.write(&store).await?, MetadataWriteOutcome::Conflict);
        assert_eq!(
            store.prefixed.get(&competitor).await?.bytes().await?,
            "other"
        );
        assert!(matches!(
            store.prefixed.head(&file.path).await,
            Err(object_store::Error::NotFound { .. })
        ));
        store.prefixed.delete(&competitor).await?;
        assert_eq!(file.write(&store).await?, MetadataWriteOutcome::Written);
        // An uncertain upload may observe its own bytes on retry.
        assert_eq!(file.write(&store).await?, MetadataWriteOutcome::Written);
    }
    Ok(())
}

#[tokio::test]
async fn only_hadoop_catalogs_ignore_unrelated_uuid_files() -> Result<()> {
    let url = Url::parse("file:///warehouse/db/t/").map_err(external_error)?;
    let store = StoreContext::new(Arc::new(object_store::memory::InMemory::new()), &url)?;
    let alternate = Path::from("metadata/00007-other.metadata.json");
    store.prefixed.put(&alternate, "other".into()).await?;
    let base = metadata(&[]);
    let path = MetadataFileCommit::prepare(&url, &base, 7, MetadataFileStyle::Versioned)?;
    assert_eq!(path.write(&store).await?, MetadataWriteOutcome::Conflict);
    let hadoop = MetadataFileCommit::prepare(&url, &base, 7, MetadataFileStyle::Hadoop)?;
    assert_eq!(hadoop.json.as_ptr(), hadoop.bytes.as_ptr());
    assert_eq!(hadoop.write(&store).await?, MetadataWriteOutcome::Written);
    assert_eq!(
        store.prefixed.get(&alternate).await?.bytes().await?,
        "other"
    );
    Ok(())
}
