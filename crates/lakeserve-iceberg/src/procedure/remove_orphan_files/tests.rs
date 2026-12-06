use std::collections::BTreeSet;

use chrono::{TimeZone, Utc};
use object_store::PutPayload;

use super::*;
use crate::procedure::expire_snapshots::tests::files::{TABLE, Table, data, with_snapshots};
use crate::spec::DataContentType;

const METADATA_FILE: &str = "t/metadata/v2.metadata.json";

/// Puts an object that nothing names at `key` of the table's bucket.
async fn put(table: &Table, key: &str) {
    let path = Path::parse(key).expect("key");
    table
        .store
        .put(&path, PutPayload::from_static(b"file"))
        .await
        .expect("put");
}

/// The keys of the objects in the table's location that are orphans to metadata with
/// snapshot 1, whatever their age.
async fn orphans(table: &Table) -> BTreeSet<String> {
    let mut metadata = with_snapshots(&[1]);
    metadata.metadata_log = vec![crate::spec::MetadataLog {
        metadata_file: format!("{TABLE}/metadata/v1.metadata.json"),
        timestamp_ms: 1,
    }];
    let files = Arc::new(TableFiles::new(&table.ctx, &table.url, &metadata, None).expect("files"));
    let cutoff = Utc::now().timestamp_millis() + DAY_MS;
    let mut orphans = Orphans::list(&files, &metadata, files.prefix(), cutoff, Identity::Object)
        .await
        .expect("listing");
    Named::default()
        .remove_from(&mut orphans, &files, METADATA_FILE, &metadata)
        .await
        .expect("metadata");
    orphans
        .into_objects()
        .into_iter()
        .map(|object| object.location.to_string())
        .collect()
}

#[tokio::test]
async fn files_are_matched_to_the_metadata_whoever_escaped_their_names() {
    let table = Table::new();
    let named = [
        (DataContentType::Data, data("first")),
        // The metadata escapes a name that the store holds as it is, and the other way round.
        (DataContentType::Data, data("p=x%20y/escaped")),
        (DataContentType::Data, data("p=a:b/plain")),
        (DataContentType::Data, data("p=c%3Ad/same")),
        (
            DataContentType::Data,
            data("scheme").replacen("s3:", "s3a:", 1),
        ),
        (DataContentType::Data, "data/relative.parquet".to_string()),
    ];
    let manifest = table.manifest("one", &named).await;
    table.snapshot(1, &[&manifest]).await;
    for key in [
        "t/data/first.parquet",
        "t/data/p=x y/escaped.parquet",
        "t/data/p=a%3Ab/plain.parquet",
        "t/data/p=c%3Ad/same.parquet",
        "t/data/scheme.parquet",
        "t/data/relative.parquet",
        METADATA_FILE,
        "t/metadata/v1.metadata.json",
        "t/metadata/version-hint.text",
        // Hidden, as Iceberg hides them.
        "t/data/_temporary/part.parquet",
        "t/.staging/part.parquet",
        // Two objects that one name in the metadata could be.
        "t/data/twice a.parquet",
        "t/data/twice%20a.parquet",
        // Another table's.
        "t2/data/first.parquet",
    ] {
        put(&table, key).await;
    }
    assert_eq!(orphans(&table).await, BTreeSet::new());

    for key in [
        "t/data/orphan.parquet",
        "t/data/p=x y/orphan.parquet",
        "t/metadata/v0.metadata.json",
        "t/metadata/snap-9.avro",
        "t/first.parquet",
    ] {
        put(&table, key).await;
    }
    assert_eq!(
        orphans(&table).await,
        BTreeSet::from([
            "t/data/orphan.parquet".to_string(),
            "t/data/p=x y/orphan.parquet".to_string(),
            "t/first.parquet".to_string(),
            "t/metadata/snap-9.avro".to_string(),
            "t/metadata/v0.metadata.json".to_string(),
        ])
    );
}

#[tokio::test]
async fn nothing_is_an_orphan_unless_the_metadata_can_be_read() {
    let table = Table::new();
    let manifest = table
        .manifest("one", &[(DataContentType::Data, data("first"))])
        .await;
    table.snapshot(1, &[&manifest]).await;
    put(&table, "t/data/first.parquet").await;
    put(&table, "t/data/orphan.parquet").await;
    table
        .put(
            &format!("{TABLE}/metadata/one.avro"),
            b"not a manifest".to_vec(),
        )
        .await;
    let metadata = with_snapshots(&[1]);
    let files = Arc::new(TableFiles::new(&table.ctx, &table.url, &metadata, None).expect("files"));
    let cutoff = Utc::now().timestamp_millis() + DAY_MS;
    let mut orphans = Orphans::list(&files, &metadata, files.prefix(), cutoff, Identity::Object)
        .await
        .expect("listing");
    let read = Named::default()
        .remove_from(&mut orphans, &files, METADATA_FILE, &metadata)
        .await;
    assert!(read.is_err());
}

#[tokio::test]
async fn files_modified_at_or_after_the_cutoff_are_not_candidates() {
    let table = Table::new();
    put(&table, "t/data/orphan.parquet").await;
    let metadata = with_snapshots(&[]);
    let files = Arc::new(TableFiles::new(&table.ctx, &table.url, &metadata, None).expect("files"));
    let modified = table
        .store
        .head(&Path::from("t/data/orphan.parquet"))
        .await
        .expect("object")
        .last_modified
        .timestamp_millis();
    for (cutoff, candidates) in [(modified, 0), (modified + 1, 1)] {
        let orphans = Orphans::list(&files, &metadata, files.prefix(), cutoff, Identity::Object)
            .await
            .expect("listing");
        assert_eq!(orphans.objects.len(), candidates, "{cutoff}");
    }
}

#[test]
fn only_a_directory_of_the_table_or_of_its_data_is_listed() {
    let table = Table::new();
    let mut metadata = with_snapshots(&[]);
    let files = TableFiles::new(&table.ctx, &table.url, &metadata, None).expect("files");
    let scan = |metadata: &TableMetadata, location: Option<&str>| {
        scan_location(&files, &table.url, metadata, location).map(|path| path.to_string())
    };
    assert_eq!(scan(&metadata, None).expect("table"), "t");
    assert_eq!(
        scan(&metadata, Some("s3://bucket/t/data/p=1")).expect("in the table"),
        "t/data/p=1"
    );
    assert_eq!(scan(&metadata, Some("s3a://bucket/t")).expect("alias"), "t");
    for outside in [
        "s3://bucket/t2",
        "s3://bucket/",
        "s3://bucket/data",
        "s3://other/t/data",
        "s3://bucket/elsewhere",
    ] {
        assert!(scan(&metadata, Some(outside)).is_err(), "{outside}");
    }
    metadata
        .properties
        .insert("write.data.path".into(), "s3://bucket/elsewhere".into());
    assert_eq!(
        scan(&metadata, Some("s3://bucket/elsewhere/p=1")).expect("data location"),
        "elsewhere/p=1"
    );
    assert!(scan(&metadata, Some("s3://bucket/elsewhere2")).is_err());
}

#[test]
fn an_object_written_again_since_it_was_listed_is_another_object() {
    let object = |seconds: i64, nanos: u32, size: u64, e_tag: Option<&str>| ObjectMeta {
        location: Path::from("t/data/a.parquet"),
        last_modified: Utc.timestamp_opt(seconds, nanos).single().expect("time"),
        size,
        e_tag: e_tag.map(str::to_string),
        version: None,
    };
    let listed = object(100, 500, 10, Some("\"tag\""));
    assert!(same_listed_object(&listed, &listed));
    // A check that gives the time to the second and the tag without its quotes.
    assert!(same_listed_object(
        &listed,
        &object(100, 0, 10, Some("tag"))
    ));
    assert!(!same_listed_object(
        &listed,
        &object(101, 0, 10, Some("tag"))
    ));
    assert!(!same_listed_object(
        &listed,
        &object(100, 500, 11, Some("tag"))
    ));
    assert!(!same_listed_object(
        &listed,
        &object(100, 500, 10, Some("other"))
    ));
    assert!(!same_listed_object(
        &listed,
        &object(100, 600, 10, Some("tag"))
    ));
}
