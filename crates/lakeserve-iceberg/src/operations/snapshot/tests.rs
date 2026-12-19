use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

use futures::TryStreamExt;
use futures::stream::BoxStream;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult,
};

use super::*;
use crate::operations::CommitStatement;
use crate::spec::manifest::{ManifestMetadata, ManifestWriterBuilder};
use crate::spec::types::values::{Literal, PrimitiveLiteral};
use crate::spec::types::{NestedField, PrimitiveType, Type};
use crate::spec::{DataContentType, DataFileFormat, Transform};

#[test]
fn retained_summaries_are_recovered_from_original_manifest_metadata() {
    futures::executor::block_on(async {
        for partitioned in [false, true] {
            let table_url = url::Url::parse("file:///tmp/iceberg-summary-recovery/").expect("URL");
            let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
            let store_ctx = StoreContext::new(store, &table_url).expect("store");
            let schema = Schema::builder()
                .with_fields([Arc::new(NestedField::optional(
                    1,
                    "historical",
                    Type::Primitive(PrimitiveType::Long),
                ))])
                .build()
                .expect("historical schema");
            let builder = PartitionSpec::builder().with_spec_id(9);
            let partition_spec = if partitioned {
                builder
                    .add_field(1, "historical", Transform::Identity)
                    .build()
            } else {
                builder.build()
            };
            let metadata = ManifestMetadata::new(
                Arc::new(schema),
                0,
                partition_spec,
                FormatVersion::V1,
                ManifestContentType::Data,
            );
            let mut writer = ManifestWriterBuilder::new(Some(7), None, metadata).build();
            for (index, value) in [Some(10), None, Some(20)].into_iter().enumerate() {
                let mut file = data_file(&format!("data-{index}.parquet"), 1);
                file.partition_spec_id = 9;
                if partitioned {
                    file.partition =
                        vec![value.map(|value| Literal::Primitive(PrimitiveLiteral::Long(value)))];
                }
                writer.add(file);
            }
            let bytes = writer.to_avro_bytes_v2().expect("historical manifest");
            let mut retained = writer
                .into_manifest_file("metadata/original.avro".into(), 0, 7)
                .expect("list entry");
            retained.partitions = None;
            assert!(manifest_counts_are_complete(&retained));
            let path = Path::from("metadata/original.avro");
            store_ctx
                .prefixed
                .put(&path, Bytes::from(bytes.clone()).into())
                .await
                .expect("write manifest");
            populate_retained_manifest_counts(&store_ctx, &mut retained)
                .await
                .expect("recover summary despite complete counts");
            let summaries = retained.partitions.as_ref().expect("recovered summaries");
            if partitioned {
                assert_eq!(summaries.len(), 1);
                assert!(summaries[0].contains_null);
                assert_eq!(summaries[0].contains_nan, Some(false));
                assert_eq!(
                    summaries[0].lower_bound_bytes.as_deref(),
                    Some(10_i64.to_le_bytes().as_slice())
                );
                assert_eq!(
                    summaries[0].upper_bound_bytes.as_deref(),
                    Some(20_i64.to_le_bytes().as_slice())
                );
            } else {
                assert!(summaries.is_empty());
            }
            let original_summary = retained.partitions.clone();
            retained.added_rows_count = None;
            populate_retained_manifest_counts(&store_ctx, &mut retained)
                .await
                .expect("recover counts without replacing summary");
            assert_eq!(retained.added_rows_count, Some(3));
            assert_eq!(retained.partitions, original_summary);
            assert_eq!(
                store_ctx
                    .prefixed
                    .get(&path)
                    .await
                    .expect("original manifest")
                    .bytes()
                    .await
                    .expect("bytes")
                    .as_ref(),
                bytes.as_slice()
            );

            retained.partitions = None;
            store_ctx
                .prefixed
                .put(&path, Bytes::from_static(b"invalid manifest").into())
                .await
                .expect("replace fixture");
            assert!(
                populate_retained_manifest_counts(&store_ctx, &mut retained)
                    .await
                    .is_err()
            );
            store_ctx
                .prefixed
                .delete(&path)
                .await
                .expect("remove fixture");
            assert!(
                populate_retained_manifest_counts(&store_ctx, &mut retained)
                    .await
                    .is_err()
            );
        }
    });
}

#[test]
fn copy_on_write_classification_preserves_explicit_overwrite_modes() {
    for (kind, added, removed, dynamic, expected) in [
        (
            SnapshotUpdateKind::RowLevelRewrite,
            1,
            0,
            false,
            Operation::Append,
        ),
        (
            SnapshotUpdateKind::RowLevelRewrite,
            1,
            1,
            false,
            Operation::Overwrite,
        ),
        (
            SnapshotUpdateKind::RowLevelRewrite,
            0,
            1,
            false,
            Operation::Delete,
        ),
        (
            SnapshotUpdateKind::CopyOnWrite,
            1,
            0,
            false,
            Operation::Overwrite,
        ),
        (
            SnapshotUpdateKind::CopyOnWrite,
            0,
            1,
            false,
            Operation::Delete,
        ),
        (
            SnapshotUpdateKind::CopyOnWrite,
            1,
            0,
            true,
            Operation::Overwrite,
        ),
        (
            SnapshotUpdateKind::FullOverwrite,
            1,
            0,
            false,
            Operation::Overwrite,
        ),
    ] {
        for operation in [
            None,
            Some(IcebergOperation::Insert),
            Some(IcebergOperation::Update),
            Some(IcebergOperation::Delete),
            Some(IcebergOperation::Merge),
        ] {
            assert_eq!(
                kind.summary_operation(
                    SnapshotChanges {
                        added_data_files: added,
                        added_delete_files: 0,
                        removed_data_files: removed,
                        dynamic_partition_overwrite: dynamic,
                    },
                    operation,
                ),
                expected
            );
        }
    }
}

#[test]
fn empty_row_level_rewrite_requires_command_identity() {
    for (operation, row_level_expected) in [
        (None, Operation::Delete),
        (Some(IcebergOperation::Insert), Operation::Delete),
        (Some(IcebergOperation::Update), Operation::Overwrite),
        (Some(IcebergOperation::Delete), Operation::Overwrite),
        (Some(IcebergOperation::Merge), Operation::Overwrite),
    ] {
        for (kind, expected) in [
            (SnapshotUpdateKind::RowLevelRewrite, row_level_expected),
            (SnapshotUpdateKind::CopyOnWrite, Operation::Delete),
            (SnapshotUpdateKind::FastAppend, Operation::Append),
            (SnapshotUpdateKind::FullOverwrite, Operation::Overwrite),
            (SnapshotUpdateKind::RowDelta, Operation::Overwrite),
            (SnapshotUpdateKind::Truncate, Operation::Delete),
        ] {
            assert_eq!(
                kind.summary_operation(
                    SnapshotChanges {
                        added_data_files: 0,
                        added_delete_files: 0,
                        removed_data_files: 0,
                        dynamic_partition_overwrite: false,
                    },
                    operation,
                ),
                expected
            );
        }
        assert_eq!(
            SnapshotUpdateKind::RowLevelRewrite.summary_operation(
                SnapshotChanges {
                    added_data_files: 0,
                    added_delete_files: 1,
                    removed_data_files: 0,
                    dynamic_partition_overwrite: false,
                },
                operation,
            ),
            Operation::Delete
        );
    }
}

#[derive(Debug)]
struct ManifestListRejectingStore {
    memory_store: Arc<object_store::memory::InMemory>,
}

impl std::fmt::Display for ManifestListRejectingStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "ManifestListRejectingStore")
    }
}

#[async_trait::async_trait]
impl ObjectStore for ManifestListRejectingStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        if location.as_ref().contains("/metadata/snap-") {
            return Err(object_store::Error::Generic {
                store: "fail-manifest-list",
                source: Box::new(std::io::Error::other("injected manifest-list failure")),
            });
        }
        self.memory_store.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.memory_store.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        self.memory_store.get_opts(location, options).await
    }

    async fn get_ranges(
        &self,
        location: &Path,
        ranges: &[Range<u64>],
    ) -> object_store::Result<Vec<Bytes>> {
        self.memory_store.get_ranges(location, ranges).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.memory_store.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.memory_store.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.memory_store.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.memory_store.copy_opts(from, to, options).await
    }
}

fn nullable_manifest_list_bytes(manifest_path: &str, manifest_length: i64) -> Vec<u8> {
    #[derive(serde::Serialize)]
    struct NullableManifestCounts<'a> {
        manifest_path: &'a str,
        manifest_length: i64,
        partition_spec_id: i32,
        added_snapshot_id: i64,
        added_data_files_count: Option<i32>,
        existing_data_files_count: Option<i32>,
        deleted_data_files_count: Option<i32>,
        added_rows_count: Option<i64>,
        existing_rows_count: Option<i64>,
        deleted_rows_count: Option<i64>,
    }

    let schema = apache_avro::Schema::parse_str(
        r#"{
              "type": "record",
              "name": "manifest_file",
              "fields": [
                {"name": "manifest_path", "type": "string"},
                {"name": "manifest_length", "type": "long"},
                {"name": "partition_spec_id", "type": "int"},
                {"name": "added_snapshot_id", "type": "long"},
                {"name": "added_data_files_count", "type": ["null", "int"], "default": null},
                {"name": "existing_data_files_count", "type": ["null", "int"], "default": null},
                {"name": "deleted_data_files_count", "type": ["null", "int"], "default": null},
                {"name": "added_rows_count", "type": ["null", "long"], "default": null},
                {"name": "existing_rows_count", "type": ["null", "long"], "default": null},
                {"name": "deleted_rows_count", "type": ["null", "long"], "default": null}
              ]
            }"#,
    )
    .expect("nullable manifest list schema");
    let mut writer =
        apache_avro::Writer::new(&schema, Vec::new()).expect("nullable manifest list writer");
    writer
        .append_ser(NullableManifestCounts {
            manifest_path,
            manifest_length,
            partition_spec_id: 2,
            added_snapshot_id: 7,
            added_data_files_count: None,
            existing_data_files_count: None,
            deleted_data_files_count: None,
            added_rows_count: None,
            existing_rows_count: None,
            deleted_rows_count: None,
        })
        .expect("nullable manifest list entry");
    writer.into_inner().expect("nullable manifest list bytes")
}

#[tokio::test]
async fn a_committed_snapshot_is_cached_for_the_scans_and_the_commit_after_it() {
    use crate::cache::IcebergMetadataCacheOptions;

    check_commit_cache(IcebergMetadataCacheOptions::default(), 0, FormatVersion::V2).await;
    check_commit_cache(IcebergMetadataCacheOptions::default(), 0, FormatVersion::V3).await;
    check_commit_cache(
        IcebergMetadataCacheOptions {
            manifest_prefetch: true,
            ..Default::default()
        },
        1,
        FormatVersion::V2,
    )
    .await;
}

async fn check_commit_cache(
    options: crate::cache::IcebergMetadataCacheOptions,
    expected_manifests: u64,
    version: FormatVersion,
) {
    let table_url = url::Url::parse("file:///tmp/iceberg-commit-cache/").expect("table URL");
    let memory_store = Arc::new(object_store::memory::InMemory::new());
    let store: Arc<dyn ObjectStore> = memory_store.clone();
    let store_ctx = StoreContext::new(store, &table_url).expect("store context");
    let ts = NestedField::optional(1, "ts", Type::Primitive(PrimitiveType::Timestamp));
    let history = [Schema::builder()
        .with_fields([
            ts.clone().into(),
            NestedField::optional(2, "dropped", Type::Primitive(PrimitiveType::Timestamp)).into(),
        ])
        .build()
        .expect("old schema")];
    let schema = Schema::builder()
        .with_schema_id(1)
        .with_fields([ts.into()])
        .build()
        .expect("schema");
    let promotions = DatePromotions::for_scan(version, &schema, &history);
    let partition_spec = PartitionSpec::builder().with_spec_id(0).build();
    let metadata = ManifestMetadata::new(
        Arc::new(schema),
        1,
        partition_spec.clone(),
        version,
        ManifestContentType::Data,
    );
    let cache = Arc::new(crate::cache::IcebergMetadataCache::new(&options));
    let data_file = |path: &str| {
        let mut file = delete_file(path, 0);
        file.content = DataContentType::Data;
        file.referenced_data_file = None;
        file
    };
    let commit = |transaction: Transaction, path: &'static str, bootstrap: bool| {
        let history = &history;
        let (store_ctx, metadata, partition_spec, cache) = (
            store_ctx.clone(),
            metadata.clone(),
            partition_spec.clone(),
            Arc::clone(&cache),
        );
        async move {
            let mut statement = CommitStatement::new(transaction.snapshot().snapshot_id() + 1)
                .with_metadata_cache(Some(cache));
            let prepared = SnapshotProducer::new(
                &transaction,
                vec![data_file(path)],
                Some(store_ctx),
                Some(metadata),
            )
            .with_row_lineage_start_row_id(
                (version == FormatVersion::V3).then_some(i64::from(!bootstrap)),
            )
            .with_bootstrap(bootstrap)
            .with_partition_specs(vec![partition_spec])
            .with_schema_history(history)
            .prepare(SnapshotUpdateKind::FastAppend, &mut statement)
            .await
            .expect("prepared snapshot");
            let snapshot = prepared
                .action_commit()
                .updates()
                .iter()
                .find_map(|update| match update {
                    TableUpdate::AddSnapshot { snapshot } => Some(snapshot.clone()),
                    _ => None,
                })
                .expect("added snapshot");
            prepared.commit_succeeded(&mut statement).await;
            snapshot
        }
    };
    let parent = SnapshotBuilder::new()
        .with_snapshot_id(0)
        .with_sequence_number(0)
        .with_manifest_list(String::new())
        .with_summary(crate::spec::snapshots::Summary::new(Operation::Append))
        .build()
        .expect("parent snapshot");
    let first = commit(
        Transaction::new(table_url.to_string(), parent, 0),
        "file:///tmp/iceberg-commit-cache/first.parquet",
        true,
    )
    .await;

    for _ in 0..1000 {
        cache.snapshots.run_pending_tasks().await;
        cache.manifests.run_pending_tasks().await;
        if cache.snapshot_entries() != 0 && cache.manifests.entry_count() == expected_manifests {
            break;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    assert_eq!(cache.snapshot_entries(), 1);
    let cached = cached_manifest_list(&cache, &table_url, first.manifest_list(), promotions)
        .await
        .expect("the committed manifest list is cached");
    let stored =
        crate::io::load_manifest_list_with_version(&store_ctx, first.manifest_list(), version)
            .await
            .expect("stored manifest list");
    assert_eq!(cached.entries(), stored.entries());
    assert_eq!(cache.manifests.entry_count(), expected_manifests);

    // The next commit reads its parent's manifest list from the cache, not from the store.
    let (list_store, list_path) = store_ctx.resolve(first.manifest_list()).expect("path");
    list_store
        .delete(&list_path)
        .await
        .expect("deleted manifest list");
    let second = commit(
        Transaction::new(table_url.to_string(), first, 1),
        "file:///tmp/iceberg-commit-cache/second.parquet",
        false,
    )
    .await;
    assert_eq!(second.parent_snapshot_id(), Some(1));
    assert_eq!(second.snapshot_id(), 2);
    let second_list =
        crate::io::load_manifest_list_with_version(&store_ctx, second.manifest_list(), version)
            .await
            .expect("second manifest list");
    assert_eq!(second_list.entries().len(), 2);
}

fn delete_file(path: &str, partition_spec_id: i32) -> DataFile {
    DataFile {
        content: DataContentType::PositionDeletes,
        file_path: path.to_string(),
        file_format: DataFileFormat::Parquet,
        partition: vec![],
        record_count: 1,
        file_size_in_bytes: 1,
        column_sizes: HashMap::new(),
        value_counts: HashMap::new(),
        null_value_counts: HashMap::new(),
        nan_value_counts: HashMap::new(),
        lower_bounds: HashMap::new(),
        upper_bounds: HashMap::new(),
        block_size_in_bytes: None,
        key_metadata: None,
        split_offsets: vec![],
        equality_ids: vec![],
        sort_order_id: None,
        first_row_id: None,
        partition_spec_id,
        referenced_data_file: Some("data.parquet".to_string()),
        content_offset: None,
        content_size_in_bytes: None,
        text_index: None,
    }
}

fn data_file(path: &str, record_count: u64) -> DataFile {
    let mut file = delete_file(path, 0);
    file.content = DataContentType::Data;
    file.record_count = record_count;
    file.referenced_data_file = None;
    file
}

#[test]
fn correctness_manifest_min_sequence_uses_live_entries() {
    let schema = Schema::builder().build().expect("schema");
    let metadata = ManifestMetadata::new(
        Arc::new(schema),
        0,
        PartitionSpec::unpartitioned_spec(),
        FormatVersion::V2,
        ManifestContentType::Deletes,
    );
    let mut writer = ManifestWriterBuilder::new(Some(9), None, metadata).build();
    writer
        .add_deleted_entry(ManifestEntry::new(
            ManifestStatus::Existing,
            Some(1),
            Some(1),
            Some(1),
            delete_file("delete/old.puffin", 0),
        ))
        .expect("deleted entry");
    writer
        .add_existing_entry(ManifestEntry::new(
            ManifestStatus::Existing,
            Some(5),
            Some(5),
            Some(5),
            delete_file("delete/live.puffin", 0),
        ))
        .expect("existing entry");

    let manifest_file = writer
        .into_manifest_file("manifest.avro".to_string(), 6, 9)
        .expect("manifest file");
    assert_eq!(manifest_file.content, ManifestContentType::Deletes);
    assert_eq!(manifest_file.min_sequence_number, 5);
}

#[tokio::test]
async fn partition_replacement_preserves_other_blobs_in_shared_puffin_file() {
    let table_url = url::Url::parse("file:///table/").expect("table URL");
    let store: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let store_ctx = StoreContext::new(store, &table_url).expect("store context");
    let metadata = ManifestMetadata::new(
        Arc::new(Schema::builder().build().expect("schema")),
        0,
        PartitionSpec::unpartitioned_spec(),
        FormatVersion::V3,
        ManifestContentType::Deletes,
    );
    let mut removed = delete_file("delete/shared.puffin", 0);
    removed.file_format = DataFileFormat::Puffin;
    removed.file_size_in_bytes = 256;
    removed.content_offset = Some(4);
    removed.content_size_in_bytes = Some(64);
    let mut retained = removed.clone();
    retained.content_offset = Some(68);
    retained.referenced_data_file = Some("other.parquet".to_string());
    let mut writer = ManifestWriterBuilder::new(Some(10), None, metadata.clone()).build();
    writer.add(removed.clone());
    writer.add(retained);
    let bytes = writer.to_avro_bytes_v2().expect("manifest bytes");
    let mut parent = writer
        .into_manifest_file("metadata/deletes.avro".to_string(), 1, 10)
        .expect("manifest file");
    parent.manifest_length = bytes.len() as i64;
    store_ctx
        .prefixed
        .put(&ObjectPath::from("metadata/deletes.avro"), bytes.into())
        .await
        .expect("write parent");
    let snapshot = SnapshotBuilder::new()
        .with_snapshot_id(10)
        .with_sequence_number(1)
        .with_manifest_list("metadata/list.avro")
        .with_summary(crate::spec::snapshots::Summary::new(Operation::Overwrite))
        .build()
        .expect("snapshot");
    let transaction = Transaction::new(table_url.to_string(), snapshot, 1);
    let producer = SnapshotProducer::new(
        &transaction,
        vec![],
        Some(store_ctx.clone()),
        Some(metadata),
    )
    .with_removed_delete_files(vec![removed]);
    let mut statement = super::super::CommitStatement::new(11);
    let removal = super::super::manifests::Removal {
        data_paths: &HashSet::new(),
        delete_files: producer
            .removed_delete_files
            .iter()
            .map(|file| (file.file_path.as_str(), file.content_offset))
            .collect(),
        all_data: false,
        all_deletes: false,
        replaced_vectors: HashSet::new(),
    };
    let filtered = producer
        .filter_manifests(&store_ctx, &mut statement, &[parent], &removal)
        .await
        .expect("rewrite deletes");
    let removed = filtered[0].removed.summary(Operation::Overwrite, None);
    assert_eq!(removed.additional_properties["removed-dvs"], "1");
    assert_eq!(
        removed.additional_properties["removed-position-deletes"],
        "1"
    );
    let location = filtered[0].rewritten.as_ref().expect("rewritten manifest");
    let manifests = vec![
        statement
            .pending(location)
            .expect("pending manifest")
            .stamped(2),
    ];
    statement
        .upload(&store_ctx, &manifests, vec![])
        .await
        .expect("upload rewritten manifest");
    let manifest = crate::io::load_manifest(&store_ctx, &manifests[0].manifest_path)
        .await
        .expect("rewritten manifest");
    let entries = manifest.entries();
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[0].data_file.content_offset, Some(4));
    assert_eq!(entries[0].status, ManifestStatus::Deleted);
    assert_eq!(entries[1].data_file.content_offset, Some(68));
    assert_eq!(entries[1].status, ManifestStatus::Existing);
}

#[test]
fn targeted_rewrite_rejects_a_removal_path_missing_from_parent() {
    futures::executor::block_on(async {
        let table_url = url::Url::parse("file:///tmp/iceberg-missing-removal/").expect("table URL");
        let store: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::memory::InMemory::new());
        let store_ctx = StoreContext::new(store, &table_url).expect("store context");
        let parent_snapshot = SnapshotBuilder::new()
            .with_snapshot_id(10)
            .with_sequence_number(1)
            .with_manifest_list("")
            .with_summary(crate::spec::snapshots::Summary::new(Operation::Append))
            .build()
            .expect("parent snapshot");
        let transaction = Transaction::new(table_url.to_string(), parent_snapshot, 1);
        let error = SnapshotProducer::new(&transaction, vec![], Some(store_ctx), None)
            .with_removed_data_file_paths(vec!["data/missing.parquet".to_string()])
            .commit(SnapshotUpdateKind::CopyOnWrite)
            .await
            .err()
            .expect("missing removal path must fail");
        assert!(error.contains("data/missing.parquet"));
    });
}

#[test]
fn targeted_rewrite_marks_removed_files_and_reuses_unaffected_manifests() {
    futures::executor::block_on(async {
        let table_url =
            url::Url::parse("file:///tmp/iceberg-targeted-rewrite/").expect("table URL");
        let store: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::memory::InMemory::new());
        let store_ctx = StoreContext::new(store, &table_url).expect("store context");
        let schema = Schema::builder().build().expect("schema");
        let partition_spec = PartitionSpec::builder().with_spec_id(0).build();
        let manifest_metadata = ManifestMetadata::new(
            Arc::new(schema.clone()),
            0,
            partition_spec.clone(),
            FormatVersion::V2,
            ManifestContentType::Data,
        );
        let parent_snapshot_id = 10;
        let parent_sequence_number = 1;

        let mut affected_writer =
            ManifestWriterBuilder::new(Some(parent_snapshot_id), None, manifest_metadata.clone())
                .build();
        affected_writer.add(data_file("data/remove.parquet", 2));
        affected_writer.add(data_file("data/survivor.parquet", 3));
        let affected_bytes = affected_writer
            .to_avro_bytes_v2()
            .expect("affected manifest");
        let mut affected_file = affected_writer
            .into_manifest_file(
                "metadata/affected.avro".to_string(),
                parent_sequence_number,
                parent_snapshot_id,
            )
            .expect("affected manifest file");
        affected_file.manifest_length = affected_bytes.len() as i64;
        store_ctx
            .prefixed
            .put(
                &ObjectPath::from("metadata/affected.avro"),
                object_store::PutPayload::from(Bytes::from(affected_bytes)),
            )
            .await
            .expect("write affected manifest");

        let mut unaffected_writer =
            ManifestWriterBuilder::new(Some(parent_snapshot_id), None, manifest_metadata.clone())
                .build();
        unaffected_writer.add(data_file("data/unaffected.parquet", 5));
        let unaffected_bytes = unaffected_writer
            .to_avro_bytes_v2()
            .expect("unaffected manifest");
        let mut unaffected_file = unaffected_writer
            .into_manifest_file(
                "metadata/unaffected.avro".to_string(),
                parent_sequence_number,
                parent_snapshot_id,
            )
            .expect("unaffected manifest file");
        unaffected_file.manifest_length = unaffected_bytes.len() as i64;
        store_ctx
            .prefixed
            .put(
                &ObjectPath::from("metadata/unaffected.avro"),
                object_store::PutPayload::from(Bytes::from(unaffected_bytes)),
            )
            .await
            .expect("write unaffected manifest");

        let mut parent_list = ManifestListWriter::new();
        parent_list.append(affected_file);
        parent_list.append(unaffected_file);
        let parent_list_bytes = parent_list
            .to_bytes(FormatVersion::V2)
            .expect("parent manifest list");
        store_ctx
            .prefixed
            .put(
                &ObjectPath::from("metadata/parent-list.avro"),
                object_store::PutPayload::from(Bytes::from(parent_list_bytes)),
            )
            .await
            .expect("write parent manifest list");

        let parent_snapshot = SnapshotBuilder::new()
            .with_snapshot_id(parent_snapshot_id)
            .with_sequence_number(parent_sequence_number)
            .with_manifest_list("metadata/parent-list.avro")
            .with_summary(
                crate::spec::snapshots::Summary::new(Operation::Append)
                    .with_property("total-data-files", "3")
                    .with_property("total-records", "10"),
            )
            .build()
            .expect("parent snapshot");
        let transaction = Transaction::new(
            table_url.to_string(),
            parent_snapshot,
            parent_sequence_number,
        );
        let action_commit = SnapshotProducer::new(
            &transaction,
            vec![data_file("data/replacement.parquet", 1)],
            Some(store_ctx.clone()),
            Some(manifest_metadata),
        )
        .with_partition_specs(vec![partition_spec])
        .with_removed_data_file_paths(vec!["data/remove.parquet".to_string()])
        .commit(SnapshotUpdateKind::CopyOnWrite)
        .await
        .expect("targeted rewrite");

        let snapshot = action_commit
            .updates()
            .iter()
            .find_map(|update| match update {
                TableUpdate::AddSnapshot { snapshot } => Some(snapshot),
                _ => None,
            })
            .expect("new snapshot");
        assert_eq!(snapshot.summary.operation, Operation::Overwrite);
        let summary = &snapshot.summary.additional_properties;
        assert_eq!(
            summary.get("deleted-data-files").map(String::as_str),
            Some("1")
        );
        assert_eq!(
            summary.get("deleted-records").map(String::as_str),
            Some("2")
        );
        assert_eq!(
            summary.get("total-data-files").map(String::as_str),
            Some("3")
        );
        assert_eq!(summary.get("total-records").map(String::as_str), Some("9"));

        let manifest_list = crate::io::load_manifest_list(&store_ctx, snapshot.manifest_list())
            .await
            .expect("new manifest list");
        assert!(
            manifest_list
                .entries()
                .iter()
                .any(|manifest| { manifest.manifest_path == "metadata/unaffected.avro" })
        );
        let mut statuses = HashMap::new();
        for manifest_file in manifest_list.entries() {
            let manifest = crate::io::load_manifest(&store_ctx, &manifest_file.manifest_path)
                .await
                .expect("manifest");
            for entry in manifest.entries() {
                statuses.insert(entry.data_file.file_path.clone(), entry.status);
            }
        }
        assert_eq!(statuses["data/remove.parquet"], ManifestStatus::Deleted);
        assert_eq!(statuses["data/survivor.parquet"], ManifestStatus::Existing);
        assert_eq!(statuses["data/unaffected.parquet"], ManifestStatus::Added);
        assert_eq!(statuses["data/replacement.parquet"], ManifestStatus::Added);
    });
}

#[test]
fn delete_manifest_inputs_group_files_by_historical_partition_spec() {
    let schema = Schema::builder().build().expect("schema");
    let current_spec = PartitionSpec::builder().with_spec_id(2).build();
    let historical_spec = PartitionSpec::builder().with_spec_id(1).build();
    let metadata = ManifestMetadata::new(
        Arc::new(schema),
        0,
        current_spec.clone(),
        FormatVersion::V2,
        ManifestContentType::Data,
    );
    let files = vec![
        delete_file("delete-1-a.parquet", 1),
        delete_file("delete-2.parquet", 2),
        delete_file("delete-1-b.parquet", 1),
    ];

    let groups = manifest_inputs(
        &metadata,
        &[historical_spec],
        &files,
        ManifestContentType::Deletes,
    )
    .expect("partition specs should resolve");

    assert_eq!(groups.len(), 2);
    assert_eq!(groups[0].0.partition_spec.spec_id(), 1);
    assert_eq!(groups[0].0.content, ManifestContentType::Deletes);
    assert_eq!(groups[0].1.len(), 2);
    assert!(groups[0].1.iter().all(|file| file.partition_spec_id == 1));
    assert_eq!(groups[1].0.partition_spec.spec_id(), 2);
    assert_eq!(groups[1].0.content, ManifestContentType::Deletes);
    assert_eq!(groups[1].1.len(), 1);
    assert!(groups[1].1.iter().all(|file| file.partition_spec_id == 2));
}

#[test]
fn delete_manifest_inputs_reject_missing_partition_spec() {
    let metadata = ManifestMetadata::new(
        Arc::new(Schema::builder().build().expect("schema")),
        0,
        PartitionSpec::builder().with_spec_id(2).build(),
        FormatVersion::V2,
        ManifestContentType::Data,
    );

    let error = manifest_inputs(
        &metadata,
        &[],
        &[delete_file("delete.parquet", 1)],
        ManifestContentType::Deletes,
    )
    .expect_err("unknown partition spec must fail");

    assert!(error.contains("partition spec 1 is missing"));
}

#[test]
fn snapshot_commit_rejects_position_deletes_after_format_v3_upgrade() {
    futures::executor::block_on(async {
        let table_url =
            url::Url::parse("file:///tmp/iceberg-v3-position-delete/").expect("table URL");
        let store: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::memory::InMemory::new());
        let store_ctx = StoreContext::new(store, &table_url).expect("store context");
        let schema = Schema::builder().build().expect("schema");
        let partition_spec = PartitionSpec::builder().with_spec_id(0).build();
        let metadata = ManifestMetadata::new(
            Arc::new(schema),
            0,
            partition_spec.clone(),
            FormatVersion::V3,
            ManifestContentType::Data,
        );
        let parent_snapshot = SnapshotBuilder::new()
            .with_snapshot_id(0)
            .with_sequence_number(0)
            .with_manifest_list(String::new())
            .with_summary(crate::spec::snapshots::Summary::new(Operation::Append))
            .build()
            .expect("parent snapshot");
        let transaction = Transaction::new(table_url.to_string(), parent_snapshot, 0);

        let result = SnapshotProducer::new(&transaction, vec![], Some(store_ctx), Some(metadata))
            .with_bootstrap(true)
            .with_added_delete_files(vec![delete_file("delete.parquet", 0)])
            .with_partition_specs(vec![partition_spec])
            .commit(SnapshotUpdateKind::RowDelta)
            .await;

        let error = result
            .err()
            .expect("v3 snapshot commit must reject position delete files");
        assert!(error.contains("v3"));
        assert!(error.contains("position delete"));
    });
}

#[tokio::test]
async fn a_committed_merge_keeps_its_combined_vector_and_removes_unused_inputs() {
    use crate::io::deletion_vector::{DeletionVector, write_deletion_vectors};
    let url = url::Url::parse("memory:///table/").expect("URL");
    let store =
        StoreContext::new(Arc::new(object_store::memory::InMemory::new()), &url).expect("store");
    let inputs = write_deletion_vectors(
        &store,
        &url,
        (0..2)
            .map(|row| DeletionVector {
                referenced_data_file: format!("{url}a.parquet"),
                partition_spec_id: 0,
                partition: vec![],
                positions: roaring::RoaringTreemap::from_iter([row]),
            })
            .collect(),
        1,
    )
    .await
    .expect("inputs");
    let spec = PartitionSpec::builder().with_spec_id(0).build();
    let metadata = ManifestMetadata::new(
        Arc::new(Schema::builder().build().expect("schema")),
        0,
        spec.clone(),
        FormatVersion::V3,
        ManifestContentType::Data,
    );
    let parent = SnapshotBuilder::new()
        .with_snapshot_id(1)
        .with_sequence_number(1)
        .with_manifest_list(String::new())
        .with_summary(crate::spec::snapshots::Summary::new(Operation::Append))
        .build()
        .expect("parent");
    let transaction = Transaction::new(url.to_string(), parent, 0);
    let mut statement = CommitStatement::new(2);
    statement.wrote(&store, &inputs);
    let prepared = SnapshotProducer::new(&transaction, vec![], Some(store.clone()), Some(metadata))
        .with_bootstrap(true)
        .with_added_delete_files(inputs.clone())
        .with_partition_specs(vec![spec])
        .prepare(SnapshotUpdateKind::RowDelta, &mut statement)
        .await
        .expect("prepared");
    let combined = statement.added_delete_files.as_ref().expect("vectors")[0]
        .file_path
        .clone();
    prepared.commit_succeeded(&mut statement).await;
    let (objects, path) = store.resolve(&combined).expect("combined path");
    objects
        .head(&path)
        .await
        .expect("committed combined vector");
    for input in inputs {
        let (objects, path) = store.resolve(&input.file_path).expect("unused input");
        assert!(matches!(
            objects.head(&path).await,
            Err(object_store::Error::NotFound { .. })
        ));
    }
}

#[test]
fn snapshot_producer_removes_manifests_when_manifest_list_write_fails() {
    futures::executor::block_on(async {
        let table_url =
            url::Url::parse("file:///tmp/iceberg-manifest-cleanup/").expect("table URL");
        let memory_store = Arc::new(object_store::memory::InMemory::new());
        let store: Arc<dyn ObjectStore> = Arc::new(ManifestListRejectingStore {
            memory_store: Arc::clone(&memory_store),
        });
        let store_ctx = StoreContext::new(store, &table_url).expect("store context");
        let schema = Schema::builder().build().expect("schema");
        let partition_spec = PartitionSpec::builder().with_spec_id(0).build();
        let metadata = ManifestMetadata::new(
            Arc::new(schema),
            0,
            partition_spec.clone(),
            FormatVersion::V2,
            ManifestContentType::Data,
        );
        let parent_snapshot = SnapshotBuilder::new()
            .with_snapshot_id(0)
            .with_sequence_number(0)
            .with_manifest_list(String::new())
            .with_summary(crate::spec::snapshots::Summary::new(Operation::Append))
            .build()
            .expect("parent snapshot");
        let transaction = Transaction::new(table_url.to_string(), parent_snapshot, 0);
        let mut data_file = delete_file("data.parquet", 0);
        data_file.content = DataContentType::Data;
        data_file.referenced_data_file = None;

        let mut statement = CommitStatement::new(1);
        let error = SnapshotProducer::new(
            &transaction,
            vec![data_file],
            Some(store_ctx),
            Some(metadata),
        )
        .with_bootstrap(true)
        .with_partition_specs(vec![partition_spec])
        .prepare(SnapshotUpdateKind::FastAppend, &mut statement)
        .await
        .err()
        .expect("manifest-list write must fail");
        assert!(error.contains("injected manifest-list failure"));
        statement.abandon().await;

        let remaining_paths = memory_store
            .list(None)
            .map_ok(|metadata| metadata.location.to_string())
            .try_collect::<Vec<_>>()
            .await
            .expect("list object store");
        assert!(
            remaining_paths.is_empty(),
            "failed snapshot left uncommitted objects: {remaining_paths:?}"
        );
    });
}

#[test]
fn a_failed_attempt_keeps_its_manifests_for_the_next_and_a_failed_statement_removes_them() {
    futures::executor::block_on(async {
        let table_url =
            url::Url::parse("file:///tmp/iceberg-prepared-cleanup/").expect("table URL");
        let memory_store = Arc::new(object_store::memory::InMemory::new());
        let store: Arc<dyn ObjectStore> = memory_store.clone();
        let store_ctx = StoreContext::new(store, &table_url).expect("store context");
        let schema = Schema::builder().build().expect("schema");
        let partition_spec = PartitionSpec::builder().with_spec_id(0).build();
        let metadata = ManifestMetadata::new(
            Arc::new(schema),
            0,
            partition_spec.clone(),
            FormatVersion::V2,
            ManifestContentType::Data,
        );
        let parent_snapshot = SnapshotBuilder::new()
            .with_snapshot_id(0)
            .with_sequence_number(0)
            .with_manifest_list(String::new())
            .with_summary(crate::spec::snapshots::Summary::new(Operation::Append))
            .build()
            .expect("parent snapshot");
        let transaction = Transaction::new(table_url.to_string(), parent_snapshot, 0);
        let mut data_file = delete_file("data.parquet", 0);
        data_file.content = DataContentType::Data;
        data_file.referenced_data_file = None;
        let producer = || {
            SnapshotProducer::new(
                &transaction,
                vec![data_file.clone()],
                Some(store_ctx.clone()),
                Some(metadata.clone()),
            )
            .with_bootstrap(true)
            .with_partition_specs(vec![partition_spec.clone()])
        };
        let objects = || async {
            let mut paths = memory_store
                .list(None)
                .map_ok(|metadata| metadata.location.to_string())
                .try_collect::<Vec<_>>()
                .await
                .expect("list store");
            paths.sort();
            paths
        };

        let mut statement = CommitStatement::new(7);
        let first = producer()
            .prepare(SnapshotUpdateKind::FastAppend, &mut statement)
            .await
            .expect("first attempt");
        let manifest = objects()
            .await
            .into_iter()
            .find(|path| path.contains("/manifest-"))
            .expect("manifest");
        assert_eq!(objects().await.len(), 2);
        first.cleanup(&mut statement).await;
        assert_eq!(objects().await, vec![manifest.clone()]);

        let second = producer()
            .prepare(SnapshotUpdateKind::FastAppend, &mut statement)
            .await
            .expect("second attempt");
        let lists = objects()
            .await
            .into_iter()
            .filter(|path| path.contains("/snap-7-2-"))
            .count();
        assert_eq!(lists, 1, "the second attempt writes a list of its own");
        assert!(
            objects().await.contains(&manifest),
            "the manifest is reused"
        );
        drop(second);
        statement.abandon().await;
        assert!(objects().await.is_empty());
    });
}

#[tokio::test]
async fn a_dropped_statement_removes_what_it_created() {
    let table_url = url::Url::parse("file:///tmp/iceberg-canceled-prepare/").expect("table URL");
    let memory_store = Arc::new(object_store::memory::InMemory::new());
    let store: Arc<dyn ObjectStore> = memory_store.clone();
    let store_ctx = StoreContext::new(store, &table_url).expect("store context");
    let path = ObjectPath::from("metadata/manifest-canceled.avro");
    store_ctx
        .prefixed
        .put(&path, PutPayload::from(Bytes::from_static(b"manifest")))
        .await
        .expect("write manifest");

    let mut statement = CommitStatement::new(1);
    statement.next_attempt(&store_ctx);
    statement.created(format!("{table_url}{path}"));
    drop(statement);

    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            if matches!(
                store_ctx.prefixed.head(&path).await,
                Err(object_store::Error::NotFound { .. })
            ) {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("canceled statement cleanup timed out");
}

#[tokio::test]
async fn a_statement_with_an_unknown_publication_keeps_what_it_created() {
    let table_url =
        url::Url::parse("file:///tmp/iceberg-canceled-publication/").expect("table URL");
    let memory_store = Arc::new(object_store::memory::InMemory::new());
    let store: Arc<dyn ObjectStore> = memory_store.clone();
    let store_ctx = StoreContext::new(store, &table_url).expect("store context");
    let path = ObjectPath::from("metadata/manifest-publication-unknown.avro");
    store_ctx
        .prefixed
        .put(&path, PutPayload::from(Bytes::from_static(b"manifest")))
        .await
        .expect("write manifest");

    let mut statement = CommitStatement::new(1);
    statement.next_attempt(&store_ctx);
    statement.created(format!("{table_url}{path}"));
    statement.publication_started();
    statement.abandon().await;
    drop(statement);
    tokio::task::yield_now().await;

    assert!(store_ctx.prefixed.head(&path).await.is_ok());
}

#[test]
fn snapshot_commit_uses_data_files_historical_partition_spec() {
    futures::executor::block_on(async {
        let table_url =
            url::Url::parse("file:///tmp/iceberg-concurrent-spec-evolution/").expect("table URL");
        let store: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::memory::InMemory::new());
        let store_ctx = StoreContext::new(store, &table_url).expect("store context");
        let schema = Schema::builder().build().expect("schema");
        let historical_spec = PartitionSpec::builder().with_spec_id(1).build();
        let current_spec = PartitionSpec::builder().with_spec_id(2).build();
        let metadata = ManifestMetadata::new(
            Arc::new(schema),
            0,
            current_spec.clone(),
            FormatVersion::V2,
            ManifestContentType::Data,
        );
        let parent_snapshot = SnapshotBuilder::new()
            .with_snapshot_id(0)
            .with_sequence_number(0)
            .with_manifest_list(String::new())
            .with_summary(crate::spec::snapshots::Summary::new(Operation::Append))
            .build()
            .expect("parent snapshot");
        let transaction = Transaction::new(table_url.to_string(), parent_snapshot, 0);
        let mut added_data_file = delete_file("data.parquet", historical_spec.spec_id());
        added_data_file.content = DataContentType::Data;
        added_data_file.referenced_data_file = None;

        let action_commit = SnapshotProducer::new(
            &transaction,
            vec![added_data_file],
            Some(store_ctx.clone()),
            Some(metadata),
        )
        .with_bootstrap(true)
        .with_partition_specs(vec![historical_spec, current_spec])
        .commit(SnapshotUpdateKind::RowDelta)
        .await
        .expect("snapshot commit");
        let snapshot = action_commit
            .updates()
            .iter()
            .find_map(|update| match update {
                TableUpdate::AddSnapshot { snapshot } => Some(snapshot),
                _ => None,
            })
            .expect("added snapshot");
        let manifest_list = crate::io::load_manifest_list(&store_ctx, snapshot.manifest_list())
            .await
            .expect("manifest list");
        let added_data_manifest = manifest_list
            .entries()
            .iter()
            .find(|manifest| manifest.content == ManifestContentType::Data)
            .expect("data manifest");

        assert_eq!(added_data_manifest.partition_spec_id, 1);
    });
}

#[test]
fn snapshot_producer_writes_historical_delete_manifests_and_table_sequence() {
    futures::executor::block_on(async {
        let table_url = url::Url::parse("file:///tmp/iceberg-table/").expect("table URL");
        let store: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::memory::InMemory::new());
        let store_ctx = StoreContext::new(store, &table_url).expect("store context");
        let schema = Schema::builder()
            .with_fields(vec![Arc::new(NestedField::required(
                1,
                "part",
                Type::Primitive(PrimitiveType::Int),
            ))])
            .build()
            .expect("schema");
        let historical_spec = PartitionSpec::builder()
            .with_spec_id(1)
            .add_field_with_id(1, 1000, "part", Transform::Identity)
            .build();
        let current_spec = PartitionSpec::builder().with_spec_id(2).build();
        let metadata = ManifestMetadata::new(
            Arc::new(schema),
            0,
            current_spec.clone(),
            FormatVersion::V2,
            ManifestContentType::Data,
        );
        let mut parent_manifest_writer =
            ManifestWriterBuilder::new(None, None, metadata.clone()).build();
        let mut parent_data_file = delete_file("data.parquet", 2);
        parent_data_file.content = DataContentType::Data;
        parent_data_file.referenced_data_file = None;
        parent_manifest_writer.add(parent_data_file);
        let parent_manifest_bytes = parent_manifest_writer
            .finish()
            .to_avro_bytes_v2()
            .expect("parent manifest bytes");
        store_ctx
            .prefixed
            .put(
                &object_store::path::Path::from("metadata/parent-manifest.avro"),
                object_store::PutPayload::from(Bytes::from(parent_manifest_bytes.clone())),
            )
            .await
            .expect("parent manifest");
        let parent_list_bytes = nullable_manifest_list_bytes(
            "metadata/parent-manifest.avro",
            parent_manifest_bytes.len() as i64,
        );
        store_ctx
            .prefixed
            .put(
                &object_store::path::Path::from("metadata/parent-list.avro"),
                object_store::PutPayload::from(Bytes::from(parent_list_bytes)),
            )
            .await
            .expect("parent manifest list");
        let parent_snapshot = SnapshotBuilder::new()
            .with_snapshot_id(7)
            .with_sequence_number(3)
            .with_manifest_list("metadata/parent-list.avro".to_string())
            .with_summary(
                crate::spec::snapshots::Summary::new(Operation::Append)
                    .with_property("total-data-files", "1")
                    .with_property("total-records", "1"),
            )
            .build()
            .expect("parent snapshot");
        let transaction = Transaction::new(table_url.to_string(), parent_snapshot, 11);
        let mut historical_delete = delete_file("delete-1.parquet", 1);
        historical_delete.partition = vec![Some(Literal::Primitive(PrimitiveLiteral::Int(42)))];
        let action_commit = SnapshotProducer::new(
            &transaction,
            vec![],
            Some(store_ctx.clone()),
            Some(metadata),
        )
        .with_added_delete_files(vec![historical_delete, delete_file("delete-2.parquet", 2)])
        .with_partition_specs(vec![historical_spec, current_spec])
        .commit(SnapshotUpdateKind::RowDelta)
        .await
        .expect("row delta snapshot");
        let snapshot = action_commit
            .updates()
            .iter()
            .find_map(|update| match update {
                TableUpdate::AddSnapshot { snapshot } => Some(snapshot),
                _ => None,
            })
            .expect("added snapshot");

        assert_eq!(snapshot.sequence_number(), 12);
        assert_eq!(
            snapshot
                .summary()
                .additional_properties
                .get("total-data-files"),
            Some(&"1".to_string())
        );
        assert_eq!(
            snapshot
                .summary()
                .additional_properties
                .get("total-records"),
            Some(&"1".to_string())
        );
        let manifest_list = crate::io::load_manifest_list(&store_ctx, snapshot.manifest_list())
            .await
            .expect("manifest list");
        let delete_manifests = manifest_list
            .entries()
            .iter()
            .filter(|manifest| manifest.content == ManifestContentType::Deletes)
            .collect::<Vec<_>>();
        assert_eq!(delete_manifests.len(), 2);
        for manifest_file in delete_manifests {
            let manifest =
                crate::io::load_manifest(&store_ctx, manifest_file.manifest_path.as_str())
                    .await
                    .expect("delete manifest");
            assert_eq!(
                manifest.metadata().partition_spec.spec_id(),
                manifest_file.partition_spec_id
            );
            assert_eq!(manifest.metadata().content, ManifestContentType::Deletes);
            assert!(manifest.entries().iter().all(|entry| {
                entry.data_file.partition_spec_id == manifest_file.partition_spec_id
            }));
            if manifest_file.partition_spec_id == 1 {
                assert_eq!(manifest.metadata().partition_spec.fields().len(), 1);
                assert_eq!(
                    manifest.entries()[0].data_file.partition,
                    vec![Some(Literal::Primitive(PrimitiveLiteral::Int(42)))]
                );
            }
        }
    });
}

/// Delete files whose deletes added delete files carry forward are removed by name, beside
/// those of replaced partitions.
#[test]
fn carried_delete_files_are_removed_by_name() {
    let snapshot = SnapshotBuilder::new()
        .with_snapshot_id(10)
        .with_sequence_number(1)
        .with_manifest_list("metadata/list.avro")
        .with_summary(crate::spec::snapshots::Summary::new(Operation::Overwrite))
        .build()
        .expect("snapshot");
    let transaction = Transaction::new("file:///table/".to_string(), snapshot, 1);
    let producer = SnapshotProducer::new(&transaction, vec![], None, None)
        .with_removed_delete_files(vec![delete_file("delete/partition.parquet", 0)])
        .with_replaced_delete_file_paths(vec!["delete/carried.parquet".to_string()]);
    assert_eq!(
        producer.removed_delete_file_keys(),
        HashSet::from([
            ("delete/partition.parquet", None),
            ("delete/carried.parquet", None)
        ])
    );
}

/// Appends one file to a table whose `main` was `base_main`, returning the commit's `main`.
fn main_after_append(base_main: Option<SnapshotReference>) -> Result<SnapshotReference, String> {
    futures::executor::block_on(async {
        let table_url = url::Url::parse("file:///tmp/iceberg-main-retention/").expect("table URL");
        let store: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::memory::InMemory::new());
        let store_ctx = StoreContext::new(store, &table_url).expect("store context");
        let schema = Schema::builder().build().expect("schema");
        let partition_spec = PartitionSpec::builder().with_spec_id(0).build();
        let manifest_metadata = ManifestMetadata::new(
            Arc::new(schema),
            0,
            partition_spec.clone(),
            FormatVersion::V2,
            ManifestContentType::Data,
        );
        let parent_snapshot = SnapshotBuilder::new()
            .with_snapshot_id(10)
            .with_sequence_number(1)
            .with_manifest_list("")
            .with_summary(crate::spec::snapshots::Summary::new(Operation::Append))
            .build()
            .expect("parent snapshot");
        let transaction = Transaction::new(table_url.to_string(), parent_snapshot, 1);
        let action_commit = SnapshotProducer::new(
            &transaction,
            vec![data_file("data/added.parquet", 1)],
            Some(store_ctx),
            Some(manifest_metadata),
        )
        .with_partition_specs(vec![partition_spec])
        .with_base_main_reference(base_main.as_ref())
        .commit(SnapshotUpdateKind::FastAppend)
        .await?;
        let snapshot_id = action_commit
            .updates()
            .iter()
            .find_map(|update| match update {
                TableUpdate::AddSnapshot { snapshot } => Some(snapshot.snapshot_id()),
                _ => None,
            })
            .expect("new snapshot");
        let main = action_commit
            .updates()
            .iter()
            .find_map(|update| match update {
                TableUpdate::SetSnapshotRef {
                    ref_name,
                    reference,
                } if ref_name == MAIN_BRANCH => Some(reference.clone()),
                _ => None,
            })
            .expect("main update");
        assert_eq!(main.snapshot_id, snapshot_id);
        Ok(main)
    })
}

#[test]
fn commit_keeps_the_retention_of_main() {
    let retention = SnapshotRetention::Branch {
        min_snapshots_to_keep: Some(30),
        max_snapshot_age_ms: Some(7 * 24 * 60 * 60 * 1000),
        max_ref_age_ms: Some(30 * 24 * 60 * 60 * 1000),
    };
    let main = main_after_append(Some(SnapshotReference {
        snapshot_id: 10,
        retention: retention.clone(),
    }))
    .expect("append");
    assert_eq!(main.retention, retention);
}

#[test]
fn commit_without_main_sets_no_retention() {
    let main = main_after_append(None).expect("append");
    assert_eq!(
        main.retention,
        SnapshotRetention::Branch {
            min_snapshots_to_keep: None,
            max_snapshot_age_ms: None,
            max_ref_age_ms: None,
        }
    );
}

#[test]
fn commit_refuses_main_that_is_a_tag() {
    let error = main_after_append(Some(SnapshotReference {
        snapshot_id: 10,
        retention: SnapshotRetention::Tag {
            max_ref_age_ms: None,
        },
    }))
    .expect_err("main is a tag");
    assert!(error.contains("is a tag"), "{error}");
}
