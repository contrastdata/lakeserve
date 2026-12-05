use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use bytes::Bytes;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::prelude::SessionContext;
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult,
};

use super::*;
use crate::io::{load_manifest, load_manifest_list};
use crate::physical_plan::action_schema::{
    encode_add_data_files, encode_commit_meta, iceberg_action_schema,
};
use crate::physical_plan::commit::property_swap::PropertySwapConflict;
use crate::physical_plan::commit::validation::{ConflictFilter, IsolationLevel};
use crate::spec::metadata::table_metadata::SnapshotLog;
use crate::spec::snapshots::MAIN_BRANCH;
use crate::spec::transform::Transform;
use crate::spec::types::values::{Literal, PrimitiveLiteral};
use crate::spec::types::{NestedField, PrimitiveType, Type};
use crate::spec::{
    DataContentType, DataFileFormat, FormatVersion, Operation, SnapshotBuilder, SnapshotReference,
    SnapshotRetention,
};
use crate::table::metadata_loader::encode_metadata_file;

#[test]
fn catalog_pointer_initialization_requires_a_planned_new_table_and_cas_commit() {
    for commit_mode in [
        IcebergCatalogCommitMode::MetadataLocationCas,
        IcebergCatalogCommitMode::CompatibilityCatalogCommit,
    ] {
        assert!(initializes_catalog_metadata_pointer(
            None,
            commit_mode,
            None
        ));
        assert!(!initializes_catalog_metadata_pointer(
            Some(None),
            commit_mode,
            None
        ));
        assert!(!initializes_catalog_metadata_pointer(
            Some(Some(42)),
            commit_mode,
            None
        ));
        assert!(!initializes_catalog_metadata_pointer(
            None,
            commit_mode,
            Some("s3://bucket/table/metadata/00000.metadata.json")
        ));
    }

    assert!(!initializes_catalog_metadata_pointer(
        None,
        IcebergCatalogCommitMode::Filesystem,
        None
    ));
    assert!(!initializes_catalog_metadata_pointer(
        None,
        IcebergCatalogCommitMode::CatalogCommit,
        None
    ));
}

/// Commits a schema that adds a `timestamp_ns` column to a table of `format_version`, and
/// returns the table's metadata afterwards.
async fn commit_version_3_column(format_version: &str) -> Result<TableMetadata> {
    let table_url =
        Url::parse(&format!("file:///tmp/scoped-overwrite-v{format_version}/")).expect("table URL");
    let memory = Arc::new(object_store::memory::InMemory::new());
    let store: Arc<dyn ObjectStore> = memory.clone();
    let store_ctx = StoreContext::new(store, &table_url).expect("store context");
    let initial_schema = IcebergSchema::builder()
        .with_schema_id(0)
        .with_fields([Arc::new(NestedField::required(
            1,
            "id",
            Type::Primitive(PrimitiveType::Int),
        ))])
        .build()
        .expect("v2 schema");
    let table_properties = vec![("format-version".to_string(), format_version.to_string())];
    crate::operations::bootstrap::bootstrap_empty_table_metadata(
        &table_url,
        &store_ctx,
        initial_schema,
        PartitionSpec::unpartitioned_spec(),
        &table_properties,
        NewTableMetadataStyle::Hadoop,
    )
    .await
    .expect("bootstrap metadata");

    let evolved_schema = IcebergSchema::builder()
        .with_schema_id(1)
        .with_fields([Arc::new(NestedField::required(
            1,
            "event_time",
            Type::Primitive(PrimitiveType::TimestampNs),
        ))])
        .build()
        .expect("v3 schema");
    let action_schema = iceberg_action_schema().expect("action schema");
    let action_batch = encode_commit_meta(CommitMeta {
        table_uri: table_url.to_string(),
        row_count: 0,
        action_summary: None,
        removed_data_file_paths: vec![],
        replaced_delete_file_paths: vec![],
        skip_empty_commit: false,
        requirements: vec![],
        table_properties,
        lakehouse_table: None,
        schema: Some(evolved_schema),
        partition_spec: None,
        writer_partitions: 1,
        writer_id: "test".into(),
        writer_partition: 0,
        statistics: None,
    })
    .expect("commit metadata action");
    let input =
        MemorySourceConfig::try_new_exec(&[vec![action_batch]], Arc::clone(&action_schema), None)
            .expect("memory input");
    let commit = IcebergCommitExec::new(
        input,
        table_url.clone(),
        None,
        SnapshotUpdateKind::CopyOnWrite,
    );
    let context = SessionContext::new();
    context.runtime_env().register_object_store(
        &Url::parse("file:///").expect("file store URL"),
        memory.clone(),
    );

    let mut output = commit
        .execute(0, context.task_ctx())
        .expect("commit stream");
    output.next().await.expect("commit result")?;
    let store: Arc<dyn ObjectStore> = memory;
    let location = crate::table::find_latest_metadata_file(&store, &table_url)
        .await
        .expect("metadata location");
    let bytes = load_metadata_file_bytes(&store, &location)
        .await
        .expect("metadata bytes");
    Ok(TableMetadata::from_json(&bytes).expect("metadata"))
}

#[test]
fn a_version_3_column_does_not_upgrade_a_version_2_table() {
    let error = futures::executor::block_on(commit_version_3_column("2"))
        .err()
        .map(|error| error.to_string())
        .unwrap_or_default();
    assert!(
        error.contains(
            "Invalid schema for v2:\n- Invalid type for event_time: timestamp_ns is not supported until v3\n"
        ),
        "{error}"
    );
    assert!(
        error.contains("ALTER TABLE ... SET TBLPROPERTIES ('format-version' = '3')"),
        "{error}"
    );
}

#[test]
fn scoped_overwrite_initializes_lineage_after_schema_evolution() {
    let metadata =
        futures::executor::block_on(commit_version_3_column("3")).expect("v3 scoped overwrite");
    assert_eq!(metadata.format_version, FormatVersion::V3);
    assert!(metadata.next_row_id.is_some());
}

fn partitioned_data_file(path: &str, spec_id: i32, value: i32) -> DataFile {
    partitioned_data_file_with_literal(path, spec_id, PrimitiveLiteral::Int(value))
}

fn partitioned_data_file_with_literal(
    path: &str,
    spec_id: i32,
    value: PrimitiveLiteral,
) -> DataFile {
    DataFile {
        content: DataContentType::Data,
        file_path: path.to_string(),
        file_format: DataFileFormat::Parquet,
        partition: vec![Some(Literal::Primitive(value))],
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
        split_offsets: Vec::new(),
        equality_ids: Vec::new(),
        sort_order_id: None,
        first_row_id: None,
        partition_spec_id: spec_id,
        referenced_data_file: None,
        content_offset: None,
        content_size_in_bytes: None,
    }
}

fn identity_partition_spec() -> PartitionSpec {
    PartitionSpec::builder()
        .with_spec_id(3)
        .add_field(2, "part", Transform::Identity)
        .build()
}

fn identity_partition_schema(partition_type: PrimitiveType) -> IcebergSchema {
    IcebergSchema::builder()
        .with_fields([Arc::new(NestedField::optional(
            2,
            "part",
            Type::Primitive(partition_type),
        ))])
        .build()
        .expect("partition schema")
}

#[test]
fn dynamic_partition_overwrite_removes_only_touched_live_partitions() {
    let spec = identity_partition_spec();
    let added = vec![partitioned_data_file("new-2.parquet", 3, 2)];
    let live = vec![
        partitioned_data_file("old-1.parquet", 3, 1),
        partitioned_data_file("old-2.parquet", 3, 2),
        partitioned_data_file("old-3.parquet", 3, 3),
    ];
    let schema = identity_partition_schema(PrimitiveType::Int);
    let files = IcebergCommitExec::replaced_partition_files(&added, &live, &spec, &schema)
        .expect("dynamic overwrite files");
    assert_eq!(sorted_paths(files), vec!["old-2.parquet"]);
}

#[test]
fn dynamic_partition_overwrite_drops_the_delete_files_of_touched_partitions() {
    let spec = identity_partition_spec();
    let added = vec![partitioned_data_file("new-2.parquet", 3, 2)];
    let delete = |path: &str, value: i32, referenced: Option<&str>| DataFile {
        content: DataContentType::PositionDeletes,
        referenced_data_file: referenced.map(str::to_string),
        ..partitioned_data_file(path, 3, value)
    };
    let live = vec![
        partitioned_data_file("old-1.parquet", 3, 1),
        partitioned_data_file("old-2.parquet", 3, 2),
        delete("deletes-1.parquet", 1, None),
        delete("deletes-2.parquet", 2, None),
        delete("dv-2.puffin", 2, Some("old-2.parquet")),
    ];
    let schema = identity_partition_schema(PrimitiveType::Int);
    let (data, deletes): (Vec<_>, Vec<_>) =
        IcebergCommitExec::replaced_partition_files(&added, &live, &spec, &schema)
            .expect("dynamic overwrite files")
            .into_iter()
            .partition(|file| file.content == DataContentType::Data);
    assert_eq!(sorted_paths(data), vec!["old-2.parquet"]);
    assert_eq!(
        sorted_paths(deletes),
        vec!["deletes-2.parquet", "dv-2.puffin"]
    );
}

#[test]
fn dynamic_partition_overwrite_matches_distinct_nan_payloads() {
    let spec = identity_partition_spec();
    let added = vec![partitioned_data_file_with_literal(
        "new-nan.parquet",
        3,
        PrimitiveLiteral::Float(ordered_float::OrderedFloat(f32::from_bits(0x7fc0_0001))),
    )];
    let live = vec![partitioned_data_file_with_literal(
        "old-nan.parquet",
        3,
        PrimitiveLiteral::Float(ordered_float::OrderedFloat(f32::from_bits(0xffc0_0042))),
    )];
    let schema = identity_partition_schema(PrimitiveType::Float);

    let files = IcebergCommitExec::replaced_partition_files(&added, &live, &spec, &schema)
        .expect("dynamic overwrite files");

    assert_eq!(sorted_paths(files), vec!["old-nan.parquet"]);
}

#[test]
fn dynamic_partition_overwrite_rejects_mismatched_partition_spec() {
    let spec = identity_partition_spec();
    let added = vec![partitioned_data_file("new.parquet", 4, 2)];
    let schema = identity_partition_schema(PrimitiveType::Int);
    let error = IcebergCommitExec::replaced_partition_files(&added, &[], &spec, &schema)
        .expect_err("mismatched spec must fail");
    assert!(
        error
            .to_string()
            .contains("default Iceberg partition spec 3")
    );
}

#[test]
fn empty_dynamic_overwrite_produces_no_removal_paths() {
    let spec = identity_partition_spec();
    let live = [partitioned_data_file("old.parquet", 3, 1)];
    let files = IcebergCommitExec::replaced_partition_files(
        &[],
        &live,
        &spec,
        &identity_partition_schema(PrimitiveType::Int),
    )
    .expect("empty dynamic overwrite");
    assert!(files.is_empty());
}

#[test]
fn empty_predicate_overwrite_keeps_delete_intent() {
    assert!(!empty_rewrite_is_noop(
        SnapshotUpdateKind::CopyOnWrite,
        false
    ));
    assert!(empty_rewrite_is_noop(SnapshotUpdateKind::CopyOnWrite, true));
}

#[derive(Debug)]
enum MetadataWriteFault {
    Conflict(Bytes),
    LostAcknowledgement,
}

#[derive(Debug)]
struct FaultInjectingMetadataStore {
    memory_store: Arc<object_store::memory::InMemory>,
    fault: MetadataWriteFault,
    fault_injected: AtomicBool,
}

impl std::fmt::Display for FaultInjectingMetadataStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "FaultInjectingMetadataStore")
    }
}

#[async_trait::async_trait]
impl ObjectStore for FaultInjectingMetadataStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        if location.as_ref().ends_with("metadata/v2.metadata.json")
            && !self.fault_injected.swap(true, Ordering::SeqCst)
        {
            match &self.fault {
                MetadataWriteFault::Conflict(metadata) => {
                    self.memory_store
                        .put(location, PutPayload::from(metadata.clone()))
                        .await?;
                }
                MetadataWriteFault::LostAcknowledgement => {
                    self.memory_store.put_opts(location, payload, opts).await?;
                    return Err(object_store::Error::Generic {
                        store: "fault injection",
                        source: std::io::Error::other("lost metadata write acknowledgement").into(),
                    });
                }
            }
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

#[test]
fn copy_on_write_commit_accumulates_partition_removals() {
    let mut accumulated = None;
    let first = CommitMeta {
        table_uri: "file:///tmp/cow/".to_string(),
        row_count: 1,
        removed_data_file_paths: vec!["first.parquet".to_string()],
        skip_empty_commit: true,
        ..Default::default()
    };
    let mut second = first.clone();
    second.row_count = 2;
    second.removed_data_file_paths = vec!["second.parquet".to_string()];
    IcebergCommitExec::merge_writer_commit_meta(&mut accumulated, first.clone())
        .expect("first partition");
    IcebergCommitExec::merge_writer_commit_meta(&mut accumulated, second)
        .expect("second partition");
    let expected = CommitMeta {
        row_count: 3,
        removed_data_file_paths: vec!["first.parquet".to_string(), "second.parquet".to_string()],
        ..first.clone()
    };
    assert_eq!(accumulated, Some(expected));
    let incompatible = CommitMeta {
        skip_empty_commit: false,
        ..first
    };
    assert!(IcebergCommitExec::merge_writer_commit_meta(&mut accumulated, incompatible).is_err());
}

#[test]
fn commit_aggregates_action_summaries_before_comparing_metadata() -> Result<()> {
    use crate::operation_metrics::{IcebergActionSummary, IcebergOperation};
    let mut first_summary = IcebergActionSummary::new(IcebergOperation::Insert);
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
        vec![Arc::new(Int64Array::from(vec![1, 2]))],
    )?;
    first_summary.add_batch(&batch, None)?;
    let first = CommitMeta {
        table_uri: "file:///summary/".to_string(),
        action_summary: Some(first_summary.clone()),
        ..Default::default()
    };
    let empty = CommitMeta {
        action_summary: Some(IcebergActionSummary::new(IcebergOperation::Insert)),
        ..first.clone()
    };
    let mut accumulated = None;
    for partition in [first.clone(), empty, first.clone()] {
        let encoded = crate::physical_plan::action_schema::encode_commit_meta(partition)?;
        let (_, _, decoded) = decode_actions_and_meta_from_batch(&encoded)?;
        for meta in decoded {
            IcebergCommitExec::merge_writer_commit_meta(&mut accumulated, meta)?;
        }
    }
    assert_eq!(
        accumulated
            .as_ref()
            .and_then(|meta| meta.action_summary.as_ref()),
        Some(&first_summary.checked_add(&first_summary)?)
    );
    let different = CommitMeta {
        action_summary: Some(IcebergActionSummary::new(IcebergOperation::Merge)),
        ..first.clone()
    };
    assert!(IcebergCommitExec::merge_writer_commit_meta(&mut accumulated, different).is_err());
    let missing = CommitMeta {
        action_summary: None,
        ..first
    };
    assert!(IcebergCommitExec::merge_writer_commit_meta(&mut accumulated, missing).is_err());
    Ok(())
}

#[tokio::test]
async fn a_superseded_attempt_cannot_commit() {
    let schema = iceberg_action_schema().expect("action schema");
    let input = MemorySourceConfig::try_new_exec(&[vec![]], schema, None).expect("input");
    let permit = Arc::new(super::CommitPermit::default());
    let commit = IcebergCommitExec::new(
        input,
        Url::parse("file:///tmp/superseded-write/").expect("URL"),
        None,
        SnapshotUpdateKind::FastAppend,
    )
    .with_commit_permit(Some(Arc::clone(&permit)));
    assert!(!permit.claim(), "the catalog preconditions have not run");
    let mut stream = commit
        .execute(0, SessionContext::new().task_ctx())
        .expect("stream");
    assert!(permit.claim());
    let error = stream
        .next()
        .await
        .expect("result")
        .expect_err("superseded write");
    assert!(
        error.to_string().contains("superseded before commit"),
        "{error}"
    );
}

#[tokio::test]
async fn commit_fails_without_the_output_of_every_writer_partition() {
    let table_url = Url::parse("file:///tmp/missing-writer-output/").expect("table URL");
    let action_schema = iceberg_action_schema().expect("action schema");
    // One of two writer partitions sends its output.
    let output = datafusion::arrow::compute::concat_batches(
        &action_schema,
        &[
            encode_add_data_files(vec![partitioned_data_file(
                "file:///tmp/missing-writer-output/data/a.parquet",
                0,
                1,
            )])
            .expect("data file action"),
            encode_commit_meta(CommitMeta {
                table_uri: table_url.to_string(),
                row_count: 1,
                writer_partitions: 2,
                writer_id: "test".into(),
                writer_partition: 0,
                ..Default::default()
            })
            .expect("commit metadata action"),
        ],
    )
    .expect("writer output");
    let input = MemorySourceConfig::try_new_exec(&[vec![output]], Arc::clone(&action_schema), None)
        .expect("memory input");
    let permit = Arc::new(super::CommitPermit::default());
    let commit = IcebergCommitExec::new(input, table_url, None, SnapshotUpdateKind::FastAppend)
        .with_commit_permit(Some(Arc::clone(&permit)));
    let error = commit
        .execute(0, SessionContext::new().task_ctx())
        .expect("commit stream")
        .next()
        .await
        .expect("commit result")
        .expect_err("one of two writer outputs");
    assert!(permit.claim(), "a failed writer still permits a retry");
    assert!(
        error.to_string().contains("1 of 2 writer partitions"),
        "{error}"
    );
}

#[tokio::test]
async fn a_write_that_fails_before_its_commit_deletes_its_writers_files() {
    let table_url = Url::parse("s3://bucket/table/").expect("table URL");
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let session = SessionContext::new();
    session
        .runtime_env()
        .register_object_store(&table_url, Arc::clone(&store));
    let written = Path::from("table/data/a.parquet");
    store
        .put(&written, PutPayload::from_static(b"parquet"))
        .await
        .expect("data file");
    let action_schema = iceberg_action_schema().expect("action schema");
    // One of two writer partitions sends its output: the other failed.
    let output = datafusion::arrow::compute::concat_batches(
        &action_schema,
        &[
            encode_add_data_files(vec![partitioned_data_file(
                "s3://bucket/table/data/a.parquet",
                0,
                1,
            )])
            .expect("data file action"),
            encode_commit_meta(CommitMeta {
                table_uri: table_url.to_string(),
                row_count: 1,
                writer_partitions: 2,
                writer_id: "test".into(),
                writer_partition: 0,
                ..Default::default()
            })
            .expect("commit metadata action"),
        ],
    )
    .expect("writer output");
    let input = MemorySourceConfig::try_new_exec(&[vec![output]], Arc::clone(&action_schema), None)
        .expect("memory input");
    let commit = IcebergCommitExec::new(input, table_url, None, SnapshotUpdateKind::FastAppend);
    let error = commit
        .execute(0, session.task_ctx())
        .expect("commit stream")
        .next()
        .await
        .expect("commit result")
        .expect_err("one of two writer outputs");
    assert!(
        error.to_string().contains("1 of 2 writer partitions"),
        "{error}"
    );
    assert!(matches!(
        store.head(&written).await,
        Err(object_store::Error::NotFound { .. })
    ));
}

#[test]
fn empty_predicate_overwrite_validates_expected_snapshot() {
    for skip_empty_commit in [false, true] {
        futures::executor::block_on(async {
            let table_url =
                Url::parse("file:///tmp/empty-predicate-overwrite/").expect("table URL");
            let memory = Arc::new(object_store::memory::InMemory::new());
            let store: Arc<dyn ObjectStore> = memory.clone();
            let store_ctx = StoreContext::new(store, &table_url).expect("store context");
            let iceberg_schema = IcebergSchema::builder()
                .with_schema_id(1)
                .with_fields([Arc::new(NestedField::required(
                    1,
                    "id",
                    Type::Primitive(PrimitiveType::Int),
                ))])
                .build()
                .expect("schema");
            let table_properties = vec![("format-version".to_string(), "2".to_string())];
            crate::operations::bootstrap::bootstrap_empty_table_metadata(
                &table_url,
                &store_ctx,
                iceberg_schema,
                PartitionSpec::unpartitioned_spec(),
                &table_properties,
                NewTableMetadataStyle::Hadoop,
            )
            .await
            .expect("bootstrap metadata");

            let action_schema = iceberg_action_schema().expect("action schema");
            let action_batch = encode_commit_meta(CommitMeta {
                table_uri: table_url.to_string(),
                row_count: 0,
                action_summary: None,
                removed_data_file_paths: vec![],
                replaced_delete_file_paths: vec![],
                skip_empty_commit,
                requirements: vec![],
                table_properties,
                lakehouse_table: None,
                schema: None,
                partition_spec: None,
                writer_partitions: 1,
                writer_id: "test".into(),
                writer_partition: 0,
                statistics: None,
            })
            .expect("commit metadata action");
            let input = MemorySourceConfig::try_new_exec(
                &[vec![action_batch]],
                Arc::clone(&action_schema),
                None,
            )
            .expect("memory input");
            let commit =
                IcebergCommitExec::new(input, table_url, None, SnapshotUpdateKind::CopyOnWrite)
                    .with_expected_snapshot_id(Some(Some(99)))
                    .with_validation(Some(CommitValidation {
                        starting_snapshot_id: Some(99),
                        isolation_level: Some(IsolationLevel::Serializable),
                        filter: ConflictFilter::always_true(),
                        removes_matching_files: false,
                    }));
            let context = SessionContext::new();
            context
                .runtime_env()
                .register_object_store(&Url::parse("file:///").expect("file store URL"), memory);

            let mut output = commit
                .execute(0, context.task_ctx())
                .expect("commit stream");
            let error = output
                .next()
                .await
                .expect("commit result")
                .expect_err("stale empty overwrite must conflict");
            assert!(
                error
                    .to_string()
                    .contains("Cannot determine history between starting snapshot 99"),
                "{error}"
            );
        });
    }
}

#[test]
fn replayed_commit_keeps_files_published_by_the_previous_attempt() {
    for lose_acknowledgement in [false, true] {
        futures::executor::block_on(async {
            let table_url = Url::parse("file:///tmp/replayed-commit/").expect("table URL");
            let memory = Arc::new(object_store::memory::InMemory::new());
            let store: Arc<dyn ObjectStore> = memory.clone();
            let store_ctx = StoreContext::new(store, &table_url).expect("store context");
            let iceberg_schema = IcebergSchema::builder()
                .with_fields([Arc::new(NestedField::required(
                    1,
                    "id",
                    Type::Primitive(PrimitiveType::Int),
                ))])
                .build()
                .expect("schema");
            let table_properties = vec![("format-version".to_string(), "2".to_string())];
            crate::operations::bootstrap::bootstrap_empty_table_metadata(
                &table_url,
                &store_ctx,
                iceberg_schema,
                PartitionSpec::unpartitioned_spec(),
                &table_properties,
                NewTableMetadataStyle::Hadoop,
            )
            .await
            .expect("bootstrap metadata");
            let task_path = Path::from("data/task.parquet");
            store_ctx
                .prefixed
                .put(&task_path, Bytes::from_static(b"task data").into())
                .await
                .expect("write task file");
            let mut data_file = partitioned_data_file("data/task.parquet", 0, 0);
            data_file.partition.clear();
            let action_schema = iceberg_action_schema().expect("action schema");
            let actions = datafusion::arrow::compute::concat_batches(
                &action_schema,
                &[
                    encode_add_data_files(vec![data_file]).expect("add action"),
                    encode_commit_meta(CommitMeta {
                        writer_partitions: 1,
                        writer_id: "test".into(),
                        writer_partition: 0,
                        table_uri: table_url.to_string(),
                        row_count: 1,
                        table_properties,
                        ..Default::default()
                    })
                    .expect("commit metadata"),
                ],
            )
            .expect("writer actions");
            let input = MemorySourceConfig::try_new_exec(&[vec![actions]], action_schema, None)
                .expect("replayable writer output");
            let commit = IcebergCommitExec::new(
                input,
                table_url.clone(),
                None,
                SnapshotUpdateKind::CopyOnWrite,
            )
            .with_expected_snapshot_id(Some(None))
            .with_validation(Some(CommitValidation {
                starting_snapshot_id: None,
                isolation_level: Some(IsolationLevel::Serializable),
                filter: ConflictFilter::always_true(),
                removes_matching_files: false,
            }));
            let context = SessionContext::new();
            let publication_store: Arc<dyn ObjectStore> = if lose_acknowledgement {
                Arc::new(FaultInjectingMetadataStore {
                    memory_store: memory.clone(),
                    fault: MetadataWriteFault::LostAcknowledgement,
                    fault_injected: AtomicBool::new(false),
                })
            } else {
                memory.clone()
            };
            context.runtime_env().register_object_store(
                &Url::parse("file:///").expect("file store URL"),
                publication_store,
            );
            let result = commit
                .execute(0, context.task_ctx())
                .expect("first attempt")
                .try_collect::<Vec<_>>()
                .await;
            if lose_acknowledgement {
                result.expect_err("publication succeeded but its acknowledgement was lost");
                // The outcome is unknown: the manifests and the list stay.
                let objects = memory
                    .list(Some(&Path::from("tmp/replayed-commit/metadata")))
                    .map_ok(|object| object.location.to_string())
                    .try_collect::<Vec<_>>()
                    .await
                    .expect("metadata listing");
                assert!(
                    objects.iter().any(|path| path.contains("/snap-")),
                    "{objects:?}"
                );
                assert!(
                    objects.iter().any(|path| path.contains("/manifest-")),
                    "{objects:?}"
                );
            } else {
                let batches = result.expect("published first attempt");
                assert_eq!(batches[0].num_rows(), 1);
            }
            store_ctx
                .prefixed
                .head(&task_path)
                .await
                .expect("publication errors must retain possibly committed task files");

            // The replay finds the snapshot of its own id and commits nothing again.
            let batches = commit
                .execute(0, context.task_ctx())
                .expect("replayed attempt")
                .try_collect::<Vec<_>>()
                .await
                .expect("a replay of a committed plan succeeds");
            assert_eq!(batches[0].num_rows(), 1);
            store_ctx
                .prefixed
                .head(&task_path)
                .await
                .expect("a replay must retain the published task file");
            let store: Arc<dyn ObjectStore> = memory;
            let location = crate::table::find_latest_metadata_file(&store, &table_url)
                .await
                .expect("committed metadata location");
            let bytes = load_metadata_file_bytes(&store, &location)
                .await
                .expect("committed metadata bytes");
            let metadata = TableMetadata::from_json(&bytes).expect("committed metadata");
            assert_eq!(metadata.snapshots.len(), 1);
            let snapshot = &metadata.snapshots[0];
            let manifests = load_manifest_list(&store_ctx, snapshot.manifest_list())
                .await
                .expect("committed manifest list");
            let manifest = load_manifest(&store_ctx, &manifests.entries()[0].manifest_path)
                .await
                .expect("committed manifest");
            assert_eq!(
                manifest.entries()[0].data_file.file_path,
                "data/task.parquet"
            );
        });
    }
}

#[tokio::test(start_paused = true)]
async fn metadata_conflict_refreshes_listing_and_commits_the_next_version() {
    {
        let table_url = Url::parse("file:///tmp/commit-conflict/").expect("table URL");
        let memory = Arc::new(object_store::memory::InMemory::new());
        let base_store: Arc<dyn ObjectStore> = memory.clone();
        let store_ctx = StoreContext::new(base_store, &table_url).expect("store context");
        let iceberg_schema = IcebergSchema::builder()
            .with_schema_id(1)
            .with_fields([Arc::new(NestedField::required(
                1,
                "id",
                Type::Primitive(PrimitiveType::Int),
            ))])
            .build()
            .expect("schema");
        let partition_spec = PartitionSpec::builder().with_spec_id(1).build();
        let table_properties = vec![("format-version".to_string(), "2".to_string())];
        let bootstrap = crate::operations::bootstrap::bootstrap_empty_table_metadata(
            &table_url,
            &store_ctx,
            iceberg_schema.clone(),
            partition_spec.clone(),
            &table_properties,
            NewTableMetadataStyle::Hadoop,
        )
        .await
        .expect("bootstrap metadata");

        let current_snapshot = SnapshotBuilder::new()
            .with_snapshot_id(17)
            .with_sequence_number(1)
            .with_timestamp_ms(123)
            .with_manifest_list("")
            .with_summary(crate::spec::snapshots::Summary::new(Operation::Append))
            .with_schema_id(iceberg_schema.schema_id())
            .build()
            .expect("current snapshot");
        let mut current_metadata = bootstrap.table_metadata;
        current_metadata.last_sequence_number = current_snapshot.sequence_number();
        current_metadata.current_snapshot_id = Some(current_snapshot.snapshot_id());
        current_metadata.snapshots = vec![current_snapshot.clone()];
        current_metadata.snapshot_log = vec![SnapshotLog {
            timestamp_ms: current_snapshot.timestamp_ms,
            snapshot_id: current_snapshot.snapshot_id(),
        }];
        // The table owner's retention of `main`, which the commit keeps.
        let main_retention = SnapshotRetention::Branch {
            min_snapshots_to_keep: Some(30),
            max_snapshot_age_ms: Some(7 * 24 * 60 * 60 * 1000),
            max_ref_age_ms: None,
        };
        current_metadata.refs.insert(
            MAIN_BRANCH.to_string(),
            SnapshotReference {
                snapshot_id: current_snapshot.snapshot_id(),
                retention: main_retention.clone(),
            },
        );
        let metadata_json = current_metadata.to_json().expect("metadata JSON");
        let metadata_bytes = Bytes::from(
            encode_metadata_file(&bootstrap.metadata_file, &metadata_json).expect("metadata bytes"),
        );
        store_ctx
            .prefixed
            .put(
                &Path::from(bootstrap.metadata_file.as_str()),
                PutPayload::from(metadata_bytes.clone()),
            )
            .await
            .expect("overwrite current metadata");

        let task_file_path = Path::from("data/task.parquet");
        store_ctx
            .prefixed
            .put(
                &task_file_path,
                PutPayload::from(Bytes::from_static(b"task-data")),
            )
            .await
            .expect("task file");
        let data_file = DataFile {
            content: DataContentType::Data,
            file_path: "file:///tmp/commit-conflict/data/task.parquet".to_string(),
            file_format: DataFileFormat::Parquet,
            partition: vec![],
            record_count: 1,
            file_size_in_bytes: 9,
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
            partition_spec_id: partition_spec.spec_id(),
            referenced_data_file: None,
            content_offset: None,
            content_size_in_bytes: None,
        };
        let action_schema = iceberg_action_schema().expect("action schema");
        let action_batch = datafusion::arrow::compute::concat_batches(
            &action_schema,
            &[
                encode_add_data_files(vec![data_file]).expect("add action"),
                encode_commit_meta(CommitMeta {
                    table_uri: table_url.to_string(),
                    row_count: 1,
                    action_summary: None,
                    removed_data_file_paths: vec![],
                    replaced_delete_file_paths: vec![],
                    skip_empty_commit: false,
                    requirements: vec![],
                    table_properties,
                    lakehouse_table: None,
                    schema: None,
                    partition_spec: None,
                    writer_partitions: 1,
                    writer_id: "test".into(),
                    writer_partition: 0,
                    statistics: None,
                })
                .expect("commit metadata action"),
            ],
        )
        .expect("action batch");
        let input = MemorySourceConfig::try_new_exec(
            &[vec![action_batch]],
            Arc::clone(&action_schema),
            None,
        )
        .expect("memory input");
        let commit = IcebergCommitExec::new(
            input,
            table_url.clone(),
            None,
            SnapshotUpdateKind::FastAppend,
        );
        let conflict_store = Arc::new(FaultInjectingMetadataStore {
            memory_store: Arc::clone(&memory),
            fault: MetadataWriteFault::Conflict(metadata_bytes),
            fault_injected: AtomicBool::new(false),
        });
        let context = SessionContext::new();
        context.runtime_env().register_object_store(
            &Url::parse("file:///").expect("file store URL"),
            conflict_store.clone(),
        );

        let mut output = commit
            .execute(0, context.task_ctx())
            .expect("commit stream");
        let batch = output
            .next()
            .await
            .expect("commit result")
            .expect("commit must retry from the authoritative metadata listing");

        assert_eq!(batch.num_rows(), 1);
        assert!(conflict_store.fault_injected.load(Ordering::SeqCst));
        let metadata_prefix = Path::from("tmp/commit-conflict/metadata");
        let metadata_objects = memory
            .list(Some(&metadata_prefix))
            .try_collect::<Vec<_>>()
            .await
            .expect("metadata listing");
        let metadata_paths = metadata_objects
            .iter()
            .map(|object| object.location.as_ref())
            .collect::<Vec<_>>();
        assert!(
            metadata_paths
                .iter()
                .any(|path| path.ends_with("metadata/v2.metadata.json"))
        );
        assert!(
            metadata_paths
                .iter()
                .any(|path| path.ends_with("metadata/v3.metadata.json"))
        );
        // The retry reuses the first attempt's manifest under the statement's snapshot id,
        // with a manifest list of its own; the first attempt's list is gone.
        let snapshot_id = commit.snapshot_id();
        let lists = metadata_paths
            .iter()
            .filter(|path| path.contains("/snap-"))
            .collect::<Vec<_>>();
        assert_eq!(lists.len(), 1, "{lists:?}");
        assert!(
            lists[0].contains(&format!("/snap-{snapshot_id}-2-")),
            "{lists:?}"
        );
        let manifests = metadata_paths
            .iter()
            .filter(|path| path.contains("/manifest-"))
            .collect::<Vec<_>>();
        assert_eq!(manifests.len(), 1, "{manifests:?}");
        let store: Arc<dyn ObjectStore> = memory.clone();
        let location = crate::table::find_latest_metadata_file(&store, &table_url)
            .await
            .expect("metadata location");
        let bytes = load_metadata_file_bytes(&store, &location)
            .await
            .expect("committed metadata");
        let metadata = TableMetadata::from_json(&bytes).expect("metadata");
        assert_eq!(metadata.current_snapshot_id, Some(snapshot_id));
        let main = metadata.refs.get(MAIN_BRANCH).expect("main");
        assert_eq!(main.snapshot_id, snapshot_id);
        assert_eq!(main.retention, main_retention);
        let list = load_manifest_list(
            &store_ctx,
            metadata
                .current_snapshot()
                .expect("snapshot")
                .manifest_list(),
        )
        .await
        .expect("manifest list");
        let manifest = load_manifest(&store_ctx, &list.entries()[0].manifest_path)
            .await
            .expect("manifest");
        assert_eq!(list.entries()[0].added_snapshot_id, snapshot_id);
        assert!(
            manifest
                .entries()
                .iter()
                .all(|entry| entry.status == crate::spec::ManifestStatus::Added
                    && entry.snapshot_id == Some(snapshot_id)
                    && entry.sequence_number.is_none())
        );
        store_ctx
            .prefixed
            .head(&task_file_path)
            .await
            .expect("successfully committed task file");
    }
}

const SEQUENCE: &str = "ingest.sequence";

fn swap(expected: Option<&str>, value: &str) -> PropertySwap {
    PropertySwap {
        key: SEQUENCE.to_string(),
        expected: expected.map(str::to_string),
        value: value.to_string(),
        table_uuid: None,
    }
}

fn swap_conflict(result: &Result<()>) -> Option<PropertySwapConflict> {
    result
        .as_ref()
        .err()
        .and_then(PropertySwapConflict::of)
        .cloned()
}

fn sequence(metadata: &TableMetadata) -> Option<&str> {
    metadata.properties.get(SEQUENCE).map(String::as_str)
}

/// Commits one data file with a property swap onto a table that has `properties`, and one
/// snapshot or none. `raced`, if given, is what another writer makes of the table's properties
/// in a commit that lands before the first attempt's. Returns the commit's result and the
/// table's metadata after it.
async fn commit_with_swap(
    name: &str,
    snapshot: bool,
    properties: &[(&str, &str)],
    raced: Option<&[(&str, &str)]>,
    swap: impl FnOnce(&TableMetadata) -> PropertySwap,
) -> (Result<()>, TableMetadata) {
    let table_url = Url::parse(&format!("file:///tmp/{name}/")).expect("table URL");
    let memory = Arc::new(object_store::memory::InMemory::new());
    let base_store: Arc<dyn ObjectStore> = memory.clone();
    let store_ctx = StoreContext::new(base_store, &table_url).expect("store context");
    let iceberg_schema = IcebergSchema::builder()
        .with_schema_id(1)
        .with_fields([Arc::new(NestedField::required(
            1,
            "id",
            Type::Primitive(PrimitiveType::Int),
        ))])
        .build()
        .expect("schema");
    let partition_spec = PartitionSpec::builder().with_spec_id(1).build();
    let table_properties = vec![("format-version".to_string(), "2".to_string())];
    let bootstrap = crate::operations::bootstrap::bootstrap_empty_table_metadata(
        &table_url,
        &store_ctx,
        iceberg_schema,
        partition_spec.clone(),
        &table_properties,
        NewTableMetadataStyle::Hadoop,
    )
    .await
    .expect("bootstrap metadata");
    let with = |properties: &[(&str, &str)]| {
        let mut metadata = bootstrap.table_metadata.clone();
        if snapshot {
            let current = SnapshotBuilder::new()
                .with_snapshot_id(17)
                .with_sequence_number(1)
                .with_timestamp_ms(123)
                .with_manifest_list("")
                .with_summary(crate::spec::snapshots::Summary::new(Operation::Append))
                .with_schema_id(metadata.current_schema_id)
                .build()
                .expect("current snapshot");
            metadata.last_sequence_number = current.sequence_number();
            metadata.current_snapshot_id = Some(current.snapshot_id());
            metadata.snapshot_log = vec![SnapshotLog {
                timestamp_ms: current.timestamp_ms,
                snapshot_id: current.snapshot_id(),
            }];
            metadata.refs.insert(
                MAIN_BRANCH.to_string(),
                SnapshotReference {
                    snapshot_id: current.snapshot_id(),
                    retention: SnapshotRetention::Branch {
                        min_snapshots_to_keep: None,
                        max_snapshot_age_ms: None,
                        max_ref_age_ms: None,
                    },
                },
            );
            metadata.snapshots = vec![current];
        }
        for (key, value) in properties {
            metadata
                .properties
                .insert(key.to_string(), value.to_string());
        }
        let json = metadata.to_json().expect("metadata JSON");
        let bytes = encode_metadata_file(&bootstrap.metadata_file, &json).expect("metadata bytes");
        (metadata, Bytes::from(bytes))
    };
    let (current, bytes) = with(properties);
    store_ctx
        .prefixed
        .put(
            &Path::from(bootstrap.metadata_file.as_str()),
            PutPayload::from(bytes),
        )
        .await
        .expect("current metadata");
    store_ctx
        .prefixed
        .put(
            &Path::from("data/task.parquet"),
            PutPayload::from(Bytes::from_static(b"task-data")),
        )
        .await
        .expect("task file");
    let mut data_file = partitioned_data_file(
        &format!("{table_url}data/task.parquet"),
        partition_spec.spec_id(),
        0,
    );
    data_file.partition = vec![];
    let action_schema = iceberg_action_schema().expect("action schema");
    let action_batch = datafusion::arrow::compute::concat_batches(
        &action_schema,
        &[
            encode_add_data_files(vec![data_file]).expect("add action"),
            encode_commit_meta(CommitMeta {
                table_uri: table_url.to_string(),
                row_count: 1,
                action_summary: None,
                removed_data_file_paths: vec![],
                replaced_delete_file_paths: vec![],
                skip_empty_commit: false,
                requirements: vec![],
                table_properties,
                lakehouse_table: None,
                schema: None,
                partition_spec: None,
                writer_partitions: 1,
                writer_id: "test".into(),
                writer_partition: 0,
                statistics: None,
            })
            .expect("commit metadata action"),
        ],
    )
    .expect("action batch");
    let input =
        MemorySourceConfig::try_new_exec(&[vec![action_batch]], Arc::clone(&action_schema), None)
            .expect("memory input");
    let commit = IcebergCommitExec::new(
        input,
        table_url.clone(),
        None,
        SnapshotUpdateKind::FastAppend,
    )
    .with_property_swap(Some(swap(&current)));
    let store: Arc<dyn ObjectStore> = match raced {
        Some(raced) => Arc::new(FaultInjectingMetadataStore {
            memory_store: Arc::clone(&memory),
            fault: MetadataWriteFault::Conflict(with(raced).1),
            fault_injected: AtomicBool::new(false),
        }),
        None => memory.clone(),
    };
    let context = SessionContext::new();
    context
        .runtime_env()
        .register_object_store(&Url::parse("file:///").expect("file store URL"), store);
    let result = commit
        .execute(0, context.task_ctx())
        .expect("commit stream")
        .try_collect::<Vec<_>>()
        .await
        .map(|_| ());
    let store: Arc<dyn ObjectStore> = memory.clone();
    let location = crate::table::find_latest_metadata_file(&store, &table_url)
        .await
        .expect("metadata location");
    let bytes = load_metadata_file_bytes(&store, &location)
        .await
        .expect("committed metadata");
    (result, TableMetadata::from_json(&bytes).expect("metadata"))
}

#[tokio::test(start_paused = true)]
async fn a_property_swap_commits_with_the_snapshot_onto_the_expected_value_only() {
    // The property is not set, as the commit expects: the table's first snapshot sets it.
    let (result, metadata) =
        commit_with_swap("swap-first", false, &[], None, |_| swap(None, "1")).await;
    result.expect("first commit");
    assert_eq!(sequence(&metadata), Some("1"));
    assert_eq!(metadata.snapshots.len(), 1);
    // From one value to the next. The table's other properties stay.
    let properties = [(SEQUENCE, "1"), ("owner", "someone")];
    let (result, metadata) = commit_with_swap("swap-next", true, &properties, None, |_| {
        swap(Some("1"), "2")
    })
    .await;
    result.expect("next commit");
    assert_eq!(sequence(&metadata), Some("2"));
    assert_eq!(
        metadata.properties.get("owner").map(String::as_str),
        Some("someone")
    );
    assert_eq!(metadata.snapshots.len(), 2);
    // Another value than the commit expects: nothing is committed.
    let moved: &[(&str, &str)] = &[(SEQUENCE, "3")];
    for (name, snapshot, properties, expected) in [
        ("swap-ahead", true, moved, Some("1")),
        ("swap-set", false, moved, None),
        ("swap-unset", true, &[], Some("1")),
        ("swap-unset-first", false, &[], Some("1")),
    ] {
        let (result, metadata) =
            commit_with_swap(name, snapshot, properties, None, |_| swap(expected, "9")).await;
        let found = properties.first().map(|(_, value)| value.to_string());
        assert_eq!(
            swap_conflict(&result),
            Some(PropertySwapConflict {
                key: SEQUENCE.to_string(),
                expected: expected.map(str::to_string),
                found: found.clone(),
                replaced: false,
            }),
            "{name}: {result:?}"
        );
        assert_eq!(metadata.snapshots.len(), usize::from(snapshot), "{name}");
        assert_eq!(metadata.properties.get(SEQUENCE), found.as_ref(), "{name}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_property_swap_is_compared_again_when_the_commit_is_retried() {
    // Another writer commits first and leaves the property: the retry builds on its commit.
    let raced = [(SEQUENCE, "1"), ("owner", "someone")];
    let current = [(SEQUENCE, "1")];
    let (result, metadata) = commit_with_swap("swap-raced", true, &current, Some(&raced), |_| {
        swap(Some("1"), "2")
    })
    .await;
    result.expect("retried commit");
    assert_eq!(sequence(&metadata), Some("2"));
    assert_eq!(
        metadata.properties.get("owner").map(String::as_str),
        Some("someone")
    );
    assert_eq!(metadata.snapshots.len(), 2);
    // Another writer commits first and moves the property: the retry finds its value, and the
    // table stays as that writer left it.
    let raced = [(SEQUENCE, "5")];
    let (result, metadata) = commit_with_swap("swap-lost", true, &current, Some(&raced), |_| {
        swap(Some("1"), "2")
    })
    .await;
    assert_eq!(
        swap_conflict(&result),
        Some(PropertySwapConflict {
            key: SEQUENCE.to_string(),
            expected: Some("1".to_string()),
            found: Some("5".to_string()),
            replaced: false,
        }),
        "{result:?}"
    );
    assert_eq!(sequence(&metadata), Some("5"));
    assert_eq!(metadata.snapshots.len(), 1);
}

#[tokio::test(start_paused = true)]
async fn a_property_swap_refuses_a_table_of_another_uuid() {
    let (result, metadata) =
        commit_with_swap("swap-uuid", false, &[], None, |table| PropertySwap {
            table_uuid: table.table_uuid,
            ..swap(None, "1")
        })
        .await;
    result.expect("commit to the table it was meant for");
    assert_eq!(sequence(&metadata), Some("1"));
    let (result, metadata) =
        commit_with_swap("swap-other-uuid", true, &[], None, |_| PropertySwap {
            table_uuid: Some(uuid::Uuid::from_u128(7)),
            ..swap(None, "1")
        })
        .await;
    assert!(
        swap_conflict(&result).is_some_and(|conflict| conflict.replaced),
        "{result:?}"
    );
    assert_eq!(sequence(&metadata), None);
    assert_eq!(metadata.snapshots.len(), 1);
}
