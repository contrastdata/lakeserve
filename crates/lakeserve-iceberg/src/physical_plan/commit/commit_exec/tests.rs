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
        publish_deadline: None,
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
        text_index: None,
    }
}

#[test]
fn only_distinct_small_partition_files_suggest_more_input() {
    let mut a = partitioned_data_file("a", 3, 1);
    let mut b = partitioned_data_file("b", 3, 2);
    a.file_size_in_bytes = 74;
    assert_eq!(
        super::staged::growth_target(&[a.clone(), b.clone()], 100),
        Some(100)
    );
    // A large partition can roll even when mean file size is low.
    a.file_size_in_bytes = 75;
    assert_eq!(
        super::staged::growth_target(&[a.clone(), b.clone()], 100),
        None
    );
    // Parallel writers can split one partition before it reaches the target.
    a.file_size_in_bytes = 74;
    b.partition.clone_from(&a.partition);
    assert_eq!(
        super::staged::growth_target(&[a.clone(), b.clone()], 100),
        None
    );
    a.partition.clear();
    b.partition.clear();
    assert_eq!(super::staged::growth_target(&[a, b], 100), None);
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

#[tokio::test]
async fn scans_reuse_the_first_and_next_commits_after_dropping_a_timestamp() -> Result<()> {
    use crate::cache::with_metadata_cache;
    use crate::datasource::IcebergScan;

    let url = Url::parse("file:///tmp/commit-history/").expect("table URL");
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let ctx = StoreContext::new(Arc::clone(&store), &url)?;
    let context = SessionContext::new_with_config(with_metadata_cache(Default::default()));
    context.register_object_store(&url, Arc::clone(&store));
    let cache = IcebergMetadataCache::of(context.state().config())?;
    let part = NestedField::optional(2, "part", Type::Primitive(PrimitiveType::Int));
    let schema = IcebergSchema::builder()
        .with_fields([
            NestedField::optional(1, "ts", Type::Primitive(PrimitiveType::Timestamp)).into(),
            part.clone().into(),
        ])
        .build()
        .expect("schema");
    let spec = identity_partition_spec();
    let bootstrap = crate::operations::bootstrap::bootstrap_empty_table_metadata(
        &url,
        &ctx,
        schema,
        spec.clone(),
        &[("format-version".into(), "3".into())],
        NewTableMetadataStyle::Hadoop,
    )
    .await?;
    let mut metadata = bootstrap.table_metadata;
    metadata.schemas.push(
        IcebergSchema::builder()
            .with_schema_id(1)
            .with_fields([part.into()])
            .build()
            .expect("schema without ts"),
    );
    metadata.current_schema_id = 1;
    ctx.prefixed
        .put(
            &Path::from(bootstrap.metadata_file),
            metadata.to_json().expect("metadata").into(),
        )
        .await?;

    for n in 1..=2 {
        let file = partitioned_data_file(&format!("{url}data/{n}.parquet"), spec.spec_id(), n);
        let actions = vec![
            encode_add_data_files(vec![file])?,
            encode_commit_meta(CommitMeta {
                table_uri: url.to_string(),
                row_count: 1,
                ..Default::default()
            })?,
        ];
        let input = MemorySourceConfig::try_new_exec(&[actions], iceberg_action_schema()?, None)?;
        let commit =
            IcebergCommitExec::new(input, url.clone(), None, SnapshotUpdateKind::FastAppend);
        commit
            .execute(0, context.task_ctx())?
            .next()
            .await
            .expect("commit result")?;
        let location = crate::table::find_latest_metadata_file(&store, &url).await?;
        let bytes = load_metadata_file_bytes(&store, &location).await?;
        let head = TableMetadata::from_json(&bytes).expect("metadata");
        let snapshot = head.current_snapshot().expect("snapshot");
        assert_eq!(snapshot.snapshot_id(), commit.snapshot_id());
        let mut scan = IcebergScan::new(
            &url,
            head.current_schema().expect("schema").clone(),
            snapshot.clone(),
            head.partition_specs.clone(),
            head.default_spec_id,
        )?;
        scan.set_table_metadata(&head, false)?;
        for _ in 0..1000 {
            cache.snapshots.run_pending_tasks().await;
            if cache.snapshot_entries() >= n as u64 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
        assert_eq!(cache.snapshot_entries(), n as u64);
        let planned = scan.plan_files(&context.state(), &[], None).await?;
        assert_eq!(planned.tasks.len(), n as usize);
        cache.snapshots.run_pending_tasks().await;
        assert_eq!(cache.snapshot_entries(), n as u64, "scan after commit {n}");
    }
    Ok(())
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
    UnreadableHead,
    UnlistableHead,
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
                MetadataWriteFault::UnreadableHead | MetadataWriteFault::UnlistableHead => {}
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
        if matches!(self.fault, MetadataWriteFault::UnreadableHead)
            && location.as_ref().ends_with(".metadata.json")
        {
            return Err(object_store::Error::Generic {
                store: "fault injection",
                source: "temporarily unreadable metadata".into(),
            });
        }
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
        if matches!(self.fault, MetadataWriteFault::UnlistableHead) {
            return Err(object_store::Error::Generic {
                store: "fault injection",
                source: "temporarily unreadable metadata".into(),
            });
        }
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
fn oldest_writer_deadline_wins_in_any_arrival_order() -> Result<()> {
    let early = Some(PublishDeadline::from_unix_millis(1));
    let late = Some(PublishDeadline::from_unix_millis(2));
    for inputs in [
        [early, None, late],
        [None, late, early],
        [late, early, None],
    ] {
        let mut accumulated = None;
        for publish_deadline in inputs {
            IcebergCommitExec::merge_writer_commit_meta(
                &mut accumulated,
                CommitMeta {
                    publish_deadline,
                    ..Default::default()
                },
            )?;
        }
        assert_eq!(accumulated.and_then(|meta| meta.publish_deadline), early);
    }
    Ok(())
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
async fn a_buffered_append_cannot_bootstrap_a_missing_table() -> Result<()> {
    let url = Url::parse("file:///missing/").expect("table URL");
    let meta = encode_commit_meta(CommitMeta {
        table_uri: url.to_string(),
        requirements: vec![TableRequirement::CurrentSchemaIdMatch {
            current_schema_id: 0,
        }],
        ..Default::default()
    })?;
    let input = MemorySourceConfig::try_new_exec(&[vec![meta]], iceberg_action_schema()?, None)?;
    let commit = IcebergCommitExec::new(input, url, None, SnapshotUpdateKind::FastAppend)
        .with_expected_table_uuid(Some(uuid::Uuid::new_v4()));
    let session = SessionContext::new();
    session.runtime_env().register_object_store(
        &Url::parse("file:///").expect("file URL"),
        Arc::new(object_store::memory::InMemory::new()),
    );
    let error = commit
        .execute(0, session.task_ctx())?
        .next()
        .await
        .expect("commit result")
        .expect_err("missing table");
    assert!(
        error.to_string().contains("TABLE_OR_VIEW_NOT_FOUND"),
        "{error}"
    );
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
                publish_deadline: None,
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
            for fault in [
                MetadataWriteFault::UnreadableHead,
                MetadataWriteFault::UnlistableHead,
            ] {
                let offline = SessionContext::new();
                offline.runtime_env().register_object_store(
                    &table_url,
                    Arc::new(FaultInjectingMetadataStore {
                        memory_store: Arc::clone(&memory),
                        fault,
                        fault_injected: AtomicBool::new(false),
                    }),
                );
                let error = commit
                    .execute(0, offline.task_ctx())
                    .expect("replay")
                    .try_collect::<Vec<_>>()
                    .await
                    .expect_err("head is unavailable");
                assert!(
                    error
                        .to_string()
                        .contains("temporarily unreadable metadata"),
                    "{error}"
                );
                store_ctx
                    .prefixed
                    .head(&task_path)
                    .await
                    .expect("a replay must retain the published task file");
            }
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
            text_index: None,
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
                    publish_deadline: None,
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
