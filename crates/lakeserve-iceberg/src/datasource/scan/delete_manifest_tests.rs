//! Scans of merge-on-read tables read only the delete manifests that may hold deletes for the
//! data files they select, concurrently and through the manifest cache, and find the deletes
//! that the index of every delete file finds for each file.
#![expect(clippy::expect_used, clippy::unwrap_used)]

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use datafusion::common::{Result, ScalarValue};
use datafusion::logical_expr::Expr;
use datafusion::prelude::{SessionConfig, SessionContext, col, lit};
use object_store::ObjectStoreExt;
use object_store::memory::InMemory;
use object_store::path::Path;
use url::Url;

use super::IcebergScan;
use crate::cache::{IcebergMetadataCache, IcebergMetadataCacheOptions};
use crate::io::StoreContext;
use crate::spec::manifest::{
    DataContentType, ManifestEntry, ManifestMetadata, ManifestStatus, ManifestWriterBuilder,
};
use crate::spec::manifest_list::{ManifestFile, ManifestListWriteContext, ManifestListWriter};
use crate::spec::snapshots::{Operation, SnapshotBuilder, Summary};
use crate::spec::types::{Literal, NestedField, PrimitiveLiteral, PrimitiveType, Type};
use crate::spec::{
    DataFile, Datum, FormatVersion, ManifestContentType, PartitionSpec, Schema, Transform,
};

/// A store that counts GETs by path and the most of them in flight at once, each taking
/// `latency`, as a remote object store's do.
#[derive(Debug)]
struct CountingStore {
    inner: InMemory,
    latency: Duration,
    gets: Mutex<HashMap<String, usize>>,
    in_flight: AtomicUsize,
    most_in_flight: AtomicUsize,
}

impl CountingStore {
    fn new(latency: Duration) -> Self {
        Self {
            inner: InMemory::new(),
            latency,
            gets: Mutex::default(),
            in_flight: AtomicUsize::new(0),
            most_in_flight: AtomicUsize::new(0),
        }
    }

    /// The GETs of paths that contain `part` since the last call, by path.
    fn take_gets(&self, part: &str) -> Vec<String> {
        let mut gets = self.gets.lock().unwrap_or_else(PoisonError::into_inner);
        let mut taken = gets
            .iter()
            .filter(|(path, _)| path.contains(part))
            .flat_map(|(path, n)| std::iter::repeat_n(file_name(path), *n))
            .collect::<Vec<_>>();
        gets.retain(|path, _| !path.contains(part));
        taken.sort();
        taken
    }
}

fn file_name(path: &str) -> String {
    path.rsplit('/').next().unwrap_or(path).to_string()
}

/// The indexes of the manifests `m{index}.avro` read since the last call, from `first` on.
fn manifests_read(store: &CountingStore, first: usize) -> Vec<usize> {
    let mut read = store
        .take_gets("/m")
        .iter()
        .filter_map(|name| name.strip_prefix('m')?.strip_suffix(".avro")?.parse().ok())
        .filter(|index| *index >= first)
        .collect::<Vec<usize>>();
    read.sort_unstable();
    read
}

impl std::fmt::Display for CountingStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "CountingStore")
    }
}

#[async_trait::async_trait]
impl object_store::ObjectStore for CountingStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        *(self.gets.lock().unwrap_or_else(PoisonError::into_inner))
            .entry(location.to_string())
            .or_default() += 1;
        let now = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        self.most_in_flight.fetch_max(now, Ordering::SeqCst);
        tokio::time::sleep(self.latency).await;
        self.in_flight.fetch_sub(1, Ordering::SeqCst);
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: futures::stream::BoxStream<'static, object_store::Result<Path>>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&Path>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&Path>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// `id BIGINT, p INT, s STRING, d DATE`, with an unpartitioned spec 0, spec 1 partitioned by
/// `p`, spec 2 by `p` and a bucket of `id`, and spec 3 by `s` and the day of `d`.
fn table_scan(name: &str) -> Result<IcebergScan> {
    let schema = Schema::builder()
        .with_schema_id(0)
        .with_fields([
            Arc::new(NestedField::optional(
                1,
                "id",
                Type::Primitive(PrimitiveType::Long),
            )),
            Arc::new(NestedField::optional(
                2,
                "p",
                Type::Primitive(PrimitiveType::Int),
            )),
            Arc::new(NestedField::optional(
                3,
                "s",
                Type::Primitive(PrimitiveType::String),
            )),
            Arc::new(NestedField::optional(
                4,
                "d",
                Type::Primitive(PrimitiveType::Date),
            )),
        ])
        .build()
        .map_err(|error| datafusion::common::plan_datafusion_err!("{error}"))?;
    let specs = vec![
        PartitionSpec::unpartitioned_spec(),
        PartitionSpec::builder()
            .with_spec_id(1)
            .add_field_with_id(2, 1000, "p", Transform::Identity)
            .build(),
        PartitionSpec::builder()
            .with_spec_id(2)
            .add_field_with_id(2, 1000, "p", Transform::Identity)
            .add_field_with_id(1, 1001, "b", Transform::Bucket(4))
            .build(),
        PartitionSpec::builder()
            .with_spec_id(3)
            .add_field_with_id(3, 1002, "s", Transform::Identity)
            .add_field_with_id(4, 1003, "d_day", Transform::Day)
            .build(),
    ];
    IcebergScan::new_empty(format!("memory:///{name}/"), schema, specs, 1)
}

fn spec(scan: &IcebergScan, id: i32) -> PartitionSpec {
    (scan.partition_specs.iter())
        .find(|spec| spec.spec_id() == id)
        .expect("spec")
        .clone()
}

fn file(
    content: DataContentType,
    path: &str,
    spec_id: i32,
    partition: Vec<Option<i32>>,
) -> DataFile {
    file_of(
        content,
        path,
        spec_id,
        partition
            .into_iter()
            .map(|value| value.map(PrimitiveLiteral::Int))
            .collect(),
    )
}

fn file_of(
    content: DataContentType,
    path: &str,
    spec_id: i32,
    partition: Vec<Option<PrimitiveLiteral>>,
) -> DataFile {
    let mut file: DataFile = serde_json::from_value(serde_json::json!({
        "content": "DATA", "file_path": path, "file_format": "PARQUET",
        "partition": [], "record_count": 10, "file_size_in_bytes": 100,
        "partition_spec_id": spec_id
    }))
    .expect("data file");
    file.content = content;
    file.partition = partition
        .into_iter()
        .map(|value| value.map(Literal::Primitive))
        .collect();
    if content == DataContentType::EqualityDeletes {
        file.equality_ids = vec![1];
    }
    file
}

/// One manifest of a table: its content, spec, sequence number and entries, each live with an
/// explicit data sequence number or inheriting the manifest's, or removed.
struct Manifest {
    schema: Option<Schema>,
    content: ManifestContentType,
    spec_id: i32,
    sequence_number: i64,
    entries: Vec<(DataFile, Entry)>,
    /// Whether the manifest list leaves out the manifest's partition summaries.
    without_summaries: bool,
}

#[derive(Clone, Copy)]
enum Entry {
    Added,
    Existing(i64),
    Deleted(i64),
}

impl Manifest {
    fn new(content: ManifestContentType, spec_id: i32, sequence_number: i64) -> Self {
        Self {
            content,
            spec_id,
            sequence_number,
            schema: None,
            entries: vec![],
            without_summaries: false,
        }
    }

    fn with(mut self, file: DataFile) -> Self {
        self.entries.push((file, Entry::Added));
        self
    }
}

/// Serves `scan`'s table from `store`, as one snapshot of `manifests`, named `m{index}.avro`.
async fn commit(
    scan: &mut IcebergScan,
    store: &Arc<CountingStore>,
    manifests: Vec<Manifest>,
) -> Result<()> {
    let table_url = Url::parse(scan.table_uri()).expect("table URL");
    let objects = StoreContext::new(Arc::clone(store) as _, &table_url)?.prefixed;
    let mut entries = Vec::with_capacity(manifests.len());
    // Use each commit's sequence number as its snapshot ID.
    let sequence = manifests
        .iter()
        .map(|m| m.sequence_number)
        .max()
        .unwrap_or(1);
    let location = |path: &str| match scan.format_version {
        FormatVersion::V3 => crate::io::absolute_location(&table_url, path),
        _ => path.to_string(),
    };
    let operation = if manifests
        .iter()
        .any(|m| m.sequence_number == sequence && m.content == ManifestContentType::Data)
    {
        Operation::Overwrite
    } else {
        Operation::Delete
    };
    let parent = (sequence > 1).then_some(sequence - 1);
    let snapshot_schema = manifests
        .iter()
        .find(|m| m.sequence_number == sequence)
        .and_then(|m| m.schema.as_ref())
        .unwrap_or(&scan.schema)
        .schema_id();
    let mut next_row_id = 0;
    let mut added_rows = 0;
    for (index, manifest) in manifests.into_iter().enumerate() {
        let path = format!("m{index}.avro");
        let snapshot_id = manifest.sequence_number;
        let schema = manifest.schema.as_ref().unwrap_or(&scan.schema);
        let mut writer = ManifestWriterBuilder::new(
            Some(snapshot_id),
            None,
            ManifestMetadata::new(
                Arc::new(schema.clone()),
                schema.schema_id(),
                spec(scan, manifest.spec_id),
                scan.format_version,
                manifest.content,
            ),
        )
        .build();
        for (file, entry) in manifest.entries {
            match entry {
                Entry::Added => writer.add(file),
                Entry::Existing(seq) => writer
                    .add_existing_entry(ManifestEntry::new(
                        ManifestStatus::Existing,
                        Some(seq),
                        Some(seq),
                        Some(seq),
                        file,
                    ))
                    .expect("existing entry"),
                Entry::Deleted(seq) => writer
                    .add_deleted_entry(ManifestEntry::new(
                        ManifestStatus::Deleted,
                        Some(snapshot_id),
                        Some(seq),
                        Some(seq),
                        file,
                    ))
                    .expect("deleted entry"),
            }
        }
        let bytes = writer.to_avro_bytes_v2().expect("manifest bytes");
        let length = bytes.len() as i64;
        objects
            .put(&Path::from(path.as_str()), bytes.into())
            .await?;
        let mut entry = writer
            .into_manifest_file(location(&path), manifest.sequence_number, snapshot_id)
            .expect("manifest file");
        entry.manifest_length = length;
        if manifest.without_summaries {
            entry.partitions = None;
        }
        entries.push(entry);
    }
    if scan.format_version == FormatVersion::V3 {
        // Allocate row IDs in commit order, independently of the manifest list order.
        let mut data = entries
            .iter_mut()
            .filter(|entry| entry.content == ManifestContentType::Data)
            .collect::<Vec<_>>();
        data.sort_by_key(|entry| entry.sequence_number);
        for entry in data {
            entry.first_row_id = Some(next_row_id);
            let rows = entry.added_rows_count.unwrap_or(0) + entry.existing_rows_count.unwrap_or(0);
            next_row_id += rows;
            if entry.sequence_number == sequence {
                added_rows += rows;
            }
        }
    }
    let mut list = ManifestListWriter::new();
    for entry in entries {
        list.append(entry);
    }
    let first_row_id =
        (scan.format_version == FormatVersion::V3).then_some(next_row_id - added_rows);
    let bytes = list
        .to_bytes_with_context(ManifestListWriteContext {
            version: scan.format_version,
            snapshot_id: sequence,
            parent_snapshot_id: parent,
            sequence_number: sequence,
            first_row_id,
        })
        .expect("manifest list");
    objects.put(&Path::from("list.avro"), bytes.into()).await?;
    let mut snapshot = SnapshotBuilder::new()
        .with_snapshot_id(sequence)
        .with_sequence_number(sequence)
        .with_schema_id(snapshot_schema)
        .with_manifest_list(location("list.avro"))
        .with_summary(Summary::new(operation));
    if let Some(parent) = parent {
        snapshot = snapshot.with_parent_snapshot_id(parent);
    }
    if let Some(id) = first_row_id {
        snapshot = snapshot.with_first_row_id(id).with_added_rows(added_rows);
    }
    scan.snapshot = Some(snapshot.build().expect("snapshot"));
    Ok(())
}

fn session(
    store: &Arc<CountingStore>,
    scan: &IcebergScan,
) -> (SessionContext, Arc<IcebergMetadataCache>) {
    let cache = Arc::new(IcebergMetadataCache::new(
        &IcebergMetadataCacheOptions::default(),
    ));
    let context =
        SessionContext::new_with_config(SessionConfig::new().with_extension(Arc::clone(&cache)));
    let table_url = Url::parse(scan.table_uri()).expect("table URL");
    context.register_object_store(&table_url, Arc::clone(store) as _);
    (context, cache)
}

/// For each file a scan with `filters` plans, its path and the paths of the position and
/// equality deletes the plan applies to it, and the same from the index of every delete file.
async fn planned_and_expected(
    scan: &IcebergScan,
    context: &SessionContext,
    cache: &IcebergMetadataCache,
    filters: &[Expr],
) -> Result<(Vec<String>, Vec<String>)> {
    let state = context.state();
    let planned = scan.plan_files(&state, filters, None).await?;
    let table_url = Url::parse(scan.table_uri()).expect("table URL");
    let store_ctx = StoreContext::new(
        crate::utils::get_object_store_from_session(&state, &table_url)?,
        &table_url,
    )?;
    let files = scan.load_snapshot_files(cache, &store_ctx).await?;
    let all = files
        .delete_index(
            &scan.partition_specs,
            scan.format_version,
            &cache.manifests,
            &store_ctx,
        )
        .await?;
    let describe = |path: &str, positional: &[crate::spec::DeleteFileRef], equality: &[_]| {
        let paths = |refs: &[crate::spec::DeleteFileRef]| {
            refs.iter()
                .map(|r| format!("{}@{}", r.data_file.file_path, r.data_sequence_number))
                .collect::<Vec<_>>()
                .join(",")
        };
        format!(
            "{path}: pos [{}] eq [{}]",
            paths(positional),
            paths(equality)
        )
    };
    let mut got = Vec::new();
    let mut expected = Vec::new();
    for task in &planned.tasks {
        let path = &task.data_file.file_path;
        got.push(describe(
            path,
            &task.deletes.positional,
            &task.deletes.equality,
        ));
        let matched = all
            .as_ref()
            .map(|index| index.for_data_file(&task.data_file, task.data_sequence_number))
            .unwrap_or_default();
        expected.push(describe(path, &matched.positional, &matched.equality));
    }
    Ok((got, expected))
}

fn date_schema(id: i32, primitive: PrimitiveType) -> Schema {
    Schema::builder()
        .with_schema_id(id)
        .with_fields([NestedField::optional(1, "d", Type::Primitive(primitive)).into()])
        .build()
        .expect("schema")
}

#[test]
fn dropped_date_columns_use_the_last_known_type_unless_the_scan_reads_them() {
    use crate::datasource::date_promotions::DatePromotions;

    let date = date_schema(0, PrimitiveType::Date);
    let history = [date.clone(), date_schema(1, PrimitiveType::TimestampNs)];
    let dropped = Schema::builder().with_schema_id(2).build().expect("schema");
    let promotions = DatePromotions::for_scan(FormatVersion::V3, &dropped, &history);
    assert_eq!(
        promotions.dates_in(&date).collect::<Vec<_>>(),
        [(1, &PrimitiveType::TimestampNs)]
    );
    assert!(DatePromotions::for_scan(FormatVersion::V3, &date, &history).is_empty());
    assert!(promotions.dates_in(&history[1]).next().is_none());
    assert!(DatePromotions::for_scan(FormatVersion::V2, &history[1], &history).is_empty());
}

#[test]
fn an_out_of_range_date_loses_its_bounds_but_cannot_lose_its_partition_key() {
    use crate::datasource::date_promotions::DatePromotions;

    let day = 106_752; // Midnight is beyond i64::MAX nanoseconds.
    let mut data = file(DataContentType::Data, "data", 1, vec![Some(day), Some(42)]);
    let original = data.partition.clone();
    let bound = Datum::new(PrimitiveType::Date, PrimitiveLiteral::Int(day));
    data.lower_bounds.insert(1, bound.clone());
    data.upper_bounds.insert(1, bound);
    let spec = |transform| {
        PartitionSpec::builder()
            .with_spec_id(1)
            .add_field_with_id(1, 1000, "part", transform)
            .add_field_with_id(2, 1001, "other", Transform::Identity)
            .build()
    };
    let ty = PrimitiveType::TimestampNs;
    DatePromotions::apply(&mut data, &spec(Transform::Day), 1, &ty);
    assert!(data.lower_bounds.is_empty() && data.upper_bounds.is_empty());
    assert_eq!(data.partition, original);
    DatePromotions::apply(&mut data, &spec(Transform::Identity), 1, &ty);
    assert_eq!(data.partition, original);

    // The day transform keeps day units even when midnight fits.
    let mut transformed = file(DataContentType::Data, "day", 1, vec![Some(19723), Some(42)]);
    let original = transformed.partition.clone();
    DatePromotions::apply(&mut transformed, &spec(Transform::Day), 1, &ty);
    assert_eq!(transformed.partition, original);
}

const MIDNIGHT: i64 = 1_704_067_200_000_000;

fn dated_manifest(
    path: &str,
    spec_id: i32,
    seq: i64,
    kind: DataContentType,
    timestamp: Option<i64>,
) -> Manifest {
    let content = if kind == DataContentType::Data {
        ManifestContentType::Data
    } else {
        ManifestContentType::Deletes
    };
    let bound = match timestamp {
        Some(value) => Datum::new(PrimitiveType::Timestamp, PrimitiveLiteral::Long(value)),
        None => Datum::new(PrimitiveType::Date, PrimitiveLiteral::Int(19723)),
    };
    let mut file = file_of(kind, &format!("memory:///dates/{path}"), spec_id, vec![]);
    if spec_id == 1 {
        file.partition
            .push(Some(Literal::Primitive(bound.literal.clone())));
    }
    file.null_value_counts.insert(1, 0);
    file.lower_bounds.insert(1, bound.clone());
    file.upper_bounds.insert(1, bound);
    let mut manifest = Manifest::new(content, spec_id, seq).with(file);
    manifest.schema = timestamp
        .is_none()
        .then(|| date_schema(0, PrimitiveType::Date));
    manifest
}

async fn promoted_scan(
    store: &Arc<CountingStore>,
    manifests: Vec<Manifest>,
) -> Result<(IcebergScan, crate::spec::TableMetadata)> {
    let spec = PartitionSpec::builder()
        .with_spec_id(1)
        .add_field_with_id(1, 1000, "d", Transform::Identity)
        .build();
    let mut scan = IcebergScan::new_empty(
        "memory:///dates/",
        date_schema(1, PrimitiveType::Timestamp),
        vec![PartitionSpec::unpartitioned_spec(), spec],
        1,
    )?;
    // A scan starts with v2 defaults until the table metadata supplies its version.
    assert!(scan.date_promotions().is_empty());
    let mut metadata: crate::spec::TableMetadata = serde_json::from_value(serde_json::json!({
        "format-version": 3, "location": scan.table_uri(),
        "table-uuid": "12345678-1234-1234-1234-123456789012",
        "last-updated-ms": 1, "last-column-id": 1, "current-schema-id": 1,
        "schemas": [date_schema(0, PrimitiveType::Date), scan.schema],
        "partition-specs": scan.partition_specs, "default-spec-id": 1, "last-partition-id": 1000,
        "default-sort-order-id": 0, "sort-orders": [{"order-id": 0, "fields": []}]
    }))
    .expect("metadata");
    scan.set_table_metadata(&metadata, false)?;
    commit(&mut scan, store, manifests).await?;
    let snapshot = scan.snapshot.clone().expect("snapshot");
    metadata.current_snapshot_id = Some(snapshot.snapshot_id());
    metadata.last_sequence_number = snapshot.sequence_number();
    metadata.next_row_id = Some(snapshot.first_row_id.unwrap() + snapshot.added_rows.unwrap());
    metadata.snapshots.push(snapshot);
    Ok((scan, metadata))
}

#[tokio::test]
async fn a_promoted_date_keeps_deletes_written_before_and_after_promotion() -> Result<()> {
    use DataContentType::{Data, EqualityDeletes};
    let store = Arc::new(CountingStore::new(Duration::ZERO));
    let (scan, mut metadata) = promoted_scan(
        &store,
        vec![
            dated_manifest("data", 1, 1, Data, None),
            dated_manifest("old", 1, 2, EqualityDeletes, None),
            dated_manifest("new", 1, 3, EqualityDeletes, Some(MIDNIGHT)),
            dated_manifest("global", 0, 4, EqualityDeletes, Some(MIDNIGHT)),
            dated_manifest("other", 1, 5, EqualityDeletes, Some(19723)),
        ],
    )
    .await?;
    let (context, cache) = session(&store, &scan);
    let filter = col("d").eq(lit(ScalarValue::TimestampMicrosecond(Some(MIDNIGHT), None)));
    // After switching back to the unpartitioned spec and dropping d, its deletes still apply.
    let schema = Schema::builder().with_schema_id(2).build().expect("schema");
    metadata.default_spec_id = 0;
    metadata.current_schema_id = 2;
    metadata.schemas.push(schema.clone());
    let mut dropped = IcebergScan::new(
        scan.table_uri(),
        schema,
        scan.snapshot.clone().unwrap(),
        scan.partition_specs.clone(),
        0,
    )?;
    dropped.set_table_metadata(&metadata, false)?;
    for (scan, filters) in [(&scan, std::slice::from_ref(&filter)), (&dropped, &[])] {
        let (planned, all) = planned_and_expected(scan, &context, &cache, filters).await?;
        assert_eq!(
            planned,
            [concat!(
                "memory:///dates/data: pos [] eq [memory:///dates/old@2,",
                "memory:///dates/new@3,memory:///dates/global@4]"
            )]
        );
        assert_eq!(planned, all);
    }
    Ok(())
}

fn overflowing_manifest(path: &str, sequence: i64, content: DataContentType) -> Manifest {
    let mut manifest = dated_manifest(path, 1, sequence, content, None);
    let file = &mut manifest.entries[0].0;
    file.partition[0] = Some(Literal::Primitive(PrimitiveLiteral::Int(i32::MAX)));
    file.lower_bounds.clear();
    file.upper_bounds.clear();
    manifest
}

#[tokio::test]
async fn an_out_of_range_date_matches_only_deletes_of_its_partition() -> Result<()> {
    use DataContentType::{Data, EqualityDeletes};
    let store = Arc::new(CountingStore::new(Duration::ZERO));
    let day = i32::MAX;
    let (scan, metadata) = promoted_scan(
        &store,
        vec![
            overflowing_manifest("data", 1, Data),
            overflowing_manifest("old", 2, EqualityDeletes),
            dated_manifest("other", 1, 3, EqualityDeletes, Some(i64::from(day))),
        ],
    )
    .await?;
    let (context, _) = session(&store, &scan);
    let planned = scan.plan_files(&context.state(), &[], None).await?;
    assert_eq!(planned.tasks.len(), 1);
    let deletes = &planned.tasks[0].deletes.equality;
    let stats =
        scan.create_file_statistics(&planned.tasks[0].data_file, &super::StatisticsColumns::All);
    assert_eq!(
        stats.column_statistics[0].min_value,
        super::Precision::Absent
    );
    assert_eq!(deletes.len(), 1);
    assert_eq!(deletes[0].data_file.file_path, "memory:///dates/old");
    // Only the unrelated timestamp delete arrived after the rewrite started.
    validate_rewrite(store, &metadata, 2).await
}

async fn validate_rewrite(
    store: Arc<CountingStore>,
    metadata: &crate::spec::TableMetadata,
    start: i64,
) -> Result<()> {
    use crate::operations::SnapshotUpdateKind;
    use crate::physical_plan::commit::validation::{
        CommitValidation, ConflictFilter, IsolationLevel, PendingCommit,
    };
    let pending = PendingCommit {
        kind: SnapshotUpdateKind::RowLevelRewrite,
        dynamic_partition_overwrite: false,
        added_data_files: &[],
        added_delete_files: &[],
        removed_data_file_paths: &["memory:///dates/data".to_string()],
    };
    let validation = CommitValidation {
        starting_snapshot_id: Some(start),
        isolation_level: Some(IsolationLevel::Snapshot),
        filter: ConflictFilter::always_true(),
        removes_matching_files: false,
    };
    let ctx = StoreContext::new(store, &Url::parse(&metadata.location).unwrap())?;
    validation.validate(&ctx, metadata, &pending).await
}

#[tokio::test]
async fn a_concurrent_delete_at_midnight_conflicts_with_rewriting_the_day() -> Result<()> {
    // A fast-forward can expose a date-era delete after the table has been promoted.
    // The same numerical value in microseconds is a different partition.
    for (data, delete, conflicts) in [
        (None, None, true),
        (None, Some(MIDNIGHT), true),
        (None, Some(19723), false),
        (Some(MIDNIGHT), Some(MIDNIGHT), true),
        (Some(MIDNIGHT), Some(19723), false),
    ] {
        let store = Arc::new(CountingStore::new(Duration::ZERO));
        let (_, metadata) = promoted_scan(
            &store,
            vec![
                dated_manifest("data", 1, 1, DataContentType::Data, data),
                dated_manifest("delete", 1, 2, DataContentType::EqualityDeletes, delete),
            ],
        )
        .await?;
        let result = validate_rewrite(store, &metadata, 1).await;
        if conflicts {
            assert!(
                result
                    .expect_err("same partition")
                    .to_string()
                    .contains("found new delete for replaced data file")
            );
        } else {
            result?;
        }
    }
    Ok(())
}

fn list_files(scan: &IcebergScan) -> super::list_files::ListFiles {
    super::list_files::ListFiles {
        table_url: scan.table_uri.clone(),
        snapshot: scan.snapshot.clone().unwrap(),
        format_version: scan.format_version,
        schema: scan.schema.clone(),
        schemas: scan.schema_history.clone(),
        specs: scan.partition_specs.clone(),
        predicate: None,
        filter: None,
        read_schema: scan.arrow_schema.clone(),
        limit: None,
        top_n: scan.top_n.clone(),
        statistics: vec![],
        identities: vec![],
        answers: None,
    }
}

#[tokio::test]
async fn an_out_of_range_date_cannot_select_an_overwrite() -> Result<()> {
    let store = Arc::new(CountingStore::new(Duration::ZERO));
    let (scan, _) = promoted_scan(
        &store,
        vec![overflowing_manifest("data", 1, DataContentType::Data)],
    )
    .await?;
    let (context, _) = session(&store, &scan);
    let condition = col("d").lt(lit(ScalarValue::TimestampMicrosecond(Some(MIDNIGHT), None)));
    let paths = scan
        .predicate_overwrite_paths(&context.state(), &condition)
        .await;
    assert!(
        paths
            .expect_err("no representable partition value")
            .to_string()
            .contains("out of range")
    );
    assert_eq!(
        scan.predicate_overwrite_paths(&context.state(), &lit(true))
            .await?,
        ["memory:///dates/data"]
    );
    Ok(())
}

#[tokio::test]
async fn an_out_of_range_date_in_a_listing_is_not_a_timestamp_bound() -> Result<()> {
    use super::list_files::FileColumn;
    let store = Arc::new(CountingStore::new(Duration::ZERO));
    let (mut scan, _) = promoted_scan(
        &store,
        vec![
            dated_manifest("new", 1, 2, DataContentType::Data, Some(MIDNIGHT)),
            overflowing_manifest("data", 1, DataContentType::Data),
        ],
    )
    .await?;
    scan.partition_specs.retain(|spec| spec.spec_id() == 1);
    let (context, _) = session(&store, &scan);
    let state = context.state();
    let planned = scan.plan_files(&state, &[], None).await?;
    let mut list = list_files(&scan);
    let column = FileColumn {
        field_id: 1,
        data_type: scan.arrow_schema.field(0).data_type().clone(),
    };
    let specs = HashMap::from([(1, &scan.partition_specs[0])]);
    let old = planned
        .tasks
        .iter()
        .find(|task| task.data_file.file_path.ends_with("/data"))
        .unwrap();
    assert_eq!(old.data_file.first_row_id, Some(0));
    let new = planned
        .tasks
        .iter()
        .find(|task| task.data_file.file_path.ends_with("/new"))
        .unwrap();
    assert_eq!(new.data_file.first_row_id, Some(10));
    assert_eq!(
        list.bounds(&old.data_file, &column, &specs),
        (None, None, None)
    );
    // The cached listing has both files, but only the first timestamp is needed.
    list.identities.push(column);
    list.limit = Some(1);
    let exec = super::list_files::IcebergListFilesExec::try_new(list.clone())?;
    let batches = datafusion::physical_plan::collect(Arc::new(exec), context.task_ctx()).await?;
    assert_eq!(
        ScalarValue::try_from_array(batches[0].column(5), 0)?,
        ScalarValue::TimestampMicrosecond(Some(MIDNIGHT), None)
    );

    list.limit = None;
    let exec = super::list_files::IcebergListFilesExec::try_new(list)?;
    let error = datafusion::physical_plan::collect(Arc::new(exec), context.task_ctx())
        .await
        .expect_err("the second timestamp cannot be represented");
    assert!(error.to_string().contains("out of range"));

    // A streamed count needs neither timestamp.
    let read = scan
        .scan_listed_files(&state, Some(&vec![]), &[], None)
        .await?;
    let listing = Arc::clone(read.children()[0]);
    let batches = datafusion::physical_plan::collect(listing, context.task_ctx()).await?;
    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        2
    );
    Ok(())
}

#[tokio::test]
async fn top_n_orders_dates_as_timestamps_without_changing_the_metadata_view() -> Result<()> {
    use DataContentType::Data;

    use super::planning::TopNFiles;
    use super::snapshot_files::SnapshotFiles;
    let store = Arc::new(CountingStore::new(Duration::ZERO));
    let (mut scan, _) = promoted_scan(
        &store,
        vec![
            dated_manifest("old", 0, 1, Data, None),
            dated_manifest("new", 0, 2, Data, Some(MIDNIGHT - 1)),
        ],
    )
    .await?;
    let (context, cache) = session(&store, &scan);
    let url = Url::parse(scan.table_uri()).unwrap();
    let ctx = StoreContext::new(store, &url)?;
    let raw = SnapshotFiles::load(
        &cache,
        &url,
        &ctx,
        scan.snapshot.as_ref().unwrap().manifest_list(),
        FormatVersion::V3,
    )
    .await?;
    // Load the already timestamped manifest both ways. Only the key grows for a scan.
    raw.data_manifests()[1]
        .files(&cache.manifests, &ctx, true)
        .await?;
    cache.manifests.run_pending_tasks().await;
    let raw_bytes = cache.manifests_memory_used();
    assert!(raw_bytes > 0);
    let resolved = scan.load_snapshot_files(&cache, &ctx).await?;
    resolved.data_manifests()[1]
        .files(&cache.manifests, &ctx, true)
        .await?;
    cache.manifests.run_pending_tasks().await;
    assert_eq!(cache.manifests.entry_count(), 2);
    assert!(cache.manifests_memory_used() > 2 * raw_bytes);

    let files = raw.data_manifests()[0]
        .files(&cache.manifests, &ctx, true)
        .await?;
    assert_eq!(
        files[0].data_file.lower_bounds[&1].literal,
        PrimitiveLiteral::Int(19723)
    );
    let filter = col("d").gt_eq(lit(ScalarValue::TimestampMicrosecond(
        Some(MIDNIGHT - 1),
        None,
    )));
    for (descending, first) in [(false, "new"), (true, "old")] {
        scan.top_n = Some(TopNFiles {
            field_id: 1,
            descending,
            nulls_first: false,
            fetch: 1,
        });
        let plan = scan
            .plan_files(&context.state(), std::slice::from_ref(&filter), None)
            .await?;
        assert_eq!(plan.tasks.len(), 1);
        assert_eq!(
            plan.tasks[0].data_file.file_path,
            format!("memory:///dates/{first}")
        );

        // An unfiltered streamed scan chooses its top-N during listing instead.
        let list = super::list_files::IcebergListFilesExec::try_new(list_files(&scan))?;
        let listed = datafusion::physical_plan::collect(Arc::new(list), context.task_ctx()).await?;
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].num_rows(), 1);
        assert_eq!(
            ScalarValue::try_from_array(listed[0].column(0), 0)?,
            ScalarValue::Utf8(Some(format!("memory:///dates/{first}")))
        );
    }
    Ok(())
}

#[tokio::test]
async fn early_and_catalog_reads_warm_the_promoted_snapshot() -> Result<()> {
    let store = Arc::new(CountingStore::new(Duration::ZERO));
    let (mut scan, mut metadata) = promoted_scan(
        &store,
        vec![
            dated_manifest("data", 1, 1, DataContentType::Data, None),
            dated_manifest("new", 1, 2, DataContentType::Data, Some(MIDNIGHT)),
        ],
    )
    .await?;
    // The current schema need not be the last schema in the catalog response.
    metadata.schemas.reverse();
    scan.set_table_metadata(&metadata, false)?;
    let url = Url::parse(scan.table_uri()).unwrap();
    let path = scan.snapshot.as_ref().unwrap().manifest_list();
    for (catalog, with_id) in [(false, false), (true, false), (true, true)] {
        let (context, cache) = session(&store, &scan);
        if !catalog {
            scan.load_snapshot_early(&context.state());
        } else if with_id {
            cache.prefetch_refreshed_snapshot_with_schema(
                url.clone(),
                store.clone(),
                path,
                scan.format_version,
                scan.schema_history.clone(),
                Some(metadata.current_schema_id),
            )?;
        } else {
            cache.prefetch_refreshed_snapshot(
                url.clone(),
                store.clone(),
                path,
                scan.format_version,
                scan.schema_history.clone(),
            )?;
        }
        for _ in 0..1000 {
            cache.snapshots.run_pending_tasks().await;
            if cache.snapshot_entries() != 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert_eq!(cache.snapshot_entries(), 1);
        let plan = scan.plan_files(&context.state(), &[], None).await?;
        assert_eq!(plan.tasks.len(), 2);
        cache.snapshots.run_pending_tasks().await;
        assert_eq!(cache.snapshot_entries(), 1, "catalog: {catalog}");
    }
    Ok(())
}

/// A table of `partitions` partitions of spec 1, each with a data file at sequence number 1, a
/// delete manifest of position deletes and one of equality deletes at sequence number 2, and an
/// unpartitioned delete manifest of a global equality delete.
fn partitioned_table(partitions: i32) -> Vec<Manifest> {
    let mut manifests = vec![];
    for p in 0..partitions {
        manifests.push(Manifest::new(ManifestContentType::Data, 1, 1).with(file(
            DataContentType::Data,
            &format!("data-{p}.parquet"),
            1,
            vec![Some(p)],
        )));
    }
    for p in 0..partitions {
        manifests.push(Manifest::new(ManifestContentType::Deletes, 1, 2).with(file(
            DataContentType::PositionDeletes,
            &format!("pos-{p}.parquet"),
            1,
            vec![Some(p)],
        )));
        manifests.push(Manifest::new(ManifestContentType::Deletes, 1, 2).with(file(
            DataContentType::EqualityDeletes,
            &format!("eq-{p}.parquet"),
            1,
            vec![Some(p)],
        )));
    }
    manifests.push(Manifest::new(ManifestContentType::Deletes, 0, 2).with(file(
        DataContentType::EqualityDeletes,
        "global-eq.parquet",
        0,
        vec![],
    )));
    manifests
}

/// The indexes of the delete manifests of `partitioned_table(partitions)` that hold the deletes
/// of partition `p`, and of the global one.
fn delete_manifests_of(partitions: usize, p: usize) -> Vec<usize> {
    let first = partitions + 2 * p;
    vec![first, first + 1, 3 * partitions]
}

#[tokio::test]
async fn a_selective_scan_reads_only_the_delete_manifests_of_its_partitions() -> Result<()> {
    let mut scan = table_scan("selective")?;
    let store = Arc::new(CountingStore::new(Duration::ZERO));
    commit(&mut scan, &store, partitioned_table(8)).await?;
    let (context, cache) = session(&store, &scan);
    store.take_gets("");

    let filter = [col("p").eq(lit(3))];
    let planned = scan.plan_files(&context.state(), &filter, None).await?;
    assert_eq!(planned.tasks.len(), 1, "one file of partition 3");
    let task = &planned.tasks[0];
    assert_eq!(task.data_file.file_path, "data-3.parquet");
    let deletes = |refs: &[crate::spec::DeleteFileRef]| {
        refs.iter()
            .map(|r| r.data_file.file_path.clone())
            .collect::<Vec<_>>()
    };
    assert_eq!(deletes(&task.deletes.positional), ["pos-3.parquet"]);
    assert_eq!(
        deletes(&task.deletes.equality),
        ["eq-3.parquet", "global-eq.parquet"]
    );
    // Of the 17 delete manifests, those of partition 3 and the global one.
    assert_eq!(manifests_read(&store, 8), delete_manifests_of(8, 3));

    // Warm: the same partition reads nothing; another reads only its own manifests.
    store.take_gets("");
    scan.plan_files(&context.state(), &filter, None).await?;
    assert_eq!(store.take_gets(""), Vec::<String>::new());
    scan.plan_files(&context.state(), &[col("p").eq(lit(5))], None)
        .await?;
    assert_eq!(manifests_read(&store, 8), delete_manifests_of(8, 5)[..2]);

    // A full scan reads the delete manifests that no scan has read, and finds every delete.
    let (planned, expected) = planned_and_expected(&scan, &context, &cache, &[]).await?;
    assert_eq!(planned, expected);
    assert_eq!(planned.len(), 8);
    let mut unread = (8..25).collect::<Vec<_>>();
    unread.retain(|i| ![14, 15, 18, 19, 24].contains(i));
    assert_eq!(manifests_read(&store, 8), unread);
    Ok(())
}

#[tokio::test]
async fn a_scan_reads_delete_manifests_concurrently() -> Result<()> {
    let mut scan = table_scan("concurrent")?;
    let store = Arc::new(CountingStore::new(Duration::from_millis(20)));
    commit(&mut scan, &store, partitioned_table(8)).await?;
    let (context, _) = session(&store, &scan);
    // Read the manifest list and the data manifests, then measure the delete manifests' reads.
    let table_url = Url::parse(scan.table_uri()).expect("table URL");
    let store_ctx = StoreContext::new(Arc::clone(&store) as _, &table_url)?;
    let cache = scan.metadata_cache(&context.state())?;
    let files = scan.load_snapshot_files(&cache, &store_ctx).await?;
    store.most_in_flight.store(0, Ordering::SeqCst);
    files
        .delete_index(
            &scan.partition_specs,
            scan.format_version,
            &cache.manifests,
            &store_ctx,
        )
        .await?;
    assert_eq!(manifests_read(&store, 8).len(), 17);
    assert!(
        store.most_in_flight.load(Ordering::SeqCst) > 1,
        "delete manifests were read one at a time"
    );
    Ok(())
}

#[tokio::test]
async fn delete_manifests_that_cannot_apply_are_left_unread() -> Result<()> {
    let mut scan = table_scan("cannot-apply")?;
    let store = Arc::new(CountingStore::new(Duration::ZERO));
    let mut stale = Manifest::new(ManifestContentType::Deletes, 1, 3).with(file(
        DataContentType::PositionDeletes,
        "stale-pos.parquet",
        1,
        vec![Some(1)],
    ));
    stale.entries[0].1 = Entry::Existing(2);
    let mut removed = Manifest::new(ManifestContentType::Deletes, 1, 5).with(file(
        DataContentType::PositionDeletes,
        "removed-pos.parquet",
        1,
        vec![Some(1)],
    ));
    removed.entries[0].1 = Entry::Deleted(5);
    let manifests = vec![
        // m0: the data file, rewritten at sequence number 4 by a compaction.
        Manifest::new(ManifestContentType::Data, 1, 4).with(file(
            DataContentType::Data,
            "data-1.parquet",
            1,
            vec![Some(1)],
        )),
        // m1: older position deletes than the file.
        Manifest::new(ManifestContentType::Deletes, 1, 3).with(file(
            DataContentType::PositionDeletes,
            "old-pos.parquet",
            1,
            vec![Some(1)],
        )),
        // m2: an existing entry of an older delete, in a manifest rewritten before the file.
        stale,
        // m3: equality deletes of the file's sequence number, which apply to older files only.
        Manifest::new(ManifestContentType::Deletes, 1, 4).with(file(
            DataContentType::EqualityDeletes,
            "same-eq.parquet",
            1,
            vec![Some(1)],
        )),
        // m4: no live entries.
        removed,
        // m5: deletes of spec 2, whose files the scan has none of.
        Manifest::new(ManifestContentType::Deletes, 2, 6).with(file(
            DataContentType::PositionDeletes,
            "other-spec-pos.parquet",
            2,
            vec![Some(1), Some(0)],
        )),
        // m6: a later position delete of the file's partition.
        Manifest::new(ManifestContentType::Deletes, 1, 6).with(file(
            DataContentType::PositionDeletes,
            "new-pos.parquet",
            1,
            vec![Some(1)],
        )),
        // m7: an unpartitioned position delete, as old as the file.
        Manifest::new(ManifestContentType::Deletes, 0, 4).with(file(
            DataContentType::PositionDeletes,
            "unpartitioned-pos.parquet",
            0,
            vec![],
        )),
    ];
    commit(&mut scan, &store, manifests).await?;
    let (context, cache) = session(&store, &scan);
    store.take_gets("");
    let planned = scan.plan_files(&context.state(), &[], None).await?;
    // m3 may hold a delete of sequence number 4 that applies to the file by position, and m7 a
    // global equality delete, as far as the manifest list tells.
    assert_eq!(manifests_read(&store, 0), [0, 3, 6, 7]);
    assert_eq!(planned.tasks.len(), 1, "one file");
    let task = &planned.tasks[0];
    let paths = (task.deletes.positional.iter())
        .chain(&task.deletes.equality)
        .map(|r| r.data_file.file_path.as_str())
        .collect::<Vec<_>>();
    assert_eq!(paths, ["new-pos.parquet"]);
    let (planned, expected) = planned_and_expected(&scan, &context, &cache, &[]).await?;
    assert_eq!(planned, expected);
    Ok(())
}

#[tokio::test]
async fn delete_manifests_whose_partitions_are_unknown_are_read() -> Result<()> {
    let mut scan = table_scan("unknown")?;
    let store = Arc::new(CountingStore::new(Duration::ZERO));
    let mut manifests = partitioned_table(3);
    // m3, the position deletes of partition 0, without summaries in the manifest list.
    manifests[3].without_summaries = true;
    // m10, of partition 0 of a spec that the table's metadata does not have.
    manifests.push(Manifest::new(ManifestContentType::Deletes, 1, 2).with(file(
        DataContentType::PositionDeletes,
        "unknown-spec-pos.parquet",
        1,
        vec![Some(0)],
    )));
    commit(&mut scan, &store, manifests).await?;
    let table_url = Url::parse(scan.table_uri()).expect("table URL");
    let store_ctx = StoreContext::new(Arc::clone(&store) as _, &table_url)?;
    let list = crate::io::load_manifest_list(&store_ctx, "list.avro").await?;
    let mut writer = ManifestListWriter::new();
    for entry in list.entries() {
        let mut entry: ManifestFile = entry.clone();
        if entry.manifest_path == "m10.avro" {
            entry.partition_spec_id = 9;
        }
        writer.append(entry);
    }
    let bytes = writer.to_bytes(FormatVersion::V2).expect("manifest list");
    (store_ctx.prefixed)
        .put(&Path::from("list.avro"), bytes.into())
        .await?;
    let (context, cache) = session(&store, &scan);
    store.take_gets("");
    let filter = [col("p").eq(lit(2))];
    scan.plan_files(&context.state(), &filter, None).await?;
    let mut expected = delete_manifests_of(3, 2);
    expected.extend([3, 10]);
    expected.sort_unstable();
    assert_eq!(manifests_read(&store, 3), expected);
    let (planned, expected) = planned_and_expected(&scan, &context, &cache, &filter).await?;
    assert_eq!(planned, expected);
    Ok(())
}

/// Strings that order differently by UTF-16 code units than by code points among them.
const STRINGS: [&str; 6] = ["", "a", "b", "\u{e9}", "\u{E000}", "\u{10000}"];

fn random_partition(rng: &mut Rng, spec_id: i32) -> Vec<Option<PrimitiveLiteral>> {
    let maybe = |rng: &mut Rng, value: PrimitiveLiteral| (!rng.chance(10)).then_some(value);
    let p = PrimitiveLiteral::Int(rng.below(6) as i32);
    match spec_id {
        0 => vec![],
        1 => vec![maybe(rng, p)],
        2 => vec![
            maybe(rng, p),
            Some(PrimitiveLiteral::Int(rng.below(4) as i32)),
        ],
        _ => {
            let s = STRINGS[rng.below(STRINGS.len() as u64) as usize];
            let s = maybe(rng, PrimitiveLiteral::String(s.into()));
            // Days from 2024-01-01.
            let d = PrimitiveLiteral::Int(19_723 + rng.below(4) as i32);
            vec![s, maybe(rng, d)]
        }
    }
}

/// A small deterministic generator, so that a failing case reproduces.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }

    fn chance(&mut self, percent: u64) -> bool {
        self.below(100) < percent
    }
}

/// Random tables of four specs, of INT, bucket, string and day partitions, with NULL partitions,
/// strings that order differently by UTF-16 code units, rewritten and removed entries, deletes
/// that name their data file and manifests without summaries: every scan, selective or not,
/// finds for each file the deletes that the index of every delete file finds.
#[tokio::test]
async fn pruned_delete_indexes_find_what_the_full_index_finds() -> Result<()> {
    let mut skipped = 0;
    for seed in 1..=60u64 {
        let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15));
        let mut scan = table_scan(&format!("random-{seed}"))?;
        let store = Arc::new(CountingStore::new(Duration::ZERO));
        let mut manifests = vec![];
        let mut data_files = vec![];
        for m in 0..(2 + rng.below(6)) {
            let spec_id = rng.below(4) as i32;
            let sequence_number = 1 + rng.below(8) as i64;
            let mut manifest = Manifest::new(ManifestContentType::Data, spec_id, sequence_number);
            for f in 0..(1 + rng.below(4)) {
                let path = format!("data-{m}-{f}.parquet");
                let partition = random_partition(&mut rng, spec_id);
                data_files.push((path.clone(), spec_id, partition.clone()));
                manifest = manifest.with(file_of(DataContentType::Data, &path, spec_id, partition));
                if rng.chance(20) {
                    let seq = 1 + rng.below(sequence_number as u64) as i64;
                    manifest.entries.last_mut().unwrap().1 = Entry::Existing(seq);
                }
            }
            manifests.push(manifest);
        }
        for m in 0..(1 + rng.below(10)) {
            let spec_id = rng.below(4) as i32;
            let sequence_number = 1 + rng.below(10) as i64;
            let mut manifest =
                Manifest::new(ManifestContentType::Deletes, spec_id, sequence_number);
            for f in 0..(1 + rng.below(4)) {
                let path = format!("delete-{m}-{f}.parquet");
                let content = if rng.chance(50) {
                    DataContentType::PositionDeletes
                } else {
                    DataContentType::EqualityDeletes
                };
                let mut delete = if content == DataContentType::PositionDeletes
                    && rng.chance(30)
                    && let Some((target, _, partition)) = data_files
                        .iter()
                        .filter(|(_, spec, _)| *spec == spec_id)
                        .nth(rng.below(4) as usize)
                {
                    let mut delete = file_of(content, &path, spec_id, partition.clone());
                    delete.referenced_data_file = Some(target.clone());
                    delete
                } else {
                    file_of(content, &path, spec_id, random_partition(&mut rng, spec_id))
                };
                delete.record_count = 1 + rng.below(3);
                manifest = manifest.with(delete);
                match rng.below(10) {
                    0 | 1 => {
                        let seq = 1 + rng.below(sequence_number as u64) as i64;
                        manifest.entries.last_mut().unwrap().1 = Entry::Existing(seq);
                    }
                    2 => manifest.entries.last_mut().unwrap().1 = Entry::Deleted(sequence_number),
                    _ => {}
                }
            }
            manifest.without_summaries = rng.chance(10);
            manifests.push(manifest);
        }
        let first_delete = manifests
            .iter()
            .filter(|m| m.content == ManifestContentType::Data)
            .count();
        let deletes = manifests.len() - first_delete;
        commit(&mut scan, &store, manifests).await?;
        let filters: Vec<Vec<Expr>> = vec![
            vec![],
            vec![col("p").eq(lit(rng.below(6) as i32))],
            vec![col("p").gt(lit(rng.below(6) as i32))],
            vec![col("p").is_null()],
            vec![col("p").in_list(vec![lit(1), lit(4)], false)],
            vec![col("s").eq(lit(STRINGS[rng.below(STRINGS.len() as u64) as usize]))],
            vec![col("s").gt(lit("a"))],
            vec![col("d").eq(lit(ScalarValue::Date32(Some(19_724))))],
        ];
        for filters in filters {
            let (context, cache) = session(&store, &scan);
            store.take_gets("");
            let (planned, expected) =
                planned_and_expected(&scan, &context, &cache, &filters).await?;
            assert_eq!(planned, expected, "seed {seed}, filters {filters:?}");
            store.take_gets("");
            // A cold plan reads fewer delete manifests than the snapshot has.
            let (context, _) = session(&store, &scan);
            scan.plan_files(&context.state(), &filters, None).await?;
            skipped += deletes - manifests_read(&store, first_delete).len();
        }
    }
    // The tables gave pruning something to skip.
    assert!(skipped > 100, "skipped {skipped} manifests");
    Ok(())
}
