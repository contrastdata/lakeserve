//! Scans of merge-on-read tables read only the delete manifests that may hold deletes for the
//! data files they select, concurrently and through the manifest cache, and find the deletes
//! that the index of every delete file finds for each file.
#![expect(clippy::expect_used, clippy::unwrap_used)]

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use datafusion::arrow::datatypes::DataType;
use datafusion::common::{Result, ScalarValue};
use datafusion::logical_expr::Expr;
use datafusion::prelude::{SessionConfig, SessionContext, col, lit};
use object_store::ObjectStoreExt;
use object_store::memory::InMemory;
use object_store::path::Path;
use url::Url;

use super::IcebergScan;
use crate::cache::{IcebergMetadataCache, IcebergMetadataCacheOptions};
use crate::datasource::type_converter::iceberg_schema_to_arrow;
use crate::io::StoreContext;
use crate::spec::manifest::{
    DataContentType, ManifestEntry, ManifestMetadata, ManifestStatus, ManifestWriterBuilder,
};
use crate::spec::manifest_list::{ManifestFile, ManifestListWriter};
use crate::spec::snapshots::{Operation, SnapshotBuilder, Summary};
use crate::spec::types::{Literal, NestedField, PrimitiveLiteral, PrimitiveType, Type};
use crate::spec::{DataFile, FormatVersion, ManifestContentType, PartitionSpec, Schema, Transform};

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
    content: ManifestContentType,
    spec_id: i32,
    sequence_number: i64,
    entries: Vec<(DataFile, Entry)>,
    /// Whether the manifest list leaves out the manifest's partition summaries.
    without_summaries: bool,
    /// The schema the manifest is written with, if not the scan's.
    schema: Option<Schema>,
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
            entries: vec![],
            without_summaries: false,
            schema: None,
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
    let mut list = ManifestListWriter::new();
    let mut sequence = 1;
    for (index, manifest) in manifests.into_iter().enumerate() {
        let path = format!("m{index}.avro");
        sequence = sequence.max(manifest.sequence_number);
        let mut writer = ManifestWriterBuilder::new(
            Some(1),
            None,
            ManifestMetadata::new(
                manifest
                    .schema
                    .map_or_else(|| Arc::clone(&scan.schema), Arc::new),
                0,
                spec(scan, manifest.spec_id),
                FormatVersion::V2,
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
                        Some(1),
                        Some(seq),
                        Some(seq),
                        file,
                    ))
                    .expect("existing entry"),
                Entry::Deleted(seq) => writer
                    .add_deleted_entry(ManifestEntry::new(
                        ManifestStatus::Deleted,
                        Some(1),
                        Some(seq),
                        Some(seq),
                        file,
                    ))
                    .expect("deleted entry"),
            }
        }
        let bytes = writer.to_avro_bytes_v2().expect("manifest bytes");
        objects
            .put(&Path::from(path.as_str()), bytes.into())
            .await?;
        let mut entry = writer
            .into_manifest_file(path, manifest.sequence_number, 1)
            .expect("manifest file");
        if manifest.without_summaries {
            entry.partitions = None;
        }
        list.append(entry);
    }
    let bytes = list.to_bytes(FormatVersion::V2).expect("manifest list");
    objects.put(&Path::from("list.avro"), bytes.into()).await?;
    scan.snapshot = Some(
        SnapshotBuilder::new()
            .with_snapshot_id(1)
            .with_sequence_number(sequence)
            .with_manifest_list("list.avro")
            .with_summary(Summary::new(Operation::Overwrite))
            .build()
            .expect("snapshot"),
    );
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
            &scan.schema,
            &scan.schema_history,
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
            &scan.schema,
            &scan.schema_history,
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

/// `id BIGINT, d` of the type `primitive`, partitioned by `d` in spec 1.
fn dated_schema(id: i32, primitive: PrimitiveType) -> Schema {
    Schema::builder()
        .with_schema_id(id)
        .with_fields([
            NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::optional(2, "d", Type::Primitive(primitive)).into(),
        ])
        .build()
        .expect("schema")
}

/// The scan of a table whose `d DATE` another engine promoted to `primitive`.
fn promoted_scan(name: &str, primitive: PrimitiveType) -> Result<IcebergScan> {
    let specs = vec![
        PartitionSpec::unpartitioned_spec(),
        PartitionSpec::builder()
            .with_spec_id(1)
            .add_field_with_id(2, 1000, "d", Transform::Identity)
            .build(),
    ];
    let dates = dated_schema(0, PrimitiveType::Date);
    let schema = dated_schema(1, primitive);
    let mut scan = IcebergScan::new_empty(format!("memory:///{name}/"), schema.clone(), specs, 1)?;
    scan.schema_history = vec![dates, schema].into();
    Ok(scan)
}

const DAY: i64 = 86_400_000_000;

#[tokio::test]
async fn deletes_apply_to_files_of_a_date_since_promoted() -> Result<()> {
    use DataContentType::{Data, EqualityDeletes, PositionDeletes};
    let mut scan = promoted_scan("promoted", PrimitiveType::Timestamp)?;
    let store = Arc::new(CountingStore::new(Duration::ZERO));
    let mut data = Manifest::new(ManifestContentType::Data, 1, 1)
        .with(file(Data, "2024.parquet", 1, vec![Some(19723)]))
        .with(file(Data, "2025.parquet", 1, vec![Some(20089)]));
    data.schema = Some(dated_schema(0, PrimitiveType::Date));
    let deletes = |content, name: &str, at: i64| {
        let partition = vec![Some(PrimitiveLiteral::Long(at))];
        Manifest::new(ManifestContentType::Deletes, 1, 2).with(file_of(content, name, 1, partition))
    };
    let manifests = vec![
        data,
        deletes(PositionDeletes, "pos-2024", 19723 * DAY),
        deletes(EqualityDeletes, "eq-2024", 19723 * DAY),
        deletes(EqualityDeletes, "eq-2025-later", 20089 * DAY + 1),
    ];
    commit(&mut scan, &store, manifests).await?;
    let (context, cache) = session(&store, &scan);
    let d = |at: i64| lit(ScalarValue::TimestampMicrosecond(Some(at), None));
    let of_2024 = "2024.parquet: pos [pos-2024@2] eq [eq-2024@2]";
    let of_2025 = "2025.parquet: pos [] eq []";
    for (filter, expected) in [
        (None, vec![of_2024, of_2025]),
        (Some(col("d").eq(d(19723 * DAY))), vec![of_2024]),
        (Some(col("d").gt(d(19723 * DAY))), vec![of_2025]),
        (Some(col("d").eq(d(19723))), vec![]),
    ] {
        let filters = filter.into_iter().collect::<Vec<_>>();
        let (mut planned, _) = planned_and_expected(&scan, &context, &cache, &filters).await?;
        planned.sort();
        assert_eq!(planned, expected, "{filters:?}");
    }
    Ok(())
}

/// A day and its midnight hash to different buckets, so the equality deletes of a table bucketed
/// by the promoted column are in other partitions than the files of the date that they delete
/// rows of. Reads the rows left.
#[tokio::test]
async fn equality_deletes_apply_across_the_buckets_of_a_promoted_date() -> Result<()> {
    bucketed_by_a_promoted_date(true).await?;
    // No file is in the bucket of the newer deletes: only the old one has their manifest read.
    bucketed_by_a_promoted_date(false).await
}

async fn bucketed_by_a_promoted_date(newer_data: bool) -> Result<()> {
    use datafusion::arrow::array::{
        ArrayRef, Date32Array, Int64Array, RecordBatch, TimestampMicrosecondArray,
    };
    use datafusion::physical_plan::collect;
    use parquet::arrow::ArrowWriter;

    use crate::utils::transform::{bucket_int, bucket_long};

    const BUCKETS: u32 = 16;
    let (day, other) = (19723, 19724);
    let old = bucket_int(day, BUCKETS);
    let new = bucket_long(i64::from(day) * DAY, BUCKETS);
    assert_ne!(old, new);

    let mut scan = promoted_scan("bucketed", PrimitiveType::Timestamp)?;
    let spec = PartitionSpec::builder()
        .with_spec_id(1)
        .add_field_with_id(2, 1000, "d_bucket", Transform::Bucket(BUCKETS))
        .build();
    scan.partition_specs = vec![PartitionSpec::unpartitioned_spec(), spec];
    let store = Arc::new(CountingStore::new(Duration::ZERO));
    let table_url = Url::parse(scan.table_uri()).expect("table URL");
    let objects = StoreContext::new(Arc::clone(&store) as _, &table_url)?.prefixed;
    let dates = dated_schema(0, PrimitiveType::Date);
    let write = async |content, path: &str, bucket, ids: Vec<i64>, d: ArrayRef| {
        let schema = match d.data_type() {
            DataType::Date32 => &dates,
            _ => &scan.schema,
        };
        let schema = Arc::new(iceberg_schema_to_arrow(schema)?);
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(ids)), d],
        )?;
        let mut writer = ArrowWriter::try_new(Vec::new(), schema, None)?;
        writer.write(&batch)?;
        let bytes = writer.into_inner()?;
        let mut file = file(content, path, 1, vec![Some(bucket)]);
        file.record_count = batch.num_rows() as u64;
        file.file_size_in_bytes = bytes.len() as u64;
        if content == DataContentType::EqualityDeletes {
            file.equality_ids = vec![1, 2];
        }
        objects.put(&Path::from(path), bytes.into()).await?;
        Result::<_>::Ok(file)
    };
    let days = |days: Vec<i32>| Arc::new(Date32Array::from(days)) as ArrayRef;
    let midnights = |days: Vec<i32>| {
        let midnights = days.into_iter().map(|day| i64::from(day) * DAY);
        Arc::new(TimestampMicrosecondArray::from_iter_values(midnights)) as ArrayRef
    };
    let (data, deletes) = (DataContentType::Data, DataContentType::EqualityDeletes);

    let mut before = Manifest::new(ManifestContentType::Data, 1, 1).with(
        write(
            data,
            "old.parquet",
            old,
            vec![1, 2, 3, 4],
            days(vec![day; 4]),
        )
        .await?,
    );
    before.schema = Some(dates.clone());
    let mut deleted_before = Manifest::new(ManifestContentType::Deletes, 1, 2)
        .with(write(deletes, "eq-old.parquet", old, vec![1], days(vec![day])).await?);
    deleted_before.schema = Some(dates.clone());
    let mut manifests = vec![
        before,
        deleted_before,
        Manifest::new(ManifestContentType::Data, 1, 3).with(
            write(
                data,
                "new.parquet",
                new,
                vec![2, 5],
                midnights(vec![day; 2]),
            )
            .await?,
        ),
        // Of row 2 in both files, and of a row 3 of another day.
        Manifest::new(ManifestContentType::Deletes, 1, 4).with(
            write(
                deletes,
                "eq-new.parquet",
                new,
                vec![2, 3],
                midnights(vec![day, other]),
            )
            .await?,
        ),
    ];
    if !newer_data {
        manifests.remove(2);
    }
    commit(&mut scan, &store, manifests).await?;

    let (context, cache) = session(&store, &scan);
    let at = |day: i32| {
        let midnight = i64::from(day) * DAY;
        lit(ScalarValue::TimestampMicrosecond(Some(midnight), None))
    };
    for (filters, mut expected) in [
        (vec![], vec![3, 4, 5]),
        (vec![col("d").eq(at(day))], vec![3, 4, 5]),
        (vec![col("d").eq(at(other))], vec![]),
        (vec![col("id").eq(lit(2_i64))], vec![]),
    ] {
        if !newer_data {
            expected.retain(|id| *id != 5);
        }
        let (planned, index) = planned_and_expected(&scan, &context, &cache, &filters).await?;
        assert_eq!(planned, index, "{newer_data} {filters:?}");
        let state = context.state();
        let plan = scan
            .create_physical_plan(&state, Some(&vec![0]), &filters, None, None)
            .await?;
        let mut ids = Vec::new();
        for batch in collect(plan, context.task_ctx()).await? {
            let column = batch.column(0).as_any().downcast_ref::<Int64Array>();
            ids.extend_from_slice(column.expect("ids").values());
        }
        ids.sort_unstable();
        assert_eq!(ids, expected, "{newer_data} {filters:?}");
    }
    Ok(())
}

/// A promotion takes no new snapshot: what a scan kept with the snapshot before it, the scans
/// after it use.
#[tokio::test]
async fn an_index_of_deletes_outlives_the_promotion_of_a_date() -> Result<()> {
    use DataContentType::{Data, EqualityDeletes};
    for primitive in [PrimitiveType::Timestamp, PrimitiveType::TimestampNs] {
        let mut scan = promoted_scan("outlives", primitive)?;
        let store = Arc::new(CountingStore::new(Duration::ZERO));
        let dates = dated_schema(0, PrimitiveType::Date);
        // 2024-01-01, and 9999-12-31, which nanoseconds do not reach.
        let days = [19723, 2_932_896];
        let manifest = |content, sequence, file_content, prefix: &str| {
            let mut manifest = Manifest::new(content, 1, sequence);
            for day in days {
                let path = format!("{prefix}-{day}");
                manifest = manifest.with(file(file_content, &path, 1, vec![Some(day)]));
            }
            manifest.schema = Some(dates.clone());
            manifest
        };
        let manifests = vec![
            manifest(ManifestContentType::Data, 1, Data, "data"),
            manifest(ManifestContentType::Deletes, 2, EqualityDeletes, "eq"),
        ];
        commit(&mut scan, &store, manifests).await?;
        let (context, cache) = session(&store, &scan);
        let mut before = IcebergScan::new_empty(
            scan.table_uri.clone(),
            dates.clone(),
            scan.partition_specs.clone(),
            1,
        )?;
        before.snapshot = scan.snapshot.clone();
        for scan in [&before, &scan] {
            let (mut planned, _) = planned_and_expected(scan, &context, &cache, &[]).await?;
            planned.sort();
            assert_eq!(
                planned,
                [
                    "data-19723: pos [] eq [eq-19723@2]",
                    "data-2932896: pos [] eq [eq-2932896@2]"
                ]
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn a_listing_fails_on_an_unrepresentable_date_only_if_read() -> Result<()> {
    use datafusion::physical_plan::{ExecutionPlan, collect};

    use super::list_files::IcebergListFilesExec;

    fn listing(plan: &Arc<dyn ExecutionPlan>) -> Option<Arc<dyn ExecutionPlan>> {
        if plan.is::<IcebergListFilesExec>() {
            return Some(Arc::clone(plan));
        }
        plan.children().into_iter().find_map(listing)
    }

    let mut scan = promoted_scan("unrepresentable", PrimitiveType::TimestampNs)?;
    let store = Arc::new(CountingStore::new(Duration::ZERO));
    let mut data = Manifest::new(ManifestContentType::Data, 1, 1).with(file(
        DataContentType::Data,
        "9999.parquet",
        1,
        vec![Some(2_932_896)],
    ));
    data.schema = Some(dated_schema(0, PrimitiveType::Date));
    commit(&mut scan, &store, vec![data]).await?;
    scan.partition_specs.remove(0);
    let (context, _) = session(&store, &scan);
    let scan = scan.with_streamed_files(true);
    for (column, fails) in [(0, false), (1, true)] {
        let state = context.state();
        let plan = scan
            .create_physical_plan(&state, Some(&vec![column]), &[], None, None)
            .await?;
        let listing = listing(&plan).expect("a listing");
        let listed = collect(listing, context.task_ctx()).await;
        assert_eq!(listed.is_err(), fails, "column {column}: {listed:?}");
    }
    Ok(())
}
