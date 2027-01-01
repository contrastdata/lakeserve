#![expect(clippy::unwrap_used)]

use std::sync::Arc;

use datafusion::execution::object_store::ObjectStoreUrl;
use object_store::memory::InMemory;
use object_store::{ObjectMeta, ObjectStore, ObjectStoreExt};
use parquet::arrow::arrow_reader::RowSelection;

use super::codec::{Layout, MAX_ROWS};
use super::*;
use crate::io::StoreContext;
use crate::operations::statistics_file::read_puffin_footer;
use crate::utils::immutable_object_meta;

fn object() -> ObjectMeta {
    immutable_object_meta(
        "table/data/day=2025-12-31/part-91c173f9-8753-4283-b923-dfef39153536-00000000000000000001.ls-eq-2.parquet".into(),
        12345,
    )
}

fn cache() -> IndexCache {
    index_cache(64 << 20)
}

#[test]
fn historical_and_foreign_names_have_no_companion() {
    for name in [
        "other.parquet",
        "x.ls-eq-1.parquet",
        "part-not-a-uuid-00000000000000000001.ls-eq-2.parquet",
        "part-91c173f9-8753-4283-b923-dfef39153536-00000000000000000001.ls-eq-0.parquet",
    ] {
        assert_eq!(sidecar_location(name), None);
    }
    let object = inverted_object();
    assert_eq!(indexed_field(&object.location), Some(2));
    assert!(Layout::new(&object.location, 1, MAX_ROWS as u64 + 1).is_none());
}

#[test]
fn marker_binds_the_field_and_codec_family_for_mixed_histories() {
    let old = object().location;
    let inverted = Path::from(old.as_ref().replace("ls-eq-2", "ls-iv-2"));
    assert_eq!(indexed_field(&inverted), Some(2));
    assert!(sidecar_path(&old).is_some());
    assert!(!matches_index(&old, 2));
    assert!(matches_index(&inverted, 2));
    assert!(!matches_index(&inverted, 3));
    let multiple = Path::from(old.as_ref().replace("ls-eq-2", "ls-iv"));
    assert!(matches_index(&multiple, 3));
    assert!(sidecar_path(&multiple).is_some());
    assert_eq!(
        sidecar_path(&inverted).unwrap().as_ref(),
        inverted.as_ref().replace(".parquet", ".puffin")
    );
    for marker in [
        "ls-iv-0",
        "ls-iv-02",
        "ls-iv-+2",
        "ls-iv--2",
        "ls-iv-2147483648",
        "ls-iv-2.ls-eq-2",
        "ls-unknown-2",
    ] {
        let foreign = old.as_ref().replace("ls-eq-2", marker);
        assert_eq!(sidecar_location(&foreign), None);
    }
}

#[tokio::test]
async fn ranges_preserve_null_gaps_long_runs_and_unicode() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    for rows in [1, 4096, 4097, 32768, 123_457] {
        let cache = cache();
        let values = (0..rows)
            .map(|i| match i % 1000 {
                0 => Some(""),
                1 => Some("β"),
                2..=700 => Some("long"),
                701..=993 => None,
                _ => Some("trace-20127"),
            })
            .collect::<Vec<_>>();
        let index = inverted_index(&inverted_object(), 2, Analyzer::String, &values);
        store
            .put(
                &sidecar_path(&inverted_object().location).unwrap(),
                index.into(),
            )
            .await
            .unwrap();
        for needle in ["", "β", "long", "missing", "trace-20127"] {
            let found = inverted_lookup(&store, &cache, rows as u64, Analyzer::String, needle)
                .await
                .unwrap();
            let expected = RowSelection::from_consecutive_ranges(
                values
                    .iter()
                    .enumerate()
                    .filter(|(_, value)| **value == Some(needle))
                    .map(|(row, _)| row..row + 1),
                rows,
            );
            assert_eq!(found, expected);
        }
    }
}

#[tokio::test]
async fn small_pools_seal_runs_before_two_input_buffers_crowd_out_the_postings() {
    use datafusion::arrow::array::StringArray;
    use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};

    // A 192 MiB pool allows 24 MiB for the file, with a 4 MiB input target.
    // Each string and its length occupy 1024 bytes.
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(192 << 20));
    let owner = Arc::new(IndexWriter::new(
        IndexConfig::single(2, Analyzer::Text),
        &pool,
    ));
    let file = owner.file();
    let field = Field::new("message", DataType::Utf8, false).with_metadata(HashMap::from([(
        parquet::arrow::PARQUET_FIELD_ID_META_KEY.to_string(),
        "2".to_string(),
    )]));
    let schema = Arc::new(ArrowSchema::new(vec![field]));
    for token in ["before", "needle", "after"] {
        let value = format!("{token:1020}");
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(StringArray::from(vec![value.as_str(); 2048]))],
        )
        .unwrap();
        let mut group = file.group().unwrap();
        assert!(!group.push(&batch));
        assert!(group.push(&batch));
        file.append(group).await;
    }
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let data = serde_json::from_value(serde_json::json!({
        "content": "DATA", "file_path": format!("memory:///{}", inverted_object().location), "file_format": "PARQUET",
        "partition": [], "record_count": 12288, "file_size_in_bytes": 12345,
        "partition_spec_id": 0
    })).unwrap();
    file.publish(&store, &data, None).await.unwrap();
    assert_eq!(pool.reserved(), 0);
    let found = inverted_lookup(&store, &cache(), 12288, Analyzer::Text, "needle")
        .await
        .unwrap();
    assert_eq!(
        found,
        RowSelection::from_consecutive_ranges(std::iter::once(4096..8192), 12288)
    );
}

#[tokio::test(start_paused = true)]
async fn a_stalled_store_releases_the_upload_and_disables_more_index_puts() {
    use std::time::Duration;

    use datafusion::arrow::array::StringArray;
    use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::execution::memory_pool::{MemoryPool, UnboundedMemoryPool};
    use object_store::throttle::{ThrottleConfig, ThrottledStore};

    let store: Arc<dyn ObjectStore> = Arc::new(ThrottledStore::new(
        InMemory::new(),
        ThrottleConfig {
            wait_put_per_call: Duration::from_secs(3600),
            ..Default::default()
        },
    ));
    let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
    let owner = Arc::new(IndexWriter::new(
        IndexConfig::single(2, Analyzer::Text),
        &pool,
    ));
    let file = owner.file();
    let mut group = file.group().unwrap();
    let field = Field::new("trace", DataType::Utf8, false).with_metadata(HashMap::from([(
        parquet::arrow::PARQUET_FIELD_ID_META_KEY.to_string(),
        "2".to_string(),
    )]));
    group.push(
        &RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![field])),
            vec![Arc::new(StringArray::from(vec!["a", "b"]))],
        )
        .unwrap(),
    );
    file.append(group).await;
    let data = serde_json::from_value(serde_json::json!({
        "content": "DATA", "file_path": format!("memory:///{}", inverted_object().location), "file_format": "PARQUET",
        "partition": [], "record_count": 2, "file_size_in_bytes": 12345,
        "partition_spec_id": 0
    })).unwrap();
    assert!(pool.reserved() > 0);
    let result = tokio::time::timeout(Duration::from_secs(11), file.publish(&store, &data, None))
        .await
        .unwrap();
    assert!(result.is_none());
    assert!(!owner.enabled());
    assert_eq!(pool.reserved(), 0);
    assert!(!crate::operations::write::uncommitted::is_in_flight(
        &sidecar_path(&inverted_object().location).unwrap()
    ));
}

pub(crate) fn inverted_index(
    object: &ObjectMeta,
    field: i32,
    kind: Analyzer,
    values: &[Option<&str>],
) -> Vec<u8> {
    use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, UnboundedMemoryPool};
    let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
    let memory = MemoryConsumer::new("test").register(&pool);
    let layout = Layout::new(&object.location, object.size, values.len() as u64).unwrap();
    let mut input = super::tantivy_writer::Values::new(kind);
    input
        .strings(values.iter().copied(), &memory, usize::MAX)
        .unwrap();
    let (bytes, memory) =
        super::tantivy_writer::encode(vec![(field, input)], layout, memory, usize::MAX).unwrap();
    assert_eq!(memory.size(), bytes.capacity());
    assert!(bytes.capacity() <= bytes.len() + super::codec::FOOTER_ALLOWANCE);
    bytes
}

/// An index that starts with a run of the first value alone, a single word, and so does not
/// store where the words of the other values are.
pub(crate) fn index_without_positions(
    object: &ObjectMeta,
    field: i32,
    values: &[Option<&str>],
) -> Vec<u8> {
    use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, UnboundedMemoryPool};

    use super::tantivy_writer::{Run, Values};

    let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
    let run = |values: &[Option<&str>], previous: Option<&Run>| {
        let memory = MemoryConsumer::new("test").register(&pool);
        let mut input = Values::new(Analyzer::Text);
        input
            .strings(values.iter().copied(), &memory, usize::MAX)
            .unwrap();
        Run::build(
            vec![(field, input)],
            values.len(),
            memory,
            usize::MAX,
            previous,
        )
        .unwrap()
    };
    let first = run(&values[..1], None);
    let rest = run(&values[1..], Some(&first));
    let layout = Layout::new(&object.location, object.size, values.len() as u64).unwrap();
    let (bytes, _) = tantivy_writer::merge(vec![first, rest], layout, usize::MAX).unwrap();
    bytes
}

fn inverted_object() -> ObjectMeta {
    let mut meta = object();
    meta.location = Path::from(meta.location.as_ref().replace("ls-eq-", "ls-iv-"));
    meta
}

async fn probe(
    store: &Arc<dyn ObjectStore>,
    url: &ObjectStoreUrl,
    object: &ObjectMeta,
    rows: u64,
    field: i32,
    lookup: &inverted::Lookup,
    cache: &IndexCache,
) -> Option<inverted::Matches> {
    inverted::Reader::open(store, url, object, rows, cache)
        .await?
        .probe(field, lookup)
        .await
}

async fn inverted_lookup(
    store: &Arc<dyn ObjectStore>,
    cache: &IndexCache,
    rows: u64,
    kind: Analyzer,
    key: &str,
) -> Option<RowSelection> {
    probe(
        store,
        &ObjectStoreUrl::local_filesystem(),
        &inverted_object(),
        rows,
        2,
        &inverted::Lookup::string(kind, key)?,
        cache,
    )
    .await?
    .selection()
    .await
}

#[tokio::test]
async fn inverted_puffin_round_trip_rejects_wrong_analyzer_identity_and_bad_metadata() {
    let meta = inverted_object();
    let path = sidecar_path(&meta.location).unwrap();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let values = [
        Some("net.timeout"),
        None,
        Some("timeout timeout"),
        Some("TIMEOUT"),
        Some("net🚀東京"),
    ];
    let bytes = inverted_index(&meta, 2, Analyzer::Text, &values);
    store.put(&path, bytes.clone().into()).await.unwrap();
    let shared = cache();
    for (s, n) in [
        ("net", 2),
        ("timeout", 2),
        ("TIMEOUT", 1),
        ("東京", 1),
        ("absent", 0),
    ] {
        let rows = inverted_lookup(&store, &shared, 5, Analyzer::Text, s)
            .await
            .unwrap();
        assert_eq!(rows.row_count(), n, "{s}");
        assert_eq!(rows.total_row_count(), 5);
    }
    assert!(
        inverted_lookup(&store, &shared, 5, Analyzer::String, "net.timeout")
            .await
            .is_none()
    );
    assert!(
        inverted_lookup(&store, &shared, 6, Analyzer::Text, "timeout")
            .await
            .is_none()
    );
    let context = StoreContext::new(store.clone(), &url::Url::parse("file:///").unwrap()).unwrap();
    let end = bytes.len();
    let footer = 16 + u32::from_le_bytes(bytes[end - 12..end - 8].try_into().unwrap()) as usize;
    let blobs = read_puffin_footer(&context, path.as_ref(), end as u64, footer as u64)
        .await
        .unwrap();
    assert_eq!(blobs.len(), 1);
    assert_eq!(blobs[0].r#type, "lakeserve-inverted-v1");
    assert_eq!(blobs[0].fields, [2]);
    for pos in [
        end - 1,
        end - 9,
        end - footer - 1,
        end - footer - 8,
        end - footer - 16,
    ] {
        let mut invalid = bytes.clone();
        invalid[pos] ^= 0x04;
        store.put(&path, invalid.into()).await.unwrap();
        assert!(
            inverted_lookup(&store, &cache(), 5, Analyzer::Text, "timeout")
                .await
                .is_none()
        );
    }
}

/// Historical files may contain columns with the same name as today's fields, but
/// different IDs. Use only the physical IDs when building the projection.
async fn historical(store: &Arc<dyn ObjectStore>, ids: &[Option<i32>]) -> crate::spec::DataFile {
    use datafusion::arrow::array::{ArrayRef, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
    use datafusion::arrow::record_batch::RecordBatch;
    use parquet::arrow::ArrowWriter;

    let fields = ids
        .iter()
        .enumerate()
        .map(|(i, id)| {
            let mut field = Field::new(format!("body{i}"), DataType::Utf8, false);
            if let Some(id) = id {
                field.set_metadata(HashMap::from([(
                    parquet::arrow::PARQUET_FIELD_ID_META_KEY.into(),
                    id.to_string(),
                )]));
            }
            field
        })
        .collect::<Vec<_>>();
    let values: ArrayRef = Arc::new(StringArray::from(vec!["retired"; 3]));
    let batch =
        RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), vec![values; ids.len()]).unwrap();
    let mut parquet = ArrowWriter::try_new(Vec::new(), batch.schema(), None).unwrap();
    parquet.write(&batch).unwrap();
    let bytes = parquet.into_inner().unwrap();
    let size = bytes.len();
    let path = format!("{}.parquet", uuid::Uuid::new_v4());
    store
        .put(&Path::from(path.as_str()), bytes.into())
        .await
        .unwrap();
    serde_json::from_value(serde_json::json!({
        "content": "DATA", "file_path": path, "file_format": "PARQUET",
        "partition": [], "record_count": 3, "file_size_in_bytes": size,
        "partition_spec_id": 0
    }))
    .unwrap()
}

#[tokio::test]
async fn materialization_uses_read_defaults_even_with_no_physical_index_columns() {
    use datafusion::execution::memory_pool::{MemoryPool, UnboundedMemoryPool};

    use crate::spec::{Literal, NestedField, PartitionSpec, PrimitiveLiteral, Transform};

    let string = Type::Primitive(PrimitiveType::String);
    let text = |value: &str| Literal::Primitive(PrimitiveLiteral::String(value.into()));
    let schema = Schema::builder()
        .with_fields([
            Arc::new(
                NestedField::optional(2, "body0", string.clone())
                    .with_initial_default(text("original"))
                    .with_write_default(text("later")),
            ),
            Arc::new(
                NestedField::optional(3, "team", string.clone())
                    .with_initial_default(text("elsewhere")),
            ),
            Arc::new(
                NestedField::required(4, "number", Type::Primitive(PrimitiveType::Int))
                    .with_initial_default(Literal::Primitive(PrimitiveLiteral::Int(-7))),
            ),
            Arc::new(NestedField::optional(5, "new", string)),
        ])
        .build()
        .unwrap();
    let specs = [PartitionSpec::builder()
        .add_field(3, "team", Transform::Identity)
        .build()];
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let context = StoreContext::new(store.clone(), &url::Url::parse("file:///").unwrap()).unwrap();
    let mut file = historical(&store, &[Some(1)]).await;
    file.partition = vec![Some(text("west"))];
    let fields = (2..=5)
        .map(|field_id| IndexedField {
            field_id,
            kind: if field_id == 4 {
                Analyzer::Integer
            } else {
                Analyzer::Text
            },
        })
        .collect();
    let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
    let writer = Arc::new(IndexWriter::new(IndexConfig { fields }, &pool));
    let (index, _memory) = writer
        .materialize(&context, &file, &schema, &specs)
        .await
        .unwrap()
        .unwrap();
    let attachment =
        TextIndex::for_payload(&writer.config().fields, &index, Some(uuid::Uuid::new_v4()))
            .unwrap()
            .attach(&context);
    store
        .put(attachment.path.as_ref().unwrap(), index.into())
        .await
        .unwrap();
    let object = immutable_object_meta(Path::from(file.file_path()), file.file_size_in_bytes);
    let cache = cache();
    let url = ObjectStoreUrl::local_filesystem();
    let reader =
        inverted::Reader::open_index(&store, &url, &object, 3, &cache, Some(&attachment), false)
            .await
            .unwrap();
    let token = |word| inverted::Lookup::string(Analyzer::Text, word).unwrap();
    for (field, term, count) in [
        (2, token("original"), 3),
        (2, token("retired"), 0),
        (2, token("later"), 0),
        (3, token("west"), 3),
        (3, token("elsewhere"), 0),
        (4, inverted::Lookup::integer(-7), 3),
        (5, token("retired"), 0),
    ] {
        assert_eq!(
            reader.probe(field, &term).await.unwrap().count(),
            Some(count)
        );
    }
}

#[tokio::test]
async fn materialization_rejects_ambiguous_ids_required_omissions_and_bad_row_counts() {
    use datafusion::execution::memory_pool::{MemoryPool, UnboundedMemoryPool};

    use crate::spec::{NestedField, PartitionSpec};
    let schema = Schema::builder()
        .with_fields([Arc::new(NestedField::required(
            2,
            "body0",
            Type::Primitive(PrimitiveType::String),
        ))])
        .build()
        .unwrap();
    let specs = [PartitionSpec::unpartitioned_spec()];
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let context = StoreContext::new(store.clone(), &url::Url::parse("file:///").unwrap()).unwrap();
    let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
    let writer = Arc::new(IndexWriter::new(
        IndexConfig::single(2, Analyzer::Text),
        &pool,
    ));
    for ids in [
        vec![None],
        vec![Some(2), Some(2)],
        vec![Some(1)],
        vec![Some(2), None],
    ] {
        let file = historical(&store, &ids).await;
        assert!(
            writer
                .materialize(&context, &file, &schema, &specs)
                .await
                .unwrap()
                .is_none(),
            "{ids:?}"
        );
    }
    let mut file = historical(&store, &[Some(2)]).await;
    file.record_count += 1;
    assert!(
        writer
            .materialize(&context, &file, &schema, &specs)
            .await
            .unwrap()
            .is_none()
    );
    store.delete(&Path::from(file.file_path())).await.unwrap();
    assert!(
        writer
            .materialize(&context, &file, &schema, &specs)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn materialization_can_skip_bloom_bytes_without_trusting_the_puffin_hint() {
    use bytes::Bytes;
    use datafusion::arrow::array::StringArray;
    use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::execution::memory_pool::{MemoryPool, UnboundedMemoryPool};
    use parquet::arrow::ArrowWriter;
    use parquet::file::metadata::ParquetMetaDataReader;
    use parquet::file::properties::{EnabledStatistics, WriterProperties};

    let field = Field::new("message", DataType::Utf8, false).with_metadata(HashMap::from([(
        parquet::arrow::PARQUET_FIELD_ID_META_KEY.to_string(),
        "2".to_string(),
    )]));
    let batch = RecordBatch::try_new(
        Arc::new(ArrowSchema::new(vec![field])),
        vec![Arc::new(StringArray::from(vec!["hello", "other", "hello"]))],
    )
    .unwrap();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let context = StoreContext::new(store.clone(), &url::Url::parse("file:///").unwrap()).unwrap();
    let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
    let writer = Arc::new(IndexWriter::new(
        IndexConfig::single(2, Analyzer::Text),
        &pool,
    ));
    for bloom in [false, true] {
        let props = WriterProperties::builder()
            .set_statistics_enabled(EnabledStatistics::Page)
            .set_bloom_filter_max_ndv(1024)
            .set_bloom_filter_enabled(bloom)
            .build();
        let mut parquet = ArrowWriter::try_new(Vec::new(), batch.schema(), Some(props)).unwrap();
        parquet.write(&batch).unwrap();
        let bytes = Bytes::from(parquet.into_inner().unwrap());
        let metadata = ParquetMetaDataReader::new()
            .parse_and_finish(&bytes)
            .unwrap();
        let column = metadata.row_group(0).column(0);
        let size = bytes.len() as u64;
        let suffix = (size - column.column_index_offset().unwrap() as u64) as usize;
        let file: crate::spec::DataFile = serde_json::from_value(serde_json::json!({
            "content": "DATA", "file_path": "historical.parquet", "file_format": "PARQUET",
            "partition": [], "record_count": 3, "file_size_in_bytes": size,
            "partition_spec_id": 0, "column_sizes": {"2": column.compressed_size()}
        }))
        .unwrap();
        let object = immutable_object_meta(Path::from(file.file_path()), size);
        store.put(&object.location, bytes.into()).await.unwrap();
        let schema =
            crate::datasource::type_converter::arrow_schema_to_iceberg(&batch.schema()).unwrap();
        let (mut index, _reservation) = writer
            .materialize(&context, &file, &schema, &[])
            .await
            .unwrap()
            .unwrap();
        let attachment =
            TextIndex::for_payload(&writer.config().fields, &index, Some(uuid::Uuid::new_v4()))
                .unwrap()
                .attach(&context);
        let path = attachment.path.as_ref().unwrap();
        let property = b"parquet-index-suffix-bytes";
        let position = index.windows(property.len()).position(|w| w == property);
        assert_eq!(position.is_some(), bloom);
        for damaged in [false, true] {
            if damaged {
                let Some(i) = position else { break };
                // Keep the Puffin and index directories intact but make the value unreadable.
                index[i + property.len() + 3] = b'x';
            }
            store.put(path, index.clone().into()).await.unwrap();
            let cache = cache();
            let reader = inverted::Reader::open_index(
                &store,
                &ObjectStoreUrl::local_filesystem(),
                &object,
                3,
                &cache,
                Some(&attachment),
                false,
            )
            .await
            .unwrap();
            assert_eq!(
                reader.shorter_suffix(file.parquet_index_hint()),
                (bloom && !damaged).then_some(suffix)
            );
            assert_eq!(reader.shorter_suffix(None), None);
            assert_eq!(reader.shorter_suffix(Some(suffix - 1)), None);
            let term = inverted::Lookup::string(Analyzer::Text, "hello").unwrap();
            assert_eq!(reader.probe(2, &term).await.unwrap().count(), Some(2));
        }
    }
}

#[tokio::test]
async fn inverted_range_reads_cache_only_requested_pages_and_fail_open() {
    let meta = inverted_object();
    let path = sidecar_path(&meta.location).unwrap();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let values: Vec<_> = (0..32768)
        .map(|i| {
            format!(
                "{:016x}",
                twox_hash::XxHash64::oneshot(0, &(i as u64).to_le_bytes())
            )
        })
        .collect();
    let refs: Vec<_> = values.iter().map(|v| Some(v.as_str())).collect();
    let bytes = inverted_index(&meta, 2, Analyzer::String, &refs);
    store.put(&path, bytes.clone().into()).await.unwrap();
    let shared = cache();
    let minimum = values.iter().min().unwrap();
    let query = || inverted_lookup(&store, &shared, 32768, Analyzer::String, minimum);
    for answer in futures::future::join_all((0..8).map(|_| query())).await {
        assert_eq!(answer.unwrap().row_count(), 1);
    }
    shared.run_pending_tasks().await;
    assert!((2..=5).contains(&shared.entry_count()));
    assert!(shared.weighted_size() < bytes.len() as u64 / 2);
    store.delete(&path).await.unwrap();
    assert_eq!(query().await.unwrap().row_count(), 1);
    assert!(
        inverted_lookup(&store, &cache(), 32768, Analyzer::String, minimum)
            .await
            .is_none()
    );
    // The smallest key always reads the first cold posting page.
    let mut bad = bytes;
    bad[4] ^= 1;
    store.put(&path, bad.into()).await.unwrap();
    assert!(
        inverted_lookup(&store, &cache(), 32768, Analyzer::String, minimum)
            .await
            .is_none()
    );
}

#[tokio::test(start_paused = true)]
async fn a_phrase_opens_distinct_words_together_but_keeps_repeated_offsets() {
    use std::time::Duration;

    use object_store::throttle::{ThrottleConfig, ThrottledStore};

    let store: Arc<dyn ObjectStore> = Arc::new(ThrottledStore::new(
        InMemory::new(),
        ThrottleConfig {
            wait_get_per_call: Duration::from_millis(100),
            ..Default::default()
        },
    ));
    let meta = inverted_object();
    let path = sidecar_path(&meta.location).unwrap();
    let values = [Some("a b c a d"), Some("a c b a d")].repeat(32_768);
    let bytes = inverted_index(&meta, 2, Analyzer::Text, &values);
    assert!(bytes.len() > 32 << 10);
    store.put(&path, bytes.into()).await.unwrap();
    // A zero-sized cache must not hide a second read of 'a'. Each request
    // takes 100 ms on the paused clock, so only one wave fits.
    let cache = index_cache(0);
    let hits = probe(
        &store,
        &ObjectStoreUrl::local_filesystem(),
        &meta,
        values.len() as u64,
        2,
        &inverted::Lookup::phrase("a b c a d", 16).unwrap(),
        &cache,
    )
    .await
    .unwrap();
    assert!(!hits.needs_recheck);
    assert!(!hits.compact_posting());
    let rows = tokio::time::timeout(Duration::from_millis(150), hits.selection())
        .await
        .unwrap()
        .unwrap();
    let mask = rows.as_mask().unwrap();
    assert!(
        mask.iter()
            .enumerate()
            .all(|(i, bit)| bit == i.is_multiple_of(2))
    );
}

#[tokio::test]
async fn long_lists_are_ranges_if_their_rows_are_clustered_and_bitmaps_if_not() {
    let meta = inverted_object();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let rows = 65_536;
    // "block" is in 8 runs of 4,096 rows, and "even" in every second row.
    let values: Vec<_> = (0..rows)
        .map(|i| match (i / 4096 % 2, i % 2) {
            (0, 0) => Some("block even"),
            (0, _) => Some("block"),
            (_, 0) => Some("even"),
            _ => None,
        })
        .collect();
    let bytes = inverted_index(&meta, 2, Analyzer::Text, &values);
    let path = sidecar_path(&meta.location).unwrap();
    store.put(&path, bytes.into()).await.unwrap();
    for (word, runs) in [("block", Some(8)), ("even", None)] {
        let hits = probe(
            &store,
            &ObjectStoreUrl::local_filesystem(),
            &meta,
            rows as u64,
            2,
            &inverted::Lookup::phrase(word, 16).unwrap(),
            &index_cache(0),
        )
        .await
        .unwrap();
        assert_eq!(hits.count(), Some(rows / 2));
        let selection = hits.selection().await.unwrap();
        assert_eq!(selection.total_row_count(), rows);
        assert_eq!(selection.as_mask().is_some(), runs.is_none(), "{word}");
        if let Some(runs) = runs {
            assert_eq!(selection.iter().filter(|run| !run.skip).count(), runs);
        }
        let mut selected = vec![];
        let mut at = 0;
        for run in selection.iter() {
            if !run.skip {
                selected.extend(at..at + run.row_count);
            }
            at += run.row_count;
        }
        let expected = (0..rows).filter(|&i| values[i].is_some_and(|text| text.contains(word)));
        assert!(selected.into_iter().eq(expected), "{word}");
    }
}

#[tokio::test]
async fn matches_among_few_candidates_are_those_of_the_whole_list() {
    let meta = inverted_object();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let rows = 60_000;
    // "common" is in two rows of three up to row 50,000, but not in a stretch before.
    let holds =
        |row: usize| !row.is_multiple_of(3) && row < 50_000 && !(20_000..30_000).contains(&row);
    let values: Vec<_> = (0..rows)
        .map(|row| holds(row).then_some("common"))
        .collect();
    let bytes = inverted_index(&meta, 2, Analyzer::Text, &values);
    let path = sidecar_path(&meta.location).unwrap();
    store.put(&path, bytes.into()).await.unwrap();
    let last = (0..rows).rfind(|&row| holds(row)).unwrap();
    let few: [Vec<usize>; 8] = [
        vec![0],
        vec![0, 1, 4, 127, 128, 129, 130, 191, 192, 193],
        (0..45).map(|i| i * 1_103).collect(),
        (19_990..20_010)
            .chain(25_000..25_001)
            .chain(29_995..30_005)
            .collect(),
        vec![last],
        (last - 3..last + 9).chain(rows - 1..rows).collect(),
        vec![rows - 1],
        // Too many to look for one by one.
        (10..rows - 10).collect(),
    ];
    for among in few {
        let runs = among.iter().map(|&row| row..row + 1);
        let candidates = RowSelection::from_consecutive_ranges(runs, rows);
        let mut mask = vec![false; rows];
        among.iter().for_each(|&row| mask[row] = true);
        let mask = RowSelection::from_boolean_buffer(mask.into());
        for candidates in [candidates, mask] {
            let lookup = inverted::Lookup::phrase("common", 16).unwrap();
            let url = ObjectStoreUrl::local_filesystem();
            let cache = index_cache(0);
            let hits = probe(&store, &url, &meta, rows as u64, 2, &lookup, &cache)
                .await
                .unwrap();
            let bound = hits.count().unwrap();
            let found = inverted::Matches::union(vec![hits], bound, Some(&candidates))
                .await
                .unwrap();
            assert_eq!(found.total_row_count(), rows);
            let mut at = 0;
            let mut selected = vec![];
            for run in candidates.intersection(&found).iter() {
                selected.extend((at..at + run.row_count).filter(|_| !run.skip));
                at += run.row_count;
            }
            let expected = among.iter().copied().filter(|&row| holds(row));
            assert!(selected.into_iter().eq(expected), "{} rows", among.len());
        }
    }
}

#[tokio::test]
async fn cached_phrase_masks_preserve_word_order_and_repetitions() {
    use super::inverted::Lookup;
    use super::reader::Block;

    let meta = inverted_object();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let values = [Some("a b"), Some("b a"), Some("a a b"), None].repeat(4096);
    let bytes = inverted_index(&meta, 2, Analyzer::Text, &values);
    let path = sidecar_path(&meta.location).unwrap();
    store.put(&path, bytes.into()).await.unwrap();
    let shared = cache();
    let url = ObjectStoreUrl::local_filesystem();
    let read = async |s: &str| {
        let lookup = Lookup::phrase(s, 16).unwrap();
        let hits = probe(
            &store,
            &url,
            &meta,
            values.len() as u64,
            2,
            &lookup,
            &shared,
        )
        .await
        .unwrap();
        assert!(!hits.needs_recheck);
        hits.selection().await.unwrap()
    };
    let (first, again) = futures::join!(read("a b"), read("a-b"));
    assert_eq!(first.row_count(), 8192);
    assert_eq!(
        first.as_mask().unwrap().inner().as_ptr(),
        again.as_mask().unwrap().inner().as_ptr()
    );
    let reversed = read("b a").await;
    assert_eq!(reversed.row_count(), 4096);
    assert_eq!(first.intersection(&reversed).row_count(), 0);
    assert_eq!(read("a a b").await.row_count(), 4096);
    assert_eq!(read("a b a").await.row_count(), 0);
    shared.run_pending_tasks().await;
    assert_eq!(
        shared
            .iter()
            .filter(|(k, _)| matches!(k.block, Block::Phrase(..)))
            .count(),
        4
    );
    shared.invalidate_all();
    assert_eq!(read("a b").await, first);
}

#[tokio::test]
async fn phrases_keep_order_and_require_complete_positions() {
    use super::inverted::Lookup;
    use super::reader::Block;

    let meta = inverted_object();
    let path = sidecar_path(&meta.location).unwrap();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let url = ObjectStoreUrl::local_filesystem();
    let values = [
        Some("a a a b 猫"),
        Some("b/a/a"),
        Some("aa a b"),
        None,
        Some("a b a b"),
        Some("b a x a"),
        Some("a__a-猫"),
        Some("a b.猫"),
        Some("a"),
        Some("b"),
        Some("café_猫"),
        Some("a a a"),
        Some("猫 b"),
        Some("a B"),
        Some(""),
        Some("a x b"),
    ]
    .repeat(16384);
    let mut bytes = inverted_index(&meta, 2, Analyzer::Text, &values);
    store.put(&path, bytes.clone().into()).await.unwrap();
    let rows = values.len() as u64;
    let shared = cache();
    for (s, expected) in [
        ("a a", vec![0, 1, 6, 11]),
        ("a_a/b", vec![0]),
        ("a b", vec![0, 2, 4, 7]),
        ("a b 猫", vec![0, 7]),
        ("café 猫", vec![10]),
        ("b 猫 a", vec![]),
    ] {
        let mut query = Lookup::phrase(s, 16).unwrap();
        query.limit_extra(&mut 0);
        let hit = probe(&store, &url, &meta, rows, 2, &query, &shared)
            .await
            .unwrap();
        assert!(!hit.needs_recheck, "{s}");
        let selection = hit.selection().await.unwrap();
        let mask = selection.as_mask().unwrap();
        for i in 0..values.len() {
            assert_eq!(mask.value(i), expected.contains(&(i % 16)), "{i} {s}");
        }
    }
    assert!(Lookup::phrase("...", 16).is_none());
    assert!(Lookup::phrase("a b a", 2).is_none());
    assert_eq!(Lookup::phrase("a b a", 3).unwrap().required_terms(), 3);

    // Flip a checked cold page of the positions stream. A count cannot
    // silently become a conjunction of tokens when order is unavailable.
    let shared = cache();
    let q = Lookup::phrase("a a", 2).unwrap();
    let hit = probe(&store, &url, &meta, rows, 2, &q, &shared)
        .await
        .unwrap();
    assert_eq!(hit.selection().await.unwrap().row_count(), 4 * 16384);
    shared.run_pending_tasks().await;
    let mut offsets: Vec<_> = shared
        .iter()
        .filter_map(|(k, _)| match &k.block {
            Block::Range(_, range) => Some(range.start),
            _ => None,
        })
        .collect();
    offsets.sort_unstable();
    assert_eq!(offsets.len(), 2, "one posting and one position range");
    bytes[offsets[1]] ^= 1;
    store.put(&path, bytes.into()).await.unwrap();
    let fresh = cache();
    let hit = probe(&store, &url, &meta, rows, 2, &q, &fresh)
        .await
        .unwrap();
    assert!(hit.selection().await.is_none());
    fresh.run_pending_tasks().await;
    assert!(
        !fresh
            .iter()
            .any(|(k, _)| matches!(k.block, Block::Phrase(..)))
    );
    // Reading a word still works. Only the position page was damaged.
    let term = Lookup::string(Analyzer::Text, "a").unwrap();
    let word = probe(&store, &url, &meta, rows, 2, &term, &fresh)
        .await
        .unwrap();
    assert!(word.selection().await.unwrap().row_count() >= 4 * 16384);
}

/// Words of all frequencies, some of whose blocks have no document of the others, with
/// different numbers of positions in each document.
#[tokio::test]
async fn phrases_of_rare_and_common_words_match_a_scan() {
    use super::inverted::Lookup;

    let meta = inverted_object();
    let path = sidecar_path(&meta.location).unwrap();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let url = ObjectStoreUrl::local_filesystem();
    let mut state = 1u64;
    let mut random = |below: usize| {
        state = state.wrapping_mul(0x5851_f42d_4c95_7f2d).wrapping_add(1);
        (state >> 33) as usize % below
    };
    let values = (0..60_000)
        .map(|row| {
            // Documents of 'late' and 'rare' alone in long stretches of the rows.
            let words = match row {
                20_000..30_000 => &["common", "other"][..],
                _ => &["common", "common", "common", "other", "half", "late"],
            };
            let mut value = (0..random(12))
                .map(|_| words[random(words.len())])
                .collect::<Vec<_>>();
            if random(300) == 0 {
                value.insert(random(value.len() + 1), "rare");
            }
            value.join(" ")
        })
        .collect::<Vec<_>>();
    let texts = values.iter().map(|v| Some(v.as_str())).collect::<Vec<_>>();
    let bytes = inverted_index(&meta, 2, Analyzer::Text, &texts);
    store.put(&path, bytes.into()).await.unwrap();
    for phrase in [
        "common common",
        "common other",
        "other half late",
        "late late late late",
        "common rare",
        "rare common common",
        "common rare half",
        "rare rare",
    ] {
        let lookup = Lookup::phrase(phrase, 16).unwrap();
        let rows = values.len() as u64;
        let hits = probe(&store, &url, &meta, rows, 2, &lookup, &cache())
            .await
            .unwrap();
        assert!(!hits.needs_recheck);
        let mut row = 0;
        let mut found = vec![];
        for run in hits.selection().await.unwrap().iter() {
            if !run.skip {
                found.extend(row..row + run.row_count);
            }
            row += run.row_count;
        }
        let words = phrase.split(' ').collect::<Vec<_>>();
        let expected = (0..values.len())
            .filter(|&row| {
                let value = values[row].split(' ').collect::<Vec<_>>();
                value.windows(words.len()).any(|window| window == words)
            })
            .collect::<Vec<_>>();
        assert_eq!(expected.is_empty(), phrase == "rare rare");
        assert_eq!(found, expected, "{phrase}");

        // Among candidates: scattered, in runs, in the last row, and too many to check alone.
        for (every, run) in [(701, 1), (9_973, 2_000), (59_999, 1), (3, 2)] {
            let ranges = (0..values.len())
                .step_by(every)
                .map(|start| start..(start + run).min(values.len()));
            let candidates = RowSelection::from_consecutive_ranges(ranges, values.len());
            for cache in [cache(), index_cache(0)] {
                let hits = probe(&store, &url, &meta, rows, 2, &lookup, &cache)
                    .await
                    .unwrap();
                let hits = inverted::Matches::union(vec![hits], values.len(), Some(&candidates))
                    .await
                    .unwrap();
                assert_eq!(hits.total_row_count(), values.len());
                let mut row = 0;
                let mut found = vec![];
                for run in candidates.intersection(&hits).iter() {
                    found.extend((row..row + run.row_count).filter(|_| !run.skip));
                    row += run.row_count;
                }
                let expected = expected.iter().filter(|&row| row % every < run);
                assert!(expected.eq(&found), "{phrase} among {run} of {every}");
            }
        }
    }
}

#[tokio::test]
async fn a_compact_dictionary_serves_cold_counts_from_one_tail_and_checks_every_page() {
    let meta = inverted_object();
    let path = sidecar_path(&meta.location).unwrap();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let url = ObjectStoreUrl::local_filesystem();
    let values: Vec<_> = (0..8192).map(|id| format!("request evt{id:05}")).collect();
    let refs: Vec<_> = values.iter().map(|s| Some(s.as_str())).collect();
    let mut bytes = inverted_index(&meta, 2, Analyzer::Text, &refs);
    let name = b"lakeserve.terms-v1";
    let marker = bytes
        .windows(name.len())
        .position(|part| part == name)
        .unwrap();
    assert!(marker >= bytes.len() - (16 << 10));
    store.put(&path, bytes.clone().into()).await.unwrap();
    let shared = cache();
    let reader = inverted::Reader::open(&store, &url, &meta, 8192, &shared)
        .await
        .unwrap();
    // A miss and both ends of the dictionary need no further I/O.
    store.delete(&path).await.unwrap();
    for (word, n) in [("evt00001x", 0), ("evt00000", 1), ("evt08191", 1)] {
        let lookup = inverted::Lookup::string(Analyzer::Text, word).unwrap();
        let matches = reader.probe(2, &lookup).await.unwrap();
        assert_eq!(matches.count(), Some(n));
        assert_eq!(matches.compact_posting(), n > 0);
    }
    shared.run_pending_tasks().await;
    assert!(shared.weighted_size() > 48 << 10);

    // A bad expanded page must not pass validation, even with an
    // otherwise valid directory checksum and compressed stream.
    // Skip the optional file itself and locate the regular term entry.
    let start = marker + name.len() + 8;
    let packed = u32::from_le_bytes(bytes[start - 4..start].try_into().unwrap()) as usize;
    let mut cursor = start + packed + 4;
    let size = |at| u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap()) as usize;
    let path_len = size(cursor);
    cursor += 4 + path_len;
    assert!(bytes[..cursor].ends_with(b".term"));
    cursor += 4;
    for _ in 0..2 {
        cursor += 4 + size(cursor);
    }
    let footer = bytes.len() - 16 - size(bytes.len() - 12);
    let header = footer - 8 - size(footer - 8);
    bytes[cursor] ^= 1;
    let crc = crc32fast::hash(&bytes[header..footer - 8]);
    bytes[footer - 4..footer].copy_from_slice(&crc.to_le_bytes());
    store.put(&path, bytes.into()).await.unwrap();
    let fresh = cache();
    let reader = inverted::Reader::open(&store, &url, &meta, 8192, &fresh)
        .await
        .unwrap();
    let needle = inverted::Lookup::string(Analyzer::Text, "evt00001").unwrap();
    assert!(reader.probe(2, &needle).await.is_none());
}

#[tokio::test(start_paused = true)]
async fn necessary_alternatives_share_one_wave_without_counting_a_row_twice() {
    use std::time::Duration;

    use object_store::throttle::{ThrottleConfig, ThrottledStore};

    let mut meta = inverted_object();
    meta.size = 24 << 20;
    let path = sidecar_path(&meta.location).unwrap();
    let store: Arc<dyn ObjectStore> = Arc::new(ThrottledStore::new(
        InMemory::new(),
        ThrottleConfig {
            wait_get_per_call: Duration::from_millis(100),
            ..Default::default()
        },
    ));
    let values: Vec<_> = (0..32768)
        .map(|i| {
            let words = ["aaa zzz", "aaa", "ccc", "mmm", "other", "", "", "zzz"][i % 8];
            let parity = if i % 2 == 0 { "even" } else { "odd" };
            format!("{words} {parity} b{i:05} j{i:05} t{i:05}")
        })
        .collect();
    let refs: Vec<_> = values.iter().map(|s| Some(s.as_str())).collect();
    let bytes = inverted_index(&meta, 2, Analyzer::Text, &refs);
    store.put(&path, bytes.into()).await.unwrap();
    let url = ObjectStoreUrl::local_filesystem();
    let rows = values.len();
    for damage in [false, true] {
        let shared = cache();
        let reader = inverted::Reader::open(&store, &url, &meta, rows as u64, &shared)
            .await
            .unwrap();
        let mut terms = vec![];
        for word in ["aaa", "ccc", "mmm", "zzz"] {
            let needle = inverted::Lookup::string(Analyzer::Text, word).unwrap();
            terms.push(reader.probe(2, &needle).await.unwrap());
        }
        let bound = terms.iter().map(|hit| hit.count().unwrap()).sum::<usize>();
        assert_eq!(bound, 6 * rows / 8);
        if damage {
            // Once the first two alternatives cover the file, we
            // must not try the last (unavailable) list.
            let mut short_circuit = Vec::new();
            for word in ["even", "odd", "zzz"] {
                let needle = inverted::Lookup::string(Analyzer::Text, word).unwrap();
                if word != "zzz" {
                    reader
                        .probe(2, &needle)
                        .await
                        .unwrap()
                        .selection()
                        .await
                        .unwrap();
                }
                short_circuit.push(reader.probe(2, &needle).await.unwrap());
            }
            store.delete(&path).await.unwrap();
            let bound = short_circuit.iter().map(|hit| hit.count().unwrap()).sum();
            let all = inverted::Matches::union(short_circuit, bound, None)
                .await
                .unwrap();
            assert_eq!(all.row_count(), rows);
        }
        let start = tokio::time::Instant::now();
        let result = inverted::Matches::union(terms, bound, None).await;
        if damage {
            assert!(result.is_none());
            continue;
        }
        assert!(
            (Duration::from_millis(100)..Duration::from_millis(150)).contains(&start.elapsed())
        );
        let result = result.unwrap();
        assert_eq!(result.row_count(), 5 * rows / 8);
        assert!(
            result
                .force_mask()
                .as_mask()
                .unwrap()
                .iter()
                .enumerate()
                .all(|(i, b)| b == matches!(i % 8, 0..=3 | 7))
        );
    }
}

#[tokio::test(start_paused = true)]
async fn substring_union_is_complete_or_abandoned_before_use() {
    use std::time::Duration;

    use lakeserve_function::scalar::string::spark_regex::TokenPattern;
    use object_store::throttle::{ThrottleConfig, ThrottledStore};

    use super::reader::Block;

    let mut meta = inverted_object();
    meta.size = 48 << 20;
    let path = sidecar_path(&meta.location).unwrap();
    let store: Arc<dyn ObjectStore> = Arc::new(ThrottledStore::new(
        InMemory::new(),
        ThrottleConfig {
            wait_get_per_call: Duration::from_millis(100),
            ..Default::default()
        },
    ));
    let url = ObjectStoreUrl::local_filesystem();
    let values: Vec<_> = (0..65536_u64)
        .map(|i| {
            let msg = [
                "aaaneedle",
                "zneedle aaaNEEDLE",
                "aaaneedle zneedle",
                "other",
            ][i as usize % 4];
            format!(
                "{msg} id{0:016x} kd{i:05} md{i:05}",
                i.wrapping_mul(0x9e3779b97f4a7c15)
            )
        })
        .collect();
    let refs: Vec<_> = values.iter().map(|v| Some(v.as_str())).collect();
    let mut bytes = inverted_index(&meta, 2, Analyzer::Text, &refs);
    store.put(&path, bytes.clone().into()).await.unwrap();
    let shared = cache();
    let lookup =
        |s: &str| inverted::Lookup::pattern(s, TokenPattern::substring(s).unwrap()).unwrap();
    let needle = lookup("needle");
    let rows = values.len() as u64;
    let (hits, again) = futures::join!(
        probe(&store, &url, &meta, rows, 2, &needle, &shared),
        probe(&store, &url, &meta, rows, 2, &needle, &shared)
    );
    let hits = hits.unwrap();
    assert_eq!(hits.count(), None);
    // Both separated posting ranges must fit into one 100 ms wave.
    let again = tokio::time::timeout(Duration::from_millis(150), again.unwrap().selection())
        .await
        .unwrap()
        .unwrap();
    assert!(!hits.needs_recheck);
    let mask = hits.selection().await.unwrap();
    assert_eq!(mask.row_count(), 3 * values.len() / 4);
    assert_eq!(
        mask.as_mask().unwrap().inner().as_ptr(),
        again.as_mask().unwrap().inner().as_ptr()
    );
    assert!(
        mask.as_mask()
            .unwrap()
            .iter()
            .enumerate()
            .all(|(i, b)| b == (i % 4 != 3))
    );
    for (q, expected) in [("NEEDLE", 16384), ("missing", 0)] {
        let hits = probe(&store, &url, &meta, rows, 2, &lookup(q), &shared)
            .await
            .unwrap();
        assert_eq!(hits.count(), Some(expected));
    }
    // An overbroad match cannot be replaced by the first 64 terms.
    assert!(
        probe(&store, &url, &meta, rows, 2, &lookup("id0"), &shared)
            .await
            .is_none()
    );
    shared.run_pending_tasks().await;
    assert_eq!(
        shared
            .iter()
            .filter(|(k, _)| matches!(k.block, Block::Union(..)))
            .count(),
        1
    );
    let broad = std::sync::atomic::AtomicUsize::new(0);
    let reader = inverted::Reader::open(&store, &url, &meta, rows, &shared)
        .await
        .unwrap();
    for _ in 0..2 {
        assert!(
            reader
                .probe_with_budget(2, &lookup("id0"), &broad)
                .await
                .is_none()
        );
    }
    assert_eq!(broad.load(std::sync::atomic::Ordering::Relaxed), 2);
    // A bypass cannot alias a known miss. It cannot prevent a cached
    // exact answer or suppress a fresh query for the same file.
    assert_eq!(
        reader
            .probe_with_budget(2, &lookup("missing"), &broad)
            .await
            .unwrap()
            .count(),
        Some(0)
    );
    assert!(
        reader
            .probe_with_budget(2, &lookup("newpattern"), &broad)
            .await
            .is_none()
    );
    assert_eq!(
        shared
            .iter()
            .filter(|(_, page)| matches!(page, super::reader::Page::PatternBypass))
            .count(),
        1
    );
    let mut expansions = shared
        .iter()
        .filter_map(|(_, page)| match page {
            super::reader::Page::Expansion(terms, _) => Some(terms.len()),
            _ => None,
        })
        .collect::<Vec<_>>();
    expansions.sort_unstable();
    assert_eq!(expansions, [0, 1, 2], "one entry per complete expression");
    assert_eq!(
        reader
            .probe(2, &lookup("newpattern"))
            .await
            .unwrap()
            .count(),
        Some(0)
    );
    // Obtain both actual raw spans for fault injection even when the
    // normal admission path keeps only the completed union.
    let uncached = reader.probe(2, &needle).await.unwrap().without_mask_cache();
    assert_eq!(uncached.selection().await.unwrap(), mask);
    shared.run_pending_tasks().await;
    let mut spans: Vec<_> = shared
        .iter()
        .filter_map(|(k, _)| match &k.block {
            Block::Range(_, range) => Some(range.clone()),
            _ => None,
        })
        .collect();
    spans.sort_unstable_by_key(|r| (r.start, std::cmp::Reverse(r.end)));
    assert_eq!(
        spans.len(),
        6,
        "two separated posting lists, the words of id0, two word groups of needle and the pairs"
    );
    assert!(spans[2].len() > 256 << 10);
    // The first group of needle starts the dictionary, as the words of id0 do.
    assert_eq!(spans[3].start, spans[2].start);
    assert!(spans[3..5].iter().all(|r| r.len() < 32 << 10));
    bytes[spans[1].start] ^= 1;
    store.put(&path, bytes.clone().into()).await.unwrap();
    let cold = cache();
    let hit = probe(&store, &url, &meta, rows, 2, &needle, &cold)
        .await
        .unwrap();
    assert!(hit.selection().await.is_none());
    cold.run_pending_tasks().await;
    assert!(
        !cold
            .iter()
            .any(|(k, _)| matches!(k.block, Block::Union(..)))
    );
    bytes[spans[2].start] ^= 1;
    store.put(&path, bytes.clone().into()).await.unwrap();
    let damaged = cache();
    assert!(
        probe(&store, &url, &meta, rows, 2, &needle, &damaged)
            .await
            .is_none()
    );
    damaged.run_pending_tasks().await;
    assert!(
        !damaged
            .iter()
            .any(|(k, _)| matches!(k.block, Block::Pattern { .. }))
    );
    // Retry the same expression with the same cache after the page recovers.
    bytes[spans[2].start] ^= 1;
    bytes[spans[1].start] ^= 1;
    store.put(&path, bytes.into()).await.unwrap();
    let recovered = probe(&store, &url, &meta, rows, 2, &needle, &damaged)
        .await
        .unwrap()
        .selection()
        .await
        .unwrap();
    assert_eq!(recovered, mask);
}

#[tokio::test]
async fn prefix_and_phrase_cache_keys_do_not_alias() {
    use super::inverted::Lookup;

    let meta = inverted_object();
    let values = [Some("red"), Some("reddish"), Some("red reddish"), None].repeat(2048);
    let bytes = inverted_index(&meta, 2, Analyzer::Text, &values);
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    store
        .put(&sidecar_path(&meta.location).unwrap(), bytes.into())
        .await
        .unwrap();
    let shared = cache();
    let url = ObjectStoreUrl::local_filesystem();
    let reader = inverted::Reader::open(&store, &url, &meta, values.len() as u64, &shared)
        .await
        .unwrap();
    let phrase = Lookup::phrase("red reddish", 8).unwrap();
    let prefix = Lookup::prefix("red", false).unwrap();
    for _ in 0..2 {
        let hits = reader.probe(2, &prefix).await.unwrap();
        assert_eq!(hits.selection().await.unwrap().row_count(), 6144);
        let hits = reader.probe(2, &phrase).await.unwrap();
        assert_eq!(hits.selection().await.unwrap().row_count(), 2048);
    }
}

#[tokio::test]
async fn substrings_read_only_the_word_groups_that_hold_their_letter_pairs() {
    use lakeserve_function::scalar::string::spark_regex::TokenPattern;

    use super::reader::{Block, Page};

    let mut meta = inverted_object();
    meta.size = 48 << 20;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let url = ObjectStoreUrl::local_filesystem();
    let values: Vec<_> = (0..65536_u64)
        .map(|i| {
            let word = ["checkout", "Cache", "payment", "naïvely", "z9x"][i as usize % 5];
            format!("{word} {:016x}", i.wrapping_mul(0x9e37_79b9_7f4a_7c15))
        })
        .collect();
    let refs: Vec<_> = values.iter().map(|v| Some(v.as_str())).collect();
    let mut bytes = inverted_index(&meta, 2, Analyzer::Text, &refs);
    let path = sidecar_path(&meta.location).unwrap();
    store.put(&path, bytes.clone().into()).await.unwrap();
    let mut record = None;
    // "beef" and "12345" are in the identifiers, whose groups hold all pairs of digits.
    for (literal, read_all) in [
        ("che", false),
        ("Cach", false),
        ("CHE", false),
        ("aymen", false),
        ("ïve", false),
        ("z9x", false),
        ("absent", false),
        ("beef", true),
        ("12345", true),
        // Once its record is damaged, the file has its whole dictionary read.
        ("che", true),
    ] {
        if let Some(start) = record.filter(|_| (literal, read_all) == ("che", true)) {
            bytes[start] ^= 1;
            store.put(&path, bytes.clone().into()).await.unwrap();
        }
        let shared = cache();
        let needle =
            inverted::Lookup::pattern(literal, TokenPattern::substring(literal).unwrap()).unwrap();
        let rows = values.len();
        let hits = probe(&store, &url, &meta, rows as u64, 2, &needle, &shared)
            .await
            .unwrap();
        // The pages read to find the words. Reading the postings adds others.
        shared.run_pending_tasks().await;
        let read: usize = shared
            .iter()
            .filter_map(|(_, page)| match page {
                Page::Range(bytes) => Some(bytes.len()),
                _ => None,
            })
            .sum();
        // The record is the last file before the directory.
        let ranges = shared.iter().filter_map(|(key, _)| match &key.block {
            Block::Range(_, range) => Some(range.start),
            _ => None,
        });
        record = record.or(ranges.max());
        let expected: Vec<_> = values.iter().map(|v| v.contains(literal)).collect();
        if hits.count() == Some(0) {
            assert!(!expected.contains(&true), "{literal}");
        } else {
            let mask = hits.selection().await.unwrap().force_mask();
            assert!(
                mask.as_mask().unwrap().iter().eq(expected.iter().copied()),
                "{literal}"
            );
        }
        assert_eq!(read > 512 << 10, read_all, "{literal} read {read} bytes");
    }
}

#[tokio::test]
async fn substring_expansions_keep_guards_and_survive_eviction() {
    use lakeserve_function::scalar::string::spark_regex::{
        SparkRegex, SparkRegexKind, TokenPattern,
    };

    use super::inverted::Lookup;

    let meta = inverted_object();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let values = [
        Some("abc"),
        Some("xabc"),
        Some("1abc"),
        Some("yabc"),
        Some("Dabc"),
        None,
    ];
    let bytes = inverted_index(&meta, 2, Analyzer::Text, &values);
    store
        .put(&sidecar_path(&meta.location).unwrap(), bytes.into())
        .await
        .unwrap();
    let url = ObjectStoreUrl::local_filesystem();
    let like = SparkRegex::new(SparkRegexKind::Like);
    for cap in [1, 4 << 20] {
        let shared = index_cache(cap);
        for (pattern, expected) in [
            ("abc", 5),
            ("[x-z]abc", 2),
            ("[0-9]abc", 1),
            ("[A-Z]abc", 1),
            ("(^|[^A-Za-z0-9])abc", 1),
            ("[3-5]abc", 0),
            ("[x-z]abc", 2),
            ("abc", 5),
        ] {
            let matcher = if pattern == "abc" {
                TokenPattern::substring(pattern)
            } else {
                like.token_pattern(pattern)
            }
            .unwrap();
            let lookup = Lookup::pattern(pattern, matcher).unwrap();
            let hits = probe(
                &store,
                &url,
                &meta,
                values.len() as u64,
                2,
                &lookup,
                &shared,
            )
            .await
            .unwrap();
            assert_eq!(hits.selection().await.unwrap().row_count(), expected);
        }
        shared.run_pending_tasks().await;
        let count = shared
            .iter()
            .filter(|(_, p)| matches!(p, super::reader::Page::Expansion(..)))
            .count();
        assert_eq!(count, if cap == 1 { 0 } else { 6 });
    }
}

#[tokio::test]
async fn a_token_prefix_uses_one_checked_posting_span_and_rejects_overflow() {
    use super::reader::Block;

    let meta = inverted_object();
    let path = sidecar_path(&meta.location).unwrap();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let url = ObjectStoreUrl::local_filesystem();
    // 512 consecutive terms with overlapping positions, plus enough other
    // terms to put the first posting page outside the resident tail.
    let values: Vec<_> = (0..32768)
        .map(|i| format!("a{} a{} z{i:05}", i % 512, (i + 1) % 512))
        .collect();
    let refs: Vec<_> = values.iter().map(|v| Some(v.as_str())).collect();
    let mut bytes = inverted_index(&meta, 2, Analyzer::Text, &refs);
    store.put(&path, bytes.clone().into()).await.unwrap();
    let shared = cache();
    let prefix = inverted::Lookup::prefix("a", false).unwrap();
    let hits = probe(&store, &url, &meta, 32768, 2, &prefix, &shared)
        .await
        .unwrap();
    assert_eq!(hits.count(), None);
    assert_eq!(hits.selection().await.unwrap().row_count(), 32768);
    // Observe the merged range via the compressed-only path as well.
    let hit = probe(&store, &url, &meta, 32768, 2, &prefix, &shared)
        .await
        .unwrap();
    assert_eq!(
        hit.without_mask_cache()
            .selection()
            .await
            .unwrap()
            .row_count(),
        32768
    );
    shared.run_pending_tasks().await;
    let spans: Vec<_> = shared
        .iter()
        .filter_map(|(key, _)| match &key.block {
            Block::Range(_, span) => Some(span.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(
        spans.len(),
        2,
        "one dictionary and one posting read, {spans:?}"
    );
    assert!(
        spans
            .iter()
            .any(|span| span.start == 4 && span.len() > 16384)
    );
    let wide = inverted::Lookup::prefix("z", false).unwrap();
    assert!(
        probe(&store, &url, &meta, 32768, 2, &wide, &shared)
            .await
            .is_none()
    );
    bytes[4] ^= 1;
    store.put(&path, bytes.into()).await.unwrap();
    let fresh = cache();
    let hit = probe(&store, &url, &meta, 32768, 2, &prefix, &fresh)
        .await
        .unwrap();
    assert!(hit.selection().await.is_none());
}

#[tokio::test]
async fn a_medium_prefix_reads_one_span_only_when_the_parquet_file_justifies_it() {
    use super::reader::Block;

    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let url = ObjectStoreUrl::local_filesystem();
    let mut meta = inverted_object();
    let path = sidecar_path(&meta.location).unwrap();
    let words = (0..256).map(|i| format!("event{i}")).collect::<Vec<_>>();
    let mut group = words.iter().map(|v| Some(v.as_str())).collect::<Vec<_>>();
    group.push(None);
    let values = group.repeat(1536);
    let rows = values.len() as u64;
    let prefix = inverted::Lookup::prefix("event", false).unwrap();
    for size in [64 << 20, 256 << 20] {
        meta.size = size;
        let bytes = inverted_index(&meta, 2, Analyzer::Text, &values);
        store.put(&path, bytes.into()).await.unwrap();
        let shared = cache();
        let hit = probe(&store, &url, &meta, rows, 2, &prefix, &shared).await;
        if size == 64 << 20 {
            assert!(hit.is_none(), "a partial expansion cannot prove a match");
        } else {
            let hit = hit.unwrap();
            assert!(!hit.needs_recheck);
            assert_eq!(hit.decode_bound(), None);
            assert!(!hit.compact_posting());
            let selection = hit.selection().await.unwrap();
            assert_eq!(selection.row_count(), 256 * 1536);
            assert_eq!(selection.total_row_count(), values.len());
            shared.run_pending_tasks().await;
            assert!(
                shared
                    .iter()
                    .any(|(key, _)| matches!(key.block, Block::Union(..)))
            );
            assert!(
                !shared.iter().any(
                    |(key, _)| matches!(&key.block, Block::Range(_, r) if r.len() > 256 << 10)
                )
            );
            let hit = probe(&store, &url, &meta, rows, 2, &prefix, &shared)
                .await
                .unwrap();
            assert_eq!(
                hit.without_mask_cache().selection().await.unwrap(),
                selection
            );
        }
        shared.run_pending_tasks().await;
        let reads = shared
            .iter()
            .filter(|(key, _)| matches!(&key.block, Block::Range(_, r) if r.len() > 256 << 10))
            .count();
        assert_eq!(reads, usize::from(size > 64 << 20));
    }
}

#[tokio::test]
async fn inverted_ubiquitous_token_skips_the_postings_read() {
    use super::reader::Block;

    let meta = inverted_object();
    let path = sidecar_path(&meta.location).unwrap();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    // The first two terms in dictionary order share the first posting page.
    // Keep that page out of the tail by appending many distinct terms.
    let values: Vec<_> = (0..32768).map(|id| format!("all b{id:05}")).collect();
    let refs: Vec<_> = values.iter().map(|v| Some(v.as_str())).collect();
    let bytes = inverted_index(&meta, 2, Analyzer::Text, &refs);
    store.put(&path, bytes.into()).await.unwrap();
    let shared = cache();
    let first_posting_cached = || {
        shared
            .iter()
            .any(|(key, _)| matches!(&key.block, Block::Range(_, range) if range.start == 4))
    };

    // A matching document count proves full coverage without reading postings.
    assert_eq!(
        inverted_lookup(&store, &shared, 32768, Analyzer::Text, "all")
            .await
            .unwrap()
            .row_count(),
        32768
    );
    shared.run_pending_tasks().await;
    // The word's exact frequency is in the single, checked directory GET.
    assert_eq!(shared.entry_count(), 1);
    assert!(!first_posting_cached());

    let rows = inverted_lookup(&store, &shared, 32768, Analyzer::Text, "b00000")
        .await
        .unwrap();
    assert_eq!(rows.row_count(), 1);
    shared.run_pending_tasks().await;
    assert!(first_posting_cached());
}

#[tokio::test]
async fn resident_dictionary_scopes_shared_words_to_their_field_and_checks_the_tail() {
    use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, UnboundedMemoryPool};

    use super::tantivy_writer::Values;

    let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
    let memory = MemoryConsumer::new("test").register(&pool);
    let mut meta = inverted_object();
    meta.location = Path::from(meta.location.as_ref().replace("ls-iv-2", "ls-iv"));
    let path = sidecar_path(&meta.location).unwrap();
    let rows = 16_384;
    let layout = Layout::new(&meta.location, meta.size, rows).unwrap();
    let mut fields = vec![];
    for (field, step) in [(2, 2), (9, 4)] {
        let values: Vec<_> = (0..rows)
            .map(|i| {
                if i % step == 0 {
                    format!("abc id{i}")
                } else {
                    format!("id{i}")
                }
            })
            .collect();
        let mut column = Values::new(Analyzer::Text);
        column
            .strings(values.iter().map(|s| Some(s.as_str())), &memory, usize::MAX)
            .unwrap();
        fields.push((field, column));
    }
    let (mut bytes, _) = super::tantivy_writer::encode(fields, layout, memory, usize::MAX).unwrap();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    store.put(&path, bytes.clone().into()).await.unwrap();
    let shared = cache();
    let url = ObjectStoreUrl::local_filesystem();
    let term = inverted::Lookup::string(Analyzer::Text, "abc").unwrap();
    let reader = inverted::Reader::open(&store, &url, &meta, rows, &shared)
        .await
        .unwrap();
    let a = reader.probe(2, &term).await.unwrap();
    let b = reader.probe(9, &term).await.unwrap();
    assert_eq!(a.count(), Some(8192));
    assert_eq!(b.count(), Some(4096));
    shared.run_pending_tasks().await;
    assert_eq!(shared.entry_count(), 1);
    let left = a.selection().await.unwrap();
    let right = b.selection().await.unwrap();
    assert_eq!(left.row_count(), 8192);
    assert_eq!(left.intersection(&right).row_count(), 4096);
    // A miss in the small resident subset must consult the full dictionary.
    let rare = inverted::Lookup::string(Analyzer::Text, "id41").unwrap();
    assert_eq!(reader.probe(9, &rare).await.unwrap().count(), Some(1));
    let at = bytes.windows(3).rposition(|w| w == b"abc").unwrap();
    assert!(at >= bytes.len() - (32 << 10));
    bytes[at] ^= 1;
    store.put(&path, bytes.into()).await.unwrap();
    assert!(
        inverted::Reader::open(&store, &url, &meta, rows, &cache())
            .await
            .is_none()
    );
}

#[tokio::test]
async fn posting_blocks_preserve_partial_final_blocks_and_row_gaps() {
    let mut values = vec![None; 65540];
    // A nonzero gap between every hit, including the block boundary.
    // Repeating a token within one document must still yield one row.
    for i in 0..129 {
        values[2 * i + 1] = Some(match i {
            127 => "hitb hitc",
            128 => "hitc",
            _ => "hita hitb hitc hitc",
        });
    }
    let meta = inverted_object();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let bytes = inverted_index(&meta, 2, Analyzer::Text, &values);
    store
        .put(&sidecar_path(&meta.location).unwrap(), bytes.into())
        .await
        .unwrap();
    let shared = cache();
    let url = ObjectStoreUrl::local_filesystem();
    for (needle, hits) in [("hita", 127), ("hitb", 128), ("hitc", 129), ("hit", 129)] {
        let lookup = if needle == "hit" {
            inverted::Lookup::prefix(needle, false)
        } else {
            inverted::Lookup::string(Analyzer::Text, needle)
        }
        .unwrap();
        let found = probe(
            &store,
            &url,
            &meta,
            values.len() as u64,
            2,
            &lookup,
            &shared,
        )
        .await
        .unwrap()
        .selection()
        .await
        .unwrap();
        let expected = RowSelection::from_consecutive_ranges(
            (0..hits).map(|i| (2 * i + 1)..(2 * i + 2)),
            values.len(),
        );
        assert_eq!(found, expected);
    }
}

#[tokio::test]
async fn sparse_terms_reuse_the_compressed_page_without_retaining_large_masks() {
    use super::reader::Block;

    let meta = inverted_object();
    let path = sidecar_path(&meta.location).unwrap();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let values = (0..262144)
        .map(|i| Some(if i % 64 == 0 { "first" } else { "last" }))
        .collect::<Vec<_>>();
    let bytes = inverted_index(&meta, 2, Analyzer::Text, &values);
    store.put(&path, bytes.into()).await.unwrap();
    let shared = cache();
    let query = || inverted_lookup(&store, &shared, 262144, Analyzer::Text, "first");
    let first = query().await.unwrap();
    assert_eq!(first.row_count(), 4096);
    assert!(first.as_mask().is_some());
    shared.run_pending_tasks().await;
    let mut ranges = 0;
    for (key, _) in shared.iter() {
        assert!(!matches!(key.block, Block::Postings(..)));
        ranges += usize::from(matches!(key.block, Block::Range(..)));
    }
    assert_eq!(ranges, 1);
    store.delete(&path).await.unwrap();
    assert_eq!(query().await.unwrap(), first);
}

#[tokio::test]
async fn repeated_hot_terms_share_only_the_physical_row_mask() {
    use super::reader::{Block, Page};
    let meta = inverted_object();
    let path = sidecar_path(&meta.location).unwrap();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut values = [Some("red"), Some("blue")].repeat(8192);
    values[1] = Some("blue rare");
    let bytes = inverted_index(&meta, 2, Analyzer::Text, &values);
    store.put(&path, bytes.into()).await.unwrap();
    let shared = cache();
    let probe = |term| inverted_lookup(&store, &shared, 16384, Analyzer::Text, term);
    let answers = futures::future::join_all((0..8).map(|_| probe("red"))).await;
    let first = answers[0].as_ref().unwrap().as_mask().unwrap();
    for answer in &answers {
        let mask = answer.as_ref().unwrap().as_mask().unwrap();
        assert_eq!(mask.inner().as_ptr(), first.inner().as_ptr());
        assert_eq!(mask.count_set_bits(), 8192);
    }
    let blue = probe("blue").await.unwrap();
    assert_eq!(
        answers[0].as_ref().unwrap().intersection(&blue).row_count(),
        0
    );
    assert_eq!(probe("rare").await.unwrap().row_count(), 1);
    shared.run_pending_tasks().await;
    let masks: Vec<_> = shared
        .iter()
        .filter_map(|(k, page)| match (&k.block, page) {
            (Block::Postings(..), Page::Postings(rows)) => Some(rows),
            _ => None,
        })
        .collect();
    assert_eq!(masks.len(), 2);
    assert!(shared.weighted_size() >= 2 * 2048 + 4096);
    // Cache eviction must not change a selection held by a running scan.
    shared.invalidate_all();
    store.delete(&path).await.unwrap();
    assert!(probe("red").await.is_none());
    assert_eq!(first.count_set_bits(), 8192);
}

#[tokio::test]
async fn inverted_reader_is_reused_and_bound_to_the_current_store() {
    use super::reader::{Block, Key, Page};

    let shared = cache();
    let meta = inverted_object();
    let path = sidecar_path(&meta.location).unwrap();
    let layout = Layout::new(&meta.location, meta.size, 3).unwrap();
    let first: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let second: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let kind = Analyzer::String;
    let a = inverted_index(&meta, 2, kind, &[Some("a"), None, Some("b")]);
    let b = inverted_index(&meta, 2, kind, &[Some("a"), Some("a"), Some("c")]);
    first.put(&path, a.into()).await.unwrap();
    second.put(&path, b.into()).await.unwrap();

    let key = Key::new(
        &first,
        &ObjectStoreUrl::local_filesystem(),
        &path,
        layout.identity,
        Block::Directory,
    );
    let reader = || async {
        match shared.get(&key).await? {
            Page::Directory { fields, .. } => Some(fields),
            _ => None,
        }
    };
    assert_eq!(
        inverted_lookup(&first, &shared, 3, kind, "a")
            .await
            .unwrap()
            .row_count(),
        1
    );
    let opened = reader().await.unwrap();
    assert_eq!(
        inverted_lookup(&first, &shared, 3, kind, "b")
            .await
            .unwrap()
            .row_count(),
        1
    );
    assert!(Arc::ptr_eq(&opened, &reader().await.unwrap()));

    // Re-registering a store at the same URL must not reuse the old reader.
    assert_eq!(
        inverted_lookup(&second, &shared, 3, kind, "a")
            .await
            .unwrap()
            .row_count(),
        2
    );
    // Even a reader in active use cannot keep the registry's store or
    // its own cache alive.
    let weak_store = Arc::downgrade(&first);
    let weak_cache = Arc::downgrade(&shared);
    drop(first);
    drop(shared);
    assert!(weak_store.upgrade().is_none());
    assert!(weak_cache.upgrade().is_none());
    drop(opened);
}

#[tokio::test]
async fn invalid_inline_pages_are_rejected_before_caching_the_reader() {
    let shared = cache();
    let meta = inverted_object();
    let path = sidecar_path(&meta.location).unwrap();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let kind = Analyzer::String;
    let bytes = inverted_index(&meta, 2, kind, &[Some("a"), Some("b")]);
    assert!(bytes.len() < 32 << 10);
    let mut damaged = bytes.clone();
    damaged[4] ^= 1;
    store.put(&path, damaged.into()).await.unwrap();
    // A dictionary miss would never touch the corrupt posting list.
    assert!(
        inverted_lookup(&store, &shared, 2, kind, "absent")
            .await
            .is_none()
    );
    shared.run_pending_tasks().await;
    assert_eq!(shared.entry_count(), 0);

    store.put(&path, bytes.into()).await.unwrap();
    assert_eq!(
        inverted_lookup(&store, &shared, 2, kind, "a")
            .await
            .unwrap()
            .row_count(),
        1
    );
}

#[tokio::test]
async fn overweight_reader_can_serve_a_probe_without_staying_resident() {
    let shared = index_cache(1);
    let meta = inverted_object();
    let path = sidecar_path(&meta.location).unwrap();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let kind = Analyzer::String;
    let bytes = inverted_index(&meta, 2, kind, &[Some("a"), Some("b")]);
    store.put(&path, bytes.into()).await.unwrap();
    assert_eq!(
        inverted_lookup(&store, &shared, 2, kind, "b")
            .await
            .unwrap()
            .row_count(),
        1
    );
    shared.run_pending_tasks().await;
    assert_eq!(shared.entry_count(), 0);
    store.delete(&path).await.unwrap();
    assert!(
        inverted_lookup(&store, &shared, 2, kind, "b")
            .await
            .is_none()
    );
}

#[tokio::test]
async fn compressed_runs_merge_in_file_order_and_keep_only_file_wide_proofs() {
    use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, UnboundedMemoryPool};

    use super::inverted::Lookup;
    use super::tantivy_writer::{Run, Values};

    let mut meta = inverted_object();
    meta.location = Path::from(meta.location.as_ref().replace("ls-iv-2", "ls-iv"));
    let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
    let run = |start: usize, len: usize, phrase: bool, prev: Option<&Run>| {
        let memory = MemoryConsumer::new("run").register(&pool);
        let mut column = Values::new(Analyzer::Text);
        let ids = start..start + len;
        column
            .strings(
                ids.clone().map(|i| match i % 3 {
                    0 => None,
                    1 if phrase => Some("word-word"),
                    1 => Some("word"),
                    _ => Some("other"),
                }),
                &memory,
                usize::MAX,
            )
            .unwrap();
        let numbers = Values::Numbers(ids.map(|n| Some(n as i64 - 1)).collect());
        Run::build(
            vec![(2, column), (9, numbers)],
            len,
            memory,
            usize::MAX,
            prev,
        )
        .unwrap()
    };
    let rows = 16_384;
    let layout = Layout::new(&meta.location, meta.size, rows).unwrap();
    let runs = || {
        let first = run(0, 217, false, None);
        let next = run(217, 7170, true, Some(&first));
        let last = run(7387, 8997, false, Some(&first));
        vec![first, next, last]
    };
    // Refusal and row mismatch both release everything without publishing.
    assert!(tantivy_writer::merge(runs(), layout, 1 << 20).is_none());
    assert!(tantivy_writer::merge(vec![run(0, 400, true, None)], layout, usize::MAX).is_none());
    assert_eq!(pool.reserved(), 0);
    let (bytes, output) = tantivy_writer::merge(runs(), layout, usize::MAX).unwrap();
    assert_eq!(pool.reserved(), bytes.capacity());
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    store
        .put(&sidecar_path(&meta.location).unwrap(), bytes.into())
        .await
        .unwrap();
    drop(output);
    assert_eq!(pool.reserved(), 0);
    let shared = cache();
    let url = ObjectStoreUrl::local_filesystem();
    let reader = inverted::Reader::open(&store, &url, &meta, rows, &shared)
        .await
        .unwrap();
    let word = Lookup::equality(Analyzer::Text, "word").unwrap();
    let repeated = Lookup::phrase("word word", 2).unwrap();
    let hits = reader.probe(2, &repeated).await.unwrap();
    assert!(hits.needs_recheck, "the first run used basic postings");
    let hits = reader.probe(2, &word).await.unwrap();
    assert!(hits.needs_recheck);
    let matches = hits.selection().await.unwrap();
    let mask = matches.as_mask().unwrap();
    for i in 0..rows as usize {
        assert_eq!(mask.value(i), i % 3 == 1, "row {i}");
    }
    for i in [0, 216, 217, 7386, 7387, 16383] {
        let hit = reader
            .probe(9, &Lookup::integer(i as i64 - 1))
            .await
            .unwrap();
        let actual = hit.selection().await.unwrap();
        let expected =
            RowSelection::from_consecutive_ranges(std::iter::once(i..i + 1), rows as usize);
        assert_eq!(actual, expected);
    }
    let first = run(0, 217, true, None);
    let second = run(217, 7170, false, Some(&first));
    let third = run(7387, 8997, true, Some(&first));
    let (bytes, _) = tantivy_writer::merge(vec![first, second, third], layout, usize::MAX).unwrap();
    store
        .put(&sidecar_path(&meta.location).unwrap(), bytes.into())
        .await
        .unwrap();
    // Remote pages hold a weak reference to their cache. Keep this new
    // snapshot's cache alive through the asynchronous position read.
    let shared = cache();
    let hits = probe(&store, &url, &meta, rows, 2, &repeated, &shared)
        .await
        .unwrap();
    assert!(!hits.needs_recheck);
    let selection = hits.selection().await.unwrap();
    let mask = selection.as_mask().unwrap();
    for i in 0..rows as usize {
        assert_eq!(
            mask.value(i),
            i % 3 == 1 && !(217..7387).contains(&i),
            "{i}"
        );
    }
}

#[tokio::test]
async fn one_segment_shares_a_directory_but_keeps_each_fields_positions_separate() {
    use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, UnboundedMemoryPool};

    use super::inverted::Lookup;
    use super::reader::Page;
    use super::tantivy_writer::Values;

    let mut meta = inverted_object();
    meta.location = Path::from(meta.location.as_ref().replace("ls-iv-2", "ls-iv"));
    let path = sidecar_path(&meta.location).unwrap();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
    let memory = MemoryConsumer::new("test").register(&pool);
    let rows = 32_768;
    // The first two fields have terms with the same frequency and
    // posting offset but opposite row sets. Both exceed the cache threshold.
    let mut columns = vec![];
    for field in [2, 4] {
        let mut values = Values::new(Analyzer::Text);
        values
            .strings(
                (0..rows).map(|i| {
                    Some(if i % 2 == (field / 2) % 2 {
                        "same"
                    } else {
                        "z"
                    })
                }),
                &memory,
                usize::MAX,
            )
            .unwrap();
        columns.push((field, values));
    }
    let keys = (0..rows)
        .map(|i| format!("event-{i:08} 東京"))
        .collect::<Vec<_>>();
    let mut messages = Values::new(Analyzer::Text);
    messages
        .strings(keys.iter().map(|v| Some(v.as_str())), &memory, usize::MAX)
        .unwrap();
    columns.push((7, messages));
    columns.push((
        8,
        Values::Numbers((0..rows).map(|n| Some(i64::from(n) - 42)).collect()),
    ));
    let layout = Layout::new(&meta.location, meta.size, rows as u64).unwrap();
    let (bytes, output) = tantivy_writer::encode(columns, layout, memory, usize::MAX).unwrap();
    assert!(bytes.len() > 32 * 1024);
    assert_eq!(output.size(), bytes.capacity());
    let size = bytes.len();
    let footer = u32::from_le_bytes(bytes[size - 12..size - 8].try_into().unwrap()) as u64 + 16;
    store.put(&path, bytes.clone().into()).await.unwrap();
    let context = StoreContext::new(store.clone(), &url::Url::parse("file:///").unwrap()).unwrap();
    let blobs = read_puffin_footer(&context, path.as_ref(), size as u64, footer)
        .await
        .unwrap();
    assert_eq!(blobs.len(), 1);
    assert_eq!(blobs[0].fields, [2, 4, 7, 8]);
    assert_eq!(blobs[0].r#type, "lakeserve-inverted-v2");
    let shared = cache();
    let url = ObjectStoreUrl::local_filesystem();
    let find = async |field, query: Lookup| {
        probe(&store, &url, &meta, rows as u64, field, &query, &shared).await
    };
    for field in [2, 4, 2] {
        let contains =
            lakeserve_function::scalar::string::spark_regex::TokenPattern::substring("sam")
                .unwrap();
        assert_eq!(
            find(field, Lookup::pattern("sam", contains).unwrap())
                .await
                .unwrap()
                .count(),
            Some(rows as usize / 2)
        );
        let hits = find(field, Lookup::equality(Analyzer::Text, "same").unwrap())
            .await
            .unwrap();
        assert!(!hits.needs_recheck);
        assert_eq!(hits.count(), Some(rows as usize / 2));
        let selection = hits.selection().await.unwrap();
        let mask = selection.as_mask().unwrap();
        for row in 0..rows as usize {
            assert_eq!(mask.value(row), row % 2 == (field as usize / 2) % 2);
        }
    }
    let same = |s| Lookup::equality(Analyzer::Text, s).unwrap();
    assert_eq!(find(4, same("same!")).await.unwrap().count(), Some(0));
    let hit = find(7, same("event-00012345")).await.unwrap();
    assert!(hit.needs_recheck);
    assert_eq!(hit.selection().await.unwrap().row_count(), 1);
    let number = find(8, Lookup::integer(-42)).await.unwrap();
    assert_eq!(number.selection().await.unwrap().row_count(), 1);
    assert!(find(3, same("same")).await.is_none());
    assert!(find(7, Lookup::integer(0)).await.is_none());
    shared.run_pending_tasks().await;
    assert_eq!(
        shared
            .iter()
            .filter(|(_, v)| matches!(v, Page::Directory { .. }))
            .count(),
        1
    );
    assert_eq!(
        shared
            .iter()
            .filter(|(_, p)| matches!(p, Page::Expansion(..)))
            .count(),
        2
    );
    assert!(shared.weighted_size() < size as u64);
    // Corrupt the shared directory and retry from a cold cache.
    let mut damaged = bytes;
    damaged[size - footer as usize - 12] ^= 1;
    store.put(&path, damaged.into()).await.unwrap();
    assert!(
        probe(
            &store,
            &url,
            &meta,
            rows as u64,
            8,
            &Lookup::integer(-42),
            &cache()
        )
        .await
        .is_none()
    );
}

#[tokio::test]
async fn exact_string_proof_requires_whole_nonempty_tokens_throughout_the_file() {
    let meta = inverted_object();
    let path = sidecar_path(&meta.location).unwrap();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    for (value, exact) in [
        (None, true),
        (Some("Été2"), true),
        (Some("abcdef12"), true),
        (Some(""), false),
        (Some("-"), false),
        (Some("東京!"), false),
        (Some("aaaaaaaa-b"), false),
        (Some(" abcdefg"), false),
        (Some("b b"), false),
    ] {
        let bytes = inverted_index(&meta, 2, Analyzer::Text, &[Some("b"), value]);
        store.put(&path, bytes.into()).await.unwrap();
        let hits = probe(
            &store,
            &ObjectStoreUrl::local_filesystem(),
            &meta,
            2,
            2,
            &inverted::Lookup::equality(Analyzer::Text, "b").unwrap(),
            &cache(),
        )
        .await
        .unwrap();
        assert_eq!(!hits.needs_recheck, exact, "{value:?}");
    }
}

#[tokio::test]
async fn a_frequent_word_can_prove_equality_in_a_mixed_column() {
    use inverted::Lookup;

    let meta = inverted_object();
    let mut values = vec![Some("checkout"); 1024];
    values.extend([Some("cart"); 1024]);
    values.extend([Some("支援"); 1024]);
    values.extend([Some("valkey-cart"), Some("rare"), None, Some("")]);
    // Small segments already fit in the suffix, so the writer won't
    // copy their frequent keys into the optional directory entry.
    let padding: Vec<_> = (0..16384).map(|i| format!("other{i}")).collect();
    values.extend(padding.iter().map(|v| Some(v.as_str())));
    let bytes = inverted_index(&meta, 2, Analyzer::Text, &values);
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    store
        .put(&sidecar_path(&meta.location).unwrap(), bytes.into())
        .await
        .unwrap();
    let shared = cache();
    let url = ObjectStoreUrl::local_filesystem();
    let reader = inverted::Reader::open(&store, &url, &meta, values.len() as u64, &shared)
        .await
        .unwrap();
    for (value, candidates, exact) in [
        ("checkout", 1024, true),
        ("支援", 1024, true),
        ("cart", 1025, false),
        ("rare", 1, false),
        ("!checkout", 1024, false),
        ("支援 支援", 1024, false),
    ] {
        let query = Lookup::equality(Analyzer::Text, value).unwrap();
        let hits = reader.probe(2, &query).await.unwrap();
        assert_eq!(hits.count(), Some(candidates), "{value:?}");
        assert_eq!(!hits.needs_recheck, exact, "{value:?}");
    }
    let prefix = Lookup::prefix("check", true).unwrap();
    assert!(reader.probe(2, &prefix).await.unwrap().needs_recheck);
}

#[tokio::test]
async fn text_equality_uses_a_rare_required_word_and_rechecks_the_literal() {
    let meta = inverted_object();
    let path = sidecar_path(&meta.location).unwrap();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let values = [
        Some("production-4837"),
        Some("production-3"),
        Some("production-4"),
        Some("4837"),
        Some("production-5"),
        None,
    ];
    let bytes = inverted_index(&meta, 2, Analyzer::Text, &values);
    store.put(&path, bytes.into()).await.unwrap();
    let shared = cache();
    let find = async |value: &str, mut budget| {
        let mut query = inverted::Lookup::equality(Analyzer::Text, value).unwrap();
        query.limit_extra(&mut budget);
        probe(
            &store,
            &ObjectStoreUrl::local_filesystem(),
            &meta,
            values.len() as u64,
            2,
            &query,
            &shared,
        )
        .await
        .unwrap()
    };
    let hits = find("production-4837", 1).await;
    assert!(hits.needs_recheck);
    assert_eq!(hits.count(), Some(2));
    let expected = RowSelection::from_consecutive_ranges([0..1, 3..4].into_iter(), values.len());
    assert_eq!(hits.selection().await.unwrap(), expected);
    // With no spare probes the longest word still covers every real match.
    assert_eq!(find("production-4837", 0).await.count(), Some(4));
    assert_eq!(find("4837-production", 1).await.count(), Some(2));
    let absent = find("production-99", 1).await;
    assert_eq!(absent.count(), Some(0));
    assert!(!absent.needs_recheck);
    assert!(inverted::Lookup::equality(Analyzer::Text, "---").is_none());
}
