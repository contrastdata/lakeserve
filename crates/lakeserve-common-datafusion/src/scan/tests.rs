#![expect(clippy::expect_used)]

use std::collections::HashMap;
use std::task::Poll;

use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::datasource::physical_plan::ParquetFileReaderFactory;
use datafusion::datasource::physical_plan::parquet::DefaultParquetFileReaderFactory;
use datafusion::datasource::physical_plan::parquet::metadata::CachedParquetMetaData;
use datafusion::execution::cache::cache_manager::{CacheManager, CacheManagerConfig};
use datafusion::logical_expr::Operator;
use datafusion::object_store::memory::InMemory;
use datafusion::object_store::path::Path;
use datafusion::object_store::{
    self, CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
    ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::parquet::bloom_filter::Sbbf;
use datafusion::parquet::data_type::Int64Type;
use datafusion::parquet::file::metadata::ParquetMetaDataReader;
use datafusion::parquet::file::page_cache::PageCache;
use datafusion::parquet::file::properties::{EnabledStatistics, WriterProperties};
use datafusion::parquet::file::writer::SerializedFileWriter;
use datafusion::parquet::schema::parser::parse_message_type;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{BinaryExpr, Column, LikeExpr, Literal};
use datafusion_common::stats::Precision;
use datafusion_common::{ColumnStatistics, ScalarValue, Statistics};
use datafusion_pruning::PruningPredicateBuilder;
use futures::stream::BoxStream;
use tokio::sync::Notify;

use super::bloom::PROBE_SAMPLE_FILES;
use super::*;

#[derive(Debug)]
struct ControlledStore {
    inner: InMemory,
    gates: HashMap<Path, Notify>,
    requests: AtomicUsize,
    active: AtomicUsize,
    peak: AtomicUsize,
}

impl ControlledStore {
    /// A store holding `payload` at each of `paths`, whose reads each wait for their path's gate.
    async fn with_files(paths: &[Path], payload: PutPayload) -> Result<Self> {
        let inner = InMemory::new();
        for path in paths {
            inner.put(path, payload.clone()).await?;
        }
        Ok(Self {
            inner,
            gates: paths
                .iter()
                .map(|path| (path.clone(), Notify::new()))
                .collect(),
            requests: AtomicUsize::new(0),
            active: AtomicUsize::new(0),
            peak: AtomicUsize::new(0),
        })
    }
}

impl std::fmt::Display for ControlledStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "ControlledStore")
    }
}

#[async_trait::async_trait]
impl ObjectStore for ControlledStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        self.requests.fetch_add(1, Ordering::SeqCst);
        let active = self.active.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak.fetch_max(active, Ordering::SeqCst);
        self.gates[location].notified().await;
        let result = self.inner.get_opts(location, options).await;
        self.active.fetch_sub(1, Ordering::SeqCst);
        result
    }

    async fn get_ranges(
        &self,
        location: &Path,
        ranges: &[Range<u64>],
    ) -> object_store::Result<Vec<Bytes>> {
        self.requests.fetch_add(1, Ordering::SeqCst);
        // Exercise a batch that yields before returning its bytes.
        tokio::task::yield_now().await;
        self.gates[location].notified().await;
        self.inner.get_ranges(location, ranges).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// A Parquet file of one Int64 column `id` holding `values`, with a Bloom filter per group.
pub(super) fn file_with_bloom_filter(values: Range<i64>) -> Result<Bytes> {
    bloom_file(values, EnabledStatistics::Page, true)
}

fn bloom_file(values: Range<i64>, statistics: EnabledStatistics, bloom: bool) -> Result<Bytes> {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from_iter_values(values))],
    )?;
    let properties = WriterProperties::builder()
        .set_statistics_enabled(statistics)
        .set_max_row_group_row_count(Some(200_000))
        .set_bloom_filter_max_ndv(200_000)
        .set_bloom_filter_fpp(0.01)
        .set_bloom_filter_enabled(bloom)
        .build();
    let mut out = vec![];
    let mut writer = ArrowWriter::try_new(&mut out, schema, Some(properties))?;
    writer.write(&batch)?;
    writer.close()?;
    Ok(Bytes::from(out))
}

/// Bloom filter pruning by the predicate `id = value` over files of one column `id`.
fn id_equals(value: i64) -> Result<BloomPruning> {
    let file_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let predicate = Arc::new(BinaryExpr::new(
        Arc::new(Column::new("id", 0)),
        Operator::Eq,
        Arc::new(Literal::new(ScalarValue::Int64(Some(value)))),
    ));
    Ok(BloomPruning {
        predicate: Arc::new(
            PruningPredicateBuilder::new()
                .with_file_schema(Arc::clone(&file_schema))
                .try_build(predicate)?,
        ),
        file_schema,
    })
}

#[tokio::test]
async fn planning_drops_files_whose_bloom_filters_rule_out_the_predicate() -> Result<()> {
    let holding = file_with_bloom_filter(0..200_000)?;
    let other = file_with_bloom_filter(1_000_000..1_200_000)?;
    // A value of the first file that the second file's filter rules out.
    let metadata = ParquetMetaDataReader::new().parse_and_finish(&other)?;
    let filter = Sbbf::read_from_column_chunk(metadata.row_group(0).column(0), &other)?
        .expect("a Bloom filter");
    let wanted = (77_777..)
        .find(|v| !filter.check(v))
        .expect("a ruled-out value");

    let store = Arc::new(InMemory::new());
    let mut files = vec![];
    for (path, data) in [("holding.parquet", holding), ("other.parquet", other)] {
        let path = Path::from(path);
        store.put(&path, PutPayload::from(data)).await?;
        files.push(PartitionedFile::from(store.head(&path).await?));
    }
    let statistics = Arc::new(Statistics {
        num_rows: Precision::Exact(400_000),
        total_byte_size: Precision::Absent,
        column_statistics: vec![ColumnStatistics::new_unknown()],
    });
    let groups = vec![FileGroup::new(files).with_statistics(statistics)];
    let pruning = id_equals(wanted)?;
    let cache = CacheManager::try_new(&CacheManagerConfig::default())?.get_file_metadata_cache();
    let store = store as Arc<dyn ObjectStore>;
    let groups = plan_parquet_files(
        groups,
        &store,
        &cache,
        None,
        ConfigNonZeroUsize::try_new(4)?,
        ParquetPlanning {
            bloom_pruning: Some(&pruning),
            ..Default::default()
        },
    )
    .await?;
    assert_eq!(groups.len(), 1);
    let kept: Vec<_> = groups[0]
        .iter()
        .map(|file| file.path().to_string())
        .collect();
    assert_eq!(kept, ["holding.parquet"]);
    // The group's statistics counted the dropped file.
    assert_eq!(groups[0].file_statistics(None), None);
    // The kept file carries its footer, read again with the page index though planning had
    // cached it without, and the filter blocks the probe read.
    let planned = groups[0]
        .iter()
        .find_map(|file| file.extensions.get::<PlannedReads>())
        .expect("planned reads");
    let index = planned.metadata.page_index().expect("page index");
    assert!(index.has_offset_indexes());
    assert!(index.has_column_indexes());
    assert!(!planned.reads.is_empty());
    Ok(())
}

#[tokio::test]
async fn local_probe_reads_the_file_once_and_keeps_it_on_error() -> Result<()> {
    let data = file_with_bloom_filter(0..400_000)?;
    let metadata = Arc::new(ParquetMetaDataReader::new().parse_and_finish(&data)?);
    let path = Path::from("two-groups.parquet");
    let controlled = Arc::new(
        ControlledStore::with_files(std::slice::from_ref(&path), PutPayload::from(data)).await?,
    );
    let file = PartitionedFile::from(controlled.inner.head(&path).await?);
    let store = controlled.clone() as Arc<dyn ObjectStore>;
    let pruning = id_equals(345_678)?;
    let probing = Probing::new(true, 1, None);
    // Both groups' headers and blocks must arrive together, with the file kept
    // for the second group's hit.
    controlled.gates[&path].notify_one();
    let reads = pruning
        .probe(&store, &file, &metadata, &probing)
        .await
        .expect("a retained file");
    assert_eq!(controlled.requests.load(Ordering::SeqCst), 1);
    assert_eq!(reads.len(), 4);
    for (range, bytes) in reads {
        assert_eq!(bytes, controlled.inner.get_range(&path, range).await?);
    }
    controlled.inner.delete(&path).await?;
    controlled.gates[&path].notify_one();
    assert_eq!(
        pruning.probe(&store, &file, &metadata, &probing).await,
        Some(vec![])
    );
    Ok(())
}

#[tokio::test]
async fn small_filters_do_not_dilute_selective_local_probes() -> Result<()> {
    let small = file_with_bloom_filter(0..1_000)?;
    let absent = file_with_bloom_filter(1_000_000..1_200_000)?;
    let metadata = ParquetMetaDataReader::new().parse_and_finish(&absent)?;
    let filter = Sbbf::read_from_column_chunk(metadata.row_group(0).column(0), &absent)?
        .expect("a Bloom filter");
    let wanted = (0..1_000_i64).find(|v| !filter.check(v)).expect("a miss");
    let pruning = id_equals(wanted)?;
    let store = Arc::new(InMemory::new());
    let mut files = same_files(&store, &small, MAX_PLANNED_FILES).await?;
    // By the time the last small file is kept, only one file has been ruled out.
    // It is also the only file that cost planning any Bloom reads.
    for path in ["first.parquet", "last.parquet"] {
        let path = Path::from(path);
        store.put(&path, PutPayload::from(absent.clone())).await?;
        files.push(PartitionedFile::from(store.head(&path).await?));
    }
    files.swap(0, MAX_PLANNED_FILES);
    let store = store as Arc<dyn ObjectStore>;
    let cache = CacheManager::try_new(&CacheManagerConfig::default())?.get_file_metadata_cache();
    let groups = plan_parquet_files(
        vec![FileGroup::new(files)],
        &store,
        &cache,
        None,
        ConfigNonZeroUsize::try_new(1)?,
        ParquetPlanning {
            bloom_pruning: Some(&pruning),
            local_files: true,
            ..Default::default()
        },
    )
    .await?;
    assert_eq!(groups[0].len(), MAX_PLANNED_FILES);
    assert!(
        groups[0]
            .iter()
            .all(|file| file.extensions.contains::<PlannedReads>())
    );
    Ok(())
}

pub(super) fn probe_cache(
    read: impl Fn(&ObjectMeta, &Range<u64>) -> Option<Bytes> + Send + Sync + 'static,
) -> Arc<dyn ProbeCache> {
    struct Cache<F>(F);

    impl<F: Fn(&ObjectMeta, &Range<u64>) -> Option<Bytes> + Send + Sync> ProbeCache for Cache<F> {
        fn cached_probe(&self, meta: &ObjectMeta, range: &Range<u64>) -> Option<Bytes> {
            self.0(meta, range)
        }

        fn prefetch_limit(&self, _files_in_flight: usize) -> u64 {
            1024 * 1024
        }
    }
    Arc::new(Cache(read))
}

#[tokio::test]
async fn a_remote_probe_must_rule_out_every_group_including_the_cached_tail() -> Result<()> {
    for rows in [1_000, 201_000] {
        // With no bounds the filters must supply the entire proof.
        let data = bloom_file(0..rows, EnabledStatistics::None, true)?;
        let metadata = Arc::new(ParquetMetaDataReader::new().parse_and_finish(&data)?);
        let filters = metadata
            .row_groups()
            .iter()
            .map(|g| Sbbf::read_from_column_chunk(g.column(0), &data).map(|f| f.expect("filter")))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let absent = (-1_000_i64..0)
            .find(|v| filters.iter().all(|f| !f.check(v)))
            .expect("miss");
        let store = Arc::new(InMemory::new());
        let file = same_files(&store, &data, 1).await?.remove(0);
        let store = store as Arc<dyn ObjectStore>;
        let tail = metadata.row_group(metadata.num_row_groups() - 1).column(0);
        let offset = tail.bloom_filter_offset().expect("tail filter") as u64;
        let range = offset..offset + tail.bloom_filter_length().expect("length") as u64;
        assert!(range.end - range.start <= 64 * 1024);
        let tail_range = range.clone();
        let cached = probe_cache(move |_, wanted| {
            (wanted == &tail_range).then(|| data.slice(wanted.start as usize..wanted.end as usize))
        });
        let probing = Probing::new(false, 1, Some(cached));
        // An Iceberg id must match by id. A bad one cannot fall back to a column
        // by name, even if that would rule the file out.
        let mut bad_id = id_equals(absent)?;
        let field = Field::new("id", DataType::Int64, false).with_metadata(HashMap::from([(
            datafusion::parquet::arrow::PARQUET_FIELD_ID_META_KEY.into(),
            "bad".into(),
        )]));
        bad_id.file_schema = Arc::new(Schema::new(vec![field]));
        assert!(
            bad_id
                .probe(&store, &file, &metadata, &probing)
                .await
                .is_some()
        );
        for wanted in [0, rows - 1, absent] {
            let kept = id_equals(wanted)?
                .probe(&store, &file, &metadata, &probing)
                .await;
            assert_eq!(kept.is_none(), wanted == absent);
            if let Some(reads) = kept {
                assert_eq!(reads.len(), if rows > 1_000 { 2 } else { 0 });
            }
        }
        // Missing, incomplete and invalid bytes cannot prove absence.
        for bytes in [
            None,
            Some(Bytes::from_static(b"cut short")),
            Some(Bytes::from(vec![0; (range.end - range.start) as usize])),
        ] {
            let tail_range = range.clone();
            let probing = Probing::new(
                false,
                1,
                Some(probe_cache(move |_, wanted| {
                    if wanted == &tail_range {
                        bytes.clone()
                    } else {
                        None
                    }
                })),
            );
            let reads = id_equals(absent)?
                .probe(&store, &file, &metadata, &probing)
                .await
                .expect("kept");
            assert_eq!(reads.len(), if rows > 1_000 { 2 } else { 0 });
        }
    }
    Ok(())
}

#[tokio::test]
async fn overlapping_probes_keep_a_resident_index_for_the_next_lookup() -> Result<()> {
    // An even key can be in the large group, an odd key in the short one.
    // Both groups' bounds include the miss.
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let props = WriterProperties::builder()
        .set_bloom_filter_enabled(true)
        .set_bloom_filter_max_ndv(200_000)
        .set_bloom_filter_fpp(0.01)
        .build();
    let mut writer = ArrowWriter::try_new(vec![], Arc::clone(&schema), Some(props))?;
    for (offset, count) in [(0_i64, 100_000), (1, 1_000)] {
        let ids = Int64Array::from_iter_values((0..count).map(|i| 4 * i + offset));
        writer.write(&RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(ids)],
        )?)?;
        writer.flush()?;
    }
    let data = Bytes::from(writer.into_inner()?);
    let metadata = ParquetMetaDataReader::new().parse_and_finish(&data)?;
    let index = page_index_range(&metadata).expect("index");
    let filters = metadata
        .row_groups()
        .iter()
        .map(|group| {
            Sbbf::read_from_column_chunk(group.column(0), &data).map(|f| f.expect("filter"))
        })
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let miss = (0..999)
        .map(|i| 4 * i + 2)
        .find(|v| filters.iter().all(|f| !f.check(v)))
        .expect("miss");
    let objects = Arc::new(InMemory::new());
    let file = same_files(&objects, &data, 1).await?.remove(0);
    let store = objects.clone() as Arc<dyn ObjectStore>;
    let cache = CacheManager::try_new(&CacheManagerConfig::default())?.get_file_metadata_cache();
    for (value, files) in [(miss, MAX_PLANNED_FILES + 1), (miss, 1), (4, 1), (5, 1)] {
        let calls = Arc::new(AtomicUsize::new(0));
        let (count, held, wanted) = (Arc::clone(&calls), data.clone(), index.clone());
        let cached = probe_cache(move |_, range| {
            if *range == wanted {
                count.fetch_add(1, Ordering::Relaxed);
                if value != miss {
                    return None;
                }
            }
            Some(held.slice(range.start as usize..range.end as usize))
        });
        let groups = plan_parquet_files(
            vec![FileGroup::new(vec![file.clone(); files])],
            &store,
            &cache,
            None,
            ConfigNonZeroUsize::try_new(1)?,
            ParquetPlanning {
                bloom_pruning: Some(&id_equals(value)?),
                probe_cache: Some(cached),
                index_hints: IndexHints::Defer,
                ..Default::default()
            },
        )
        .await?;
        if files > MAX_PLANNED_FILES {
            assert!(groups[0].is_empty());
            assert_eq!(calls.load(Ordering::Relaxed), 0);
        } else if value == miss {
            assert!(groups[0].is_empty());
            assert_eq!(calls.load(Ordering::Relaxed), 1);
            // Neither the store nor the probe cache can supply the index again.
            objects.delete(&file.object_meta.location).await?;
        } else {
            assert_eq!(calls.load(Ordering::Relaxed), 0);
            let planned = groups[0].files()[0]
                .extensions
                .get::<PlannedReads>()
                .expect("handoff");
            assert!(
                planned
                    .metadata
                    .page_index()
                    .is_some_and(|index| index.is_complete())
            );
            assert_eq!(planned.reads.len(), 2);
        }
    }
    Ok(())
}

#[tokio::test]
async fn group_bounds_only_supplement_remote_bloom_probes() -> Result<()> {
    for bloom in [false, true] {
        let data = bloom_file(0..201_000, EnabledStatistics::Page, bloom)?;
        let metadata = Arc::new(ParquetMetaDataReader::new().parse_and_finish(&data)?);
        assert_eq!(metadata.num_row_groups(), 2);
        let store = Arc::new(InMemory::new());
        let file = same_files(&store, &data, 1).await?.remove(0);
        let store = store as Arc<dyn ObjectStore>;
        let cached = probe_cache(|_, _| None);
        // Both groups exclude -1. Without the bounds check the small last
        // filter leaves the file to the scan, even on a large-filter miss.
        for (local, cache, pruned) in [
            (true, Some(Arc::clone(&cached)), false),
            (false, None, false),
            (false, Some(cached), bloom),
        ] {
            let probing = Probing::new(local, 1, cache);
            let kept = id_equals(-1)?
                .probe(&store, &file, &metadata, &probing)
                .await;
            assert_eq!(kept.is_none(), pruned);
            assert_eq!(probing.any_filtered(), bloom);
        }
    }
    Ok(())
}

#[tokio::test]
async fn remote_probes_skip_only_groups_outside_every_required_value() -> Result<()> {
    use datafusion::arrow::array::Int32Array;
    use datafusion::logical_expr::{col, lit};
    use datafusion::parquet::arrow::PARQUET_FIELD_ID_META_KEY;
    use datafusion::physical_expr::planner::logical2physical;

    // The lookup's column was renamed, reordered and widened from int. The
    // other column now has its name and disjoint bounds in every group.
    let field = |name, ty, id: i32| {
        Field::new(name, ty, false).with_metadata(HashMap::from([(
            PARQUET_FIELD_ID_META_KEY.into(),
            id.to_string(),
        )]))
    };
    let physical = Arc::new(Schema::new(vec![
        field("id", DataType::Int32, 2),
        field("old", DataType::Int32, 1),
    ]));
    let props = WriterProperties::builder()
        .set_bloom_filter_enabled(true)
        .set_bloom_filter_max_ndv(100_000)
        .build();
    let mut writer = ArrowWriter::try_new(vec![], Arc::clone(&physical), Some(props))?;
    for values in [0..100_000, 200_000..201_000] {
        writer.write(&RecordBatch::try_new(
            Arc::clone(&physical),
            vec![
                Arc::new(Int32Array::from(vec![-42; values.len()])),
                Arc::new(Int32Array::from_iter_values(values.map(|n| n * 2))),
            ],
        )?)?;
        writer.flush()?;
    }
    let data = Bytes::from(writer.into_inner()?);
    let metadata = Arc::new(ParquetMetaDataReader::new().parse_and_finish(&data)?);
    let store = Arc::new(InMemory::new());
    let file = same_files(&store, &data, 1).await?.remove(0);
    let store = store as Arc<dyn ObjectStore>;
    let logical = Arc::new(Schema::new(vec![field("id", DataType::Int64, 1)]));
    let filter = Sbbf::read_from_column_chunk(metadata.row_group(0).column(1), &data)?
        .expect("large filter");
    let miss = i64::from(
        (1_i32..1_000)
            .step_by(2)
            .find(|n| !filter.check(n))
            .expect("miss"),
    );
    let probing = Probing::new(false, 1, Some(probe_cache(|_, _| None)));
    for (keys, ranges) in [
        (vec![0], Some(2)),             // the first group includes its minimum
        (vec![199_998], Some(2)),       // and its maximum
        (vec![miss], None),             // Bloom miss plus bounds on the tail
        (vec![250_000], None),          // between the two groups
        (vec![400_000], Some(0)),       // only the uncached tail can match
        (vec![miss, 401_998], Some(3)), // one IN key in each group
    ] {
        let expr = col("id").in_list(keys.iter().copied().map(lit).collect(), false);
        let predicate = PruningPredicateBuilder::new()
            .with_file_schema(Arc::clone(&logical))
            .try_build(logical2physical(&expr, &logical))?;
        let pruning = BloomPruning {
            predicate: Arc::new(predicate),
            file_schema: Arc::clone(&logical),
        };
        let reads = pruning.probe(&store, &file, &metadata, &probing).await;
        assert_eq!(reads.map(|reads| reads.len()), ranges, "{keys:?}");
    }
    assert!(probing.any_filtered());
    Ok(())
}

#[tokio::test]
async fn unproductive_cached_filters_stop_early() -> Result<()> {
    let data = file_with_bloom_filter(0..1_000)?;
    let metadata = Arc::new(ParquetMetaDataReader::new().parse_and_finish(&data)?);
    let store = Arc::new(InMemory::new());
    let file = same_files(&store, &data, 1).await?.remove(0);
    let store = store as Arc<dyn ObjectStore>;
    let pruning = id_equals(42)?;
    let calls = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&calls);
    let cached = probe_cache(move |_, range| {
        count.fetch_add(1, Ordering::Relaxed);
        Some(data.slice(range.start as usize..range.end as usize))
    });
    let probing = Probing::new(false, 1, Some(cached));
    for _ in 0..PROBE_SAMPLE_FILES {
        assert!(probing.take());
        assert!(
            pruning
                .probe(&store, &file, &metadata, &probing)
                .await
                .is_some()
        );
    }
    assert_eq!(calls.load(Ordering::Relaxed), 8);
    Ok(())
}

#[tokio::test]
async fn cached_remote_blocks_still_reach_workers_without_a_store_read() -> Result<()> {
    let data = file_with_bloom_filter(0..200_000)?;
    let metadata = Arc::new(ParquetMetaDataReader::new().parse_and_finish(&data)?);
    let file = same_files(&InMemory::new(), &data, 1).await?.remove(0);
    // An empty store cannot supply the header or the block.
    let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
    let held = data.clone();
    let probing = Probing::new(
        false,
        1,
        Some(probe_cache(move |_, range| {
            Some(held.slice(range.start as usize..range.end as usize))
        })),
    );
    let reads = id_equals(12)?
        .probe(&store, &file, &metadata, &probing)
        .await
        .expect("kept");
    assert_eq!(reads.len(), 2);
    for (range, bytes) in reads {
        assert_eq!(bytes, data.slice(range.start as usize..range.end as usize));
    }
    Ok(())
}

#[tokio::test]
async fn partial_bloom_coverage_only_prefetches_remote_filters() -> Result<()> {
    // The last row group holds the value. Its filter is small enough that only the scan
    // reads it, so probing the first row group cannot rule out the file.
    let data = file_with_bloom_filter(0..201_000)?;
    let metadata = ParquetMetaDataReader::new().parse_and_finish(&data)?;
    assert_eq!(metadata.num_row_groups(), 2);
    let length = |group| metadata.row_group(group).column(0).bloom_filter_length();
    assert!(length(0).is_some_and(|n| n > 64 * 1024));
    assert!(length(1).is_some_and(|n| n <= 64 * 1024));
    let store = Arc::new(InMemory::new());
    let files = same_files(&store, &data, 1).await?;
    let store = store as Arc<dyn ObjectStore>;
    let pruning = id_equals(200_500)?;
    for local_files in [true, false] {
        let cache =
            CacheManager::try_new(&CacheManagerConfig::default())?.get_file_metadata_cache();
        let groups = plan_parquet_files(
            vec![FileGroup::new(files.clone())],
            &store,
            &cache,
            None,
            ConfigNonZeroUsize::try_new(1)?,
            ParquetPlanning {
                bloom_pruning: Some(&pruning),
                local_files,
                ..Default::default()
            },
        )
        .await?;
        let planned = groups[0]
            .iter()
            .next()
            .expect("kept file")
            .extensions
            .get::<PlannedReads>()
            .expect("planned footer");
        // On object storage the worker still gets the large filter's header and block.
        assert_eq!(planned.reads.len(), if local_files { 0 } else { 2 });
    }
    // A filtered LIMIT still plans the rest of the files for scan-time filtering.
    let count = PROBE_SAMPLE_FILES + 6;
    assert_eq!(plan_lookup_limit(data, count).await?, (count, count));
    Ok(())
}

#[tokio::test]
async fn different_columns_can_rule_out_different_row_groups() -> Result<()> {
    use datafusion::logical_expr::{col, lit};
    use datafusion::physical_expr::planner::logical2physical;

    let file_schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int64, false),
        Field::new("b", DataType::Int64, false),
    ]));
    let props = WriterProperties::builder()
        .set_bloom_filter_enabled(true)
        .set_bloom_filter_max_ndv(200_000)
        .set_bloom_filter_fpp(0.01)
        .build();
    let mut writer = ArrowWriter::try_new(Vec::new(), Arc::clone(&file_schema), Some(props))?;
    let many = Arc::new(Int64Array::from_iter_values(0..200_000));
    let one = Arc::new(Int64Array::from(vec![-1; 200_000]));
    for (a, b) in [(&many, &one), (&one, &many)] {
        writer.write(&RecordBatch::try_new(
            Arc::clone(&file_schema),
            vec![a.clone(), b.clone()],
        )?)?;
        writer.flush()?;
    }
    let data = Bytes::from(writer.into_inner()?);
    let metadata = ParquetMetaDataReader::new().parse_and_finish(&data)?;
    let filter = Sbbf::read_from_column_chunk(metadata.row_group(0).column(0), &data)?
        .expect("a Bloom filter");
    let wanted = (-1000_i64..0)
        .find(|v| !filter.check(v))
        .expect("ruled out");
    let expr = col("a").eq(lit(wanted)).and(col("b").eq(lit(wanted)));
    let predicate = PruningPredicateBuilder::new()
        .with_file_schema(Arc::clone(&file_schema))
        .try_build(logical2physical(&expr, &file_schema))?;
    let pruning = BloomPruning {
        predicate: Arc::new(predicate),
        file_schema,
    };
    let store = Arc::new(InMemory::new());
    let files = same_files(&store, &data, 1).await?;
    let store = store as Arc<dyn ObjectStore>;
    assert!(
        pruning
            .probe(
                &store,
                &files[0],
                &Arc::new(metadata),
                &Probing::new(true, 1, None)
            )
            .await
            .is_none()
    );
    Ok(())
}

#[tokio::test]
async fn planning_keeps_no_reads_when_probing_does_not_narrow_the_scan() -> Result<()> {
    // Every file holds the value: probing keeps them all, and stops after its sample.
    let data = file_with_bloom_filter(0..200_000)?;
    let store = Arc::new(InMemory::new());
    let mut files = vec![];
    for index in 0..PROBE_SAMPLE_FILES + 6 {
        let path = Path::from(format!("{index}.parquet"));
        store.put(&path, PutPayload::from(data.clone())).await?;
        files.push(PartitionedFile::from(store.head(&path).await?));
    }
    let pruning = id_equals(77_777)?;
    let cache = CacheManager::try_new(&CacheManagerConfig::default())?.get_file_metadata_cache();
    let store = store as Arc<dyn ObjectStore>;
    let groups = plan_parquet_files(
        vec![FileGroup::new(files)],
        &store,
        &cache,
        None,
        ConfigNonZeroUsize::try_new(8)?,
        ParquetPlanning {
            bloom_pruning: Some(&pruning),
            ..Default::default()
        },
    )
    .await?;
    assert_eq!(groups[0].len(), PROBE_SAMPLE_FILES + 6);
    assert!(
        groups[0]
            .iter()
            .all(|file| file.extensions.get::<PlannedReads>().is_none())
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn large_tables_are_planned_on_several_tasks_and_keep_their_groups() -> Result<()> {
    let data = file_with_bloom_filter(0..1_000)?;
    let store = Arc::new(InMemory::new());
    let path = Path::from("shared.parquet");
    store.put(&path, PutPayload::from(data)).await?;
    let meta = store.head(&path).await?;
    let sizes = [5 * MIN_FILES_PER_TASK + 3, 0, 2 * MIN_FILES_PER_TASK + 1];
    let mut index = 0_usize;
    let groups = sizes
        .iter()
        .map(|&size| {
            FileGroup::new(
                (0..size)
                    .map(|_| {
                        index += 1;
                        PartitionedFile::from(meta.clone()).with_extension(index)
                    })
                    .collect(),
            )
        })
        .collect();
    let cache = CacheManager::try_new(&CacheManagerConfig::default())?.get_file_metadata_cache();
    let store = store as Arc<dyn ObjectStore>;
    let groups = plan_parquet_files(
        groups,
        &store,
        &cache,
        None,
        ConfigNonZeroUsize::try_new(32)?,
        ParquetPlanning::default(),
    )
    .await?;
    assert_eq!(groups.iter().map(FileGroup::len).collect::<Vec<_>>(), sizes);
    for (expected, file) in groups.iter().flat_map(FileGroup::iter).enumerate() {
        assert_eq!(file.extensions.get::<usize>(), Some(&(expected + 1)));
        assert!(file.extensions.get::<ParquetScanMetadata>().is_some());
    }
    Ok(())
}

/// A Parquet file of one row group of three values of one Int64 column `id`.
fn one_row_group_file() -> Result<Vec<u8>> {
    let schema = Arc::new(parse_message_type("message test { REQUIRED INT64 id; }")?);
    let mut writer = SerializedFileWriter::new(Vec::new(), schema, Default::default())?;
    let mut row_group = writer.next_row_group()?;
    let mut column = row_group.next_column()?.expect("id column");
    column
        .typed::<Int64Type>()
        .write_batch(&[1, 2, 3], None, None)?;
    column.close()?;
    row_group.close()?;
    Ok(writer.into_inner()?)
}

#[tokio::test]
async fn metadata_loads_are_concurrent_and_preserve_groups() -> Result<()> {
    let data = one_row_group_file()?;
    let metadata_size_hint = data.len();
    // Planning records how many bytes at the end of each file its footer and page index take.
    let suffix = {
        let metadata = ParquetMetaDataReader::new()
            .with_page_index_policy(PageIndexPolicy::Optional)
            .parse_and_finish(&Bytes::from(data.clone()))?;
        metadata_suffix(&metadata, data.len() as u64).map(|suffix| suffix as usize)
    };
    assert!(suffix.is_some_and(|suffix| suffix < metadata_size_hint));
    let paths = [
        "a.parquet",
        "b.parquet",
        "c.parquet",
        "d.parquet",
        "e.parquet",
    ]
    .map(Path::from);
    let controlled = Arc::new(ControlledStore::with_files(&paths, PutPayload::from(data)).await?);
    let mut files = Vec::new();
    for (index, path) in paths.iter().enumerate() {
        let mut file = PartitionedFile::from(controlled.inner.head(path).await?);
        file.metadata_size_hint = Some(metadata_size_hint);
        file.extensions.insert(index);
        files.push(file);
    }
    let statistics = [9, 0, 6].map(|num_rows| {
        Arc::new(Statistics {
            num_rows: Precision::Exact(num_rows),
            total_byte_size: Precision::Exact(num_rows * 8),
            column_statistics: vec![ColumnStatistics::new_unknown()],
        })
    });
    let remaining = files.split_off(3);
    let groups = vec![
        FileGroup::new(files).with_statistics(Arc::clone(&statistics[0])),
        FileGroup::default().with_statistics(Arc::clone(&statistics[1])),
        FileGroup::new(remaining).with_statistics(Arc::clone(&statistics[2])),
    ];
    let store = Arc::clone(&controlled) as Arc<dyn ObjectStore>;
    let cache = CacheManager::try_new(&CacheManagerConfig::default())?.get_file_metadata_cache();
    assert!(paths.iter().all(|path| cache.get(path).is_none()));

    let load = plan_parquet_files(
        groups,
        &store,
        &cache,
        Some(8),
        ConfigNonZeroUsize::try_new(2)?,
        ParquetPlanning {
            index_hints: IndexHints::Read,
            ..Default::default()
        },
    );
    futures::pin_mut!(load);
    assert!(futures::poll!(&mut load).is_pending());
    assert_eq!(controlled.active.load(Ordering::SeqCst), 2);
    assert_eq!(controlled.requests.load(Ordering::SeqCst), 2);

    // Hold the first file until last so completion order differs from file order.
    for (index, path) in paths.iter().enumerate().skip(1) {
        controlled.gates[path].notify_one();
        assert!(futures::poll!(&mut load).is_pending());
        assert_eq!(controlled.peak.load(Ordering::SeqCst), 2);
        assert_eq!(
            controlled.requests.load(Ordering::SeqCst),
            (index + 2).min(paths.len()),
        );
    }
    controlled.gates[&paths[0]].notify_one();
    let Poll::Ready(result) = futures::poll!(&mut load) else {
        return datafusion_common::internal_err!("all released footer loads must complete");
    };
    let groups = result?;
    assert_eq!(controlled.active.load(Ordering::SeqCst), 0);
    assert_eq!(controlled.peak.load(Ordering::SeqCst), 2);
    assert_eq!(controlled.requests.load(Ordering::SeqCst), paths.len());
    assert_eq!(
        groups.iter().map(FileGroup::len).collect::<Vec<_>>(),
        [3, 0, 2]
    );
    for (group, statistics) in groups.iter().zip(&statistics) {
        assert_eq!(group.file_statistics(None), Some(statistics.as_ref()));
    }
    for (index, file) in groups.iter().flat_map(FileGroup::iter).enumerate() {
        assert_eq!(file.path(), &paths[index]);
        assert_eq!(file.metadata_size_hint, suffix);
        assert_eq!(file.extensions.get::<usize>(), Some(&index));
        let metadata = file
            .extensions
            .get::<ParquetScanMetadata>()
            .expect("row groups");
        assert_eq!(metadata.row_groups.len(), 1);
        assert_eq!(metadata.row_groups[0].num_rows, 3);
        let cached = cache.get(file.path()).expect("cached footer");
        let cached = cached
            .file_metadata
            .as_any()
            .downcast_ref::<CachedParquetMetaData>()
            .expect("Parquet metadata");
        assert!(
            cached
                .parquet_metadata()
                .page_index()
                .is_some_and(|index| index.has_offset_indexes())
        );
    }
    Ok(())
}

#[tokio::test]
async fn exact_selections_share_the_planned_footer_length_with_workers() -> Result<()> {
    let data = one_row_group_file()?;
    let n = data.len();
    let footer = u32::from_le_bytes(data[n - 8..n - 4].try_into().expect("length")) as usize + 8;
    let store = Arc::new(InMemory::new());
    let path = Path::from("selected.parquet");
    store.put(&path, PutPayload::from(data)).await?;
    let file = PartitionedFile::from(store.head(&path).await?);
    let store = store as Arc<dyn ObjectStore>;
    let cache = CacheManager::try_new(&CacheManagerConfig::default())?.get_file_metadata_cache();
    for (limit, existing, expected) in [
        (Some(footer), None, Some(footer)),
        (Some(footer - 1), None, None),
        (None, None, None),
        (Some(n), Some(footer + 1), Some(footer + 1)),
    ] {
        let selected = file.clone().with_extension(RequiredRowSelection {
            parquet_suffix: existing,
        });
        let groups = plan_parquet_files(
            vec![FileGroup::new(vec![selected, file.clone()])],
            &store,
            &cache,
            limit,
            ConfigNonZeroUsize::try_new(1)?,
            ParquetPlanning::default(),
        )
        .await?;
        let files = groups[0].files();
        let required = files[0]
            .extensions
            .get::<RequiredRowSelection>()
            .expect("required");
        assert_eq!(required.parquet_suffix, expected);
        assert!(!files[1].extensions.contains::<RequiredRowSelection>());
        assert_eq!(files[0].metadata_size_hint, files[1].metadata_size_hint);
    }
    Ok(())
}

#[tokio::test]
async fn planning_reads_hinted_page_indexes_unless_deferred() -> Result<()> {
    let data = one_row_group_file()?;
    let suffix = {
        let metadata = ParquetMetaDataReader::new()
            .with_page_index_policy(PageIndexPolicy::Optional)
            .parse_and_finish(&Bytes::from(data.clone()))?;
        metadata_suffix(&metadata, data.len() as u64).map(|suffix| suffix as usize)
    };
    let store = Arc::new(InMemory::new());
    let path = Path::from("a.parquet");
    store.put(&path, PutPayload::from(data.clone())).await?;
    let mut file = PartitionedFile::from(store.head(&path).await?);
    file.metadata_size_hint = Some(data.len());
    let store = store as Arc<dyn ObjectStore>;
    for (index_hints, indexed) in [(IndexHints::Read, true), (IndexHints::Defer, false)] {
        let cache =
            CacheManager::try_new(&CacheManagerConfig::default())?.get_file_metadata_cache();
        let groups = plan_parquet_files(
            vec![FileGroup::new(vec![file.clone()])],
            &store,
            &cache,
            None,
            ConfigNonZeroUsize::try_new(1)?,
            ParquetPlanning {
                index_hints,
                ..Default::default()
            },
        )
        .await?;
        let cached = cache.get(&path).expect("cached footer");
        let cached = cached
            .file_metadata
            .as_any()
            .downcast_ref::<CachedParquetMetaData>()
            .expect("Parquet metadata");
        assert_eq!(
            cached
                .parquet_metadata()
                .page_index()
                .is_some_and(|index| index.has_offset_indexes()),
            indexed
        );
        // Either way the scan reads the footer and page index in one request.
        assert_eq!(groups[0].files()[0].metadata_size_hint, suffix);
    }
    Ok(())
}

/// The values of the column `name` that planning samples from a file of 3000 rows of 2000
/// distinct names, written with or without dictionaries.
async fn sampled_names(dictionary: bool, renamed: bool, indexed: bool) -> Result<usize> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, false),
    ]));
    let field = |name: &str| {
        Field::new(name, DataType::Utf8, !indexed).with_metadata(HashMap::from([(
            datafusion::parquet::arrow::PARQUET_FIELD_ID_META_KEY.to_owned(),
            "2".to_owned(),
        )]))
    };
    let logical_schema = Arc::new(Schema::new(vec![schema.field(0).clone(), field("name")]));
    let schema = Arc::new(Schema::new(vec![
        schema.field(0).clone(),
        field(if renamed { "old_name" } else { "name" }),
    ]));
    let names = (0..3000).map(|i| (indexed || i % 4 != 0).then(|| format!("name {}", i % 2000)));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from_iter_values(0..3000)),
            Arc::new(StringArray::from_iter(names)),
        ],
    )?;
    let properties = WriterProperties::builder()
        .set_statistics_enabled(datafusion::parquet::file::properties::EnabledStatistics::Chunk)
        .set_offset_index_disabled(!indexed)
        .set_dictionary_enabled(dictionary)
        .build();
    let mut out = vec![];
    let mut writer = ArrowWriter::try_new(&mut out, Arc::clone(&schema), Some(properties))?;
    writer.write(&batch)?;
    writer.close()?;
    let store = Arc::new(InMemory::new());
    let path = Path::from("names.parquet");
    store.put(&path, PutPayload::from(out)).await?;
    let files = vec![PartitionedFile::from(store.head(&path).await?)];

    let predicate: Arc<dyn PhysicalExpr> = Arc::new(LikeExpr::new(
        false,
        false,
        Arc::new(Column::new("name", 1)),
        Arc::new(Literal::new(ScalarValue::Utf8(Some("%7%".to_string())))),
    ));
    let columns = sampled_columns(&predicate, &logical_schema);
    assert_eq!(columns, vec!["name".to_string()]);
    let cache = CacheManager::try_new(&CacheManagerConfig::default())?.get_file_metadata_cache();
    let store = store as Arc<dyn ObjectStore>;
    let sampling = Sampling {
        columns,
        readers: Arc::new(DefaultParquetFileReaderFactory::new(Arc::clone(&store))),
    };
    let groups = plan_parquet_files(
        vec![FileGroup::new(files)],
        &store,
        &cache,
        None,
        ConfigNonZeroUsize::try_new(4)?,
        ParquetPlanning {
            sampling: Some(sampling),
            field_id_schema: renamed.then_some(logical_schema),
            ..Default::default()
        },
    )
    .await?;
    let samples = groups[0].files()[0]
        .extensions
        .get::<ColumnSamples>()
        .expect("samples");
    assert!(samples.get("id").is_none());
    assert!(samples.get("old_name").is_none());
    let values = samples.get("name").expect("a sample of name");
    if !indexed && !dictionary {
        assert_eq!(values.null_count(), values.len().div_ceil(4));
    }
    Ok(values.len())
}

#[tokio::test]
async fn planning_samples_string_columns_from_their_dictionaries() -> Result<()> {
    assert_eq!(sampled_names(true, false, true).await?, 2000);
    Ok(())
}

#[tokio::test]
async fn planning_samples_rows_of_string_columns_without_dictionaries() -> Result<()> {
    // Four runs of 256 of the 3000 rows.
    assert_eq!(sampled_names(false, false, true).await?, 1024);
    Ok(())
}

/// Keeps every page, and counts those it gives.
#[derive(Debug, Default)]
struct KeptPages {
    pages: std::sync::Mutex<HashMap<u64, Bytes>>,
    given: AtomicUsize,
}

impl PageCache for KeptPages {
    fn get(&self, offset: u64) -> Option<Bytes> {
        let page = self.pages.lock().expect("a lock").get(&offset).cloned()?;
        self.given.fetch_add(1, Ordering::Relaxed);
        Some(page)
    }

    fn offer(&self, offset: u64, page: &Bytes) {
        self.pages
            .lock()
            .expect("a lock")
            .insert(offset, page.clone());
    }
}

#[tokio::test]
async fn planning_takes_the_dictionaries_it_samples_from_the_pages_of_scans() -> Result<()> {
    let names = StringArray::from_iter_values((0..3000).map(|i| format!("name {}", i % 2000)));
    let batch = RecordBatch::try_from_iter([("name", Arc::new(names) as ArrayRef)])?;
    let properties = WriterProperties::builder()
        .set_compression(datafusion::parquet::basic::Compression::LZ4_RAW)
        .build();
    let mut out = vec![];
    let mut writer = ArrowWriter::try_new(&mut out, batch.schema(), Some(properties))?;
    writer.write(&batch)?;
    writer.close()?;
    let store = Arc::new(InMemory::new());
    let path = Path::from("names.parquet");
    store.put(&path, PutPayload::from(out)).await?;
    let file = PartitionedFile::from(store.head(&path).await?);
    let mut reader = DefaultParquetFileReaderFactory::new(store).create_reader(
        0,
        file.clone(),
        None,
        &ExecutionPlanMetricsSet::new(),
    )?;
    let metadata = reader.get_metadata(None).await?;
    let pages = Arc::new(KeptPages::default());
    let columns = [("name".to_owned(), "name".to_owned())];
    let mut sampled = vec![];
    for given in [0, 1] {
        let (samples, without) = samples::sample_dictionaries(
            reader.as_mut(),
            Some(Arc::clone(&pages) as _),
            &file,
            &metadata,
            &columns,
        )
        .await?;
        assert!(without.is_empty());
        assert_eq!(pages.given.load(Ordering::Relaxed), given);
        assert_eq!(pages.pages.lock().expect("a lock").len(), 1);
        sampled.push(samples.get("name").expect("a sample of name").clone());
    }
    assert_eq!(sampled[0].len(), 2000);
    assert_eq!(&sampled[0], &sampled[1]);
    Ok(())
}

#[test]
fn only_patterns_and_functions_of_one_string_column_are_sampled() {
    let schema = Schema::new(vec![
        Field::new("a", DataType::Utf8View, false),
        Field::new("b", DataType::Utf8View, false),
        Field::new("n", DataType::Int64, false),
    ]);
    let column =
        |name: &str, index: usize| Arc::new(Column::new(name, index)) as Arc<dyn PhysicalExpr>;
    let text = |value: &str| {
        Arc::new(Literal::new(ScalarValue::Utf8View(Some(value.to_string()))))
            as Arc<dyn PhysicalExpr>
    };
    let like = |expr: Arc<dyn PhysicalExpr>, negated: bool| {
        Arc::new(LikeExpr::new(negated, false, expr, text("%x%"))) as Arc<dyn PhysicalExpr>
    };
    assert!(sampled_column(&like(column("a", 0), false), &schema).is_some());
    assert!(sampled_column(&like(column("a", 0), true), &schema).is_some());
    let equals: Arc<dyn PhysicalExpr> =
        Arc::new(BinaryExpr::new(column("a", 0), Operator::Eq, text("x")));
    assert!(sampled_column(&equals, &schema).is_none());
    let two_columns: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
        column("a", 0),
        Operator::LikeMatch,
        column("b", 1),
    ));
    assert!(sampled_column(&two_columns, &schema).is_none());
    let number: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
        column("n", 2),
        Operator::RegexMatch,
        text("1"),
    ));
    assert!(sampled_column(&number, &schema).is_none());
}

#[test]
fn projected_bytes_follow_iceberg_field_ids_across_renames() -> Result<()> {
    let field = |name: &str, id: i32| {
        Field::new(name, DataType::Int64, false).with_metadata(HashMap::from([(
            datafusion::parquet::arrow::PARQUET_FIELD_ID_META_KEY.to_owned(),
            id.to_string(),
        )]))
    };
    let physical = Arc::new(Schema::new(vec![field("old", 1), field("renamed", 2)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&physical),
        vec![
            Arc::new(Int64Array::from_iter_values(0..8192)),
            Arc::new(Int64Array::from(vec![42; 8192])),
        ],
    )?;
    let mut writer = ArrowWriter::try_new(Vec::new(), physical, None)?;
    writer.write(&batch)?;
    let footer = writer.close()?;
    let physical = scan_metadata(&footer, None).expect("physical metadata");
    let logical = Schema::new(vec![field("renamed", 1), field("old", 3)]);
    let columns: Arc<[String]> = logical.fields().iter().map(|f| f.name().clone()).collect();
    let mapped = scan_metadata(&footer, Some((&logical, &columns))).expect("mapped metadata");
    let bytes = |m: &ParquetScanMetadata, name| m.read_bytes(0, Some(&[name]));
    assert_ne!(bytes(&physical, "old"), bytes(&physical, "renamed"));
    assert_eq!(bytes(&mapped, "renamed"), bytes(&physical, "old"));
    assert_eq!(bytes(&mapped, "old"), 0);
    assert_eq!(mapped.read_bytes(0, None), physical.read_bytes(0, None));
    Ok(())
}

#[test]
fn a_footer_tells_about_how_many_pages_its_columns_have() -> Result<()> {
    let rows = 100_000;
    let batch = RecordBatch::try_from_iter([
        (
            "id",
            Arc::new(Int64Array::from_iter_values(0..rows)) as ArrayRef,
        ),
        (
            "text",
            Arc::new(StringArray::from_iter_values(
                (0..rows).map(|row| format!("row {row}")),
            )),
        ),
    ])?;
    for page_rows in [1_000, 10_000] {
        let properties = WriterProperties::builder()
            .set_data_page_row_count_limit(page_rows)
            .set_write_batch_size(page_rows)
            .set_dictionary_enabled(false)
            .build();
        let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), Some(properties))?;
        writer.write(&batch)?;
        let metadata = scan_metadata(&writer.close()?, None).expect("metadata");
        let pages = rows as u64 / page_rows as u64;
        for column in ["id", "text"] {
            let found = metadata
                .column_pages(0, &[column])
                .expect("an offset index");
            assert_eq!(found.dictionary_bytes, 0);
            assert!(
                (pages / 2..=pages).contains(&found.data_pages),
                "{column}: {} of {pages}",
                found.data_pages
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn planning_samples_renamed_fields_under_their_logical_name() -> Result<()> {
    assert_eq!(sampled_names(true, true, true).await?, 2000);
    assert_eq!(sampled_names(false, true, true).await?, 1024);
    Ok(())
}

#[tokio::test]
async fn planning_samples_an_unindexed_plain_string_page() -> Result<()> {
    assert_eq!(sampled_names(false, true, false).await?, 256);
    Ok(())
}

/// `count` files of the same data in `store`, as a scan's files.
async fn same_files(store: &InMemory, data: &Bytes, count: usize) -> Result<Vec<PartitionedFile>> {
    let mut files = vec![];
    for index in 0..count {
        let path = Path::from(format!("{index}.parquet"));
        store.put(&path, PutPayload::from(data.clone())).await?;
        files.push(PartitionedFile::from(store.head(&path).await?));
    }
    Ok(files)
}

/// The files of `groups` that planning read the footer of.
fn planned(groups: &[FileGroup]) -> usize {
    groups
        .iter()
        .flat_map(FileGroup::iter)
        .filter(|file| file.extensions.get::<ParquetScanMetadata>().is_some())
        .count()
}

#[tokio::test]
async fn a_filtered_limit_reads_the_footers_of_a_first_wave() -> Result<()> {
    let data = file_with_bloom_filter(0..1_000)?;
    let store = Arc::new(InMemory::new());
    let files = same_files(&store, &data, 20).await?;
    let cache = CacheManager::try_new(&CacheManagerConfig::default())?.get_file_metadata_cache();
    let store = store as Arc<dyn ObjectStore>;
    let plan = |limited| {
        let (files, store, cache) = (files.clone(), Arc::clone(&store), Arc::clone(&cache));
        async move {
            plan_parquet_files(
                vec![FileGroup::new(files)],
                &store,
                &cache,
                None,
                ConfigNonZeroUsize::try_new(8)?,
                ParquetPlanning {
                    limited,
                    ..Default::default()
                },
            )
            .await
        }
    };
    // A scan without a limit reads every footer.
    assert_eq!(planned(&plan(false).await?), 20);
    cache.clear();
    // A filtered limit reads those of the files it samples, and keeps every file for its scan.
    let groups = plan(true).await?;
    assert_eq!(groups.iter().map(FileGroup::len).sum::<usize>(), 20);
    assert_eq!(planned(&groups), samples::SAMPLED_FILES);
    assert_eq!(cache.len(), samples::SAMPLED_FILES);
    Ok(())
}

#[tokio::test]
async fn a_filtered_limit_reads_every_footer_when_bloom_filters_narrow_the_scan() -> Result<()> {
    // The value is in none of the files: probing rules each out, and planning probes them all.
    let data = file_with_bloom_filter(1_000_000..1_200_000)?;
    let metadata = ParquetMetaDataReader::new().parse_and_finish(&data)?;
    let filter = Sbbf::read_from_column_chunk(metadata.row_group(0).column(0), &data)?
        .expect("a Bloom filter");
    let wanted = (77_777..)
        .find(|v| !filter.check(v))
        .expect("a ruled-out value");
    let store = Arc::new(InMemory::new());
    let files = same_files(&store, &data, PROBE_SAMPLE_FILES + 6).await?;
    let pruning = id_equals(wanted)?;
    let cache = CacheManager::try_new(&CacheManagerConfig::default())?.get_file_metadata_cache();
    let store = store as Arc<dyn ObjectStore>;
    let groups = plan_parquet_files(
        vec![FileGroup::new(files)],
        &store,
        &cache,
        None,
        ConfigNonZeroUsize::try_new(8)?,
        ParquetPlanning {
            bloom_pruning: Some(&pruning),
            limited: true,
            ..Default::default()
        },
    )
    .await?;
    assert_eq!(groups.iter().map(FileGroup::len).sum::<usize>(), 0);
    assert_eq!(cache.len(), PROBE_SAMPLE_FILES + 6);
    Ok(())
}

/// A file of `values` of an `id` column without a Bloom filter.
fn file_without_bloom_filter(values: Range<i64>) -> Result<Bytes> {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from_iter_values(values))],
    )?;
    let mut writer = ArrowWriter::try_new(Vec::new(), schema, None)?;
    writer.write(&batch)?;
    Ok(Bytes::from(writer.into_inner()?))
}

/// Plans `data` in `count` files under a filtered limit whose predicate Bloom filters test, and
/// returns the files and the footers planning read.
async fn plan_lookup_limit(data: Bytes, count: usize) -> Result<(usize, usize)> {
    let store = Arc::new(InMemory::new());
    let files = same_files(&store, &data, count).await?;
    let pruning = id_equals(77_777)?;
    let cache = CacheManager::try_new(&CacheManagerConfig::default())?.get_file_metadata_cache();
    let store = store as Arc<dyn ObjectStore>;
    let groups = plan_parquet_files(
        vec![FileGroup::new(files)],
        &store,
        &cache,
        None,
        ConfigNonZeroUsize::try_new(8)?,
        ParquetPlanning {
            bloom_pruning: Some(&pruning),
            local_files: true,
            limited: true,
            ..Default::default()
        },
    )
    .await?;
    let files = groups.iter().map(FileGroup::len).sum::<usize>();
    Ok((files, cache.len()))
}

#[tokio::test]
async fn a_filtered_limit_reads_every_footer_where_files_have_bloom_filters_on_its_columns()
-> Result<()> {
    // Every file holds the value, which probing cannot rule out; but the files have filters
    // that their scans test, which planning reads with their footers at once.
    let data = file_with_bloom_filter(0..200_000)?;
    let count = PROBE_SAMPLE_FILES + 6;
    assert_eq!(plan_lookup_limit(data, count).await?, (count, count));
    Ok(())
}

#[tokio::test]
async fn a_filtered_limit_stops_reading_footers_where_files_have_no_bloom_filters() -> Result<()> {
    let data = file_without_bloom_filter(0..200_000)?;
    let count = PROBE_SAMPLE_FILES + 6;
    assert_eq!(
        plan_lookup_limit(data, count).await?,
        (count, PROBE_SAMPLE_FILES)
    );
    Ok(())
}

/// A file of `rows` rows whose single column lies within `bounds`, by Iceberg's bounds.
fn bounded_file(rows: usize, bounds: Option<(ScalarValue, ScalarValue)>) -> PartitionedFile {
    let column = match bounds {
        Some((lo, hi)) => datafusion_common::ColumnStatistics::new_unknown()
            .with_min_value(Precision::Inexact(lo))
            .with_max_value(Precision::Inexact(hi)),
        None => datafusion_common::ColumnStatistics::new_unknown(),
    };
    let statistics = Arc::new(Statistics {
        num_rows: Precision::Inexact(rows),
        total_byte_size: Precision::Absent,
        column_statistics: vec![column],
    });
    let mut file = PartitionedFile::new("f", 1 << 20);
    file.extensions.insert(FileBounds(statistics));
    file
}

/// A page spans its file's range shared by the file's pages of 20,000 rows, over four for
/// skew; the narrowest over the files with bounds, of at least one value.
#[test]
fn page_spans_share_their_files_ranges() {
    let int = |lo: i64, hi: i64| Some((ScalarValue::Int64(Some(lo)), ScalarValue::Int64(Some(hi))));
    // 80,000 values over five pages: 16,000 each.
    let wide = bounded_file(100_000, int(0, 79_999));
    // Fewer rows than a page: one page over the file's 4,000 values.
    let small = bounded_file(10_000, int(0, 3_999));
    let unbounded = bounded_file(100_000, None);
    assert_eq!(narrowest_page_span(&[&wide], 0), Some(16_000));
    assert_eq!(
        narrowest_page_span(&[&wide, &small, &unbounded], 0),
        Some(4_000)
    );
    assert_eq!(narrowest_page_span(&[&unbounded], 0), None);
    // A dense file: at least one value.
    assert_eq!(
        narrowest_page_span(&[&bounded_file(1_000_000, int(0, 9))], 0),
        Some(1)
    );
    // Dates count days; strings have no distance.
    let dates = bounded_file(
        40_000,
        Some((ScalarValue::Date32(Some(0)), ScalarValue::Date32(Some(799)))),
    );
    assert_eq!(narrowest_page_span(&[&dates], 0), Some(400));
    let strings = bounded_file(
        40_000,
        Some((
            ScalarValue::Utf8(Some("a".into())),
            ScalarValue::Utf8(Some("z".into())),
        )),
    );
    assert_eq!(narrowest_page_span(&[&strings], 0), None);
}

/// A file written in order of a day keeps, by the field id of the day, the bounds of the day in
/// each of its row groups under the scan's name of the column; a column that every row group
/// spans is left out. Planning it again reads the bounds from the facts of its cached footer.
#[tokio::test]
async fn planning_attaches_the_row_group_bounds_of_clustered_columns() -> Result<()> {
    let field = |name: &str, id: i32| {
        Field::new(name, DataType::Int64, false).with_metadata(HashMap::from([(
            datafusion::parquet::arrow::PARQUET_FIELD_ID_META_KEY.to_owned(),
            id.to_string(),
        )]))
    };
    let physical = Arc::new(Schema::new(vec![field("day", 1), field("shop", 2)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&physical),
        vec![
            Arc::new(Int64Array::from_iter_values(0..30_000)),
            Arc::new(Int64Array::from_iter_values((0..30_000).map(|i| i % 7))),
        ],
    )?;
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(10_000))
        .build();
    let mut writer = ArrowWriter::try_new(Vec::new(), physical, Some(properties))?;
    writer.write(&batch)?;
    let data = Bytes::from(writer.into_inner()?);
    let store = Arc::new(InMemory::new());
    let files = same_files(&store, &data, 1).await?;
    let logical = Arc::new(Schema::new(vec![field("sold_day", 1), field("shop", 2)]));
    let cache = CacheManager::try_new(&CacheManagerConfig::default())?.get_file_metadata_cache();
    let store = store as Arc<dyn ObjectStore>;
    for _ in 0..2 {
        let groups = plan_parquet_files(
            vec![FileGroup::new(files.clone())],
            &store,
            &cache,
            None,
            ConfigNonZeroUsize::try_new(4)?,
            ParquetPlanning {
                field_id_schema: Some(Arc::clone(&logical)),
                ..Default::default()
            },
        )
        .await?;
        let file = groups[0].iter().next().expect("a planned file");
        let bounds = file
            .extensions
            .get::<RowGroupBounds>()
            .expect("the bounds of the day");
        assert_eq!(
            bounds.column("sold_day"),
            Some(
                &[
                    Some((0, 9_999)),
                    Some((10_000, 19_999)),
                    Some((20_000, 29_999))
                ][..]
            )
        );
        assert_eq!(bounds.column("day"), None);
        assert_eq!(bounds.column("shop"), None);
    }
    Ok(())
}

/// Whether planning `files` of `store` for `id = value` repeats, and the files that it leaves.
async fn repeats(
    store: &Arc<InMemory>,
    files: Vec<PartitionedFile>,
    value: i64,
    limited: bool,
) -> Result<(bool, usize)> {
    let store = Arc::clone(store) as Arc<dyn ObjectStore>;
    let cache = CacheManager::try_new(&CacheManagerConfig::default())?.get_file_metadata_cache();
    let pruning = id_equals(value)?;
    let planned = plan_parquet_groups(
        vec![FileGroup::new(files)],
        &store,
        &cache,
        None,
        ConfigNonZeroUsize::try_new(4)?,
        ParquetPlanning {
            bloom_pruning: Some(&pruning),
            limited,
            one_process: true,
            ..Default::default()
        },
    )
    .await?;
    // The process that reads the files finds what planning read in its caches.
    let files = &planned.groups[0];
    assert!(
        files
            .iter()
            .all(|file| !file.extensions.contains::<PlannedReads>())
    );
    Ok((planned.repeatable, files.len()))
}

#[tokio::test]
async fn planning_repeats_where_its_probes_are_certain() -> Result<()> {
    let store = Arc::new(InMemory::new());
    let count = PROBE_SAMPLE_FILES + 6;
    let plain = same_files(&store, &file_without_bloom_filter(0..1_000)?, count).await?;
    assert_eq!(
        repeats(&store, plain.clone(), 5, false).await?,
        (true, count)
    );
    // The files past the first wave are left to the scan.
    assert_eq!(repeats(&store, plain, 5, true).await?, (false, count));

    let holding = file_with_bloom_filter(0..200_000)?;
    let other = file_with_bloom_filter(1_000_000..1_200_000)?;
    let metadata = ParquetMetaDataReader::new().parse_and_finish(&other)?;
    let filter = Sbbf::read_from_column_chunk(metadata.row_group(0).column(0), &other)?
        .expect("a Bloom filter");
    let wanted = (77_777..).find(|v| !filter.check(v)).expect("a miss");
    let store = Arc::new(InMemory::new());
    // Probing that rules out no file stops after a sample, and would again.
    let mut files = same_files(&store, &holding, count).await?;
    assert_eq!(
        repeats(&store, files.clone(), wanted, false).await?,
        (true, count)
    );
    let path = Path::from("other.parquet");
    store.put(&path, PutPayload::from(other)).await?;
    files.insert(0, PartitionedFile::from(store.head(&path).await?));
    // One that stops after it ruled out a file may rule out others.
    assert_eq!(
        repeats(&store, files.clone(), wanted, false).await?,
        (false, count)
    );
    // One that probes every file rules out the same.
    files.truncate(3);
    assert_eq!(repeats(&store, files, wanted, false).await?, (true, 2));
    Ok(())
}
