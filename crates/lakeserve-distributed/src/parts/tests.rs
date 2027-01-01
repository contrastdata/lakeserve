use datafusion::arrow::array::{
    ArrayRef, AsArray, Decimal128Array, Int32Array, RecordBatch, StringArray,
};
use datafusion::arrow::datatypes::{DataType, Field, Int32Type, Schema, SchemaRef};
use datafusion::common::ScalarValue;
use datafusion::config::{ConfigOptions, TableParquetOptions};
use datafusion::datasource::physical_plan::ParquetSource;
use datafusion::datasource::physical_plan::parquet::CachedParquetFileReaderFactory;
use datafusion::execution::TaskContext;
use datafusion::execution::cache::condition_cache::ConditionCache;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::logical_expr::{JoinType, Operator};
use datafusion::object_store::memory::InMemory;
use datafusion::object_store::path::Path;
use datafusion::object_store::{ObjectStore, ObjectStoreExt};
use datafusion::parquet::arrow::{ArrowSchemaConverter, ArrowWriter, PARQUET_FIELD_ID_META_KEY};
use datafusion::parquet::file::metadata::ColumnChunkMetaData;
use datafusion::parquet::file::properties::{EnabledStatistics, WriterProperties};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{BinaryExpr, Column, Literal};
use datafusion::physical_plan::collect_partitioned;
use datafusion::physical_plan::joins::PartitionMode;
use lakeserve_common_datafusion::fingerprint::plan_fingerprints;
use lakeserve_common_datafusion::scan::chunk_ranges;
use lakeserve_common_datafusion::schema_evolution::{
    FIELD_ALIASES_METADATA_KEY, SchemaEvolutionPhysicalExprAdapterFactoryWithMatching,
    StructFieldMatching,
};

use super::*;
use crate::test::{files, hash_join, parquet_scan_of};

fn file(name: &str) -> PartitionedFile {
    PartitionedFile::new(name.to_string(), 100 << 20)
}

#[tokio::test]
async fn scans_that_fetch_little_of_their_store_keep_their_partitions() {
    let values: Vec<i32> = (0..2000).collect();
    let batch = datafusion::arrow::record_batch::RecordBatch::try_from_iter([
        (
            "a",
            Arc::new(datafusion::arrow::array::Int32Array::from(values.clone()))
                as datafusion::arrow::array::ArrayRef,
        ),
        (
            "b",
            Arc::new(datafusion::arrow::array::Int32Array::from(values)) as _,
        ),
    ])
    .unwrap();
    let mut bytes = vec![];
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(1000))
        .build();
    let mut writer = ArrowWriter::try_new(&mut bytes, batch.schema(), Some(properties)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let footer = datafusion::parquet::file::metadata::ParquetMetaDataReader::new()
        .parse_and_finish(&bytes::Bytes::from(bytes.clone()))
        .unwrap();
    let store = Arc::new(InMemory::new());
    let path = Path::from("t.parquet");
    store.put(&path, bytes.into()).await.unwrap();
    let ctx = Arc::new(TaskContext::default());
    let url = ObjectStoreUrl::parse("s3://bucket").unwrap();
    ctx.runtime_env()
        .register_object_store(url.as_ref(), Arc::clone(&store) as Arc<dyn ObjectStore>);
    let file = PartitionedFile::from(store.head(&path).await.unwrap());
    let config = FileScanConfigBuilder::new(url, Arc::new(ParquetSource::new(batch.schema())))
        .with_file_groups(vec![FileGroup::new(vec![file.clone()])])
        .with_projection_indices(Some(vec![0]))
        .unwrap()
        .build();
    let runtime = ctx.runtime_env();
    let all: Arc<CachedBytes> =
        Arc::new(|_, _, ranges| ranges.iter().map(|r| r.end - r.start).sum());
    let none: Arc<CachedBytes> = Arc::new(|_, _, _| 0);
    let fetches_less = |bytes: &Arc<CachedBytes>, least| {
        Cached {
            runtime: &runtime,
            bytes,
        }
        .fetches_less(&config, least)
    };
    // Until planning caches the file's footer, the cache holds none of it.
    assert!(!fetches_less(&all, 1));
    footers(&runtime, &config, &[&file]).await.unwrap();
    assert!(fetches_less(&all, 1));
    assert!(!fetches_less(&none, 1));
    // A scan that fetches little of its store keeps its partitions.
    assert!(fetches_less(&none, MIN_REMOTE_BYTES));
    // What a scan reads: the chunks of its columns, of the row groups its range starts.
    let a = |group: usize| {
        let (start, length) = footer.row_group(group).column(0).byte_range();
        start..start + length
    };
    let columns = ["a".to_string()];
    assert_eq!(chunk_ranges(&footer, None, Some(&columns)), [a(0), a(1)]);
    let first = FileRange {
        start: 0,
        end: i64::try_from(a(1).start).unwrap(),
    };
    assert_eq!(
        chunk_ranges(&footer, Some(&first), Some(&columns)),
        std::slice::from_ref(&a(0))
    );
    assert_eq!(chunk_ranges(&footer, Some(&first), None).len(), 2);
}

/// A scan of more files than a sample takes tells what it fetches by an evenly spread sample
/// of them, each standing for its share of the scan.
#[test]
fn scans_of_many_files_tell_what_they_fetch_by_a_sample_of_them() {
    let ctx = Arc::new(TaskContext::default());
    let url = ObjectStoreUrl::parse("s3://bucket").unwrap();
    ctx.runtime_env().register_object_store(
        url.as_ref(),
        Arc::new(InMemory::new()) as Arc<dyn ObjectStore>,
    );
    let runtime = ctx.runtime_env();
    let none: Arc<CachedBytes> = Arc::new(|_, _, _| 0);
    // Files whose footers planning did not cache fetch their bytes whole.
    let fetches_less = |count: usize, size: u64| {
        let files = (0..count)
            .map(|n| PartitionedFile::new(format!("f{n}"), size))
            .collect::<Vec<_>>();
        let groups = files
            .chunks(count.div_ceil(4))
            .map(|files| FileGroup::new(files.to_vec()));
        let config = FileScanConfigBuilder::new(
            url.clone(),
            Arc::new(ParquetSource::new(Arc::new(Schema::empty()))),
        )
        .with_file_groups(groups.collect())
        .build();
        Cached {
            runtime: &runtime,
            bytes: &none,
        }
        .fetches_less(&config, MIN_REMOTE_BYTES)
    };
    // As many files as a sample are all asked about: they fetch the least bytes or fewer.
    let share = MIN_REMOTE_BYTES / SAMPLED_FILES as u64;
    assert!(fetches_less(SAMPLED_FILES, share - 1));
    assert!(!fetches_less(SAMPLED_FILES, share));
    // Twice as many: the sample's files each stand for two.
    assert!(fetches_less(2 * SAMPLED_FILES, share / 2 - 1));
    assert!(!fetches_less(2 * SAMPLED_FILES, share / 2));
}

#[test]
fn parallel_remote_reads_keep_each_range_and_respect_memory_and_limits() {
    let source = ParquetSource::new(Arc::new(Schema::empty()));
    let unit = |i: i64| {
        let mut range = file("a").with_extension(ScanCost(12 << 20));
        range.range = Some(FileRange {
            start: i,
            end: i + 1,
        });
        range
    };
    let config = FileScanConfigBuilder::new(
        ObjectStoreUrl::parse("s3://test").unwrap(),
        Arc::new(source),
    )
    .with_file_groups(vec![
        FileGroup::new(vec![unit(0), unit(1)]),
        FileGroup::new(vec![unit(2), unit(3)]),
    ])
    .build();
    let mut remaining = 32 << 20;
    let groups = remote_read_groups(&config, 2, &mut remaining, read_cost).unwrap();
    assert_eq!(remaining, 8 << 20);
    assert!(remote_read_groups(&config, 2, &mut remaining, read_cost).is_none());
    assert_eq!(remaining, 8 << 20);
    assert_eq!(groups.len(), 4);
    assert_eq!(
        groups
            .iter()
            .flat_map(FileGroup::iter)
            .map(|file| file.range.as_ref().unwrap().start)
            .collect::<Vec<_>>(),
        [0, 1, 2, 3]
    );
    // A budget that holds one added partition splits one group and leaves the other whole.
    let mut remaining = 20 << 20;
    let groups = remote_read_groups(&config, 2, &mut remaining, read_cost).unwrap();
    assert_eq!(remaining, 8 << 20);
    assert_eq!(
        groups.iter().map(FileGroup::len).collect::<Vec<_>>(),
        [1, 1, 2]
    );
    // What an added partition holds is what it reads of a file, as the footer tells.
    let mut remaining = 8 << 20;
    let groups = remote_read_groups(&config, 2, &mut remaining, |_| 4 << 20).unwrap();
    assert_eq!(remaining, 0);
    assert_eq!(groups.len(), 4);
    assert!(remote_read_groups(&config, 1, &mut (64 << 20), read_cost).is_none());
    assert!(remote_read_groups(&config, 2, &mut (8 << 20), read_cost).is_none());
    let limited = FileScanConfigBuilder::from(config.clone())
        .with_limit(Some(1))
        .build();
    assert!(remote_read_groups(&limited, 2, &mut (64 << 20), read_cost).is_none());
    // Whole files, as a scan balanced by its files as it runs leaves them, cost their bytes.
    let whole = |name: &str| PartitionedFile::new(name.to_string(), 12 << 20);
    let whole = FileScanConfigBuilder::from(config)
        .with_file_groups(vec![
            FileGroup::new(vec![whole("w0"), whole("w1")]),
            FileGroup::new(vec![whole("w2"), whole("w3")]),
        ])
        .build();
    let mut remaining = 32 << 20;
    let groups = remote_read_groups(&whole, 2, &mut remaining, read_cost).unwrap();
    assert_eq!(remaining, 8 << 20);
    assert_eq!(groups.len(), 4);
}

#[test]
fn listed_reads_may_add_as_many_streams_again() {
    let streams = |url: &str, count: usize| {
        FileScanConfigBuilder::new(
            ObjectStoreUrl::parse(url).unwrap(),
            Arc::new(ParquetSource::new(Arc::new(Schema::empty()))),
        )
        .with_file_groups(vec![FileGroup::new(vec![]); count])
        .build()
    };
    let read = streams("s3://test", 4);
    // Eight files of 64 MiB: the four added streams may hold one each.
    let listed = Some((8, 512 << 20));
    let mut remaining = 512 << 20;
    assert_eq!(
        remote_read_streams(&read, listed, 4, &mut remaining),
        Some((4, 256 << 20))
    );
    assert_eq!(remaining, 256 << 20);
    // Less room than that: what is left, which the files' columns read may fit.
    let mut remaining = 100 << 20;
    assert_eq!(
        remote_read_streams(&read, listed, 4, &mut remaining),
        Some((4, 100 << 20))
    );
    assert_eq!(remaining, 0);
    assert_eq!(remote_read_streams(&read, listed, 4, &mut 0), None);
    // Five large files: one more than the streams, for an added stream to take.
    assert_eq!(
        remote_read_streams(&read, Some((5, 5 << 30)), 4, &mut (8 << 30)),
        Some((4, 4 << 30))
    );
    // No more files than streams, or too few bytes per stream.
    assert_eq!(
        remote_read_streams(&read, Some((4, 512 << 20)), 4, &mut (1 << 30)),
        None
    );
    assert_eq!(
        remote_read_streams(&read, Some((8, 63 << 20)), 4, &mut (1 << 30)),
        None
    );
    // Unknown counts, more streams than cores, a local store, or a limit.
    assert_eq!(remote_read_streams(&read, None, 4, &mut (1 << 30)), None);
    assert_eq!(remote_read_streams(&read, listed, 2, &mut (1 << 30)), None);
    let local = streams("file:///", 4);
    assert_eq!(remote_read_streams(&local, listed, 4, &mut (1 << 30)), None);
    let limited = FileScanConfigBuilder::from(read)
        .with_limit(Some(1))
        .build();
    assert_eq!(
        remote_read_streams(&limited, listed, 4, &mut (1 << 30)),
        None
    );
}

#[test]
fn few_ranges_are_read_in_parts() {
    let groups = vec![
        FileGroup::new(vec![file("a"), file("b")]),
        FileGroup::new(vec![file("c")]),
    ];
    // Three ranges on 8 cores: 6 parts each.
    assert_eq!(part_count(&groups, 8), Some(6));
    // Enough ranges, or a file whose rows are chosen already, read as planned.
    assert_eq!(part_count(&groups, 1), None);
    let chosen = vec![FileGroup::new(vec![
        file("a").with_extension(ParquetAccessPlan::new_all(1)),
    ])];
    assert_eq!(part_count(&chosen, 8), None);
    // At most 8 parts of a range, or one per core.
    assert_eq!(part_count(&[FileGroup::new(vec![file("a")])], 6), Some(8));
    assert_eq!(part_count(&[FileGroup::new(vec![file("a")])], 32), Some(32));
}

#[test]
fn narrow_balanced_ranges_keep_their_scan_parallelism() {
    let group = |bytes| {
        FileGroup::new(vec![
            file("a")
                .with_extension(ParquetScanMetadata {
                    pages: None,
                    row_groups: vec![],
                    columns: vec![].into(),
                })
                .with_extension(ScanCost(bytes)),
        ])
    };
    let small = || group(200 << 10);
    assert_eq!(part_count(&[small(), small(), small()], 2), None);
    assert_eq!(part_count(&[small(), small(), group(16 << 20)], 2), Some(2));
    assert_eq!(part_count(&[small()], 2), Some(4));
}

#[test]
fn ranges_are_read_in_parts_as_large_as_their_cost() {
    let costing = |costs: &[u64]| {
        costs
            .iter()
            .map(|&cost| FileGroup::new(vec![file("a").with_extension(ScanCost(cost))]))
            .collect::<Vec<_>>()
    };
    // Few ranges: four parts a core in all, as many of each as it holds of the cost, packed
    // in a partition a core.
    let groups = costing(&[60 << 20, 20 << 20]);
    assert_eq!(part_count(&groups, 2), Some(2));
    assert_eq!(
        split_of(&groups, 2, None),
        Some(Split::Packed(vec![6, 2], 2))
    );
    // Without costs, each range in like parts, a partition each.
    let groups = vec![FileGroup::new(vec![file("a"), file("b")])];
    assert_eq!(split_of(&groups, 2, None), Some(Split::Spread(2)));
    // Many ranges: 160 MiB over 2 cores, parts of 20 MiB in the scan's partitions.
    let groups = costing(&[80 << 20, 20 << 20, 20 << 20, 20 << 20, 20 << 20]);
    assert_eq!(part_count(&groups, 2), None);
    assert_eq!(
        split_of(&groups, 2, None),
        Some(Split::Packed(vec![4, 1, 1, 1, 1], 5))
    );
    // Five like ranges on two cores are read in halves, which the partitions share evenly;
    // those under twice the smallest part are read whole.
    assert_eq!(
        split_of(&costing(&[20 << 20; 5]), 2, None),
        Some(Split::Packed(vec![2; 5], 5))
    );
    assert_eq!(split_of(&costing(&[16 << 20; 32]), 2, None), None);
    assert_eq!(
        split_of(&costing(&[12 << 20, 1 << 20, 1 << 20, 1 << 20]), 2, None),
        None
    );
    // Four ranges a core or more are read as planned, however large one of them.
    let mut costs = vec![20 << 20; 8];
    costs.push(80 << 20);
    assert_eq!(split_of(&costing(&costs), 2, None), None);
    // At most 8 parts of a range, or one per core.
    let groups = costing(&[1 << 30, 1 << 20, 1 << 20, 1 << 20, 1 << 20]);
    assert_eq!(
        split_of(&groups, 2, None),
        Some(Split::Packed(vec![8, 1, 1, 1, 1], 5))
    );
    // A range without a cost, or one whose rows are chosen already, leaves the scan as planned.
    let mut groups = costing(&[80 << 20, 20 << 20, 20 << 20, 20 << 20]);
    groups.push(FileGroup::new(vec![file("b")]));
    assert_eq!(split_of(&groups, 2, None), None);
    let mut groups = costing(&[80 << 20, 20 << 20, 20 << 20, 20 << 20]);
    groups.push(FileGroup::new(vec![
        file("b")
            .with_extension(ScanCost(20 << 20))
            .with_extension(ParquetAccessPlan::new_all(1)),
    ]));
    assert_eq!(split_of(&groups, 2, None), None);
}

#[test]
fn ranges_larger_than_a_streams_share_of_the_read_room_are_read_in_parts() {
    let costing = |costs: &[u64]| {
        costs
            .iter()
            .map(|&cost| FileGroup::new(vec![file("a").with_extension(ScanCost(cost))]))
            .collect::<Vec<_>>()
    };
    // Eight ranges of 128 MiB on two cores, four a core, are read as planned unless a stream
    // may hold less of them.
    let groups = costing(&[128 << 20; 8]);
    assert_eq!(split_of(&groups, 2, None), None);
    assert_eq!(split_of(&groups, 2, Some(128 << 20)), None);
    assert_eq!(
        split_of(&groups, 2, Some(40 << 20)),
        Some(Split::Packed(vec![4; 8], 8))
    );
    // Few ranges: the counts their cost gives, raised where a part would hold too much.
    let groups = costing(&[60 << 20, 20 << 20]);
    assert_eq!(
        split_of(&groups, 2, Some(5 << 20)),
        Some(Split::Packed(vec![8, 4], 2))
    );
    // At most 8 parts of a range, or one per core.
    assert_eq!(
        split_of(&costing(&[1 << 30; 8]), 2, Some(8 << 20)),
        Some(Split::Packed(vec![8; 8], 8))
    );
}

#[test]
fn a_part_takes_a_streams_share_of_the_read_room() {
    // 1.2 GiB of room over 16 cores: two parts a core in flight.
    assert_eq!(largest_part(1229 << 20, 16), (1229 << 20) / 32);
    assert_eq!(largest_part(64 << 20, 16), MIN_PART_BYTES);
    assert_eq!(largest_part(64 << 20, 0), 32 << 20);
}

#[test]
fn parts_are_packed_by_weight() {
    let parts = [5u128, 3, 3, 2, 2, 1]
        .into_iter()
        .map(|weight| (weight, file(&weight.to_string())))
        .collect();
    let groups = packed(parts, 3);
    let names = |group: &FileGroup| {
        group
            .iter()
            .map(|file| file.object_meta.location.to_string())
            .collect::<Vec<_>>()
    };
    assert_eq!(
        groups.iter().map(names).collect::<Vec<_>>(),
        [vec!["5", "1"], vec!["3", "2"], vec!["3", "2"]]
    );
    // More partitions than parts: none is empty.
    assert_eq!(packed(vec![(1, file("a"))], 4).len(), 1);
}

#[tokio::test]
async fn parts_of_large_ranges_read_each_row_once() {
    let rows = 3_000_000;
    let a: ArrayRef = Arc::new(Int32Array::from_iter_values(0..rows));
    let batch = RecordBatch::try_from_iter([("a", a)]).unwrap();
    let store = Arc::new(InMemory::new());
    write_parquet(&store, "large.parquet", &batch, true).await;
    for (index, name) in ["s1.parquet", "s2.parquet", "s3.parquet", "s4.parquet"]
        .into_iter()
        .enumerate()
    {
        let start = rows + 10 * index as i32;
        let small: ArrayRef = Arc::new(Int32Array::from_iter_values(start..start + 10));
        let small = RecordBatch::try_from_iter([("a", small)]).unwrap();
        write_parquet(&store, name, &small, true).await;
    }
    let ctx = Arc::new(TaskContext::default());
    let url = ObjectStoreUrl::parse("memory://").unwrap();
    ctx.runtime_env()
        .register_object_store(url.as_ref(), Arc::clone(&store) as Arc<dyn ObjectStore>);
    let mut ranges = vec![];
    for (name, cost) in [
        ("large.parquet", 80 << 20),
        ("s1.parquet", 1 << 20),
        ("s2.parquet", 1 << 20),
        ("s3.parquet", 1 << 20),
        ("s4.parquet", 1 << 20),
    ] {
        let meta = store.head(&Path::from(name)).await.unwrap();
        ranges.push(PartitionedFile::from(meta).with_extension(ScanCost(cost)));
    }
    // Five ranges in two partitions: on two cores more than one range a core, which keep
    // their partitions; on four few, which are read in a partition a core.
    let groups = vec![
        FileGroup::new(ranges[..3].to_vec()),
        FileGroup::new(ranges[3..].to_vec()),
    ];
    // A dynamic filter, here one that keeps every row, may come to rule parts out.
    let every_row: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
        Arc::new(Column::new("a", 0)),
        Operator::GtEq,
        Arc::new(Literal::new(ScalarValue::Int32(Some(0)))),
    ));
    let every_row: Arc<dyn PhysicalExpr> = Arc::new(DynamicFilterPhysicalExpr::new(
        vec![Arc::new(Column::new("a", 0))],
        every_row,
    ));
    for (cores, partitions, dynamic) in [(2, 2, false), (4, 4, false), (4, 4, true)] {
        let mut source = ParquetSource::new(batch.schema());
        if dynamic {
            source = source.with_predicate(Arc::clone(&every_row));
        }
        let config = FileScanConfigBuilder::new(url.clone(), Arc::new(source))
            .with_file_groups(groups.clone())
            .build();
        let scan = scans_in_parts(
            &ctx.runtime_env(),
            DataSourceExec::from_data_source(config),
            cores,
            16,
            None,
        )
        .await
        .unwrap();
        assert_eq!(scan.properties().partitioning.partition_count(), partitions);
        let (config, _) = parquet_scan(&scan).unwrap();
        let in_parts = config
            .file_groups
            .iter()
            .flat_map(FileGroup::iter)
            .filter(|file| file.object_meta.location.as_ref() == "large.parquet")
            .filter_map(|file| file.extensions.get::<ScanPart>())
            .collect::<Vec<_>>();
        assert!(in_parts.len() > 1, "{in_parts:?}");
        assert!(in_parts.iter().all(|part| part.of == in_parts.len()));
        assert!(in_parts.iter().all(|part| part.together != dynamic));
        let mut values: Vec<i32> = collect_partitioned(scan, Arc::clone(&ctx))
            .await
            .unwrap()
            .iter()
            .flatten()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_primitive::<Int32Type>()
                    .values()
                    .to_vec()
            })
            .collect();
        values.sort_unstable();
        assert_eq!(values, (0..rows + 40).collect::<Vec<_>>());
    }
}

#[test]
fn only_scans_whose_partitions_are_free_are_read_in_parts() {
    let build = parquet_scan_of(files(&["build"]), None);
    let probe = parquet_scan_of(files(&["probe"]), None);
    let join = |mode| -> Arc<dyn ExecutionPlan> {
        hash_join(
            Arc::clone(&build),
            Arc::clone(&probe),
            JoinType::Inner,
            mode,
        )
        .build_exec()
        .unwrap()
    };
    // A collected join's build side stays one partition; its probe side may be read in parts.
    let free = free_scans(&join(PartitionMode::CollectLeft)).unwrap();
    assert!(matches!(free.as_slice(), [scan] if Arc::ptr_eq(scan, &probe)));
    assert!(
        free_scans(&join(PartitionMode::Partitioned))
            .unwrap()
            .is_empty()
    );
    // A join that took a limit keeps it of each partition: its probe side stays as planned.
    let limited = join(PartitionMode::CollectLeft)
        .with_fetch(Some(5))
        .unwrap();
    assert!(free_scans(&limited).unwrap().is_empty());
}

/// `count` row groups of 1M rows in 512 MiB, of two columns, from byte 4.
fn row_groups(count: i64, indexed: bool) -> Vec<RowGroupMetaData> {
    let schema = Schema::new(vec![
        Field::new("a", DataType::Int32, false),
        Field::new("b", DataType::Int32, false),
    ]);
    let descr = Arc::new(ArrowSchemaConverter::new().convert(&schema).unwrap());
    (0..count)
        .map(|group| {
            let offset = 4 + group * (512 << 20);
            let columns = (0..2)
                .map(|column| {
                    ColumnChunkMetaData::builder(descr.column(column))
                        .set_data_page_offset(offset + column as i64 * (256 << 20))
                        .set_total_compressed_size(256 << 20)
                        .set_num_values(1_000_000)
                        .set_offset_index_offset(indexed.then_some(8 << 30))
                        .set_offset_index_length(indexed.then_some(100))
                        .build()
                        .unwrap()
                })
                .collect();
            RowGroupMetaData::builder(Arc::clone(&descr))
                .set_num_rows(1_000_000)
                .set_total_byte_size(512 << 20)
                .set_column_metadata(columns)
                .build()
                .unwrap()
        })
        .collect()
}

#[tokio::test]
async fn items_are_planned_in_order_by_any_number_of_tasks() {
    let items: Vec<usize> = (0..7).collect();
    for cores in [1, 3, 7, 16] {
        let planned = plan_each(items.clone(), cores, |item| item * 10)
            .await
            .unwrap();
        assert_eq!(planned, [0, 10, 20, 30, 40, 50, 60], "cores: {cores}");
    }
}

#[test]
fn range_pruning_keeps_a_range_with_any_surviving_first_page() {
    let groups = row_groups(4, false);
    // A dictionary puts the first page before the column's first data page.
    let mut columns = groups[3].columns().to_vec();
    columns[0] = columns[0]
        .clone()
        .into_builder()
        .set_dictionary_page_offset(Some(4 + (3 << 29) - 8))
        .build()
        .unwrap();
    let dictionary = groups[3]
        .clone()
        .into_builder()
        .set_column_metadata(columns)
        .build()
        .unwrap();
    assert_eq!(first_page(&dictionary), Some(4 + (3 << 29) - 8));
    let groups = [
        dictionary,
        groups[0].clone(),
        groups[2].clone(),
        groups[0].clone(),
    ];
    for mask in 0..16 {
        let mut plan = ParquetAccessPlan::new_all(groups.len());
        for index in 0..groups.len() {
            if mask & (1 << index) == 0 {
                plan.skip(index);
            }
        }
        let offsets = KeptOffsets::new(&groups, &plan);
        let expected = |range: Option<&FileRange>| {
            row_groups_in(&groups, range)
                .into_iter()
                .any(|index| plan.should_scan(index))
        };
        assert_eq!(offsets.in_range(None), expected(None));
        let edges = [
            i64::MIN,
            4,
            5,
            4 + (2 << 29),
            4 + (3 << 29) - 8,
            4 + (3 << 29),
            i64::MAX,
        ];
        for start in edges {
            for end in edges {
                let range = FileRange { start, end };
                assert_eq!(
                    offsets.in_range(Some(&range)),
                    expected(Some(&range)),
                    "{range:?}, mask {mask}"
                );
            }
        }
    }
}

#[test]
fn parts_read_slices_of_the_rows_of_a_range() {
    // The rows of each row group that each of `parts` parts of `range` reads.
    let rows = |groups: &[RowGroupMetaData], range: (i64, i64), parts| -> Vec<Vec<usize>> {
        let range = FileRange {
            start: range.0,
            end: range.1,
        };
        let (kept, pages) = (vec![None; groups.len()], vec![None; groups.len()]);
        part_plans(
            groups,
            Some(&range),
            parts,
            &kept,
            &pages,
            false,
            false,
            MIN_PART_BYTES,
        )
        .iter()
        .map(|plan| {
            plan.inner()
                .iter()
                .map(|access| match access {
                    RowGroupAccess::Skip => 0,
                    RowGroupAccess::Scan => 1_000_000,
                    RowGroupAccess::Selection(selection) => selection.row_count(),
                })
                .collect()
        })
        .collect()
    };
    let indexed = row_groups(3, true);
    let whole = (0, 2 << 30);
    // Five parts tile the 3M rows in equal slices.
    let parts = rows(&indexed, whole, 5);
    let totals: Vec<usize> = parts.iter().map(|rows| rows.iter().sum()).collect();
    assert_eq!(totals, vec![600_000; 5]);
    assert_eq!(parts[0], vec![600_000, 0, 0]);
    assert_eq!(parts[1], vec![400_000, 200_000, 0]);
    // Only the row groups of the range are sliced: the first two.
    let first_two = rows(&indexed, (0, 600 << 20), 2);
    assert_eq!(first_two.iter().flatten().sum::<usize>(), 2_000_000);
    assert_eq!(first_two[1][2], 0);
    // Without offset indexes, one part reads the range whole.
    assert_eq!(
        rows(&row_groups(3, false), whole, 3),
        vec![vec![1_000_000; 3]]
    );
    // Unless the parts may read its column chunks whole, as from a local disk.
    let range = FileRange {
        start: whole.0,
        end: whole.1,
    };
    let unindexed = row_groups(3, false);
    let (kept, pages) = (vec![None; 3], vec![None; 3]);
    let plans = part_plans(
        &unindexed,
        Some(&range),
        3,
        &kept,
        &pages,
        false,
        true,
        MIN_PART_BYTES,
    );
    assert_eq!(plans.len(), 3);
    assert!(plans.iter().all(|plan| {
        plan.inner()
            .iter()
            .any(|access| !matches!(access, RowGroupAccess::Skip))
    }));
}

#[test]
fn parts_share_the_rows_the_scan_keeps_and_one_more_prunes_the_rest() {
    let groups = row_groups(1, true);
    let slices = |parts, kept: &[Option<RowSelection>], pages: &[Option<Vec<u128>>]| {
        part_slices(&groups, &[0], parts, kept, pages, true, MIN_PART_BYTES)
    };
    let (whole, unknown): ([Option<RowSelection>; 1], [Option<Vec<u128>>; 1]) = ([None], [None]);
    // The predicate keeps 250K rows from row 600K, 128 MiB: the grid is 15625 kept rows.
    let kept = [Some(RowSelection::from(vec![
        RowSelector::skip(600_000),
        RowSelector::select(250_000),
        RowSelector::skip(150_000),
    ]))];
    // Two parts share the kept rows, and one beyond them prunes the rest.
    let outside = vec![0..600_000, 850_000..1_000_000];
    assert_eq!(
        slices(2, &kept, &unknown),
        vec![
            vec![600_000..725_000],
            vec![725_000..850_000],
            outside.clone()
        ]
    );
    assert_eq!(
        slices(4, &kept, &unknown),
        vec![
            vec![600_000..662_500],
            vec![662_500..725_000],
            vec![725_000..787_500],
            vec![787_500..850_000],
            outside.clone(),
        ]
    );
    // An edge moves to the nearest page of the widest column: they start every 20K rows.
    let pages = [Some((0..50).map(|page| page * 20_000).collect())];
    assert_eq!(
        slices(3, &kept, &pages),
        vec![
            vec![600_000..680_000],
            vec![680_000..760_000],
            vec![760_000..850_000],
            outside.clone(),
        ]
    );
    // One part reads all the rows.
    assert_eq!(slices(1, &kept, &unknown), vec![vec![0..1_000_000]]);
    // Fewer kept rows than fill a slice each: as many slices as they fill.
    let few = [Some(RowSelection::from(vec![
        RowSelector::skip(600_000),
        RowSelector::select(31_250),
        RowSelector::skip(368_750),
    ]))];
    assert_eq!(
        slices(4, &few, &unknown),
        vec![
            vec![600_000..615_625],
            vec![615_625..631_250],
            vec![0..600_000, 631_250..1_000_000],
        ]
    );
    // Keeping the row group whole, the parts share its rows; keeping none, one part prunes all.
    assert_eq!(
        slices(2, &whole, &unknown),
        vec![vec![0..500_000], vec![500_000..1_000_000]]
    );
    let nothing = [Some(RowSelection::from(vec![RowSelector::skip(1_000_000)]))];
    assert_eq!(slices(2, &nothing, &unknown), vec![vec![0..1_000_000]]);
}

#[test]
fn parts_of_files_that_prune_as_planned_read_only_the_kept_rows() {
    let groups = row_groups(1, true);
    // Two runs of kept rows, from row 600K and from row 800K.
    let kept = [Some(RowSelection::from(vec![
        RowSelector::skip(600_000),
        RowSelector::select(100_000),
        RowSelector::skip(100_000),
        RowSelector::select(50_000),
        RowSelector::skip(150_000),
    ]))];
    let pages = [None];
    let range = FileRange {
        start: 0,
        end: 2 << 30,
    };
    let plans = part_plans(
        &groups,
        Some(&range),
        3,
        &kept,
        &pages,
        true,
        false,
        MIN_PART_BYTES,
    );
    // No part reads the rows outside the kept ones, and each kept row is read once.
    let mut read = vec![];
    for plan in &plans {
        let selection = match &plan.inner()[0] {
            RowGroupAccess::Selection(selection) => selection,
            other => {
                assert!(
                    matches!(other, RowGroupAccess::Skip),
                    "a part reads {other:?}"
                );
                continue;
            }
        };
        let mut row = 0;
        for selector in selection.iter() {
            if !selector.skip {
                read.push(row..row + selector.row_count);
            }
            row += selector.row_count;
        }
    }
    read.sort_by_key(|range| range.start);
    let rows: usize = read.iter().map(|range| range.len()).sum();
    assert_eq!(rows, 150_000);
    assert!(read.iter().all(|range| {
        (600_000..700_000).contains(&range.start) && range.end <= 700_000
            || (800_000..850_000).contains(&range.start) && range.end <= 850_000
    }));
    // Pruned again in the opener instead, one more part reads the rows outside.
    assert_eq!(
        part_plans(
            &groups,
            Some(&range),
            3,
            &kept,
            &pages,
            false,
            false,
            MIN_PART_BYTES
        )
        .len(),
        plans.len() + 1
    );
}

#[test]
fn what_a_part_reads_of_the_kept_rows() {
    let kept = RowSelection::from(vec![RowSelector::skip(10), RowSelector::select(10)]);
    let half = RowSelection::from(vec![RowSelector::select(15), RowSelector::skip(5)]);
    let rows = |access: RowGroupAccess| match access {
        RowGroupAccess::Skip => None,
        RowGroupAccess::Scan => Some(20),
        RowGroupAccess::Selection(selection) => Some(selection.row_count()),
    };
    assert_eq!(rows(of_kept(RowGroupAccess::Scan, Some(&kept))), Some(10));
    assert_eq!(
        rows(of_kept(
            RowGroupAccess::Selection(half.clone()),
            Some(&kept)
        )),
        Some(5)
    );
    assert_eq!(rows(of_kept(RowGroupAccess::Scan, None)), Some(20));
    let none = RowSelection::from(vec![]);
    assert_eq!(rows(of_kept(RowGroupAccess::Scan, Some(&none))), None);
    assert_eq!(
        rows(of_kept(RowGroupAccess::Selection(half), Some(&none))),
        None
    );
    assert_eq!(rows(of_kept(RowGroupAccess::Skip, Some(&kept))), None);
}

#[test]
fn a_part_selects_its_ranges_of_a_row_group() {
    let selection = selection(&[(0, 10), (20, 25)], 30);
    let selectors: Vec<(bool, usize)> = selection
        .iter()
        .map(|selector| (selector.skip, selector.row_count))
        .collect();
    assert_eq!(
        selectors,
        vec![(false, 10), (true, 10), (false, 5), (true, 5)]
    );
}

#[test]
fn the_position_of_a_kept_row() {
    let selection = RowSelection::from(vec![
        RowSelector::skip(10),
        RowSelector::select(5),
        RowSelector::skip(3),
        RowSelector::select(4),
    ]);
    assert_eq!(kept_position(&selection, 0), 10);
    assert_eq!(kept_position(&selection, 4), 14);
    assert_eq!(kept_position(&selection, 5), 18);
    assert_eq!(kept_position(&selection, 8), 21);
}

/// Writes `batch` to `name` in row groups of many pages, several times the smallest part,
/// with offset indexes if `indexed`.
async fn write_parquet(store: &InMemory, name: &str, batch: &RecordBatch, indexed: bool) {
    let mut properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(1_000_000))
        .set_dictionary_enabled(false)
        .set_data_page_row_count_limit(20_000);
    if !indexed {
        properties = properties
            .set_statistics_enabled(EnabledStatistics::Chunk)
            .set_offset_index_disabled(true);
    }
    let mut bytes = vec![];
    let mut writer =
        ArrowWriter::try_new(&mut bytes, batch.schema(), Some(properties.build())).unwrap();
    writer.write(batch).unwrap();
    writer.close().unwrap();
    store.put(&Path::from(name), bytes.into()).await.unwrap();
}

/// The sorted values of column `a` that a scan of `name` in parts on two cores keeps of the
/// rows where `filter` holds, and the number of parts that read rows.
async fn read_in_parts(
    ctx: &Arc<TaskContext>,
    schema: &SchemaRef,
    name: &str,
    filter: Option<(usize, Operator, i32)>,
) -> (Vec<i32>, usize) {
    let url = ObjectStoreUrl::parse("memory://").unwrap();
    let store = ctx.runtime_env().object_store(&url).unwrap();
    let meta = store.head(&Path::from(name)).await.unwrap();
    let mut source = ParquetSource::new(Arc::clone(schema));
    if let Some((column, op, value)) = filter {
        source = source
            .with_predicate(Arc::new(BinaryExpr::new(
                Arc::new(Column::new(schema.field(column).name(), column)),
                op,
                Arc::new(Literal::new(ScalarValue::Int32(Some(value)))),
            )))
            .with_pushdown_filters(true);
    }
    let config = FileScanConfigBuilder::new(url, Arc::new(source))
        .with_file_groups(vec![FileGroup::new(vec![PartitionedFile::from(meta)])])
        .build();
    let scan = scans_in_parts(
        &ctx.runtime_env(),
        DataSourceExec::from_data_source(config),
        2,
        16,
        None,
    )
    .await
    .unwrap();
    // Two cores: up to four parts, those that would read nothing left out, and one more that
    // prunes the rows outside the kept ones.
    assert!(scan.properties().partitioning.partition_count() <= 5);
    // The scan has the properties it would compute.
    let source = Arc::clone(scan.downcast_ref::<DataSourceExec>().unwrap().data_source());
    let computed = DataSourceExec::new(source);
    assert!(scan.properties().is_identical(computed.properties()));
    // The parts are one way to read the file: a plan over them has a fingerprint.
    let fingerprint = plan_fingerprints(scan.as_ref(), &ConfigOptions::new());
    assert!(fingerprint.fingerprint.is_ok(), "{fingerprint:?}");
    let partitions = collect_partitioned(scan, Arc::clone(ctx)).await.unwrap();
    let with_rows = partitions
        .iter()
        .filter(|batches| batches.iter().any(|batch| batch.num_rows() > 0))
        .count();
    let mut values: Vec<i32> = partitions
        .iter()
        .flatten()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_primitive::<Int32Type>()
                .values()
                .to_vec()
        })
        .collect();
    values.sort_unstable();
    (values, with_rows)
}

/// A scan that applies a limit, as a LIMIT over a filter that the scan applies, reads its
/// files as planned: parts would each apply the limit.
#[tokio::test]
async fn a_scan_under_a_limit_is_read_as_planned() {
    let a: ArrayRef = Arc::new(Int32Array::from_iter_values(0..100_000));
    let batch = RecordBatch::try_from_iter([("a", a)]).unwrap();
    let store = Arc::new(InMemory::new());
    write_parquet(&store, "f.parquet", &batch, true).await;
    let ctx = Arc::new(TaskContext::default());
    let url = ObjectStoreUrl::parse("memory://").unwrap();
    ctx.runtime_env()
        .register_object_store(url.as_ref(), Arc::clone(&store) as Arc<dyn ObjectStore>);
    let size = store.head(&Path::from("f.parquet")).await.unwrap().size;
    let source = ParquetSource::new(batch.schema())
        .with_predicate(Arc::new(BinaryExpr::new(
            Arc::new(Column::new("a", 0)),
            Operator::Gt,
            Arc::new(Literal::new(ScalarValue::Int32(Some(10)))),
        )))
        .with_pushdown_filters(true);
    let scan: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(
        FileScanConfigBuilder::new(url, Arc::new(source))
            .with_file_groups(vec![FileGroup::new(vec![PartitionedFile::new(
                "f.parquet",
                size,
            )])])
            .with_limit(Some(3))
            .build(),
    );
    let planned = scans_in_parts(&ctx.runtime_env(), Arc::clone(&scan), 2, 16, None)
        .await
        .unwrap();
    assert!(Arc::ptr_eq(&planned, &scan));
    let rows: usize = collect_partitioned(planned, ctx)
        .await
        .unwrap()
        .iter()
        .flatten()
        .map(RecordBatch::num_rows)
        .sum();
    assert_eq!(rows, 3);
}

/// The copies of a kept plan read a scan in the parts that the first one with known footers made,
/// which hold the rows that the predicate keeps, and on other cores in parts for these.
#[tokio::test]
async fn copies_of_a_kept_scan_are_read_in_the_same_parts() {
    let a: ArrayRef = Arc::new(Int32Array::from_iter_values(0..5_000_000));
    let batch = RecordBatch::try_from_iter([("a", a)]).unwrap();
    let store = Arc::new(InMemory::new());
    write_parquet(&store, "f.parquet", &batch, true).await;
    let ctx = Arc::new(TaskContext::default());
    let runtime = ctx.runtime_env();
    let url = ObjectStoreUrl::parse("memory://").unwrap();
    runtime.register_object_store(url.as_ref(), Arc::clone(&store) as Arc<dyn ObjectStore>);
    let meta = store.head(&Path::from("f.parquet")).await.unwrap();
    let source = ParquetSource::new(batch.schema())
        .with_predicate(Arc::new(BinaryExpr::new(
            Arc::new(Column::new("a", 0)),
            Operator::Lt,
            Arc::new(Literal::new(ScalarValue::Int32(Some(4_500_000)))),
        )))
        .with_pushdown_filters(true);
    let groups = [FileGroup::new(vec![PartitionedFile::from(meta)])];
    let config = FileScanConfigBuilder::new(url, Arc::new(source))
        .with_file_groups(KeptParts::attach(&groups))
        .build();
    let place = KeptParts::of(&config).unwrap().clone();
    let kept = |cores| {
        let made_for = PartsFor {
            cores,
            largest_part: None,
            top_n: None,
        };
        place.get(&config.file_groups, made_for)
    };
    let in_parts = |cores| {
        let scan = DataSourceExec::from_data_source(config.clone());
        scans_in_parts(&runtime, scan, cores, 16, None)
    };
    let files = |scan: &Arc<dyn ExecutionPlan>| -> Vec<Vec<Option<ParquetAccessPlan>>> {
        let (config, _) = parquet_scan(scan).unwrap();
        let plan = |file: &PartitionedFile| file.extensions.get::<ParquetAccessPlan>().cloned();
        let groups = config.file_groups.iter();
        groups
            .map(|group| group.iter().map(plan).collect())
            .collect()
    };

    // The first run reads the footer, which it does not know before.
    let first = in_parts(2).await.unwrap();
    assert!(kept(2).is_none());
    let second = in_parts(2).await.unwrap();
    assert!(kept(2).is_some());
    let third = in_parts(2).await.unwrap();
    assert!(files(&first).len() > 1);
    assert_eq!(files(&first), files(&second));
    assert_eq!(files(&first), files(&third));
    for scan in [first, second, third] {
        let fingerprint = plan_fingerprints(scan.as_ref(), &ConfigOptions::new());
        assert!(fingerprint.fingerprint.is_ok(), "{fingerprint:?}");
        let rows = collect_partitioned(scan, Arc::clone(&ctx)).await.unwrap();
        let rows = rows.iter().flatten().map(RecordBatch::num_rows);
        assert_eq!(rows.sum::<usize>(), 4_500_000);
    }

    let fewer = in_parts(1).await.unwrap();
    assert!(files(&fewer).len() < files(&in_parts(2).await.unwrap()).len());
}

#[tokio::test]
async fn files_prune_as_planned_where_the_predicate_adapts_to_them() {
    // `b` runs down as `a` runs up: a filter on `b` read from `a`'s page index would keep the
    // wrong end of the file.
    let a: ArrayRef = Arc::new(Int32Array::from_iter_values(0..100_000));
    let b: ArrayRef = Arc::new(Int32Array::from_iter_values((0..100_000).rev()));
    let batch = RecordBatch::try_from_iter([("a", a), ("b", b)]).unwrap();
    let store = Arc::new(InMemory::new());
    write_parquet(&store, "f.parquet", &batch, true).await;
    let ctx = TaskContext::default();
    let url = ObjectStoreUrl::parse("memory://").unwrap();
    ctx.runtime_env()
        .register_object_store(url.as_ref(), Arc::clone(&store) as Arc<dyn ObjectStore>);
    let size = store.head(&Path::from("f.parquet")).await.unwrap().size;
    let file = PartitionedFile::new("f.parquet", size);
    // Whether a scan by `schema` with `predicate`, its files read by `adapter`, prunes as its
    // file, and the first row and number of rows it keeps of the file.
    let prunes = async |schema: Schema,
                        predicate: Option<Arc<dyn PhysicalExpr>>,
                        adapter: Option<Arc<dyn PhysicalExprAdapterFactory>>| {
        let schema = Arc::new(schema);
        let mut source = ParquetSource::new(Arc::clone(&schema));
        if let Some(predicate) = predicate {
            source = source.with_predicate(predicate);
        }
        let config = FileScanConfigBuilder::new(url.clone(), Arc::new(source.clone()))
            .with_file_groups(vec![FileGroup::new(vec![file.clone()])])
            .with_expr_adapter(adapter)
            .build();
        let (footers, of_file) = footers(&ctx.runtime_env(), &config, &[&file, &file])
            .await
            .unwrap();
        assert_eq!((footers.len(), of_file), (1, vec![0, 0]));
        let layouts = page_layouts(FilePages::of_scan(&config, &source), None, &footers, 1)
            .await
            .unwrap();
        let kept = layouts[0].kept[0].as_ref().map(|selection| {
            let skipped = selection
                .iter()
                .take_while(|selector| selector.skip)
                .map(|selector| selector.row_count)
                .sum::<usize>();
            (skipped, selection.row_count())
        });
        (files_prune_as_planned(&source, &layouts), kept)
    };
    let gt = |name: &str, index: usize, value: i32| -> Arc<dyn PhysicalExpr> {
        Arc::new(BinaryExpr::new(
            Arc::new(Column::new(name, index)),
            Operator::Gt,
            Arc::new(Literal::new(ScalarValue::Int32(Some(value)))),
        ))
    };
    let field = |name: &str, data_type: DataType, id: &str| {
        Field::new(name, data_type, false)
            .with_metadata([(PARQUET_FIELD_ID_META_KEY.to_string(), id.to_string())])
    };
    let by_id: Arc<dyn PhysicalExprAdapterFactory> = Arc::new(
        SchemaEvolutionPhysicalExprAdapterFactoryWithMatching::new(StructFieldMatching::FieldId),
    );
    let same = Schema::new(vec![
        Field::new("a", DataType::Int32, false),
        Field::new("b", DataType::Int32, false),
    ]);
    // `b > 99_000` holds for the first 999 rows: the first page is kept, of 20,480 rows (the
    // writer checks its limit of 20,000 every 1,024 rows).
    let first_page = Some((0, 20_480));
    assert_eq!(
        prunes(same.clone(), Some(gt("b", 1, 99_000)), None).await,
        (true, first_page)
    );
    assert_eq!(prunes(same.clone(), None, None).await, (false, None));
    // The scan's schema places `b` first; the adapter finds it in the file by name.
    let swapped = Schema::new(vec![
        Field::new("b", DataType::Int32, false),
        Field::new("a", DataType::Int32, false),
    ]);
    assert_eq!(
        prunes(swapped, Some(gt("b", 0, 99_000)), None).await,
        (true, first_page)
    );
    // The table's `b` is wider than the file's; the comparison runs on the file's.
    let wider = Schema::new(vec![
        Field::new("a", DataType::Int32, false),
        Field::new("b", DataType::Int64, false),
    ]);
    let gt64: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
        Arc::new(Column::new("b", 1)),
        Operator::Gt,
        Arc::new(Literal::new(ScalarValue::Int64(Some(99_000)))),
    ));
    assert_eq!(prunes(wider, Some(gt64), None).await, (true, first_page));
    // Renamed and placed first, found by a name-mapping alias, as Lakeserve's adapter finds the
    // field of a file without field IDs, as this one.
    let aliased = |name: &str, id: &str, alias: &str| {
        field(name, DataType::Int32, id).with_metadata([
            (PARQUET_FIELD_ID_META_KEY.to_string(), id.to_string()),
            (
                FIELD_ALIASES_METADATA_KEY.to_string(),
                format!("[\"{alias}\"]"),
            ),
        ])
    };
    let renamed = Schema::new(vec![aliased("renamed", "2", "b"), aliased("a", "1", "a")]);
    assert_eq!(
        prunes(
            renamed,
            Some(gt("renamed", 0, 99_000)),
            Some(Arc::clone(&by_id))
        )
        .await,
        (true, first_page)
    );
    // A table field that the file does not hold reads as null: it keeps no row of the file, as
    // the file's reader finds when it opens the file, and prunes no page.
    let missing = Schema::new(vec![
        Field::new("a", DataType::Int32, false),
        field("c", DataType::Int32, "7").with_nullable(true),
    ]);
    assert_eq!(
        prunes(missing, Some(gt("c", 1, 5)), Some(by_id)).await,
        (true, None)
    );
    // A dynamic filter prunes only in the opener.
    let dynamic: Arc<dyn PhysicalExpr> = Arc::new(DynamicFilterPhysicalExpr::new(
        vec![Arc::new(Column::new("b", 1))],
        gt("b", 1, 5),
    ));
    assert!(!prunes(same, Some(dynamic), None).await.0);
}

#[tokio::test]
async fn a_scan_whose_files_prune_as_planned_prunes_no_page_again() {
    let a: ArrayRef = Arc::new(Int32Array::from_iter_values(0..3_000_000));
    let batch = RecordBatch::try_from_iter([("a", a)]).unwrap();
    let store = Arc::new(InMemory::new());
    write_parquet(&store, "indexed.parquet", &batch, true).await;
    let ctx = Arc::new(TaskContext::default());
    let url = ObjectStoreUrl::parse("memory://").unwrap();
    ctx.runtime_env()
        .register_object_store(url.as_ref(), Arc::clone(&store) as Arc<dyn ObjectStore>);
    let size = store
        .head(&Path::from("indexed.parquet"))
        .await
        .unwrap()
        .size;
    let source = ParquetSource::new(batch.schema()).with_predicate(Arc::new(BinaryExpr::new(
        Arc::new(Column::new("a", 0)),
        Operator::GtEq,
        Arc::new(Literal::new(ScalarValue::Int32(Some(2_400_000)))),
    )));
    let config = FileScanConfigBuilder::new(url, Arc::new(source))
        .with_file_groups(vec![FileGroup::new(vec![PartitionedFile::new(
            "indexed.parquet",
            size,
        )])])
        .build();
    let whole: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(config);
    let scan = scans_in_parts(&ctx.runtime_env(), Arc::clone(&whole), 2, 16, None)
        .await
        .unwrap();
    let (config, source) = parquet_scan(&scan).unwrap();
    assert!(!source.table_parquet_options().global.enable_page_index);
    // The parts read the kept pages and no part the rows before them.
    let selected: usize = config
        .file_groups
        .iter()
        .flat_map(FileGroup::iter)
        .map(|file| {
            let plan = file.extensions.get::<ParquetAccessPlan>().unwrap();
            plan.inner()
                .iter()
                .map(|access| match access {
                    RowGroupAccess::Skip => 0,
                    RowGroupAccess::Scan => 1_000_000,
                    RowGroupAccess::Selection(selection) => selection.row_count(),
                })
                .sum::<usize>()
        })
        .sum();
    // From the start of the page that holds row 2.4M, of 20K rows or a little more.
    assert!((600_000..=625_000).contains(&selected), "{selected}");
    let read: usize = collect_partitioned(scan, Arc::clone(&ctx))
        .await
        .unwrap()
        .iter()
        .flatten()
        .map(RecordBatch::num_rows)
        .sum();
    assert_eq!(read, selected);
    // The file read whole keeps the same pages when it opens.
    let opened: usize = collect_partitioned(whole, Arc::clone(&ctx))
        .await
        .unwrap()
        .iter()
        .flatten()
        .map(RecordBatch::num_rows)
        .sum();
    assert_eq!(opened, selected);
}

#[tokio::test]
async fn a_scan_that_promises_an_order_is_read_as_planned() {
    let a: ArrayRef = Arc::new(Int32Array::from_iter_values(0..3_000_000));
    let batch = RecordBatch::try_from_iter([("a", a)]).unwrap();
    let store = Arc::new(InMemory::new());
    write_parquet(&store, "indexed.parquet", &batch, true).await;
    let size = store
        .head(&Path::from("indexed.parquet"))
        .await
        .unwrap()
        .size;
    let ctx = TaskContext::default();
    let url = ObjectStoreUrl::parse("memory://").unwrap();
    ctx.runtime_env()
        .register_object_store(url.as_ref(), store as Arc<dyn ObjectStore>);

    let source = Arc::new(ParquetSource::new(batch.schema()));
    let config = FileScanConfigBuilder::new(url, source)
        .with_file_groups(vec![FileGroup::new(vec![PartitionedFile::new(
            "indexed.parquet",
            size,
        )])])
        .with_preserve_order(true)
        .build();
    let scan = scans_in_parts(
        &ctx.runtime_env(),
        DataSourceExec::from_data_source(config),
        2,
        16,
        None,
    )
    .await
    .unwrap();
    assert_eq!(scan.properties().partitioning.partition_count(), 1);
}

#[tokio::test]
async fn parts_of_a_scan_read_each_row_once() {
    let rows = 3_000_000;
    let a: ArrayRef = Arc::new(Int32Array::from_iter_values(0..rows));
    let b: ArrayRef = Arc::new(Int32Array::from_iter_values((0..rows).map(|v| v % 7)));
    let batch = RecordBatch::try_from_iter([("a", a), ("b", b)]).unwrap();
    let store = Arc::new(InMemory::new());
    write_parquet(&store, "indexed.parquet", &batch, true).await;
    write_parquet(&store, "plain.parquet", &batch, false).await;
    let ctx = Arc::new(TaskContext::default());
    let url = ObjectStoreUrl::parse("memory://").unwrap();
    ctx.runtime_env()
        .register_object_store(url.as_ref(), store as Arc<dyn ObjectStore>);

    let schema = batch.schema();
    let all: Vec<i32> = (0..rows).collect();
    let (values, with_rows) = read_in_parts(&ctx, &schema, "indexed.parquet", None).await;
    assert_eq!(values, all);
    assert!(with_rows > 1, "{with_rows}");
    // The parts found the page index in the footer that planning them cached.
    let cached = file_metadata_cache_for(&ctx.runtime_env().cache_manager, &url)
        .get(&Path::from("indexed.parquet"))
        .unwrap();
    assert_eq!(
        cached.file_metadata.extra_info().get("page_index"),
        Some(&"true".to_string())
    );
    let (values, _) =
        read_in_parts(&ctx, &schema, "indexed.parquet", Some((1, Operator::Eq, 3))).await;
    assert_eq!(
        values,
        all.iter()
            .copied()
            .filter(|v| v % 7 == 3)
            .collect::<Vec<_>>()
    );
    // The parts' edges follow the pages the page index keeps; every kept row is read once.
    let (values, _) = read_in_parts(
        &ctx,
        &schema,
        "indexed.parquet",
        Some((0, Operator::GtEq, 2_400_000)),
    )
    .await;
    assert_eq!(values, (2_400_000..rows).collect::<Vec<_>>());
    // Without an offset index, one part reads the file whole.
    let (values, with_rows) = read_in_parts(&ctx, &schema, "plain.parquet", None).await;
    assert_eq!(values, all);
    assert_eq!(with_rows, 1);
}

#[tokio::test]
async fn a_filter_the_parts_prove_for_some_rows_keeps_the_others_out() {
    let rows = 3_000_000;
    let a: ArrayRef = Arc::new(Int32Array::from_iter_values(0..rows));
    let b: ArrayRef = Arc::new(Int32Array::from_iter_values((0..rows).map(|v| v % 7)));
    let batch = RecordBatch::try_from_iter([("a", a), ("b", b)]).unwrap();
    let store = Arc::new(InMemory::new());
    write_parquet(&store, "indexed.parquet", &batch, true).await;
    let ctx = Arc::new(TaskContext::default());
    let url = ObjectStoreUrl::parse("memory://").unwrap();
    ctx.runtime_env()
        .register_object_store(url.as_ref(), Arc::clone(&store) as Arc<dyn ObjectStore>);
    let size = store
        .head(&Path::from("indexed.parquet"))
        .await
        .unwrap()
        .size;
    for (op, value, expected) in [
        (Operator::Lt, 1_200_000, 1_200_000),
        (Operator::GtEq, 1_200_000, 1_800_000),
        (Operator::Lt, 2_400_000, 2_400_000),
    ] {
        for projection in [vec![0], vec![], vec![1]] {
            let source = ParquetSource::new(batch.schema())
                .with_predicate(Arc::new(BinaryExpr::new(
                    Arc::new(Column::new("a", 0)),
                    op,
                    Arc::new(Literal::new(ScalarValue::Int32(Some(value)))),
                )))
                .with_pushdown_filters(true);
            let config = FileScanConfigBuilder::new(url.clone(), Arc::new(source))
                .with_file_groups(vec![FileGroup::new(vec![PartitionedFile::new(
                    "indexed.parquet",
                    size,
                )])])
                .with_projection_indices(Some(projection.clone()))
                .unwrap()
                .build();
            let scan = scans_in_parts(
                &ctx.runtime_env(),
                DataSourceExec::from_data_source(config),
                2,
                16,
                None,
            )
            .await
            .unwrap();
            let read: usize = collect_partitioned(scan, Arc::clone(&ctx))
                .await
                .unwrap()
                .iter()
                .flatten()
                .map(RecordBatch::num_rows)
                .sum();
            assert_eq!(read, expected, "a {op} {value}, projection {projection:?}");
        }
    }
}

#[tokio::test]
async fn the_kept_rows_of_a_file_come_from_its_own_columns_page_indexes() {
    // Longer than the 16 bytes of a Decimal128, so reading this column's page index as `key`'s
    // would fail.
    let comment: ArrayRef = Arc::new(StringArray::from_iter_values(
        (0..100_000).map(|i| format!("a comment longer than sixteen bytes {i}")),
    ));
    let key: ArrayRef = Arc::new(
        Decimal128Array::from_iter_values(0..100_000)
            .with_precision_and_scale(8, 0)
            .unwrap(),
    );
    let batch = RecordBatch::try_from_iter([("comment", comment), ("key", key)]).unwrap();
    let store = Arc::new(InMemory::new());
    write_parquet(&store, "f.parquet", &batch, true).await;
    let ctx = TaskContext::default();
    let url = ObjectStoreUrl::parse("memory://").unwrap();
    ctx.runtime_env()
        .register_object_store(url.as_ref(), Arc::clone(&store) as Arc<dyn ObjectStore>);
    let size = store.head(&Path::from("f.parquet")).await.unwrap().size;
    let file = PartitionedFile::new("f.parquet", size);
    // Iceberg matches a file's columns to the table's by field ID, so the table's schema may place
    // `key` first and widen it.
    let schema = Arc::new(Schema::new(vec![
        Field::new("key", DataType::Decimal128(38, 0), false),
        Field::new("comment", DataType::Utf8, false),
    ]));
    let predicate: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
        Arc::new(Column::new("key", 0)),
        Operator::Lt,
        Arc::new(Literal::new(ScalarValue::Decimal128(Some(100), 38, 0))),
    ));
    let source = ParquetSource::new(Arc::clone(&schema)).with_predicate(Arc::clone(&predicate));
    let config = FileScanConfigBuilder::new(url, Arc::new(source.clone()))
        .with_file_groups(vec![FileGroup::new(vec![file.clone()])])
        .build();
    let (footers, _) = footers(&ctx.runtime_env(), &config, &[&file])
        .await
        .unwrap();
    let layouts = page_layouts(FilePages::of_scan(&config, &source), None, &footers, 1)
        .await
        .unwrap();
    // The predicate reads `key` where and as the file stores it, so the planned parts prune its
    // pages as the file's reader would: `key < 100` keeps the first page, of 20,480 rows.
    assert!(files_prune_as_planned(&source, &layouts));
    let kept = &layouts[0].kept;
    assert_eq!(kept.len(), 1);
    assert_eq!(
        kept[0].as_ref().map(RowSelection::row_count),
        Some(20_480),
        "{kept:?}"
    );
}

#[tokio::test]
async fn parts_of_a_file_written_as_snowflake_writes_read_only_its_kept_pages() {
    // As Snowflake writes an Iceberg table: a `NUMBER` key of `decimal(38, 0)` in the fewest
    // digits its values take, after a column that the table places later, under other names,
    // matched by field ID.
    let with_id = |field: Field, id: &str| {
        field.with_metadata([(PARQUET_FIELD_ID_META_KEY.to_string(), id.to_string())])
    };
    let comment: ArrayRef = Arc::new(StringArray::from_iter_values(
        (0..1_000_000).map(|i| format!("c{i}")),
    ));
    let key: ArrayRef = Arc::new(
        Decimal128Array::from_iter_values(0..1_000_000)
            .with_precision_and_scale(8, 0)
            .unwrap(),
    );
    let written = Arc::new(Schema::new(vec![
        with_id(Field::new("O_COMMENT", DataType::Utf8, false), "9"),
        with_id(
            Field::new("O_ORDERKEY", key.data_type().clone(), false),
            "1",
        ),
    ]));
    let batch = RecordBatch::try_new(written, vec![comment, key]).unwrap();
    let store = Arc::new(InMemory::new());
    write_parquet(&store, "snowflake.parquet", &batch, true).await;
    let ctx = Arc::new(TaskContext::default());
    let url = ObjectStoreUrl::parse("memory://").unwrap();
    ctx.runtime_env()
        .register_object_store(url.as_ref(), Arc::clone(&store) as Arc<dyn ObjectStore>);
    let size = store
        .head(&Path::from("snowflake.parquet"))
        .await
        .unwrap()
        .size;
    let table = Arc::new(Schema::new(vec![
        with_id(
            Field::new("o_orderkey", DataType::Decimal128(38, 0), false),
            "1",
        ),
        with_id(Field::new("o_comment", DataType::Utf8, false), "9"),
    ]));
    let source = ParquetSource::new(table).with_predicate(Arc::new(BinaryExpr::new(
        Arc::new(Column::new("o_orderkey", 0)),
        Operator::GtEq,
        Arc::new(Literal::new(ScalarValue::Decimal128(Some(800_000), 38, 0))),
    )));
    let config = FileScanConfigBuilder::new(url, Arc::new(source))
        .with_file_groups(vec![FileGroup::new(vec![PartitionedFile::new(
            "snowflake.parquet",
            size,
        )])])
        .with_expr_adapter(Some(Arc::new(
            SchemaEvolutionPhysicalExprAdapterFactoryWithMatching::new(
                StructFieldMatching::FieldId,
            ),
        )))
        .build();
    let whole: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(config);
    let scan = scans_in_parts(&ctx.runtime_env(), Arc::clone(&whole), 2, 16, None)
        .await
        .unwrap();
    let (config, source) = parquet_scan(&scan).unwrap();
    assert!(!source.table_parquet_options().global.enable_page_index);
    let selected: usize = config
        .file_groups
        .iter()
        .flat_map(FileGroup::iter)
        .map(|file| {
            let plan = file.extensions.get::<ParquetAccessPlan>().unwrap();
            plan.inner()
                .iter()
                .map(|access| match access {
                    RowGroupAccess::Skip => 0,
                    RowGroupAccess::Scan => 1_000_000,
                    RowGroupAccess::Selection(selection) => selection.row_count(),
                })
                .sum::<usize>()
        })
        .sum();
    // The pages from the one that holds key 800,000, which starts at row 798,720 (pages of
    // 20,480 rows).
    assert_eq!(selected, 201_280);
    let rows = |plan: Arc<dyn ExecutionPlan>| {
        let ctx = Arc::clone(&ctx);
        async move {
            collect_partitioned(plan, ctx)
                .await
                .unwrap()
                .iter()
                .flatten()
                .map(RecordBatch::num_rows)
                .sum::<usize>()
        }
    };
    assert_eq!(rows(scan).await, selected);
    // The file read whole keeps the same pages when it opens.
    assert_eq!(rows(whole).await, selected);
}

/// The pages of a file without an offset index are known once a scan has read its column chunks
/// whole: the next scan cuts it, and the copies of a kept plan are cut anew.
#[tokio::test]
async fn a_file_without_an_offset_index_is_cut_once_its_pages_are_known() {
    let values = |salt: i32| -> ArrayRef {
        let values = (0..3_000_000i32).map(|i| i.wrapping_mul(salt));
        Arc::new(Int32Array::from_iter_values(values))
    };
    let batch =
        RecordBatch::try_from_iter([("a", values(0x9E37_79B1_u32 as i32)), ("b", values(77))])
            .unwrap();
    let store = Arc::new(InMemory::new());
    write_parquet(&store, "f.parquet", &batch, false).await;
    let ctx = Arc::new(TaskContext::default());
    let runtime = ctx.runtime_env();
    let url = ObjectStoreUrl::parse("memory://").unwrap();
    runtime.register_object_store(url.as_ref(), Arc::clone(&store) as Arc<dyn ObjectStore>);
    let meta = store.head(&Path::from("f.parquet")).await.unwrap();
    let cache = file_metadata_cache_for(&runtime.cache_manager, &url);
    let source = ParquetSource::new(batch.schema()).with_parquet_file_reader_factory(Arc::new(
        CachedParquetFileReaderFactory::new(store, cache),
    ));
    let groups = [FileGroup::new(vec![PartitionedFile::from(meta)])];
    let config = FileScanConfigBuilder::new(url, Arc::new(source))
        .with_file_groups(KeptParts::attach(&groups))
        .with_projection_indices(Some(vec![0]))
        .unwrap()
        .build();
    let mut partitions = vec![];
    for _ in 0..4 {
        let scan = DataSourceExec::from_data_source(config.clone());
        let scan = scans_in_parts(&runtime, scan, 2, 16, None).await.unwrap();
        partitions.push(scan.properties().partitioning.partition_count());
        let read = collect_partitioned(scan, Arc::clone(&ctx)).await.unwrap();
        let mut read: Vec<i32> = read
            .iter()
            .flatten()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_primitive::<Int32Type>()
                    .values()
                    .to_vec()
            })
            .collect();
        let mut written = batch
            .column(0)
            .as_primitive::<Int32Type>()
            .values()
            .to_vec();
        read.sort_unstable();
        written.sort_unstable();
        assert!(read == written);
    }
    assert_eq!(partitions[0], 1);
    assert!(partitions[2] > 1, "{partitions:?}");
    assert_eq!(partitions[2], partitions[3]);
}

/// A kept plan's scan is cut by what its filter leaves of the files as soon as the condition cache
/// knows that, under the key that the scan itself recorded it by.
#[tokio::test]
async fn a_scan_is_cut_by_the_rows_its_filter_is_known_to_leave() {
    let values = (0..3_000_000i32).map(|i| i.wrapping_mul(0x9E37_79B1_u32 as i32) | 1);
    let column: ArrayRef = Arc::new(Int32Array::from_iter_values(values));
    let batch = RecordBatch::try_from_iter([("a", column)]).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("f.parquet");
    let mut writer = ArrowWriter::try_new(
        std::fs::File::create(&path).unwrap(),
        batch.schema(),
        Some(
            WriterProperties::builder()
                .set_dictionary_enabled(false)
                .build(),
        ),
    )
    .unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let ctx = Arc::new(TaskContext::default());
    let runtime = ctx.runtime_env();
    let url = ObjectStoreUrl::local_filesystem();
    let store = runtime.object_store(&url).unwrap();
    let location = Path::from_filesystem_path(&path).unwrap();
    let meta = store.head(&location).await.unwrap();
    let conditions = Arc::new(ConditionCache::new(1 << 20));
    let factory = CachedParquetFileReaderFactory::new(
        store,
        file_metadata_cache_for(&runtime.cache_manager, &url),
    );
    let factory = factory.with_condition_cache(Some(Arc::clone(&conditions)));
    // No value is even, which the file's statistics do not tell.
    let mut options = TableParquetOptions::default();
    options.global.adaptive_row_filters = true;
    let source = ParquetSource::new(batch.schema())
        .with_table_parquet_options(options)
        .with_parquet_file_reader_factory(Arc::new(factory))
        .with_predicate(Arc::new(BinaryExpr::new(
            Arc::new(Column::new("a", 0)),
            Operator::Eq,
            Arc::new(Literal::new(ScalarValue::Int32(Some(2)))),
        )))
        .with_pushdown_filters(true);
    let cost = ScanCost(meta.size);
    let file = PartitionedFile::from(meta).with_extension(cost);
    let config = FileScanConfigBuilder::new(url, Arc::new(source))
        .with_file_groups(KeptParts::attach(&[FileGroup::new(vec![file])]))
        .build();
    let mut parts = vec![];
    for _ in 0..3 {
        let scan = DataSourceExec::from_data_source(config.clone());
        let scan = scans_in_parts(&runtime, scan, 8, 16, None).await.unwrap();
        let (read, _) = parquet_scan(&scan).unwrap();
        parts.push(read.file_groups.iter().map(FileGroup::len).sum::<usize>());
        let read = collect_partitioned(scan, Arc::clone(&ctx)).await.unwrap();
        assert_eq!(
            read.iter()
                .flatten()
                .map(RecordBatch::num_rows)
                .sum::<usize>(),
            0
        );
    }
    assert_eq!(conditions.len(), 1);
    assert!(parts[0] > 4, "{parts:?}");
    assert_eq!(parts[1..], [1, 1]);
}
