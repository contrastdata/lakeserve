// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::collections::HashMap;

use datafusion::arrow::array::{Int32Array, Int64Array, StringViewArray};
use datafusion::arrow::datatypes::Field;
use datafusion::execution::disk_manager::DiskManagerBuilder;
use datafusion::execution::memory_pool::{
    GreedyMemoryPool, MemoryConsumer, MemoryPool, UnboundedMemoryPool,
};
use object_store::ObjectStoreExt;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::file::properties::WriterProperties;
use parquet::schema::types::ColumnPath;

use super::*;
use crate::datasource::type_converter::iceberg_schema_to_arrow;
use crate::operations::write::metrics::MetricsConfig;
use crate::spec::partition::{UnboundPartitionField, UnboundPartitionSpec};
use crate::spec::types::{NestedField, PrimitiveType, Type};
use crate::spec::{PrimitiveLiteral, SortOrder, Transform};

fn iceberg_schema() -> IcebergSchema {
    IcebergSchema::builder()
        .with_schema_id(0)
        .with_fields([
            Arc::new(NestedField::required(
                1,
                "id",
                Type::Primitive(PrimitiveType::Long),
            )),
            Arc::new(NestedField::optional(
                2,
                "name",
                Type::Primitive(PrimitiveType::String),
            )),
            Arc::new(NestedField::optional(
                3,
                "part",
                Type::Primitive(PrimitiveType::Int),
            )),
        ])
        .build()
        .unwrap()
}

/// A writer closing files at `target` bytes, partitioned by `part` when `partitioned`.
fn writer(target: u64, partitioned: bool, fanout: bool) -> IcebergTableWriter {
    writer_in(
        Arc::new(UnboundedMemoryPool::default()),
        WriterProperties::default(),
        target,
        partitioned,
        fanout,
    )
}

/// A writer as [`writer`] makes, reserving from `pool`, with `properties`.
fn writer_in(
    pool: Arc<dyn MemoryPool>,
    properties: WriterProperties,
    target: u64,
    partitioned: bool,
    fanout: bool,
) -> IcebergTableWriter {
    let iceberg_schema = iceberg_schema();
    let fields = if partitioned {
        vec![UnboundPartitionField {
            field_id: None,
            source_id: 3,
            name: "part".to_string(),
            transform: Transform::Identity,
        }]
    } else {
        vec![]
    };
    let config = WriterConfig {
        table_schema: Arc::new(iceberg_schema_to_arrow(&iceberg_schema).unwrap()),
        writer_properties: properties,
        adaptive_compression: true,
        default_bloom_filter_columns: Arc::from([]),
        target_file_size_bytes: target,
        sort_order_id: None,
        metrics: MetricsConfig::from_properties(
            &iceberg_schema,
            &SortOrder::unsorted_order(),
            &HashMap::new(),
        )
        .unwrap(),
        iceberg_schema: Arc::new(iceberg_schema),
        partition_spec: UnboundPartitionSpec {
            spec_id: None,
            fields,
        },
        variant_shredding: Default::default(),
        fanout,
        fanout_max_open_files: 32,
        encoders: 1,
        bytes_per_encoder: None,
        max_rows: None,
    };
    IcebergTableWriter::new(
        Arc::new(object_store::memory::InMemory::new()),
        ObjectPath::from("table/data"),
        config,
        0,
        Url::parse("memory:///table/data/").unwrap(),
        WriterMemory::new(
            "IcebergWriter[0]",
            &pool,
            Arc::new(DiskManagerBuilder::default().build().unwrap()),
            None,
        ),
    )
}

/// The rows of the data files `writer` wrote, read back.
async fn read_rows(writer: &IcebergTableWriter, files: &[DataFile]) -> usize {
    let mut rows = 0;
    for file in files {
        let path =
            crate::utils::url_to_object_path(&Url::parse(file.file_path()).unwrap()).unwrap();
        let bytes = writer
            .store
            .get(&path)
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes)
            .unwrap()
            .build()
            .unwrap();
        rows += reader.map(|batch| batch.unwrap().num_rows()).sum::<usize>();
    }
    rows
}

/// The row groups of the data file `file`, as their rows and compressed bytes.
async fn row_groups(
    store: &Arc<dyn object_store::ObjectStore>,
    file: &DataFile,
) -> Vec<(i64, i64)> {
    let path = crate::utils::url_to_object_path(&Url::parse(file.file_path()).unwrap()).unwrap();
    let bytes = store.get(&path).await.unwrap().bytes().await.unwrap();
    ParquetRecordBatchReaderBuilder::try_new(bytes)
        .unwrap()
        .metadata()
        .row_groups()
        .iter()
        .map(|row_group| (row_group.num_rows(), row_group.compressed_size()))
        .collect()
}

#[tokio::test(start_paused = true)]
async fn row_groups_end_early_for_memory_once_a_sixteenth_of_their_limit() {
    let properties = WriterProperties::builder()
        .set_data_page_size_limit(1024)
        .set_dictionary_enabled(false)
        .set_max_row_group_bytes(Some(64 * 1024))
        .build();
    let limit = 64 * 1024 * 1024;
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(limit));
    let mut writer = writer_in(Arc::clone(&pool), properties, u64::MAX, true, true);
    writer.write(&batch(0..1000, |_| 0)).await.unwrap();
    let other = MemoryConsumer::new("other").register(&pool);
    other.try_grow(limit - pool.reserved()).unwrap();
    // The row group in progress holds more than 4 KiB: it ends rather than wait.
    writer.write(&batch(1000..2000, |_| 0)).await.unwrap();
    assert_eq!(writer.stats.row_groups_ended_for_memory, 1);
    assert_eq!(writer.stats.memory_wait, Duration::ZERO);
    // The next holds less: the writer waits until the other consumer lets go.
    other.try_grow(limit - pool.reserved()).unwrap();
    let release = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(1)).await;
        drop(other);
    });
    writer.write(&batch(2000..2010, |_| 0)).await.unwrap();
    release.await.unwrap();
    assert_eq!(writer.stats.row_groups_ended_for_memory, 1);
    assert!(writer.stats.memory_wait >= Duration::from_secs(1));
    let store = Arc::clone(&writer.store);
    let (files, stats) = writer.close().await.unwrap();
    assert_eq!(stats.files_closed_for_memory, 0);
    assert_eq!(files.len(), 1);
    let rows = row_groups(&store, &files[0])
        .await
        .into_iter()
        .map(|(rows, _)| rows)
        .collect::<Vec<_>>();
    assert_eq!(rows, vec![2000, 10]);
}

#[tokio::test(start_paused = true)]
async fn review_a_pending_writer_cannot_evict_its_own_rows() {
    let limit = 64 << 20;
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(limit));
    let mut writer = writer_in(
        Arc::clone(&pool),
        WriterProperties::default(),
        u64::MAX,
        false,
        true,
    );
    writer.config.variant_shredding.enabled = true;
    writer.config.variant_shredding.inference_buffer_size = 1;
    let other = MemoryConsumer::new("other").register(&pool);
    other.try_grow(limit).unwrap();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(100)).await;
        drop(other);
    });
    writer.write(&batch(0..10, |_| 0)).await.unwrap();
    let (files, _) = writer.close().await.unwrap();
    assert_eq!(files.iter().map(|f| f.record_count()).sum::<u64>(), 10);
}

#[tokio::test(start_paused = true)]
async fn a_writer_refused_everything_waits_and_then_fails() {
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1));
    let mut writer = writer_in(
        Arc::clone(&pool),
        WriterProperties::default(),
        u64::MAX,
        true,
        true,
    );
    assert!(
        writer
            .write(&batch(0..1000, |id| (id % 4) as i32))
            .await
            .is_err()
    );
    assert!(writer.stats.memory_wait >= MEMORY_WAIT);
    assert_eq!(writer.stats.files_closed_for_memory, 0);
    drop(writer);
    tokio::task::yield_now().await;
    assert_eq!(pool.reserved(), 0);
}

#[tokio::test]
async fn pages_move_to_disk_and_keep_their_row_group() {
    let properties = || {
        WriterProperties::builder()
            .set_data_page_size_limit(1024)
            .set_dictionary_enabled(false)
            .set_max_row_group_bytes(Some(64 * 1024))
            .build()
    };
    let batches = || {
        (0..200_000)
            .step_by(2_000)
            .map(|start| batch(start..start + 2_000, |id| (id % 2) as i32))
    };
    let mut unbounded = writer_in(
        Arc::new(UnboundedMemoryPool::default()),
        properties(),
        u64::MAX,
        true,
        true,
    );
    // Room at every point for what the files hold and a quarter of their pages.
    let mut limit = 0;
    for batch in batches() {
        unbounded.write(&batch).await.unwrap();
        limit = limit.max(unbounded.memory.floor() + unbounded.memory.pages() / 4);
    }
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(limit));
    let mut writer = writer_in(Arc::clone(&pool), properties(), u64::MAX, true, true);
    for batch in batches() {
        writer.write(&batch).await.unwrap();
        assert!(pool.reserved() <= limit);
    }
    let store = Arc::clone(&writer.store);
    let (files, stats) = writer.close().await.unwrap();
    assert!(stats.page_spills > 0);
    assert_eq!(stats.files_closed_for_memory, 0);
    assert_eq!(stats.row_groups_ended_for_memory, 0);
    let probe = IcebergTableWriter { store, ..unbounded };
    assert_eq!(read_rows(&probe, &files).await, 200_000);
}

/// Rows `ids` with `name` as string views, `part` as given, and its partition value column.
fn batch(ids: std::ops::Range<i64>, part: impl Fn(i64) -> i32) -> RecordBatch {
    let parts = Int32Array::from_iter_values(ids.clone().map(&part));
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8View, true),
            Field::new("part", DataType::Int32, true),
            Field::new(partition_value_column(0), DataType::Int32, true),
        ])),
        vec![
            Arc::new(Int64Array::from_iter_values(ids.clone())),
            Arc::new(StringViewArray::from_iter_values(
                ids.map(|id| format!("name {id}")),
            )),
            Arc::new(parts.clone()),
            Arc::new(parts),
        ],
    )
    .unwrap()
}

fn files(files: &[DataFile]) -> Vec<(Option<i32>, u64)> {
    let mut files = files
        .iter()
        .map(|file| {
            let part = match file.partition().first() {
                Some(Some(Literal::Primitive(PrimitiveLiteral::Int(part)))) => Some(*part),
                _ => None,
            };
            (part, file.record_count())
        })
        .collect::<Vec<_>>();
    files.sort();
    files
}

#[tokio::test]
async fn files_roll_after_whole_batches() {
    let mut writer = writer(1, false, true);
    writer.write(&batch(0..5000, |_| 0)).await.unwrap();
    writer.write(&batch(5000..7500, |_| 0)).await.unwrap();
    let (written, _) = writer.close().await.unwrap();
    assert_eq!(files(&written), [(None, 2500), (None, 5000)]);
}

#[tokio::test]
async fn small_files_of_values_that_compress_well_reach_their_target_size() {
    const TARGET: u64 = 256 << 10;
    let properties = WriterProperties::builder()
        .set_compression(parquet::basic::Compression::ZSTD(Default::default()))
        .build();
    let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
    let mut writer = writer_in(pool, properties, TARGET, false, true);
    // Hex digits of a hash and text repeated: values that compress to about a half.
    let padding = "ab c\\d e\tf/z ".repeat(6);
    let digits = |id: i64| {
        (0..6u64)
            .map(|i| {
                format!(
                    "{:016x}",
                    (id as u64 ^ i).wrapping_mul(0x9e37_79b9_7f4a_7c15)
                )
            })
            .collect::<String>()
    };
    for start in (0..60_000).step_by(100) {
        let ids = start..start + 100;
        let batch = batch(ids.clone(), |_| 0);
        let names = StringViewArray::from_iter_values(
            ids.map(|id| format!("{id}:{}{padding}", digits(id))),
        );
        let mut columns = batch.columns().to_vec();
        columns[1] = Arc::new(names);
        let batch = RecordBatch::try_new(batch.schema(), columns).unwrap();
        writer.write(&batch).await.unwrap();
    }
    let (written, _) = writer.close().await.unwrap();
    let mut sizes = written
        .iter()
        .map(DataFile::file_size_in_bytes)
        .collect::<Vec<_>>();
    sizes.sort_unstable();
    assert!(sizes.len() > 2, "{sizes:?}");
    // All but the last file, which holds what is left.
    assert!(
        sizes[1..].iter().all(|size| *size >= TARGET * 3 / 4),
        "{sizes:?}"
    );
    assert!(
        sizes.iter().all(|size| *size <= TARGET * 3 / 2),
        "{sizes:?}"
    );
}

#[tokio::test]
async fn clustered_writer_closes_a_partition_when_the_next_starts() {
    let mut writer = writer(u64::MAX, true, false);
    writer
        .write(&batch(0..10, |id| (id / 4) as i32))
        .await
        .unwrap();
    assert_eq!(writer.writers.len(), 1);
    assert_eq!(files(&writer.written), [(Some(0), 4), (Some(1), 4)]);
    writer.write(&batch(10..12, |_| 2)).await.unwrap();
    let (written, _) = writer.close().await.unwrap();
    assert_eq!(files(&written), [(Some(0), 4), (Some(1), 4), (Some(2), 4)]);
}

/// The objects in `store`.
async fn objects(store: &Arc<dyn object_store::ObjectStore>) -> usize {
    use futures::StreamExt;
    store.list(None).count().await
}

#[tokio::test]
async fn a_writer_dropped_before_it_closes_deletes_the_files_it_completed() {
    let mut writer = writer(u64::MAX, true, false);
    writer
        .write(&batch(0..10, |id| (id / 4) as i32))
        .await
        .unwrap();
    // The files of partitions 0 and 1 are complete; partition 2's is open.
    let store = Arc::clone(&writer.store);
    assert_eq!(objects(&store).await, 2);
    drop(writer);
    for _ in 0..100 {
        if objects(&store).await == 0 {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert_eq!(objects(&store).await, 0);
}

#[tokio::test]
async fn a_closed_writer_hands_its_files_on() {
    let mut writer = writer(u64::MAX, true, false);
    writer
        .write(&batch(0..12, |id| (id / 4) as i32))
        .await
        .unwrap();
    let store = Arc::clone(&writer.store);
    let (written, _) = writer.close().await.unwrap();
    tokio::task::yield_now().await;
    assert_eq!(objects(&store).await, written.len());
    assert_eq!(written.len(), 3);
}

#[tokio::test]
async fn fanout_writer_keeps_a_file_per_partition() {
    let mut writer = writer(u64::MAX, true, true);
    writer
        .write(&batch(0..10, |id| (id % 3) as i32))
        .await
        .unwrap();
    writer
        .write(&batch(10..13, |id| (id % 3) as i32))
        .await
        .unwrap();
    assert_eq!(writer.writers.len(), 3);
    let (written, _) = writer.close().await.unwrap();
    assert_eq!(files(&written), [(Some(0), 5), (Some(1), 4), (Some(2), 4)]);
}

#[test]
fn alignment_keeps_string_views() {
    let writer = writer(1, true, true);
    let aligned = writer.align(&batch(0..3, |_| 0)).unwrap();
    assert_eq!(
        aligned
            .schema()
            .field_with_name("name")
            .unwrap()
            .data_type(),
        &DataType::Utf8View
    );
    assert_eq!(aligned.num_columns(), 3);
}

#[tokio::test]
async fn fanout_cap_applies_within_one_batch_and_preserves_rows() {
    let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
    let mut writer = writer_in(
        Arc::clone(&pool),
        WriterProperties::default(),
        u64::MAX,
        true,
        true,
    );
    writer.config.fanout_max_open_files = 2;
    writer
        .write(&batch(0..100, |id| (id % 20) as i32))
        .await
        .unwrap();
    assert_eq!(writer.writers.len(), 2);
    assert_eq!(writer.stats.files_closed_for_memory, 18);
    let store = Arc::clone(&writer.store);
    let (files, _) = writer.close().await.unwrap();
    assert_eq!(pool.reserved(), 0);
    let mut ids = Vec::new();
    for file in files {
        let path =
            crate::utils::url_to_object_path(&Url::parse(file.file_path()).unwrap()).unwrap();
        let bytes = store.get(&path).await.unwrap().bytes().await.unwrap();
        for batch in ParquetRecordBatchReaderBuilder::try_new(bytes)
            .unwrap()
            .build()
            .unwrap()
        {
            let batch = batch.unwrap();
            let values = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            ids.extend(values.values().iter().copied());
        }
    }
    ids.sort_unstable();
    assert_eq!(ids, (0..100).collect::<Vec<_>>());
}

#[tokio::test(start_paused = true)]
async fn a_fanout_writer_closes_files_whose_filters_the_pool_cannot_hold() {
    // Each open file holds Bloom filters of about a mebibyte for each of two columns: sixteen
    // partitions' files are more than the pool holds.
    let properties = WriterProperties::builder()
        .set_column_bloom_filter_enabled(ColumnPath::from("id"), true)
        .set_column_bloom_filter_enabled(ColumnPath::from("name"), true)
        .set_bloom_filter_max_ndv(1_000_000)
        .set_bloom_filter_fpp(0.01)
        .build();
    let limit = 12 * 1024 * 1024;
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(limit));
    let mut writer = writer_in(Arc::clone(&pool), properties, u64::MAX, true, true);
    for start in (0..3200).step_by(1600) {
        writer
            .write(&batch(start..start + 1600, |id| (id % 16) as i32))
            .await
            .unwrap();
        assert!(pool.reserved() <= limit);
    }
    assert_eq!(writer.stats.memory_wait, Duration::ZERO);
    let store = Arc::clone(&writer.store);
    let (files, stats) = writer.close().await.unwrap();
    assert!(stats.files_closed_for_memory > 0, "{stats:?}");
    assert_eq!(pool.reserved(), 0);
    let probe = IcebergTableWriter {
        store,
        ..self::writer(u64::MAX, true, true)
    };
    assert_eq!(read_rows(&probe, &files).await, 3200);
}

#[tokio::test]
async fn pending_inference_batches_are_reserved_and_released() {
    let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
    let mut writer = writer_in(
        Arc::clone(&pool),
        WriterProperties::default(),
        u64::MAX,
        false,
        true,
    );
    writer.config.variant_shredding.enabled = true;
    writer.config.variant_shredding.inference_buffer_size = 10_000;
    let batch = batch(0..1000, |_| 0);
    let expected = writer.align(&batch).unwrap().get_array_memory_size();
    writer.write(&batch).await.unwrap();
    assert!(writer.memory.floor() >= expected);
    assert!(matches!(
        &writer.writers.values().next().unwrap().state,
        PartitionWriterState::Pending { num_rows: 1000, .. }
    ));
    drop(writer);
    assert_eq!(pool.reserved(), 0);
}

#[tokio::test]
async fn fixed_twelve_mib_budget_preserves_fanout_and_pending_progress() {
    for pending in [false, true] {
        let limit = 12 * 1024 * 1024;
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(limit));
        let mut writer = writer_in(
            Arc::clone(&pool),
            WriterProperties::default(),
            u64::MAX,
            true,
            true,
        );
        writer.config.variant_shredding.enabled = pending;
        writer.config.variant_shredding.inference_buffer_size = 1;
        for start in (0..4000).step_by(1000) {
            writer
                .write(&batch(start..start + 1000, |id| ((id / 1000) % 2) as i32))
                .await
                .unwrap();
            assert!(pool.reserved() <= limit);
        }
        let store = Arc::clone(&writer.store);
        let (files, stats) = writer.close().await.unwrap();
        assert_eq!(stats.files_closed_for_memory, 0);
        assert_eq!(pool.reserved(), 0);
        let probe = IcebergTableWriter {
            store,
            ..self::writer(u64::MAX, true, true)
        };
        assert_eq!(read_rows(&probe, &files).await, 4000);
        for file in &files {
            let path =
                crate::utils::url_to_object_path(&Url::parse(file.file_path()).unwrap()).unwrap();
            let bytes = probe.store.get(&path).await.unwrap().bytes().await.unwrap();
            let reader = ParquetRecordBatchReaderBuilder::try_new(bytes)
                .unwrap()
                .build()
                .unwrap();
            let mut previous = None;
            for batch in reader {
                let batch = batch.unwrap();
                let values = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                for value in values.values() {
                    assert!(previous.is_none_or(|last| last <= *value));
                    previous = Some(*value);
                }
            }
        }
    }
}

#[tokio::test]
async fn fanout_files_open_without_room_for_parallel_uploads() {
    // Less than the smallest window of parallel parts, 10 MiB, for each partition's file.
    let limit = 24 * 1024 * 1024;
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(limit));
    let mut writer = writer_in(
        Arc::clone(&pool),
        WriterProperties::default(),
        u64::MAX,
        true,
        true,
    );
    for start in (0..8000).step_by(1000) {
        writer
            .write(&batch(start..start + 1000, |id| (id % 4) as i32))
            .await
            .unwrap();
        assert!(pool.reserved() <= limit);
    }
    let store = Arc::clone(&writer.store);
    let (files, stats) = writer.close().await.unwrap();
    assert_eq!(stats.files_closed_for_memory, 0);
    assert_eq!(stats.memory_wait, Duration::ZERO);
    assert_eq!(files.len(), 4);
    assert_eq!(pool.reserved(), 0);
    let probe = IcebergTableWriter {
        store,
        ..self::writer(u64::MAX, true, true)
    };
    assert_eq!(read_rows(&probe, &files).await, 8000);
}
