use std::collections::HashMap;

use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
use parquet::basic::Repetition;

use super::*;

#[tokio::test]
#[expect(clippy::unwrap_used)]
async fn wide_row_group_writes_columns_in_parts() {
    use datafusion::arrow::array::Int64Array;
    use parquet::basic::{Compression, Encoding};

    #[derive(Default)]
    struct Parts(Vec<usize>);

    impl AsyncFileWriter for Parts {
        fn write(&mut self, bytes: Bytes) -> BoxFuture<'_, parquet::errors::Result<()>> {
            self.0.push(bytes.len());
            Box::pin(async { Ok(()) })
        }

        fn complete(&mut self) -> BoxFuture<'_, parquet::errors::Result<()>> {
            Box::pin(async { Ok(()) })
        }
    }

    let schema = Arc::new(Schema::new(
        (0..4)
            .map(|i| Field::new(format!("c{i}"), DataType::Int64, false))
            .collect::<Vec<_>>(),
    ));
    let values = Arc::new(Int64Array::from_iter_values(0..400_000));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        (0..4).map(|_| values.clone() as _).collect(),
    )
    .unwrap();
    let properties = WriterProperties::builder()
        .set_dictionary_enabled(false)
        .set_compression(Compression::UNCOMPRESSED)
        .set_encoding(Encoding::PLAIN)
        .build();
    let mut writer = ArrowParquetWriter::try_new(&schema, properties, Parts::default()).unwrap();
    writer.write_batch(&batch).await.unwrap();
    let (parts, _) = writer.close().await.unwrap();
    assert!(parts.0.iter().sum::<usize>() >= 4 * 400_000 * 8);
    assert!(parts.0.iter().all(|&size| size < 2 * UPLOAD_PART_SIZE));
}

#[tokio::test]
#[expect(clippy::unwrap_used)]
async fn output_bytes_hold_and_release_their_reservation() {
    use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(32));
    let mut memory = crate::operations::write::memory::WriterMemory::new(
        "output",
        &pool,
        Arc::new(
            datafusion::execution::disk_manager::DiskManagerBuilder::default()
                .build()
                .unwrap(),
        ),
        None,
    );
    memory.reserve_writer_floor(0, 16).unwrap();
    let store = Arc::new(object_store::memory::InMemory::new());
    let mut sink = ParquetObjectSink::new(
        store,
        object_store::path::Path::from("data"),
        memory.output(),
    );
    sink.write(Bytes::from_static(b"four")).await.unwrap();
    // Fewer bytes than a part wait in a copy, which the floor's prefunded flush counts too.
    assert_eq!(memory.floor(), 12);
    assert_eq!(pool.reserved(), 12);
    sink.complete().await.unwrap();
    assert_eq!(pool.reserved(), 8);
    drop(sink);
    drop(memory);
    assert_eq!(pool.reserved(), 0);
}

#[test]
#[expect(clippy::unwrap_used)]
fn sliced_output_owns_its_reservation_until_the_last_reference() {
    use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryConsumer, MemoryPool};
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(4));
    let reservation = Arc::new(MemoryConsumer::new("output").register(&pool));
    reservation.try_grow(4).unwrap();
    let bytes = Bytes::from_owner(ReservedBytes {
        bytes: Bytes::from_static(b"four"),
        _reservation: reservation,
    });
    let slice = bytes.slice(1..3);
    drop(bytes);
    assert_eq!(pool.reserved(), 4);
    drop(slice);
    assert_eq!(pool.reserved(), 0);
}

/// The rows of the Parquet file in `bytes`, by row group.
#[expect(clippy::unwrap_used)]
fn row_groups(bytes: Vec<u8>) -> Vec<Vec<i64>> {
    use datafusion::arrow::array::{AsArray, RecordBatchReader};
    use datafusion::arrow::datatypes::Int64Type;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    let bytes = Bytes::from(bytes);
    let groups = ParquetRecordBatchReaderBuilder::try_new(bytes.clone())
        .unwrap()
        .metadata()
        .num_row_groups();
    (0..groups)
        .map(|group| {
            let reader = ParquetRecordBatchReaderBuilder::try_new(bytes.clone())
                .unwrap()
                .with_row_groups(vec![group])
                .build()
                .unwrap();
            assert_eq!(reader.schema().fields().len(), 1);
            reader
                .flat_map(|batch| {
                    batch
                        .unwrap()
                        .column(0)
                        .as_primitive::<Int64Type>()
                        .values()
                        .to_vec()
                })
                .collect()
        })
        .collect()
}

/// Writes 0..`rows` in batches of 1000 with `encoders`, in row groups of at most 2500 rows.
#[expect(clippy::unwrap_used)]
async fn write_ids(
    rows: i64,
    encoders: usize,
    pages: Option<crate::operations::write::memory::SpillablePages>,
) -> (Vec<Vec<i64>>, ParquetFileMeta) {
    use datafusion::arrow::array::Int64Array;
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(2500))
        .build();
    let store = pages
        .clone()
        .map(|pages| Arc::new(pages) as Arc<dyn PageStoreFactory>);
    let mut writer = ArrowParquetWriter::try_new_with_pages(
        &schema,
        properties,
        Vec::new(),
        store,
        None,
        false,
        None,
    )
    .unwrap()
    .with_encoders(encoders, None);
    for start in (0..rows).step_by(1000) {
        let ids = Int64Array::from_iter_values(start..(start + 1000).min(rows));
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(ids)]).unwrap();
        writer.write_batch(&batch).await.unwrap();
        if let Some(pages) = &pages {
            pages.spill().unwrap();
        }
    }
    let (bytes, meta) = writer.close().await.unwrap();
    (row_groups(bytes), meta)
}

#[tokio::test]
async fn one_encoder_keeps_rows_in_order() {
    let (groups, meta) = write_ids(10_500, 1, None).await;
    assert_eq!(meta.num_rows, 10_500);
    assert_eq!(
        groups.iter().map(Vec::len).collect::<Vec<_>>(),
        vec![2500, 2500, 2500, 2500, 500]
    );
    assert_eq!(groups.concat(), (0..10_500).collect::<Vec<_>>());
}

#[tokio::test]
async fn encoders_write_every_row_once_within_the_row_group_limits() {
    let (groups, meta) = write_ids(100_500, 4, None).await;
    assert_eq!(meta.num_rows, 100_500);
    assert!(
        groups
            .iter()
            .all(|group| !group.is_empty() && group.len() <= 2500)
    );
    assert_eq!(meta.parquet_metadata.num_row_groups(), groups.len());
    let mut rows = groups.concat();
    rows.sort_unstable();
    assert_eq!(rows, (0..100_500).collect::<Vec<_>>());
}

#[tokio::test]
#[expect(clippy::unwrap_used)]
async fn encoders_share_spilled_pages() {
    use datafusion::execution::disk_manager::DiskManagerBuilder;
    let pages = crate::operations::write::memory::SpillablePages::new(Arc::new(
        DiskManagerBuilder::default().build().unwrap(),
    ));
    let (groups, meta) = write_ids(50_000, 4, Some(pages.clone())).await;
    assert_eq!(meta.num_rows, 50_000);
    let mut rows = groups.concat();
    rows.sort_unstable();
    assert_eq!(rows, (0..50_000).collect::<Vec<_>>());
    assert_eq!(pages.resident(), 0);
}

#[tokio::test]
#[expect(clippy::unwrap_used)]
async fn default_columns_skip_bloom_filters_of_row_groups_that_repeat_their_values() {
    use datafusion::arrow::array::Int64Array;
    use parquet::file::reader::{FileReader, SerializedFileReader};
    use parquet::schema::types::ColumnPath;
    // Per row group of 50,000 rows: `id` unique, `flag` 2 values, `category` 200 (each 250
    // times), `code` 2,000 (each 25 times); `named` has 2 values but the table names it.
    let columns: [(&str, i64); 5] = [
        ("id", i64::MAX),
        ("flag", 2),
        ("category", 200),
        ("code", 2000),
        ("named", 2),
    ];
    let schema = Arc::new(Schema::new(
        columns
            .iter()
            .map(|(name, _)| Field::new(*name, DataType::Int64, false))
            .collect::<Vec<_>>(),
    ));
    let mut properties = WriterProperties::builder().set_max_row_group_row_count(Some(50_000));
    for (name, _) in columns {
        properties = properties.set_column_bloom_filter_enabled(ColumnPath::from(name), true);
    }
    let defaults = ["id", "flag", "category", "code"].map(String::from);
    for encoders in [1, 4] {
        let mut writer =
            ArrowParquetWriter::try_new(&schema, properties.clone().build(), Vec::new())
                .unwrap()
                .with_default_bloom_filter_columns(&defaults)
                .with_encoders(encoders, None);
        for start in (0..100_000).step_by(10_000) {
            let arrays = columns
                .iter()
                .map(|(_, values)| {
                    Arc::new(Int64Array::from_iter_values(
                        (start..start + 10_000).map(|i| i % values),
                    )) as _
                })
                .collect();
            let batch = RecordBatch::try_new(Arc::clone(&schema), arrays).unwrap();
            writer.write_batch(&batch).await.unwrap();
        }
        let (bytes, _) = writer.close().await.unwrap();
        let reader = SerializedFileReader::new(Bytes::from(bytes)).unwrap();
        let groups = reader.metadata().row_groups();
        for group in groups {
            let filtered = (0..columns.len())
                .map(|index| group.column(index).bloom_filter_offset().is_some())
                .collect::<Vec<_>>();
            // Several encoders may cut smaller row groups, whose `category` repeats less.
            if encoders == 1 {
                assert_eq!(group.num_rows(), 50_000);
                assert_eq!(filtered, [true, false, false, true, true]);
            } else {
                assert_eq!(
                    (filtered[0], filtered[1], filtered[3], filtered[4]),
                    (true, false, true, true)
                );
            }
        }
    }
}

#[tokio::test]
async fn encoders_keep_a_small_write_in_one_row_group() {
    let (groups, _) = write_ids(2000, 4, None).await;
    assert_eq!(groups, vec![(0..2000).collect::<Vec<_>>()]);
}

#[tokio::test]
async fn encoders_write_an_empty_file() {
    let (groups, meta) = write_ids(0, 4, None).await;
    assert_eq!((groups.len(), meta.num_rows), (0, 0));
}

#[tokio::test]
#[expect(clippy::unwrap_used)]
async fn integer_columns_are_encoded_as_their_first_batch_suits() {
    use datafusion::arrow::array::Int64Array;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use parquet::basic::Encoding as ParquetEncoding;
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("customer", DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from_iter_values((0..50_000).map(|i| i * 1_827))),
            Arc::new(Int64Array::from_iter_values((0..50_000).map(|i| i % 100))),
        ],
    )
    .unwrap();
    let properties = WriterProperties::builder().build();
    let mut writer = ArrowParquetWriter::try_new_with_pages(
        &schema,
        properties,
        Vec::new(),
        None,
        Some(&batch),
        false,
        None,
    )
    .unwrap();
    writer.write_batch(&batch).await.unwrap();
    let (bytes, _) = writer.close().await.unwrap();
    let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(bytes)).unwrap();
    let encodings = reader
        .metadata()
        .row_group(0)
        .columns()
        .iter()
        .map(|column| column.encodings().collect::<Vec<_>>())
        .collect::<Vec<_>>();
    assert!(encodings[0].contains(&ParquetEncoding::DELTA_BINARY_PACKED));
    assert!(!encodings[0].contains(&ParquetEncoding::RLE_DICTIONARY));
    assert!(encodings[1].contains(&ParquetEncoding::RLE_DICTIONARY));
}

#[tokio::test]
#[expect(clippy::unwrap_used)]
async fn integers_fall_back_from_a_full_dictionary_to_delta_encoding() {
    use datafusion::arrow::array::{Int32Array, Int64Array, StringArray};
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use parquet::basic::Encoding as ParquetEncoding;
    let schema = Arc::new(Schema::new(vec![
        Field::new("key", DataType::Int64, false),
        Field::new("day", DataType::Int32, true),
        Field::new("name", DataType::Utf8, false),
    ]));
    let keys = (0..20_000_i64)
        .map(|i| (i * 7919) % 1_000_003)
        .collect::<Vec<_>>();
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(keys.clone())),
            Arc::new(Int32Array::from_iter(
                (0..20_000).map(|i| (i % 3 != 0).then_some(i * 31)),
            )),
            Arc::new(StringArray::from_iter_values(
                keys.iter().map(|key| format!("name {key}")),
            )),
        ],
    )
    .unwrap();
    let properties = WriterProperties::builder()
        .set_dictionary_page_size_limit(1024)
        .build();
    let mut writer = ArrowParquetWriter::try_new(&schema, properties, Vec::new()).unwrap();
    writer.write_batch(&batch).await.unwrap();
    let (bytes, _) = writer.close().await.unwrap();
    let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(bytes)).unwrap();
    let encodings = reader
        .metadata()
        .row_group(0)
        .columns()
        .iter()
        .map(|column| column.encodings().collect::<Vec<_>>())
        .collect::<Vec<_>>();
    assert!(encodings[0].contains(&ParquetEncoding::DELTA_BINARY_PACKED));
    assert!(encodings[1].contains(&ParquetEncoding::DELTA_BINARY_PACKED));
    assert!(!encodings[2].contains(&ParquetEncoding::DELTA_BINARY_PACKED));
    let batches = reader
        .build()
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let read = datafusion::arrow::compute::concat_batches(&schema, &batches).unwrap();
    assert_eq!(read, batch);
}

/// Lists and maps take the Parquet spec's level names, as Iceberg Java writes them, and
/// keep their field ids.
#[test]
fn lists_and_maps_take_the_spec_level_names() -> Result<(), String> {
    let with_id = |field: Field, id: i32| {
        field.with_metadata(HashMap::from([(
            PARQUET_FIELD_ID_META_KEY.to_string(),
            id.to_string(),
        )]))
    };
    let schema = Schema::new(vec![
        with_id(
            Field::new_list(
                "l",
                with_id(Field::new_list_field(DataType::Int32, true), 2),
                true,
            ),
            1,
        ),
        with_id(
            Field::new_map(
                "m",
                "entries",
                with_id(Field::new("keys", DataType::Utf8, false), 4),
                with_id(Field::new("values", DataType::Int32, true), 5),
                false,
                true,
            ),
            3,
        ),
    ]);
    let properties = WriterProperties::builder().set_coerce_types(true).build();
    let columns = parquet_schema(&schema, &properties)?
        .columns()
        .iter()
        .map(|column| {
            (
                column.path().string(),
                column.self_type().get_basic_info().id(),
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(
        columns,
        vec![
            ("l.list.element".to_string(), 2),
            ("m.key_value.key".to_string(), 4),
            ("m.key_value.value".to_string(), 5),
        ]
    );
    Ok(())
}

#[test]
fn uuid_annotations_distinguish_fixed_fields_and_round_trip_nested_schemas() -> Result<(), String> {
    use crate::datasource::type_converter::{arrow_schema_to_iceberg, iceberg_schema_to_arrow};
    use crate::spec::{NestedField, PrimitiveType, Type as IcebergType};
    let iceberg = crate::spec::Schema::builder()
        .with_fields(vec![
            Arc::new(NestedField::optional(
                1,
                "uuid",
                IcebergType::Primitive(PrimitiveType::Uuid),
            )),
            Arc::new(NestedField::optional(
                2,
                "fixed",
                IcebergType::Primitive(PrimitiveType::Fixed(16)),
            )),
            Arc::new(NestedField::optional(
                3,
                "items",
                IcebergType::List(crate::spec::ListType::new(Arc::new(NestedField::optional(
                    4,
                    "element",
                    IcebergType::Primitive(PrimitiveType::Uuid),
                )))),
            )),
        ])
        .build()?;
    let arrow = iceberg_schema_to_arrow(&iceberg).map_err(|error| error.to_string())?;
    let round_trip = arrow_schema_to_iceberg(&arrow).map_err(|error| error.to_string())?;
    assert_eq!(round_trip, iceberg);
    let parquet = parquet_schema(&arrow, &WriterProperties::builder().build())?;
    let fields = parquet.root_schema().get_fields();
    assert_eq!(
        fields[0].get_basic_info().logical_type_ref(),
        Some(&LogicalType::Uuid)
    );
    assert_eq!(fields[1].get_basic_info().logical_type_ref(), None);
    assert_eq!(
        fields[2].get_fields()[0].get_fields()[0]
            .get_basic_info()
            .logical_type_ref(),
        Some(&LogicalType::Uuid)
    );
    Ok(())
}

#[tokio::test]
#[expect(clippy::unwrap_used)]
async fn small_decimals_are_stored_as_int32() {
    use datafusion::arrow::array::{Decimal128Array, RecordBatch};
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    let schema = Arc::new(Schema::new(vec![
        Field::new("d1", DataType::Decimal128(1, 0), true).with_metadata(HashMap::from([(
            PARQUET_FIELD_ID_META_KEY.to_string(),
            "1".to_string(),
        )])),
        Field::new("d18", DataType::Decimal128(18, 2), true).with_metadata(HashMap::from([(
            PARQUET_FIELD_ID_META_KEY.to_string(),
            "2".to_string(),
        )])),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(
                Decimal128Array::from(vec![Some(7), None, Some(-9)])
                    .with_precision_and_scale(1, 0)
                    .unwrap(),
            ),
            Arc::new(
                Decimal128Array::from(vec![Some(1), Some(2), None])
                    .with_precision_and_scale(18, 2)
                    .unwrap(),
            ),
        ],
    )
    .unwrap();
    let mut writer =
        ArrowParquetWriter::try_new(&schema, WriterProperties::builder().build(), Vec::new())
            .unwrap();
    writer.write_batch(&batch).await.unwrap();
    let (bytes, _) = writer.close().await.unwrap();
    let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(bytes)).unwrap();
    let columns = reader
        .metadata()
        .file_metadata()
        .schema_descr()
        .columns()
        .to_vec();
    assert_eq!(columns[0].physical_type(), PhysicalType::INT32);
    assert_eq!(columns[1].physical_type(), PhysicalType::INT64);
    let read = reader.build().unwrap().next().unwrap().unwrap();
    assert_eq!(read.column(0).as_ref(), batch.column(0).as_ref());
    assert_eq!(read.column(1).as_ref(), batch.column(1).as_ref());
}

#[test]
fn variant_annotations_follow_field_ids_through_nested_types() -> Result<(), String> {
    let field = |name: &str, data_type: DataType, nullable: bool, id: i32| {
        Field::new(name, data_type, nullable).with_metadata(HashMap::from([(
            PARQUET_FIELD_ID_META_KEY.to_string(),
            id.to_string(),
        )]))
    };
    for shredded in [false, true] {
        let storage_type = DataType::Struct(
            vec![
                Field::new("metadata", DataType::Binary, false),
                if shredded {
                    Field::new("typed_value", DataType::Int64, true)
                } else {
                    Field::new("value", DataType::Binary, false)
                },
            ]
            .into(),
        );
        let variant = |name: &str, id: i32| {
            field(name, storage_type.clone(), true, id).with_extension_type(VariantType)
        };
        let schema = Schema::new(vec![
            variant("payload", 1),
            field(
                "wrapper",
                DataType::Struct(vec![variant("payload", 3)].into()),
                true,
                2,
            ),
            field(
                "items",
                DataType::List(Arc::new(variant("element", 5))),
                true,
                4,
            ),
            field(
                "properties",
                DataType::Map(
                    Arc::new(Field::new(
                        "entries",
                        DataType::Struct(
                            vec![field("key", DataType::Utf8, false, 7), variant("value", 8)]
                                .into(),
                        ),
                        false,
                    )),
                    false,
                ),
                true,
                6,
            ),
            field("plain_struct", storage_type, true, 9),
        ]);
        let parquet = parquet_schema(&schema, &WriterProperties::builder().build())?;
        let roots = parquet.root_schema().get_fields();
        let variants = [
            (&roots[0], 1),
            (&roots[1].get_fields()[0], 3),
            (&roots[2].get_fields()[0].get_fields()[0], 5),
            (&roots[3].get_fields()[0].get_fields()[1], 8),
        ];
        for (variant, id) in variants {
            let info = variant.get_basic_info();
            assert_eq!(info.id(), id);
            assert_eq!(info.repetition(), Repetition::OPTIONAL);
            assert_eq!(info.logical_type_ref(), Some(&LogicalType::variant(None)));
            assert_eq!(variant.get_fields()[0].name(), "metadata");
        }
        assert_eq!(roots[1].get_basic_info().logical_type_ref(), None);
        assert_eq!(
            roots[2].get_basic_info().logical_type_ref(),
            Some(&LogicalType::List)
        );
        assert_eq!(
            roots[3].get_basic_info().logical_type_ref(),
            Some(&LogicalType::Map)
        );
        assert_eq!(roots[4].get_basic_info().logical_type_ref(), None);
    }
    Ok(())
}

#[tokio::test]
#[expect(clippy::unwrap_used)]
async fn a_row_group_holds_what_it_allocates_before_its_first_row() {
    use datafusion::arrow::array::Int64Array;
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false).with_metadata(HashMap::from([(
            PARQUET_FIELD_ID_META_KEY.to_string(),
            "1".to_string(),
        )])),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from_iter_values(0..10))],
    )
    .unwrap();
    let properties = WriterProperties::builder()
        .set_bloom_filter_enabled(true)
        .set_bloom_filter_max_ndv(1 << 20)
        .build();
    for max_rows in [None, Some(750)] {
        let mut writer = ArrowParquetWriter::try_new_with_pages(
            &schema,
            properties.clone(),
            Vec::new(),
            None,
            None,
            false,
            max_rows,
        )
        .unwrap();
        writer.write_batch(&batch).await.unwrap();
        let (fixed, held) = (writer.row_group_fixed_bytes(), writer.memory_size());
        assert!(
            fixed <= held && held < fixed + (16 << 10),
            "{max_rows:?}: {fixed} {held}"
        );
        match max_rows {
            None => assert!(fixed > 1 << 20, "{fixed}"),
            Some(_) => assert!(fixed < 128 << 10, "{fixed}"),
        }
    }
}

#[test]
fn encoder_payload_counts_only_the_values_in_a_slice() -> datafusion::common::Result<()> {
    use datafusion::arrow::array::{
        ArrayRef, BinaryArray, BinaryViewArray, LargeBinaryArray, LargeStringArray, StringArray,
        StringViewArray,
    };
    let large = "w".repeat(2 << 20);
    let text = vec![large.as_str(), "kept", "a longer string", "end"];
    let binary: Vec<_> = text.iter().map(|value| value.as_bytes()).collect();
    let columns: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from(text.clone())),
        Arc::new(LargeStringArray::from(text.clone())),
        Arc::new(StringViewArray::from(text)),
        Arc::new(BinaryArray::from(binary.clone())),
        Arc::new(LargeBinaryArray::from(binary.clone())),
        Arc::new(BinaryViewArray::from(binary)),
    ];
    let batch = RecordBatch::try_from_iter(
        columns
            .into_iter()
            .enumerate()
            .map(|(i, column)| (i.to_string(), column)),
    )?;
    assert_eq!(
        payload_bytes(&batch),
        6 * (large.len() + "kept".len() + "a longer string".len() + "end".len())
    );
    assert_eq!(
        payload_bytes(&batch.slice(1, 2)),
        6 * ("kept".len() + "a longer string".len())
    );
    assert_eq!(payload_bytes(&batch.slice(4, 0)), 0);
    Ok(())
}

#[tokio::test]
#[expect(clippy::unwrap_used)]
async fn only_opted_in_parallel_writers_count_payload_for_an_extra_encoder() {
    use datafusion::arrow::array::{ArrayRef, StringArray};

    let values: ArrayRef = Arc::new(StringArray::from(vec!["hello", "world"]));
    let batch = RecordBatch::try_from_iter([("body", values)]).unwrap();
    for limit in [None, Some(1), Some(2 << 20)] {
        let mut writer = ArrowParquetWriter::try_new(
            &batch.schema(),
            WriterProperties::builder().build(),
            Vec::new(),
        )
        .unwrap()
        .with_encoders(2, limit);
        writer.write_batch(&batch).await.unwrap();
        let Encoding::Tasks(tasks) = &writer.encoding else {
            unreachable!()
        };
        assert_eq!(tasks.payload, if limit.is_some() { 10 } else { 0 });
        assert_eq!(
            tasks.payload_per_task,
            limit.map(|n| n.max(writer.row_group_fixed_bytes * 4))
        );
        let _ = writer.close().await.unwrap();
    }
}
