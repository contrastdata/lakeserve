#![expect(clippy::unwrap_used)]
use std::sync::Arc;

use datafusion::arrow::array::{Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
use datafusion::arrow::row::{RowConverter, SortField};
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::FileScanConfigBuilder;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::physical_plan::collect;
use datafusion::physical_plan::limit::GlobalLimitExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_common::Statistics;
use object_store::ObjectStoreExt;
use object_store::memory::InMemory;
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;
use parquet::schema::parser::parse_message_type;
use url::Url;

use super::*;

#[test]
fn uuid_equality_keys_encode_logical_strings_as_physical_bytes() -> Result<()> {
    let schema = IcebergSchema::builder()
        .with_fields([crate::spec::NestedField::optional(
            1,
            "u",
            crate::spec::Type::Primitive(crate::spec::PrimitiveType::Uuid),
        )
        .into()])
        .build()
        .map_err(DataFusionError::Plan)?;
    let keys = resolve_equality_key_fields(&schema, &[1])?;
    let text = "f79c3e09-677c-4bbd-a479-3f349cb785e7";
    let batch = RecordBatch::try_from_iter(vec![(
        "u",
        Arc::new(datafusion::arrow::array::StringArray::from(vec![
            Some(text),
            None,
        ])) as ArrayRef,
    )])?;
    let columns = project_equality_key_columns(&batch, &keys).map_err(DataFusionError::Plan)?;
    assert_eq!(columns[0].data_type(), &DataType::FixedSizeBinary(16));
    assert_eq!(columns[0].null_count(), 1);
    let value = columns[0]
        .as_any()
        .downcast_ref::<datafusion::arrow::array::FixedSizeBinaryArray>()
        .unwrap();
    assert_eq!(
        value.value(0),
        uuid::Uuid::parse_str(text).unwrap().as_bytes()
    );
    Ok(())
}

#[test]
fn row_selection_preserves_positions_and_bounds_fragmentation() {
    let positions = RoaringTreemap::from_iter([0, 1, 5, 6, 9]);
    assert_eq!(
        live_row_selection(&positions, 12),
        Some(RowSelection::from(vec![
            RowSelector::skip(2),
            RowSelector::select(3),
            RowSelector::skip(2),
            RowSelector::select(2),
            RowSelector::skip(1),
            RowSelector::select(2),
        ]))
    );
    assert!(live_row_selection(&positions, 9).is_none());
    assert_eq!(
        live_row_selection(&RoaringTreemap::from_iter(0..12), 12),
        Some(RowSelection::from(vec![RowSelector::skip(12)]))
    );
    let fragmented = RoaringTreemap::from_iter((0..20_000).step_by(2));
    assert!(live_row_selection(&fragmented, 20_000).is_none());
}

async fn scan_vector(
    positions: RoaringTreemap,
    known_rows: bool,
    projection: Vec<usize>,
    limit: Option<usize>,
    merge_metadata: bool,
    sort_rows: bool,
) -> Result<(Vec<RecordBatch>, MetricsSet)> {
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_batch_size(17));
    let store = Arc::new(InMemory::new());
    let table_url = Url::parse("memory://iceberg/table/").unwrap();
    ctx.register_object_store(&table_url, store.clone());
    let store_ctx = StoreContext::new(store.clone(), &table_url)?;
    let data_file_path = "memory://iceberg/table/data.parquet";
    let schema = Arc::new(ArrowSchema::new(vec![Field::new(
        "id",
        DataType::Int64,
        false,
    )]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(Int64Array::from_iter_values((0..1024).map(
            |position| if sort_rows { 1023 - position } else { position },
        )))],
    )?;
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(128))
        .build();
    let mut writer = ArrowWriter::try_new(Vec::new(), schema.clone(), Some(properties))?;
    writer.write(&batch)?;
    let bytes = writer.into_inner()?;
    let size = bytes.len() as u64;
    store
        .put(&ObjectPath::from("table/data.parquet"), bytes.into())
        .await?;
    let schema = if merge_metadata {
        Arc::new(crate::row_lineage::append_lineage_fields(&schema)?)
    } else {
        schema
    };
    let table_schema = datafusion::datasource::table_schema::TableSchema::builder(schema.clone());
    let table_schema = if merge_metadata {
        table_schema.with_virtual_columns(vec![
            crate::row_level_metadata::parquet_row_position_field(&schema),
        ])
    } else {
        table_schema
    };
    let vectors = crate::io::deletion_vector::write_deletion_vectors(
        &store_ctx,
        &table_url,
        vec![crate::io::deletion_vector::DeletionVector {
            referenced_data_file: data_file_path.to_string(),
            partition_spec_id: 0,
            partition: vec![],
            positions,
        }],
        crate::io::deletion_vector::TARGET_PUFFIN_SIZE,
    )
    .await?;
    let mut file = PartitionedFile::new("table/data.parquet", size);
    if known_rows {
        let mut stats = Statistics::new_unknown(&schema);
        stats.num_rows = Precision::Exact(1024);
        file.statistics = Some(Arc::new(stats));
    }
    let config = FileScanConfigBuilder::new(
        ObjectStoreUrl::parse("memory://iceberg")?,
        Arc::new(ParquetSource::new(table_schema.build())),
    )
    .with_file_groups(vec![FileGroup::from(vec![file])])
    .with_projection_indices(Some(projection))?
    .with_preserve_order(true)
    .build();
    let scan: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(config);
    // Identity/default projections must not prevent selection at the leaf scan.
    let expressions: Vec<(Arc<dyn PhysicalExpr>, String)> = scan
        .schema()
        .fields()
        .iter()
        .enumerate()
        .map(|(index, field)| {
            (
                Arc::new(datafusion::physical_expr::expressions::Column::new(
                    field.name(),
                    index,
                )) as _,
                if field.name() == "id" {
                    "selected_id".to_string()
                } else {
                    field.name().clone()
                },
            )
        })
        .collect();
    let scan: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(expressions, scan)?);
    let scan = if merge_metadata {
        Arc::new(IcebergMergeMetadataExec::try_new(
            scan,
            data_file_path.to_string(),
            0,
            "{}".to_string(),
            Some("file".to_string()),
            Some("position".to_string()),
            Some(crate::row_lineage::RowLineage {
                first_row_id: Some(10_000),
                data_sequence_number: 7,
            }),
        )?) as Arc<dyn ExecutionPlan>
    } else {
        scan
    };
    let apply = Arc::new(IcebergDeleteApplyExec::new(
        scan,
        data_file_path.to_string(),
        vectors
            .into_iter()
            .map(|data_file| DeleteFileRef {
                data_file,
                data_sequence_number: 2,
                partition_spec_id: 0,
                is_unpartitioned_spec: true,
            })
            .collect(),
        vec![],
        table_url.to_string(),
        IcebergSchema::builder().build().unwrap(),
    ));
    let plan: Arc<dyn ExecutionPlan> = match limit {
        Some(limit) => Arc::new(GlobalLimitExec::new(apply.clone(), 0, Some(limit))),
        None => apply.clone(),
    };
    let plan = if sort_rows {
        let ordering = datafusion::physical_expr::LexOrdering::new(vec![
            datafusion::physical_expr::PhysicalSortExpr::new_default(Arc::new(
                datafusion::physical_expr::expressions::Column::new("selected_id", 0),
            )),
        ])
        .unwrap();
        datafusion::physical_planner::DefaultPhysicalPlanner::default().optimize_physical_plan(
            Arc::new(SortExec::new(ordering, plan)),
            &ctx.state(),
            |_, _| {},
        )?
    } else {
        plan
    };
    let plan = lakeserve_telemetry::trace_execution_plan(plan, Default::default())?;
    let batches = collect(plan, ctx.task_ctx()).await?;
    Ok((batches, apply.metrics().unwrap()))
}

#[tokio::test]
async fn parquet_selection_preserves_traced_projections_across_row_groups() -> Result<()> {
    let positions = RoaringTreemap::from_iter((0..128).chain([511, 512, 513, 600, 1023]));
    for known_rows in [true, false] {
        let (batches, metrics) =
            scan_vector(positions.clone(), known_rows, vec![0], None, false, false).await?;
        let actual = batches
            .iter()
            .flat_map(|batch| {
                assert_eq!(batch.schema().field(0).name(), "selected_id");
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .iter()
                    .copied()
            })
            .collect::<Vec<_>>();
        assert_eq!(
            actual,
            (0..1024)
                .filter(|id| !positions.contains(*id as u64))
                .collect::<Vec<_>>()
        );
        assert_eq!(
            metrics
                .sum_by_name("position_delete_row_selections")
                .unwrap()
                .as_usize(),
            usize::from(known_rows)
        );
        assert_eq!(
            metrics
                .sum_by_name("position_delete_fallbacks")
                .unwrap()
                .as_usize(),
            usize::from(!known_rows)
        );
        let (batches, _) =
            scan_vector(positions.clone(), known_rows, vec![], Some(3), false, false).await?;
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);
        assert!(batches.iter().all(|batch| batch.num_columns() == 0));
    }
    let (batches, metrics) = scan_vector(
        RoaringTreemap::from_iter(0..1024),
        true,
        vec![0],
        None,
        false,
        false,
    )
    .await?;
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 0);
    assert_eq!(
        metrics
            .sum_by_name("position_delete_row_selections")
            .unwrap()
            .as_usize(),
        1
    );
    Ok(())
}

#[tokio::test]
async fn parquet_selection_retains_merge_positions_and_lineage() -> Result<()> {
    let positions = RoaringTreemap::from_iter((128..256).chain([1, 511, 512, 513, 600, 1023]));
    let expected = (0..1024i64)
        .filter(|id| !positions.contains(*id as u64))
        .collect::<Vec<_>>();
    for known_rows in [true, false] {
        let (batches, metrics) = scan_vector(
            positions.clone(),
            known_rows,
            vec![0, 1, 2, 3],
            None,
            true,
            false,
        )
        .await?;
        for (name, values) in [
            ("selected_id", expected.clone()),
            ("position", expected.clone()),
            (
                crate::row_lineage::ROW_ID_COLUMN,
                expected.iter().map(|position| 10_000 + position).collect(),
            ),
            (
                crate::row_lineage::LAST_UPDATED_SEQUENCE_COLUMN,
                vec![7; expected.len()],
            ),
        ] {
            let actual = batches
                .iter()
                .flat_map(|batch| {
                    batch
                        .column_by_name(name)
                        .unwrap()
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap()
                        .values()
                        .iter()
                        .copied()
                })
                .collect::<Vec<_>>();
            assert_eq!(actual, values, "{name}");
        }
        assert_eq!(
            metrics
                .sum_by_name("position_delete_row_selections")
                .unwrap()
                .as_usize(),
            usize::from(known_rows)
        );
        assert_eq!(
            metrics
                .sum_by_name("position_delete_fallbacks")
                .unwrap()
                .as_usize(),
            usize::from(!known_rows)
        );
    }
    Ok(())
}

#[tokio::test]
async fn sorting_retains_physical_delete_positions() -> Result<()> {
    let positions = RoaringTreemap::from_iter((128..256).chain([1, 511, 512, 600]));
    let expected = (0..1024)
        .filter(|id| !positions.contains((1023 - id) as u64))
        .collect::<Vec<_>>();
    for known_rows in [true, false] {
        let (batches, metrics) =
            scan_vector(positions.clone(), known_rows, vec![0], None, false, true).await?;
        let actual = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .iter()
                    .copied()
            })
            .collect::<Vec<_>>();
        assert_eq!(actual, expected);
        assert_eq!(
            metrics
                .sum_by_name("position_delete_row_selections")
                .unwrap()
                .as_usize(),
            usize::from(known_rows)
        );
        assert_eq!(
            metrics
                .sum_by_name("position_delete_fallbacks")
                .unwrap()
                .as_usize(),
            usize::from(!known_rows)
        );
    }
    Ok(())
}

/// A position-delete file is read a batch at a time: a data file's deletes hold no more than
/// one batch of the paths they name, however many rows the delete file has.
#[tokio::test]
async fn loading_position_deletes_holds_one_batch_of_paths() -> Result<()> {
    let url = Url::parse("file:///table/data/").unwrap();
    let store = StoreContext::new(Arc::new(InMemory::new()), &url)?;
    let data_file = format!("file:///table/data/{}.parquet", "x".repeat(1000));
    let rows = 100_000;
    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new(POS_DELETE_FILE_PATH_COL, DataType::Utf8, false),
        Field::new(POS_DELETE_POS_COL, DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringArray::from(vec![data_file.as_str(); rows])),
            Arc::new(Int64Array::from_iter_values(0..rows as i64)),
        ],
    )?;
    let mut bytes = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut bytes, schema, None)?;
    writer.write(&batch)?;
    writer.close()?;
    drop(batch);
    let delete_path = "file:///table/data/delete.parquet";
    let (object_store, path) = store.resolve(delete_path)?;
    let size = bytes.len() as u64;
    object_store
        .put(&path, bytes.into())
        .await
        .map_err(external_error)?;
    let delete = PositionDeleteFile::Parquet {
        path: delete_path.to_string(),
        size,
    };

    let query = lakeserve_memory::QueryMemory::new();
    let positions = lakeserve_memory::Tracked::new(
        load_deleted_positions(&store, &[delete], &data_file),
        Arc::clone(&query),
    )
    .await?;
    assert_eq!(positions.len(), rows as u64);
    let peak = query.allocated().peak();
    assert!(peak < 16 << 20, "loading the deletes held {peak} bytes");
    Ok(())
}

fn make_batch() -> RecordBatch {
    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![0, 1, 2, 3, 4])),
            Arc::new(StringArray::from(vec!["a", "b", "c", "d", "e"])),
        ],
    )
    .unwrap()
}

#[test]
fn equality_projection_reads_only_key_fields_and_restores_key_order() {
    let parquet_schema = SchemaDescriptor::new(Arc::new(
        parse_message_type(
            "message test {
                    REQUIRED INT64 extra = 9;
                    REQUIRED BINARY second (UTF8) = 2;
                    REQUIRED INT64 first = 1;
                }",
        )
        .unwrap(),
    ));
    let key_fields = vec![
        EqualityKeyField {
            field_id: 1,
            data_column_path: vec!["first".to_string()],
            data_type: DataType::Int64,
            is_uuid: false,
        },
        EqualityKeyField {
            field_id: 2,
            data_column_path: vec!["second".to_string()],
            data_type: DataType::Utf8,
            is_uuid: false,
        },
    ];

    let projection = EqualityDeleteProjection::try_new(&parquet_schema, &key_fields).unwrap();

    assert_eq!(
        projection.mask,
        ProjectionMask::roots(&parquet_schema, [1, 2])
    );
    assert_eq!(
        projection.key_column_paths,
        vec![vec!["first"], vec!["second"]]
    );
}

#[test]
fn equality_projection_rejects_duplicate_field_ids() {
    let parquet_schema = SchemaDescriptor::new(Arc::new(
        parse_message_type(
            "message test {
                    REQUIRED INT64 first = 1;
                    REQUIRED INT64 duplicate = 1;
                }",
        )
        .unwrap(),
    ));
    let key_fields = vec![EqualityKeyField {
        field_id: 1,
        data_column_path: vec!["first".to_string()],
        data_type: DataType::Int64,
        is_uuid: false,
    }];

    let error = EqualityDeleteProjection::try_new(&parquet_schema, &key_fields)
        .err()
        .unwrap();

    assert!(error.contains("multiple columns have Iceberg field id 1"));
}

#[test]
fn mask_drops_positions_within_range() {
    let batch = make_batch();
    let positions = RoaringTreemap::from_iter([1, 3, 100]);
    let mask = compute_delete_mask(&batch, 0, &positions, &[]).unwrap();
    // Rows 1 and 3 dropped.
    let values = (0..mask.len())
        .map(|index| mask.value(index))
        .collect::<Vec<_>>();
    assert_eq!(values, vec![true, false, true, false, true]);
}

#[test]
fn mask_respects_row_offset_window() {
    let batch = make_batch(); // 5 rows
    // Upstream row offset 10 means this batch spans rows [10, 15).
    let positions = RoaringTreemap::from_iter([9, 11, 14, 20]);
    let mask = compute_delete_mask(&batch, 10, &positions, &[]).unwrap();
    // Positions 11 and 14 drop rows 1 and 4; the other positions are outside the batch.
    let values = (0..mask.len())
        .map(|index| mask.value(index))
        .collect::<Vec<_>>();
    assert_eq!(values, vec![true, false, true, true, false]);
}

#[test]
fn mask_applies_equality_deletes() {
    let batch = make_batch();
    let key_fields = vec![EqualityKeyField {
        field_id: 1,
        data_column_path: vec!["id".to_string()],
        data_type: DataType::Int64,
        is_uuid: false,
    }];
    let converter = RowConverter::new(vec![SortField::new(DataType::Int64)]).unwrap();
    let delete_rows = converter
        .convert_columns(&[Arc::new(Int64Array::from(vec![2i64, 4])) as _])
        .unwrap();
    let mut deleted_rows = HashSet::new();
    for row_index in 0..delete_rows.num_rows() {
        deleted_rows.insert(delete_rows.row(row_index).owned());
    }
    let equality_deletes = vec![LoadedEqualityDelete {
        key_fields,
        converter,
        deleted_rows,
    }];

    let mask = compute_delete_mask(&batch, 0, &RoaringTreemap::new(), &equality_deletes).unwrap();
    let values = (0..mask.len())
        .map(|index| mask.value(index))
        .collect::<Vec<_>>();
    // ids 0 to 4: keep 0, 1 and 3; drop 2 and 4.
    assert_eq!(values, vec![true, true, false, true, false]);
}

#[test]
fn mask_combines_positions_and_equality() {
    let batch = make_batch();
    let positions = RoaringTreemap::from_iter([0]); // drops row 0

    let key_fields = vec![EqualityKeyField {
        field_id: 1,
        data_column_path: vec!["id".to_string()],
        data_type: DataType::Int64,
        is_uuid: false,
    }];
    let converter = RowConverter::new(vec![SortField::new(DataType::Int64)]).unwrap();
    let delete_rows = converter
        .convert_columns(&[Arc::new(Int64Array::from(vec![4i64])) as _])
        .unwrap();
    let mut deleted_rows = HashSet::new();
    deleted_rows.insert(delete_rows.row(0).owned());
    let equality_deletes = vec![LoadedEqualityDelete {
        key_fields,
        converter,
        deleted_rows,
    }];

    let mask = compute_delete_mask(&batch, 0, &positions, &equality_deletes).unwrap();
    let values = (0..mask.len())
        .map(|index| mask.value(index))
        .collect::<Vec<_>>();
    assert_eq!(values, vec![false, true, true, true, false]);
}

#[test]
fn mask_noop_when_no_deletes() {
    let batch = make_batch();
    let mask = compute_delete_mask(&batch, 0, &RoaringTreemap::new(), &[]).unwrap();
    assert!((0..mask.len()).all(|i| mask.value(i)));
}

/// An equality delete file written before a date was promoted to a timestamp holds days.
#[tokio::test]
async fn equality_deletes_of_days_apply_to_the_timestamps_they_became() -> Result<()> {
    use datafusion::arrow::array::{
        Date32Array, TimestampMicrosecondArray, TimestampNanosecondArray,
    };
    use parquet::arrow::PARQUET_FIELD_ID_META_KEY;

    use crate::spec::{NestedField, PrimitiveType, Type};

    let url = Url::parse("file:///table/data/").unwrap();
    let store = StoreContext::new(Arc::new(InMemory::new()), &url)?;
    let per_day = 86_400_000_000;
    let micros = [Some(0), Some(per_day), Some(per_day + 1), None];
    let timestamps = [
        (
            PrimitiveType::Timestamp,
            Arc::new(TimestampMicrosecondArray::from(micros.to_vec())) as ArrayRef,
        ),
        (
            PrimitiveType::TimestampNs,
            Arc::new(TimestampNanosecondArray::from(
                micros
                    .map(|value| value.map(|value| value * 1_000))
                    .to_vec(),
            )) as ArrayRef,
        ),
    ];
    for (days, kept) in [
        (vec![Some(1)], Some([true, false, true, true])),
        (vec![Some(1), None], Some([true, false, true, false])),
        // 9999-12-31, which nanoseconds do not reach.
        (vec![Some(2_932_896)], None),
    ] {
        let field = Field::new("d", DataType::Date32, true).with_metadata(HashMap::from([(
            PARQUET_FIELD_ID_META_KEY.to_string(),
            "1".to_string(),
        )]));
        let batch = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![field])),
            vec![Arc::new(Date32Array::from(days))],
        )?;
        let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), None)?;
        writer.write(&batch)?;
        let bytes = writer.into_inner()?;
        let path = "file:///table/data/eq.parquet";
        let data_file = serde_json::from_value(serde_json::json!({
            "content": "EQUALITY_DELETES", "file_path": path, "file_format": "PARQUET",
            "partition": [], "record_count": batch.num_rows(),
            "file_size_in_bytes": bytes.len(), "partition_spec_id": 0, "equality_ids": [1]
        }))
        .map_err(external_error)?;
        let (object_store, location) = store.resolve(path)?;
        object_store.put(&location, bytes.into()).await?;
        let delete = DeleteFileRef {
            data_file,
            data_sequence_number: 1,
            partition_spec_id: 0,
            is_unpartitioned_spec: true,
        };
        for (primitive, timestamps) in &timestamps {
            let schema = IcebergSchema::builder()
                .with_fields([
                    NestedField::optional(1, "d", Type::Primitive(primitive.clone())).into(),
                ])
                .build()
                .map_err(DataFusionError::Plan)?;
            let loaded =
                load_equality_deletes(&store, std::slice::from_ref(&delete), &schema).await;
            let kept = match (kept, primitive) {
                (Some(kept), _) => kept,
                (None, PrimitiveType::Timestamp) => [true; 4],
                (None, _) => {
                    assert!(loaded.is_err());
                    continue;
                }
            };
            let batch = RecordBatch::try_from_iter([("d", Arc::clone(timestamps))])?;
            let mask = compute_delete_mask(&batch, 0, &RoaringTreemap::new(), &loaded?)?;
            assert_eq!(
                mask.values().iter().collect::<Vec<_>>(),
                kept,
                "{primitive}"
            );
        }
    }
    Ok(())
}
