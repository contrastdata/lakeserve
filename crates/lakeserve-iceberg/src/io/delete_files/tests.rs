#![expect(clippy::unwrap_used)]
use std::collections::HashSet;
use std::sync::Arc;

use datafusion::arrow::array::{Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
use datafusion::arrow::row::{RowConverter, SortField};
use object_store::ObjectStoreExt;
use object_store::memory::InMemory;
use parquet::arrow::ArrowWriter;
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
        let size = bytes.len() as u64;
        let (object_store, location) = store.resolve(path)?;
        object_store.put(&location, bytes.into()).await?;
        for (primitive, timestamps) in &timestamps {
            let schema = IcebergSchema::builder()
                .with_fields([
                    NestedField::optional(1, "d", Type::Primitive(primitive.clone())).into(),
                ])
                .build()
                .map_err(DataFusionError::Plan)?;
            let fields = resolve_equality_key_fields(&schema, &[1])?;
            let deleted =
                read_equality_delete_keys(Arc::clone(object_store), &location, size, &fields, path)
                    .await;
            let kept = match (kept, primitive) {
                (Some(kept), _) => kept,
                (None, PrimitiveType::Timestamp) => [true; 4],
                (None, _) => {
                    assert!(deleted.is_err());
                    continue;
                }
            };
            let batch = RecordBatch::try_from_iter([("d", Arc::clone(timestamps))])?;
            let keys =
                project_equality_key_columns(&batch, &fields).map_err(DataFusionError::Internal)?;
            let converter = RowConverter::new(vec![SortField::new(keys[0].data_type().clone())])?;
            let mut deleted_keys = HashSet::new();
            for keys in deleted? {
                deleted_keys.extend(
                    converter
                        .convert_columns(&keys)?
                        .iter()
                        .map(|key| key.owned()),
                );
            }
            assert_eq!(
                converter
                    .convert_columns(&keys)?
                    .iter()
                    .map(|key| !deleted_keys.contains(&key.owned()))
                    .collect::<Vec<_>>(),
                kept,
                "{primitive}"
            );
        }
    }
    Ok(())
}
