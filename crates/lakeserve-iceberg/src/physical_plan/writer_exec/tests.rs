use datafusion::arrow::datatypes::{DataType, Field, SchemaRef, TimeUnit};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::physical_expr::expressions::{Column, Literal as PhysicalLiteral};
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::prelude::SessionContext;
use datafusion_common::ScalarValue;
use lakeserve_common_datafusion::catalog::PartitionTransform;
use lakeserve_source::datasource::{MERGE_SOURCE_METRIC_COLUMN, OPERATION_COLUMN, RowLevelCommand};
use object_store::{ObjectStore, ObjectStoreExt};

use super::*;
use crate::operations::bootstrap::{NewTableMetadataStyle, bootstrap_empty_table_metadata};
use crate::physical_plan::action_schema::decode_actions_and_meta_from_batch;
use crate::physical_plan::partition_transform_expr::IcebergPartitionTransformExpr;
use crate::physical_plan::write_requirements::{WriteCommand, table_write_requirements};
use crate::row_level_metadata::{MERGE_FILE_METADATA_COLUMN, MERGE_PARTITION_SPEC_ID_COLUMN};
use crate::spec::types::{NestedField, PrimitiveType, Type};
use crate::spec::{PartitionSpec, Transform};

#[test]
fn parallel_rewrite_inputs_leave_the_encoder_its_half_of_the_query_pool() -> Result<()> {
    use datafusion::execution::memory_pool::GreedyMemoryPool;

    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::new(GreedyMemoryPool::new(100)))
        .build_arc()?;
    let ctx = Arc::new(TaskContext::default().with_runtime(runtime));
    let pools = InputPools::default();
    let first = input_context(&ctx, None, Some(&pools))?;
    let second = input_context(&ctx, None, Some(&pools))?;
    let a = MemoryConsumer::new("sort A").register(first.memory_pool());
    let b = MemoryConsumer::new("sort B").register(second.memory_pool());
    a.try_grow(30)?;
    if b.try_grow(30).is_err() {
        b.try_grow(20)?;
    }
    let mut parquet = WriterMemory::new(
        "IcebergWriter[0]",
        ctx.memory_pool(),
        Arc::clone(&ctx.runtime_env().disk_manager),
        None,
    );
    parquet.reserve_writer_floor(40, 10)?;
    assert_eq!(ctx.memory_pool().reserved(), 100);
    Ok(())
}

#[test]
fn rewrite_input_reservations_follow_the_current_query_share() -> Result<()> {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use datafusion::execution::memory_pool::{MemoryLimit, MemoryPool, MemoryReservation};

    #[derive(Debug)]
    struct QueryShare(AtomicUsize);

    impl std::fmt::Display for QueryShare {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str(self.name())
        }
    }

    impl MemoryPool for QueryShare {
        fn name(&self) -> &str {
            "variable query share"
        }
        fn grow(&self, _: &MemoryReservation, _: usize) {}
        fn shrink(&self, _: &MemoryReservation, _: usize) {}
        fn try_grow(&self, _: &MemoryReservation, _: usize) -> Result<()> {
            Ok(())
        }
        fn reserved(&self) -> usize {
            0
        }
        fn memory_limit(&self) -> MemoryLimit {
            MemoryLimit::Finite(self.0.load(Ordering::Relaxed))
        }
    }

    let query = Arc::new(QueryShare(AtomicUsize::new(100)));
    let pool: Arc<dyn MemoryPool> = query.clone();
    let pools = InputPools::default();
    let input = pools.half_of(&pool).expect("finite");
    let a = MemoryConsumer::new("sort A").register(&input);
    a.try_grow(20)?;
    query.0.store(60, Ordering::Relaxed);
    let b = MemoryConsumer::new("sort B").register(&pools.half_of(&pool).expect("finite"));
    assert!(b.try_grow(11).is_err());
    b.try_grow(10)?;
    query.0.store(160, Ordering::Relaxed);
    a.try_grow(50)
}

fn merge_input_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new(
            "event_time",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            true,
        ),
        Field::new(MERGE_FILE_COLUMN, DataType::Utf8, true),
        Field::new(MERGE_ROW_INDEX_COLUMN, DataType::Int64, true),
        Field::new(MERGE_PARTITION_SPEC_ID_COLUMN, DataType::Int32, true),
        Field::new(MERGE_FILE_METADATA_COLUMN, DataType::Utf8, true),
        Field::new(OPERATION_COLUMN, DataType::Int32, false),
        Field::new(MERGE_SOURCE_METRIC_COLUMN, DataType::Int64, true),
    ]))
}

fn iceberg_writer(
    merge_row_intents: bool,
    partition_columns: Vec<CatalogPartitionField>,
) -> IcebergWriterExec {
    iceberg_writer_for_schema(merge_row_intents, partition_columns, merge_input_schema())
}

fn iceberg_writer_for_schema(
    merge_row_intents: bool,
    partition_columns: Vec<CatalogPartitionField>,
    input_schema: SchemaRef,
) -> IcebergWriterExec {
    let writer_input_schema = if merge_row_intents {
        IcebergMergeRowProjection::try_new(Arc::clone(&input_schema))
            .expect("merge projection")
            .data_schema()
    } else {
        Arc::clone(&input_schema)
    };
    let input = Arc::new(EmptyExec::new(input_schema));
    let table_url = Url::parse("file:///tmp/table/").expect("table URL");
    let mut options = IcebergWriterExecOptions::default();
    let write_context = crate::physical_plan::prepare_iceberg_write_context(
        &table_url,
        None,
        &options,
        &partition_columns,
        &PhysicalSinkMode::Append,
        writer_input_schema.as_ref(),
    )
    .expect("write context");
    if merge_row_intents {
        options.requirements = table_write_requirements(
            WriteCommand::PositionDelta(RowLevelCommand::Merge),
            &write_context,
            &options,
        )
        .expect("requirements");
        IcebergWriterExec::new_merge(
            input,
            table_url,
            partition_columns,
            PhysicalSinkMode::Append,
            false,
            options,
            write_context,
        )
        .expect("merge writer")
    } else {
        IcebergWriterExec::new(
            input,
            table_url,
            partition_columns,
            PhysicalSinkMode::Append,
            false,
            options,
            write_context,
        )
        .expect("writer")
    }
}

fn assert_column(expression: &Arc<dyn PhysicalExpr>, name: &str, index: usize) {
    let column = expression
        .downcast_ref::<Column>()
        .expect("physical column");
    assert_eq!(column.name(), name);
    assert_eq!(column.index(), index);
}

fn assert_literal(expression: &Arc<dyn PhysicalExpr>, expected: ScalarValue) {
    let literal = expression
        .downcast_ref::<PhysicalLiteral>()
        .expect("physical literal");
    assert_eq!(literal.value(), &expected);
}

fn hash_expressions(distributions: &[Distribution]) -> &[Arc<dyn PhysicalExpr>] {
    assert_eq!(distributions.len(), 1);
    distributions
        .first()
        .and_then(|distribution| match distribution {
            Distribution::KeyPartitioned(expressions) => Some(expressions.as_slice()),
            _ => None,
        })
        .expect("MERGE should require hash partitioning")
}

fn input_distributions(plan: &dyn ExecutionPlan) -> Vec<Distribution> {
    plan.input_distribution_requirements().into_per_child()
}

#[test]
fn unpartitioned_merge_hashes_file_delete_keys() {
    let writer = iceberg_writer(true, vec![]);
    let distributions = input_distributions(&writer);
    let expressions = hash_expressions(&distributions);

    assert_eq!(expressions.len(), 3);
    assert_column(&expressions[0], MERGE_PARTITION_SPEC_ID_COLUMN, 4);
    assert_column(&expressions[1], MERGE_FILE_METADATA_COLUMN, 5);
    assert_column(&expressions[2], MERGE_FILE_COLUMN, 2);
}

#[test]
fn partitioned_merge_hashes_table_partition_transforms() {
    let partition_columns = vec![
        CatalogPartitionField {
            column: "id".to_string(),
            transform: None,
        },
        CatalogPartitionField {
            column: "event_time".to_string(),
            transform: Some(PartitionTransform::Day),
        },
    ];
    let writer = iceberg_writer(true, partition_columns);
    let distributions = input_distributions(&writer);
    let expressions = hash_expressions(&distributions);

    assert_eq!(expressions.len(), 4);
    assert_column(&expressions[0], MERGE_PARTITION_SPEC_ID_COLUMN, 4);
    assert_column(&expressions[1], MERGE_FILE_METADATA_COLUMN, 5);
    assert_column(&expressions[2], "id", 0);
    let transform = expressions[3]
        .downcast_ref::<IcebergPartitionTransformExpr>()
        .expect("Iceberg day transform");
    assert_eq!(transform.transform(), Transform::Day);
    assert_column(transform.input(), "event_time", 1);
}

#[test]
fn unpartitioned_insert_only_merge_hashes_null_file_delete_keys() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new(OPERATION_COLUMN, DataType::Int32, false),
    ]));
    let writer = iceberg_writer_for_schema(true, vec![], schema);
    let distributions = input_distributions(&writer);
    let expressions = hash_expressions(&distributions);

    assert_eq!(expressions.len(), 3);
    assert_literal(&expressions[0], ScalarValue::Int32(None));
    assert_literal(&expressions[1], ScalarValue::Utf8(None));
    assert_literal(&expressions[2], ScalarValue::Utf8(None));
}

#[test]
fn partitioned_insert_only_merge_hashes_null_metadata_and_transform() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new(
            "event_time",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            true,
        ),
        Field::new(OPERATION_COLUMN, DataType::Int32, false),
    ]));
    let partition_columns = vec![CatalogPartitionField {
        column: "event_time".to_string(),
        transform: Some(PartitionTransform::Day),
    }];
    let writer = iceberg_writer_for_schema(true, partition_columns, schema);
    let distributions = input_distributions(&writer);
    let expressions = hash_expressions(&distributions);

    assert_eq!(expressions.len(), 3);
    assert_literal(&expressions[0], ScalarValue::Int32(None));
    assert_literal(&expressions[1], ScalarValue::Utf8(None));
    let transform = expressions[2]
        .downcast_ref::<IcebergPartitionTransformExpr>()
        .expect("Iceberg day transform");
    assert_eq!(transform.transform(), Transform::Day);
    assert_column(transform.input(), "event_time", 1);
}

#[test]
fn ordinary_writes_preserve_upstream_distribution() {
    assert!(matches!(
        input_distributions(&iceberg_writer(false, vec![])).as_slice(),
        [Distribution::UnspecifiedDistribution]
    ));
}

#[test]
fn v3_merge_colocates_source_files_and_distributes_inserts() {
    use datafusion::arrow::array::{
        ArrayRef, Int64Array, StringArray, TimestampMicrosecondArray, new_null_array,
    };

    use crate::physical_plan::write_context::IcebergBaseWriteContext;

    for partition_columns in [
        vec![],
        vec![CatalogPartitionField {
            column: "id".to_string(),
            transform: None,
        }],
    ] {
        let original = iceberg_writer(true, partition_columns);
        let mut context = original.write_context.clone();
        context.base_table = Some(IcebergBaseWriteContext {
            format_version: FormatVersion::V3,
            partition_specs: vec![],
            default_spec_id: 0,
            properties: Default::default(),
            last_column_id: 2,
            current_schema_id: 0,
            last_partition_id: 1000,
            current_snapshot_id: Some(1),
            branch: Default::default(),
        });
        let writer = IcebergWriterExec::new_merge(
            original.input,
            original.table_url,
            original.partition_columns,
            original.sink_mode,
            true,
            original.options,
            context,
        )
        .expect("V3 merge writer");
        let schema = merge_input_schema();
        let mut columns: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(vec![1, 2, 3, 4])),
            Arc::new(TimestampMicrosecondArray::from(vec![1, 2, 3, 4])),
            Arc::new(StringArray::from(vec![
                Some("same.parquet"),
                Some("same.parquet"),
                None,
                None,
            ])),
        ];
        columns.extend(schema.fields().iter().skip(3).map(|field| {
            if field.name() == OPERATION_COLUMN {
                Arc::new(datafusion::arrow::array::Int32Array::from(vec![0; 4])) as ArrayRef
            } else {
                new_null_array(field.data_type(), 4)
            }
        }));
        let batch = RecordBatch::try_new(schema, columns).expect("input");
        let distributions = input_distributions(&writer);
        let values = hash_expressions(&distributions)
            .iter()
            .map(|expr| {
                expr.evaluate(&batch)
                    .expect("distribution key")
                    .into_array(4)
                    .expect("array")
            })
            .collect::<Vec<_>>();
        let keys = (0..4)
            .map(|row| {
                values
                    .iter()
                    .map(|array| ScalarValue::try_from_array(array, row).expect("scalar"))
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        assert_eq!(keys[0], keys[1]);
        assert_ne!(keys[2], keys[3]);
    }
}

#[tokio::test]
async fn commit_rejects_a_writer_stream_with_no_completions() -> Result<()> {
    use datafusion::physical_plan::filter::FilterExec;

    use crate::operations::snapshot::SnapshotUpdateKind;
    use crate::physical_plan::IcebergCommitExec;
    let schema = Arc::new(datafusion::arrow::datatypes::Schema::new(vec![Field::new(
        "id",
        DataType::Int64,
        true,
    )]));
    let writer = iceberg_writer_for_schema(false, vec![], schema);
    let table_url = writer.table_url.clone();
    let input = Arc::new(FilterExec::try_new(
        Arc::new(PhysicalLiteral::new(ScalarValue::Boolean(Some(false)))),
        Arc::new(writer),
    )?);
    let commit = IcebergCommitExec::new(input, table_url, None, SnapshotUpdateKind::FastAppend);
    let session = SessionContext::new();
    let error = commit
        .execute(0, session.task_ctx())?
        .next()
        .await
        .expect("commit result")
        .expect_err("missing writer completion");
    assert!(
        error.to_string().contains("0 of 1 writer partitions"),
        "{error}"
    );
    Ok(())
}

#[tokio::test]
async fn empty_writer_partitions_complete_exactly_once() -> Result<()> {
    use crate::physical_plan::writer_completion::WriterCompletions;
    let schema = Arc::new(datafusion::arrow::datatypes::Schema::new(vec![Field::new(
        "id",
        DataType::Int64,
        true,
    )]));
    let writer: Arc<dyn ExecutionPlan> = Arc::new(iceberg_writer_for_schema(
        false,
        vec![],
        Arc::clone(&schema),
    ));
    let writer = writer.replace_children(
        vec![Arc::new(EmptyExec::new(schema).with_partitions(3))],
        datafusion::physical_plan::ReplaceChildrenOptions::new(
            datafusion::physical_plan::ChildrenPropertiesMode::Recompute,
        ),
    )?;
    let mut completions = WriterCompletions::for_plan(&writer)?;
    assert!(completions.finish().is_err());
    let session = SessionContext::new();
    for partition in [2, 0, 1] {
        let mut output = writer.execute(partition, session.task_ctx())?;
        let batch = output.next().await.expect("completion")?;
        let (adds, deletes, metadata) = decode_actions_and_meta_from_batch(&batch)?;
        assert!(adds.is_empty() && deletes.is_empty());
        assert_eq!(metadata.len(), 1);
        assert_eq!(metadata[0].row_count, 0);
        assert_eq!(metadata[0].publish_deadline, None);
        assert_eq!(metadata[0].writer_partition, partition);
        assert_eq!(metadata[0].writer_partitions, 3);
        completions.observe(&metadata[0])?;
        assert!(output.next().await.is_none());
    }
    completions.finish()
}

#[test]
fn writers_use_pinned_metadata_without_worker_metadata_reads() {
    futures::executor::block_on(async {
        let table_url =
            Url::parse("file:///tmp/iceberg-pinned-writer-context/").expect("table URL");
        let planning_store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let planning_store_context =
            StoreContext::new(planning_store, &table_url).expect("planning store context");
        let iceberg_schema = crate::spec::Schema::builder()
            .with_schema_id(1)
            .with_fields([Arc::new(NestedField::required(
                1,
                "id",
                Type::Primitive(PrimitiveType::Int),
            ))])
            .build()
            .expect("Iceberg schema");
        let table_properties = vec![("format-version".to_string(), "2".to_string())];
        let bootstrap = bootstrap_empty_table_metadata(
            &table_url,
            &planning_store_context,
            iceberg_schema.clone(),
            PartitionSpec::unpartitioned_spec(),
            &table_properties,
            NewTableMetadataStyle::Hadoop,
        )
        .await
        .expect("base metadata");
        let input_schema = Arc::new(
            crate::datasource::type_converter::iceberg_schema_to_arrow(&iceberg_schema)
                .expect("Arrow schema"),
        );
        let options = IcebergWriterExecOptions::default();
        let write_context = crate::physical_plan::prepare_iceberg_write_context(
            &table_url,
            Some(&bootstrap.table_metadata),
            &options,
            &[],
            &PhysicalSinkMode::Append,
            input_schema.as_ref(),
        )
        .expect("write context");
        let expected_requirements = write_context.requirements.clone();
        let equality_write_context = write_context.clone();
        let writer = IcebergWriterExec::new(
            Arc::new(EmptyExec::new(Arc::clone(&input_schema))),
            table_url.clone(),
            vec![],
            PhysicalSinkMode::Append,
            true,
            options,
            write_context,
        )
        .expect("writer");

        let worker_store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let session = SessionContext::new();
        session.runtime_env().register_object_store(
            &Url::parse("file:///").expect("object store URL"),
            worker_store,
        );

        let mut output = writer
            .execute(0, session.task_ctx())
            .expect("writer output stream");
        let batch = output
            .next()
            .await
            .expect("writer output")
            .expect("writer batch");
        let (_, _, commit_meta) =
            decode_actions_and_meta_from_batch(&batch).expect("commit metadata");
        assert_eq!(
            commit_meta
                .first()
                .expect("commit metadata action")
                .requirements,
            expected_requirements
        );

        let equality_writer = crate::physical_plan::IcebergEqualityDeleteWriterExec::new(
            Arc::new(EmptyExec::new(input_schema)),
            table_url,
            table_properties,
            None,
            None,
            equality_write_context,
            None,
        )
        .expect("equality delete writer");
        let mut equality_output = equality_writer
            .execute(0, session.task_ctx())
            .expect("equality writer output stream");
        equality_output
            .next()
            .await
            .expect("equality writer output")
            .expect("equality writer batch");
    });
}

#[tokio::test]
async fn writes_view_input_with_table_types() -> Result<()> {
    use datafusion::arrow::array::{
        ArrayRef, BinaryViewArray, Int64Array, ListBuilder, MapBuilder, MapFieldNames,
        StringViewArray, StringViewBuilder, StructArray,
    };
    use datafusion::assert_batches_sorted_eq;
    use datafusion::datasource::memory::MemorySourceConfig;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use parquet::basic::{LogicalType, Type as PhysicalType};

    use crate::spec::types::{ListType, MapType, StructType};

    let string = || Type::Primitive(PrimitiveType::String);
    let optional = |id, name, field_type| Arc::new(NestedField::optional(id, name, field_type));
    let iceberg_schema = crate::spec::Schema::builder()
        .with_schema_id(1)
        .with_fields([
            Arc::new(NestedField::required(
                1,
                "id",
                Type::Primitive(PrimitiveType::Long),
            )),
            optional(2, "name", string()),
            optional(3, "tag", string()),
            optional(4, "payload", Type::Primitive(PrimitiveType::Binary)),
            optional(
                5,
                "info",
                Type::Struct(StructType::new(vec![optional(6, "label", string())])),
            ),
            optional(
                7,
                "tags",
                Type::List(ListType::new(optional(8, "element", string()))),
            ),
            optional(
                9,
                "attrs",
                Type::Map(MapType::new(
                    Arc::new(NestedField::required(10, "key", string())),
                    optional(11, "value", string()),
                )),
            ),
        ])
        .build()
        .map_err(DataFusionError::Plan)?;
    let table_url = Url::parse("file:///tmp/iceberg-view-writes/").expect("table URL");
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let bootstrap = bootstrap_empty_table_metadata(
        &table_url,
        &StoreContext::new(Arc::clone(&store), &table_url)?,
        iceberg_schema,
        PartitionSpec::builder()
            .add_field(3, "tag", Transform::Identity)
            .build(),
        &[("format-version".to_string(), "2".to_string())],
        NewTableMetadataStyle::Hadoop,
    )
    .await?;

    let long = "beyond twelve bytes";
    let mut tags = ListBuilder::new(StringViewBuilder::new());
    tags.values().append_value("t1");
    tags.values().append_value(long);
    tags.append(true);
    tags.append(false);
    tags.append(true);
    let mut attrs = MapBuilder::new(
        Some(MapFieldNames {
            entry: "entries".to_string(),
            key: "key".to_string(),
            value: "value".to_string(),
        }),
        StringViewBuilder::new(),
        StringViewBuilder::new(),
    );
    attrs.keys().append_value("k");
    attrs.values().append_value(long);
    attrs.append(true)?;
    attrs.append(true)?;
    attrs.append(false)?;
    let columns: Vec<(&str, ArrayRef)> = vec![
        ("id", Arc::new(Int64Array::from(vec![1, 2, 3]))),
        (
            "name",
            Arc::new(StringViewArray::from(vec![Some("alpha"), None, Some(long)])),
        ),
        ("tag", Arc::new(StringViewArray::from(vec!["x", "x", "y"]))),
        (
            "payload",
            Arc::new(BinaryViewArray::from(vec![
                Some(b"\x00\x01".as_slice()),
                None,
                Some(b"\xff".as_slice()),
            ])),
        ),
        (
            "info",
            Arc::new(StructArray::from(vec![(
                Arc::new(Field::new("label", DataType::Utf8View, true)),
                Arc::new(StringViewArray::from(vec![Some("l1"), None, Some(long)])) as ArrayRef,
            )])),
        ),
        ("tags", Arc::new(tags.finish())),
        ("attrs", Arc::new(attrs.finish())),
    ];
    let batch = RecordBatch::try_from_iter(columns)?;
    let input_schema = batch.schema();

    let options = IcebergWriterExecOptions::default();
    let write_context = crate::physical_plan::prepare_iceberg_write_context(
        &table_url,
        Some(&bootstrap.table_metadata),
        &options,
        &[],
        &PhysicalSinkMode::Append,
        input_schema.as_ref(),
    )?;
    let writer = IcebergWriterExec::new(
        crate::physical_plan::write_distribution::project_write_input(
            MemorySourceConfig::try_new_exec(&[vec![batch]], input_schema, None)?,
            &write_context,
            &options.requirements,
        )?,
        table_url,
        vec![],
        PhysicalSinkMode::Append,
        true,
        options,
        write_context,
    )?;
    let session = SessionContext::new();
    session.runtime_env().register_object_store(
        &Url::parse("file:///").expect("object store URL"),
        Arc::clone(&store),
    );
    let output = writer.execute(0, session.task_ctx())?.next().await;
    let (data_files, _, metadata) =
        decode_actions_and_meta_from_batch(&output.expect("writer output")?)?;
    assert_eq!(data_files.len(), 2, "one file per tag");
    assert!(metadata[0].publish_deadline.is_some());

    let mut batches = Vec::new();
    for data_file in &data_files {
        let path = crate::utils::url_to_object_path(
            &Url::parse(data_file.file_path()).expect("data file URL"),
        )?;
        let bytes = store.get(&path).await?.bytes().await?;
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes)?;
        for column in reader.parquet_schema().columns() {
            let name = &column.path().parts()[0];
            let expected = match name.as_str() {
                "id" => (PhysicalType::INT64, None),
                "payload" => (PhysicalType::BYTE_ARRAY, None),
                _ => (PhysicalType::BYTE_ARRAY, Some(&LogicalType::String)),
            };
            assert_eq!(
                (column.physical_type(), column.logical_type_ref()),
                expected,
                "{}",
                column.path()
            );
        }
        for batch in reader.build()? {
            batches.push(batch?);
        }
    }
    assert_batches_sorted_eq!(
        [
            "+----+---------------------+-----+---------+------------------------------+---------------------------+--------------------------+",
            "| id | name                | tag | payload | info                         | tags                      | attrs                    |",
            "+----+---------------------+-----+---------+------------------------------+---------------------------+--------------------------+",
            "| 1  | alpha               | x   | 0001    | {label: l1}                  | [t1, beyond twelve bytes] | {k: beyond twelve bytes} |",
            "| 2  |                     | x   |         | {label: }                    |                           | {}                       |",
            "| 3  | beyond twelve bytes | y   | ff      | {label: beyond twelve bytes} | []                        |                          |",
            "+----+---------------------+-----+---------+------------------------------+---------------------------+--------------------------+",
        ],
        &batches
    );
    Ok(())
}
